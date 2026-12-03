"""Live AWS acceptance run for qa-core-recon.

Uploads the small demo CSV files to a prefix in a bucket you own, writes specs
that read them through ``s3://``, runs ``validate --check-data`` and ``run``
for each case, and records the exit codes next to the expected ones in
``acceptance.json`` and ``acceptance.md``. With ``--glue-database`` it also
registers a temporary CSV table in that Glue database and reads it with
``format: glue`` when the installed qa-core-recon supports it.

With ``--extended`` it adds the 0.3 cases: the match source as Parquet and as an
Iceberg table on S3 (written by a local Spark session), and with
``--glue-database`` also a Glue Parquet table, a Glue Iceberg table, a
Hive-partitioned Glue CSV table (one partition per ``txn_date``), and that
partitioned table read with a ``partitions`` filter.

Only objects and the table this script created are deleted at the end, unless
``--keep`` is given. Credentials come from the AWS default chain. Nothing in the
output files is a credential.

Usage::

    python scripts/aws_acceptance.py --bucket my-sandbox-bucket --region eu-west-1
    python scripts/aws_acceptance.py --bucket B --region R --glue-database recon_sandbox
    python scripts/aws_acceptance.py --bucket B --region R --glue-database recon_sandbox --extended

Exit 0 when every case matched its expected exit code, 1 when one did not,
2 when the run could not start (no boto3, no credentials, bucket not reachable).
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
DEMO = REPO / "examples" / "demo" / "data"
S3_ENDPOINT_ENV = "QA_CORE_RECON_S3_ENDPOINT"
GLUE_ENDPOINT_ENV = "QA_CORE_RECON_GLUE_ENDPOINT"
_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]\Z")
_PREFIX = re.compile(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*\Z")
_GLUE_NAME = re.compile(r"[A-Za-z0-9_]{1,255}\Z")

# case name -> (demo data directory, expected exit code of `run`)
CASES = {
    "match": ("match", 0),
    "changed-rows": ("changed-rows", 1),
}
SPEC_TAIL = """
keys: [txn_id]

amounts:
  - column: amount
    scale: 2

group_by: [txn_date]

hash_columns: [account_id, txn_type, amount, currency, txn_date]

tolerance:
  value: "0"
  reason: ""

sampled: false
"""
ICEBERG_TABLE = "payments.txn"
# Two of the five demo dates; the partition-filter case reads only these.
FILTER_DATES = ("2024-03-01", "2024-03-02")


class SetupError(Exception):
    """The run could not start. The message has no AWS error text."""


def _client(service: str, region: str):
    import boto3

    kwargs: dict = {"region_name": region}
    endpoint = os.environ.get(GLUE_ENDPOINT_ENV if service == "glue" else S3_ENDPOINT_ENV, "")
    if not endpoint and service == "sts":
        endpoint = os.environ.get(S3_ENDPOINT_ENV, "")
    if endpoint.strip():
        # moto or another local store: path-style requests, as the tool uses.
        from botocore.config import Config

        kwargs["endpoint_url"] = endpoint.strip()
        kwargs["config"] = Config(s3={"addressing_style": "path"})
    return boto3.client(service, **kwargs)


def _parse(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--bucket", required=True, help="an existing bucket you own")
    parser.add_argument("--region", required=True, help="the bucket's region, e.g. eu-west-1")
    parser.add_argument(
        "--prefix",
        help="key prefix for this run (default qa-core-recon-acceptance/<UTC time>-<random>)",
    )
    parser.add_argument("--glue-database", help="an existing Glue database for a temporary table")
    parser.add_argument("--work", type=Path, help="local directory for specs and reports")
    parser.add_argument("--keep", action="store_true", help="leave the uploaded objects and table")
    parser.add_argument(
        "--extended",
        action="store_true",
        help="add the Parquet, Iceberg, and partitioned Glue cases (starts a local Spark session)",
    )
    parser.add_argument(
        "--athena-workgroup",
        default="primary",
        help="Athena workgroup for the athena-match case (with --extended and --glue-database)",
    )
    args = parser.parse_args(argv)
    if _BUCKET.fullmatch(args.bucket) is None:
        parser.error("--bucket is not a valid S3 bucket name")
    if args.prefix is None:
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        args.prefix = f"qa-core-recon-acceptance/{stamp}-{uuid.uuid4().hex[:8]}"
    args.prefix = args.prefix.strip("/")
    if _PREFIX.fullmatch(args.prefix) is None or ".." in args.prefix.split("/"):
        parser.error("--prefix must be plain key segments of letters, digits, '.', '_', '-'")
    if re.fullmatch(r"[A-Za-z0-9._-]{1,128}", args.athena_workgroup) is None:
        parser.error("--athena-workgroup must be an Athena workgroup name")
    if args.glue_database is not None and _GLUE_NAME.fullmatch(args.glue_database) is None:
        parser.error("--glue-database must be letters, digits, and underscores")
    return args


def _preflight(region: str, bucket: str) -> str:
    try:
        import boto3  # noqa: F401
    except ImportError as exc:
        raise SetupError(f"boto3 is needed: pip install boto3 ({exc})") from None
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    try:
        account = _client("sts", region).get_caller_identity()["Account"]
    except NoCredentialsError:
        raise SetupError("no AWS credentials found on the default chain") from None
    except (BotoCoreError, ClientError):
        raise SetupError("cannot confirm the AWS identity with sts:GetCallerIdentity") from None
    try:
        _client("s3", region).head_bucket(Bucket=bucket)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        raise SetupError(f"bucket {bucket} is not reachable (HTTP {code})") from None
    except BotoCoreError:
        raise SetupError(f"bucket {bucket} is not reachable") from None
    return account


def _athena_supported() -> bool:
    try:
        from qa_core_recon.spec import SUPPORTED_FORMATS
    except ImportError:
        return False
    return "athena" in SUPPORTED_FORMATS


def _glue_supported() -> bool:
    try:
        from qa_core_recon.spec import SUPPORTED_FORMATS
    except ImportError:
        return False
    return "glue" in SUPPORTED_FORMATS


def _upload(region: str, bucket: str, prefix: str, glue: bool) -> list[str]:
    s3 = _client("s3", region)
    keys = []
    for directory, _expected in CASES.values():
        for side in ("source", "target"):
            key = f"{prefix}/{directory}/{side}.csv"
            s3.upload_file(str(DEMO / directory / f"{side}.csv"), bucket, key)
            keys.append(key)
    if glue:
        # A Glue table location is a prefix, so the file gets its own prefix.
        key = f"{prefix}/glue/match-source/part-00000.csv"
        s3.upload_file(str(DEMO / "match" / "source.csv"), bucket, key)
        keys.append(key)
    return keys


def _create_table(region: str, database: str, table: str, location: str) -> None:
    header = (DEMO / "match" / "source.csv").read_text(encoding="utf-8").splitlines()[0]
    columns = [{"Name": name, "Type": "string"} for name in header.split(",")]
    _client("glue", region).create_table(
        DatabaseName=database,
        TableInput={
            "Name": table,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"skip.header.line.count": "1", "classification": "csv"},
            "StorageDescriptor": {
                "Columns": columns,
                "Location": location,
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {"separatorChar": ",", "quoteChar": '"'},
                },
            },
        },
    )


def _demo_rows(side: str) -> tuple[list[str], list[list[str]]]:
    with (DEMO / "match" / f"{side}.csv").open(newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
    return rows[0], rows[1:]


def _csv_text(header: list[str], rows: list[list[str]]) -> str:
    lines = [",".join(header)] + [",".join(row) for row in rows]
    return "\n".join(lines) + "\n"


def _put_text(s3, bucket: str, key: str, text: str) -> None:
    s3.put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"))


def _upload_partitioned(s3, bucket: str, prefix: str) -> tuple[list[str], list[str]]:
    """Split the match source by ``txn_date`` into Hive-style partitions."""
    header, rows = _demo_rows("source")
    at = header.index("txn_date")
    data_header = [name for name in header if name != "txn_date"]
    dates = sorted({row[at] for row in rows})
    keys = []
    for date in dates:
        part = [row[:at] + row[at + 1 :] for row in rows if row[at] == date]
        key = f"{prefix}/partitioned/match-source/txn_date={date}/part-00000.csv"
        _put_text(s3, bucket, key, _csv_text(data_header, part))
        keys.append(key)
    target_header, target_rows = _demo_rows("target")
    at = target_header.index("txn_date")
    chosen = [row for row in target_rows if row[at] in FILTER_DATES]
    key = f"{prefix}/partition-filter/target.csv"
    _put_text(s3, bucket, key, _csv_text(target_header, chosen))
    keys.append(key)
    return keys, dates


def _write_with_spark(region: str, bucket: str, prefix: str) -> list[str]:
    """Write the match source as Parquet (uploaded) and as an Iceberg table on S3.

    The Iceberg table is written straight to ``s3://`` through a Hadoop catalog,
    so its keys are not known in advance; cleanup lists ``<prefix>/iceberg/``.
    """
    from pyspark.sql.types import StringType, StructField, StructType

    from qa_core_recon.spark import (
        apply_s3_config,
        hadoop_catalog,
        local_session,
        local_session_active,
        scrub_s3_credentials,
        stop_local_session,
    )

    header, rows = _demo_rows("source")
    schema = StructType([StructField(name, StringType(), True) for name in header])
    owned = not local_session_active()
    spark = local_session(iceberg=True, s3=True)
    keys = []
    try:
        frame = spark.createDataFrame(rows, schema)
        with tempfile.TemporaryDirectory(prefix="qa-core-recon-acceptance-") as local:
            out = Path(local) / "parquet"
            frame.coalesce(1).write.parquet(str(out))
            s3 = _client("s3", region)
            for index, path in enumerate(sorted(out.glob("*.parquet"))):
                key = f"{prefix}/parquet/match-source/part-{index:05d}.parquet"
                s3.upload_file(str(path), bucket, key)
                keys.append(key)
        apply_s3_config(spark)
        try:
            catalog = hadoop_catalog(spark, f"s3://{bucket}/{prefix}/iceberg")
            frame.writeTo(f"{catalog}.{ICEBERG_TABLE}").createOrReplace()
        finally:
            scrub_s3_credentials(spark)
    finally:
        if owned:
            stop_local_session()
    return keys


def _list_keys(s3, bucket: str, prefix: str) -> Iterator[str]:
    token = None
    while True:
        kwargs: dict = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        page = s3.list_objects_v2(**kwargs)
        for item in page.get("Contents", []):
            yield item["Key"]
        if not page.get("IsTruncated"):
            return
        token = page["NextContinuationToken"]


def _iceberg_metadata(region: str, bucket: str, prefix: str) -> str:
    """Return the newest ``*.metadata.json`` of the acceptance Iceberg table."""
    namespace, name = ICEBERG_TABLE.split(".")
    folder = f"{prefix}/iceberg/{namespace}/{name}/metadata/"
    found = [k for k in _list_keys(_client("s3", region), bucket, folder)]
    found = [k for k in found if k.endswith(".metadata.json")]
    if not found:
        raise SetupError(f"no Iceberg metadata file under s3://{bucket}/{folder}")

    def version(key: str) -> int:
        digits = re.match(r"v?(\d+)", key.rsplit("/", 1)[-1])
        return int(digits.group(1)) if digits else -1

    return f"s3://{bucket}/{max(found, key=version)}"


def _glue_input(name: str, location: str, columns: list[str], kind: str) -> dict:
    storage: dict = {
        "Columns": [{"Name": column, "Type": "string"} for column in columns],
        "Location": location,
    }
    parameters: dict = {}
    if kind == "parquet":
        parameters["classification"] = "parquet"
        storage["InputFormat"] = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
        storage["OutputFormat"] = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
        storage["SerdeInfo"] = {
            "SerializationLibrary": ("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"),
        }
    elif kind == "csv":
        parameters.update({"skip.header.line.count": "1", "classification": "csv"})
        storage["InputFormat"] = "org.apache.hadoop.mapred.TextInputFormat"
        storage["OutputFormat"] = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
        storage["SerdeInfo"] = {
            "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
            "Parameters": {"separatorChar": ",", "quoteChar": '"'},
        }
    return {
        "Name": name,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": parameters,
        "StorageDescriptor": storage,
    }


def _create_extended_tables(
    region: str, bucket: str, prefix: str, database: str, base: str, dates: list[str]
) -> Iterator[tuple[str, str]]:
    """Create the Parquet, Iceberg, and partitioned tables; yield each one created."""
    glue = _client("glue", region)
    root = f"s3://{bucket}/{prefix}"
    header, _rows = _demo_rows("source")
    parquet = _glue_input(f"{base}_parquet", f"{root}/parquet/match-source/", header, "parquet")
    glue.create_table(DatabaseName=database, TableInput=parquet)
    yield database, parquet["Name"]

    iceberg = _glue_input(
        f"{base}_iceberg", f"{root}/iceberg/{ICEBERG_TABLE.replace('.', '/')}", header, "iceberg"
    )
    iceberg["Parameters"] = {
        "table_type": "ICEBERG",
        "metadata_location": _iceberg_metadata(region, bucket, prefix),
    }
    glue.create_table(DatabaseName=database, TableInput=iceberg)
    yield database, iceberg["Name"]

    data_columns = [name for name in header if name != "txn_date"]
    location = f"{root}/partitioned/match-source/"
    parted = _glue_input(f"{base}_partitioned", location, data_columns, "csv")
    parted["PartitionKeys"] = [{"Name": "txn_date", "Type": "string"}]
    glue.create_table(DatabaseName=database, TableInput=parted)
    yield database, parted["Name"]
    for date in dates:
        storage = dict(parted["StorageDescriptor"])
        storage["Location"] = f"{location}txn_date={date}/"
        glue.create_partition(
            DatabaseName=database,
            TableName=parted["Name"],
            PartitionInput={"Values": [date], "StorageDescriptor": storage},
        )


def _spec(source: str, target: str, allow: str | list[str]) -> str:
    entries = [allow] if isinstance(allow, str) else allow
    listed = ", ".join(json.dumps(entry) for entry in entries)
    return (
        "version: 1\n\n"
        f"source:\n{source}\n\n"
        f"target:\n  path: {json.dumps(target)}\n  format: csv\n"
        f"{SPEC_TAIL}\nallowlist: [{listed}]\n"
    )


def _csv_source(path: str) -> str:
    return f"  path: {json.dumps(path)}\n  format: csv"


def _plan(
    bucket: str,
    prefix: str,
    glue: tuple[str, str] | None,
    extended: bool = False,
    athena: tuple[str, str] | None = None,
) -> list[dict]:
    root = f"s3://{bucket}/{prefix}"
    plan = []
    for case, (directory, expected) in CASES.items():
        plan.append(
            {
                "case": case,
                "spec": _spec(
                    _csv_source(f"{root}/{directory}/source.csv"),
                    f"{root}/{directory}/target.csv",
                    root,
                ),
                "validate": 0,
                "run": expected,
            }
        )
    # The same match files with an allowlist that covers neither path.
    plan.append(
        {
            "case": "outside-allowlist",
            "spec": _spec(
                _csv_source(f"{root}/match/source.csv"),
                f"{root}/match/target.csv",
                f"{root}/not-this-prefix",
            ),
            "validate": 2,
            "run": 2,
        }
    )
    if glue is not None:
        database, table = glue
        plan.append(
            {
                "case": "glue-match",
                "spec": _spec(
                    f"  format: glue\n  database: {database}\n  table: {table}",
                    f"{root}/match/target.csv",
                    root,
                ),
                "validate": 0,
                "run": 0,
            }
        )
    if extended:
        plan.extend(_extended_plan(root, glue))
    if athena is not None and glue is not None:
        # The Glue CSV table from glue-match, read through Athena with the one
        # query the tool generates. Athena writes its result under the prefix.
        database, table = glue
        workgroup, region = athena
        source = (
            f"  format: athena\n  database: {database}\n  table: {table}\n"
            f"  workgroup: {json.dumps(workgroup)}\n  region: {region}\n"
            f"  output_location: {json.dumps(root + '/athena-results/')}"
        )
        plan.append(
            {
                "case": "athena-match",
                "spec": _spec(source, f"{root}/match/target.csv", [root, f"athena://{database}"]),
                "validate": 0,
                "run": 0,
            }
        )
    return plan


def _extended_plan(root: str, glue: tuple[str, str] | None) -> list[dict]:
    target = f"{root}/match/target.csv"
    sources = [
        (
            "parquet-match",
            f"  path: {json.dumps(root + '/parquet/match-source')}\n  format: parquet",
        ),
        (
            "iceberg-match",
            f"  path: {json.dumps(root + '/iceberg')}\n  format: iceberg\n  table: {ICEBERG_TABLE}",
        ),
    ]
    if glue is not None:
        database, table = glue
        for case, suffix in (
            ("glue-parquet", "parquet"),
            ("glue-iceberg", "iceberg"),
            ("glue-partitioned", "partitioned"),
        ):
            sources.append(
                (case, f"  format: glue\n  database: {database}\n  table: {table}_{suffix}")
            )
    plan = [
        {"case": case, "spec": _spec(source, target, root), "validate": 0, "run": 0}
        for case, source in sources
    ]
    if glue is not None:
        database, table = glue
        dates = ", ".join(json.dumps(date) for date in FILTER_DATES)
        source = (
            f"  format: glue\n  database: {database}\n  table: {table}_partitioned\n"
            f"  partitions:\n    txn_date: [{dates}]"
        )
        plan.append(
            {
                "case": "glue-partition-filter",
                "spec": _spec(source, f"{root}/partition-filter/target.csv", root),
                "validate": 0,
                "run": 0,
            }
        )
    return plan


def _cli(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "qa_core_recon", *args],
        capture_output=True,
        text=True,
        check=False,
    )


def _execute(plan: list[dict], work: Path) -> list[dict]:
    results = []
    for item in plan:
        spec = work / "specs" / f"{item['case']}.yaml"
        spec.parent.mkdir(parents=True, exist_ok=True)
        spec.write_text(item["spec"], encoding="utf-8")
        out = work / "out" / item["case"]
        out.parent.mkdir(parents=True, exist_ok=True)
        commands = (
            ("validate --check-data", ["validate", "--spec", str(spec), "--check-data"]),
            ("run", ["run", "--spec", str(spec), "--out", str(out), "--force"]),
        )
        for label, argv in commands:
            expected = item["validate" if label.startswith("validate") else "run"]
            done = _cli(*argv)
            row = {
                "case": item["case"],
                "command": label,
                "expected": expected,
                "actual": done.returncode,
                "ok": done.returncode == expected,
            }
            if not row["ok"]:
                row["stderr"] = done.stderr.strip()[-2000:]
            if label == "run" and (out / "report.json").is_file():
                report = json.loads((out / "report.json").read_text(encoding="utf-8"))
                row["status"] = report.get("status")
            results.append(row)
            print(f"{item['case']:<18} {label:<22} expected {expected} got {done.returncode}")
    return results


def _cleanup(
    region: str,
    bucket: str,
    keys: list[str],
    tables: list[tuple[str, str]],
    prefixes: tuple[str, ...] = (),
) -> None:
    """Delete what this run created: the listed keys, the Iceberg folder, the tables."""
    s3 = _client("s3", region)
    doomed = list(keys)
    for folder in prefixes:
        # Spark and Athena chose these names; each folder is under this run's
        # unique prefix.
        doomed.extend(_list_keys(s3, bucket, folder.rstrip("/") + "/"))
    for start in range(0, len(doomed), 1000):
        chunk = doomed[start : start + 1000]
        s3.delete_objects(
            Bucket=bucket, Delete={"Objects": [{"Key": key} for key in chunk], "Quiet": True}
        )
    for database, table in tables:
        _client("glue", region).delete_table(DatabaseName=database, Name=table)


def _write_summary(work: Path, summary: dict) -> None:
    (work / "acceptance.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    lines = [
        "# qa-core-recon AWS acceptance",
        "",
        f"- Version: {summary['qa_core_recon_version']}",
        f"- Started (UTC): {summary['started_utc']}",
        f"- Region: {summary['region']}",
        f"- Location: s3://{summary['bucket']}/{summary['prefix']}",
        f"- Glue: {summary['glue']}",
        f"- Athena: {summary['athena']}",
        f"- Result: {'all cases as expected' if summary['all_ok'] else 'a case did not match'}",
        "",
        "| Case | Command | Expected | Actual | OK |",
        "| ---- | ------- | -------- | ------ | -- |",
    ]
    for row in summary["results"]:
        lines.append(
            f"| {row['case']} | `{row['command']}` | {row['expected']} | {row['actual']} | "
            f"{'yes' if row['ok'] else 'no'} |"
        )
    failures = [row for row in summary["results"] if not row["ok"]]
    if failures:
        lines.extend(["", "## CLI output", ""])
        for row in failures:
            stderr = row.get("stderr") or "(no stderr captured)"
            lines.extend(
                [
                    f"### {row['case']} — `{row['command']}`",
                    "",
                    "```",
                    stderr,
                    "```",
                    "",
                ]
            )
    (work / "acceptance.md").write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    args = _parse(argv)
    from qa_core_recon import __version__

    started = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        _preflight(args.region, args.bucket)
    except SetupError as exc:
        print(f"aws-acceptance: {exc}", file=sys.stderr)
        return 2
    glue = None
    glue_note = "not requested"
    athena_note = "not requested (needs --extended and --glue-database)"
    if args.extended and args.glue_database and not _athena_supported():
        athena_note = f"skipped: qa-core-recon {__version__} has no format: athena"
    if args.glue_database:
        if _glue_supported():
            table = "qa_core_recon_acceptance_" + uuid.uuid4().hex[:8]
            glue = (args.glue_database, table)
        else:
            glue_note = f"skipped: qa-core-recon {__version__} has no format: glue"
            print(f"aws-acceptance: {glue_note}", file=sys.stderr)
    os.environ.setdefault("AWS_REGION", args.region)
    work = args.work or Path(tempfile.mkdtemp(prefix="qa-core-recon-acceptance-"))
    work.mkdir(parents=True, exist_ok=True)
    keys: list[str] = []
    tables: list[tuple[str, str]] = []
    prefixes: list[str] = []
    try:
        keys = _upload(args.region, args.bucket, args.prefix, glue is not None)
        dates: list[str] = []
        if args.extended:
            s3 = _client("s3", args.region)
            parted, dates = _upload_partitioned(s3, args.bucket, args.prefix)
            keys.extend(parted)
            prefixes.append(f"{args.prefix}/iceberg")
            keys.extend(_write_with_spark(args.region, args.bucket, args.prefix))
        if glue is not None:
            location = f"s3://{args.bucket}/{args.prefix}/glue/match-source/"
            _create_table(args.region, glue[0], glue[1], location)
            tables.append(glue)
            glue_note = f"{glue[0]}.{glue[1]}"
            if args.extended:
                for created in _create_extended_tables(
                    args.region, args.bucket, args.prefix, glue[0], glue[1], dates
                ):
                    tables.append(created)
        athena = None
        if args.extended and glue is not None and _athena_supported():
            athena = (args.athena_workgroup, args.region)
            prefixes.append(f"{args.prefix}/athena-results")
            athena_note = f"workgroup {args.athena_workgroup}"
        results = _execute(_plan(args.bucket, args.prefix, glue, args.extended, athena), work)
    finally:
        if not args.keep:
            _cleanup(args.region, args.bucket, keys, tables, tuple(prefixes))
    summary = {
        "all_ok": all(row["ok"] for row in results),
        "athena": athena_note,
        "bucket": args.bucket,
        "glue": glue_note,
        "extended": args.extended,
        "kept": args.keep,
        "prefix": args.prefix,
        "qa_core_recon_version": __version__,
        "region": args.region,
        "results": results,
        "started_utc": started,
    }
    _write_summary(work, summary)
    print(f"summary: {work / 'acceptance.md'}")
    return 0 if summary["all_ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
