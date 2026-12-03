"""Live AWS acceptance run for qa-core-recon.

Uploads the small demo CSV files to a prefix in a bucket you own, writes specs
that read them through ``s3://``, runs ``validate --check-data`` and ``run``
for each case, and records the exit codes next to the expected ones in
``acceptance.json`` and ``acceptance.md``. With ``--glue-database`` it also
registers a temporary CSV table in that Glue database and reads it with
``format: glue`` when the installed qa-core-recon supports it.

Only objects and the table this script created are deleted at the end, unless
``--keep`` is given. Credentials come from the AWS default chain. Nothing in the
output files is a credential.

Usage::

    python scripts/aws_acceptance.py --bucket my-sandbox-bucket --region eu-west-1
    python scripts/aws_acceptance.py --bucket B --region R --glue-database recon_sandbox

Exit 0 when every case matched its expected exit code, 1 when one did not,
2 when the run could not start (no boto3, no credentials, bucket not reachable).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import uuid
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
    args = parser.parse_args(argv)
    if _BUCKET.fullmatch(args.bucket) is None:
        parser.error("--bucket is not a valid S3 bucket name")
    if args.prefix is None:
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        args.prefix = f"qa-core-recon-acceptance/{stamp}-{uuid.uuid4().hex[:8]}"
    args.prefix = args.prefix.strip("/")
    if _PREFIX.fullmatch(args.prefix) is None or ".." in args.prefix.split("/"):
        parser.error("--prefix must be plain key segments of letters, digits, '.', '_', '-'")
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


def _spec(source: str, target: str, allow: str) -> str:
    return (
        "version: 1\n\n"
        f"source:\n{source}\n\n"
        f"target:\n  path: {json.dumps(target)}\n  format: csv\n"
        f"{SPEC_TAIL}\nallowlist: [{json.dumps(allow)}]\n"
    )


def _csv_source(path: str) -> str:
    return f"  path: {json.dumps(path)}\n  format: csv"


def _plan(bucket: str, prefix: str, glue: tuple[str, str] | None) -> list[dict]:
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


def _cleanup(region: str, bucket: str, keys: list[str], glue: tuple[str, str] | None) -> None:
    if keys:
        _client("s3", region).delete_objects(
            Bucket=bucket, Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True}
        )
    if glue is not None:
        _client("glue", region).delete_table(DatabaseName=glue[0], Name=glue[1])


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
    created_table = None
    try:
        keys = _upload(args.region, args.bucket, args.prefix, glue is not None)
        if glue is not None:
            location = f"s3://{args.bucket}/{args.prefix}/glue/match-source/"
            _create_table(args.region, glue[0], glue[1], location)
            created_table = glue
            glue_note = f"{glue[0]}.{glue[1]}"
        results = _execute(_plan(args.bucket, args.prefix, glue), work)
    finally:
        if not args.keep:
            _cleanup(args.region, args.bucket, keys, created_table)
    summary = {
        "all_ok": all(row["ok"] for row in results),
        "bucket": args.bucket,
        "glue": glue_note,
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
