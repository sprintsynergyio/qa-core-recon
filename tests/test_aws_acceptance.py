"""The AWS acceptance script, run against moto. No AWS account is used."""

import builtins
import importlib.util
import json
from pathlib import Path
from subprocess import CompletedProcess

import pytest

from tests.test_s3 import _bucket, _client

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "aws_acceptance.py"


def _module():
    spec = importlib.util.spec_from_file_location("aws_acceptance", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _keys(bucket):
    return [item["Key"] for item in _client().list_objects_v2(Bucket=bucket).get("Contents", [])]


def test_full_run_records_expected_codes_and_cleans_up(tmp_path, capsys):
    bucket = _bucket("accept")
    work = tmp_path / "work"
    code = _module().main(
        ["--bucket", bucket, "--region", "us-east-1", "--prefix", "acc/run1", "--work", str(work)]
    )
    assert code == 0, (work / "acceptance.md").read_text(encoding="utf-8")
    summary = json.loads((work / "acceptance.json").read_text(encoding="utf-8"))
    rows = [(r["case"], r["command"], r["expected"], r["actual"]) for r in summary["results"]]
    assert rows == [
        ("match", "validate --check-data", 0, 0),
        ("match", "run", 0, 0),
        ("changed-rows", "validate --check-data", 0, 0),
        ("changed-rows", "run", 1, 1),
        ("outside-allowlist", "validate --check-data", 2, 2),
        ("outside-allowlist", "run", 2, 2),
    ]
    statuses = [r.get("status") for r in summary["results"] if r["command"] == "run"]
    assert statuses == ["match", "mismatch", "refused"]
    assert summary["all_ok"] is True
    assert summary["prefix"] == "acc/run1"
    assert _keys(bucket) == []
    text = (work / "acceptance.md").read_text(encoding="utf-8")
    assert "all cases as expected" in text
    assert "secret" not in (work / "acceptance.json").read_text(encoding="utf-8")
    assert "qa-core-recon-test-secret-key" not in capsys.readouterr().out


def test_keep_leaves_the_objects(tmp_path, monkeypatch):
    module = _module()
    monkeypatch.setattr(module, "_execute", lambda plan, work: [])
    bucket = _bucket("keep")
    code = module.main(
        [
            "--bucket",
            bucket,
            "--region",
            "us-east-1",
            "--prefix",
            "k",
            "--work",
            str(tmp_path),
            "--keep",
        ]
    )
    assert code == 0
    assert sorted(_keys(bucket)) == [
        "k/changed-rows/source.csv",
        "k/changed-rows/target.csv",
        "k/match/source.csv",
        "k/match/target.csv",
    ]


def test_missing_bucket_stops_before_any_upload(tmp_path, capsys):
    code = _module().main(
        ["--bucket", "recon-no-such-bucket", "--region", "us-east-1", "--work", str(tmp_path)]
    )
    assert code == 2
    err = capsys.readouterr().err
    assert "aws-acceptance: bucket recon-no-such-bucket is not reachable (HTTP 404)\n" in err
    assert not (tmp_path / "acceptance.json").exists()


def test_glue_is_skipped_without_glue_support(tmp_path, monkeypatch, capsys):
    module = _module()
    monkeypatch.setattr(module, "_glue_supported", lambda: False)
    monkeypatch.setattr(module, "_execute", lambda plan, work: [])
    bucket = _bucket("noglue")
    code = module.main(
        [
            "--bucket",
            bucket,
            "--region",
            "us-east-1",
            "--work",
            str(tmp_path),
            "--glue-database",
            "db",
        ]
    )
    assert code == 0
    summary = json.loads((tmp_path / "acceptance.json").read_text(encoding="utf-8"))
    assert summary["glue"].startswith("skipped: qa-core-recon ")
    assert "has no format: glue" in capsys.readouterr().err


def test_glue_case_runs_and_drops_its_table(tmp_path):
    import os

    import boto3

    glue = boto3.client(
        "glue",
        endpoint_url=os.environ["QA_CORE_RECON_GLUE_ENDPOINT"],
        region_name="us-east-1",
    )
    glue.create_database(DatabaseInput={"Name": "acceptance_db"})
    module = _module()
    plans = []
    real_plan = module._plan

    def only_glue(bucket, prefix, table, extended=False, athena=None):
        # moto cannot serve Athena; athena-match is covered by its own tests.
        plan = real_plan(bucket, prefix, table, extended, None)
        plans.append(plan)
        return [item for item in plan if item["case"] == "glue-match"]

    module._plan = only_glue
    bucket = _bucket("acceptglue")
    work = tmp_path / "work"
    code = module.main(
        [
            "--bucket", bucket, "--region", "us-east-1", "--prefix", "g",
            "--work", str(work), "--glue-database", "acceptance_db",
        ]
    )  # fmt: skip
    summary = json.loads((work / "acceptance.json").read_text(encoding="utf-8"))
    assert code == 0, summary
    assert [(r["case"], r["command"], r["actual"]) for r in summary["results"]] == [
        ("glue-match", "validate --check-data", 0),
        ("glue-match", "run", 0),
    ]
    assert summary["glue"].startswith("acceptance_db.qa_core_recon_acceptance_")
    assert glue.get_tables(DatabaseName="acceptance_db")["TableList"] == []
    assert _keys(bucket) == []


def test_glue_plan_adds_a_glue_case():
    plan = _module()._plan("b-bucket", "p", ("sales", "t1"))
    glue = plan[-1]
    assert glue["case"] == "glue-match"
    assert "  format: glue\n  database: sales\n  table: t1" in glue["spec"]
    assert (glue["validate"], glue["run"]) == (0, 0)


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--bucket", "Bad_Bucket", "--region", "r"], "--bucket is not a valid S3 bucket name"),
        (["--bucket", "bkt", "--region", "r", "--prefix", "a/../b"], "--prefix must be plain"),
        (["--bucket", "bkt", "--region", "r", "--glue-database", "a-b"], "--glue-database must"),
    ],
)
def test_bad_arguments(argv, message, capsys):
    with pytest.raises(SystemExit) as caught:
        _module().main(argv)
    assert caught.value.code == 2
    assert message in capsys.readouterr().err


def test_boto3_import_error_includes_the_real_exception(tmp_path, monkeypatch, capsys):
    module = _module()
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "boto3":
            raise ImportError("cannot import name 'x' from 'y'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    code = module.main(
        ["--bucket", "any-bucket-name", "--region", "us-east-1", "--work", str(tmp_path)]
    )
    assert code == 2
    err = capsys.readouterr().err
    assert "boto3 is needed: pip install boto3" in err
    assert "cannot import name 'x' from 'y'" in err
    assert not (tmp_path / "acceptance.json").exists()


def test_mismatched_exit_writes_stderr_to_acceptance_md(tmp_path, monkeypatch):
    module = _module()

    def fake_cli(*_args):
        return CompletedProcess(
            args=_args,
            returncode=2,
            stdout="",
            stderr=(
                "qa-core-recon: error: cannot start the local Spark session: "
                "[JAVA_GATEWAY_EXITED] Java gateway process exited "
                "before sending its port number.\n"
            ),
        )

    monkeypatch.setattr(module, "_cli", fake_cli)
    bucket = _bucket("stderr")
    work = tmp_path / "work"
    code = module.main(
        ["--bucket", bucket, "--region", "us-east-1", "--prefix", "s", "--work", str(work)]
    )
    assert code == 1
    text = (work / "acceptance.md").read_text(encoding="utf-8")
    assert "a case did not match" in text
    assert "[JAVA_GATEWAY_EXITED] Java gateway process exited" in text
    assert "### match — `validate --check-data`" in text
    summary = json.loads((work / "acceptance.json").read_text(encoding="utf-8"))
    failed = [row for row in summary["results"] if not row["ok"]]
    assert failed
    assert all("JAVA_GATEWAY_EXITED" in row["stderr"] for row in failed)


def test_extended_run_reads_parquet_iceberg_and_partitioned_glue(spark, tmp_path):
    import os

    import boto3

    glue = boto3.client(
        "glue",
        endpoint_url=os.environ["QA_CORE_RECON_GLUE_ENDPOINT"],
        region_name="us-east-1",
    )
    glue.create_database(DatabaseInput={"Name": "extended_db"})
    module = _module()
    real_plan = module._plan

    def without_defaults(bucket, prefix, table, extended=False, athena=None):
        # moto cannot serve Athena; athena-match is covered by its own tests.
        plan = real_plan(bucket, prefix, table, extended, None)
        return [item for item in plan if item["case"] not in {"match", "changed-rows"}]

    module._plan = without_defaults
    bucket = _bucket("acceptext")
    work = tmp_path / "work"
    code = module.main(
        [
            "--bucket", bucket, "--region", "us-east-1", "--prefix", "x/run",
            "--work", str(work), "--glue-database", "extended_db", "--extended",
        ]
    )  # fmt: skip
    summary = json.loads((work / "acceptance.json").read_text(encoding="utf-8"))
    assert code == 0, (work / "acceptance.md").read_text(encoding="utf-8")
    assert [(r["case"], r["command"], r["actual"]) for r in summary["results"]] == [
        ("outside-allowlist", "validate --check-data", 2),
        ("outside-allowlist", "run", 2),
        ("glue-match", "validate --check-data", 0),
        ("glue-match", "run", 0),
        ("parquet-match", "validate --check-data", 0),
        ("parquet-match", "run", 0),
        ("iceberg-match", "validate --check-data", 0),
        ("iceberg-match", "run", 0),
        ("glue-parquet", "validate --check-data", 0),
        ("glue-parquet", "run", 0),
        ("glue-iceberg", "validate --check-data", 0),
        ("glue-iceberg", "run", 0),
        ("glue-partitioned", "validate --check-data", 0),
        ("glue-partitioned", "run", 0),
        ("glue-partition-filter", "validate --check-data", 0),
        ("glue-partition-filter", "run", 0),
    ]
    assert summary["extended"] is True
    report = json.loads((work / "out" / "glue-partition-filter" / "report.json").read_text())
    text = json.dumps(report)
    assert '"count": 2' in text
    full = json.loads((work / "out" / "glue-partitioned" / "report.json").read_text())
    assert '"count": 5' in json.dumps(full)
    assert glue.get_tables(DatabaseName="extended_db")["TableList"] == []
    assert _keys(bucket) == []


def test_extended_plan_without_glue_has_only_s3_cases():
    plan = _module()._plan("b-bucket", "p", None, True)
    cases = [item["case"] for item in plan]
    assert cases[-2:] == ["parquet-match", "iceberg-match"]
    assert "  format: iceberg\n  table: payments.txn" in plan[-1]["spec"]


def test_extended_plan_with_glue_filters_two_dates():
    plan = _module()._plan("b-bucket", "p", ("sales", "t1"), True)
    last = plan[-1]
    assert last["case"] == "glue-partition-filter"
    assert (
        'table: t1_partitioned\n  partitions:\n    txn_date: ["2024-03-01", "2024-03-02"]'
        in last["spec"]
    )
    assert "s3://b-bucket/p/partition-filter/target.csv" in last["spec"]


def test_athena_case_reads_the_glue_csv_table_through_athena():
    plan = _module()._plan("b-bucket", "p", ("sales", "t1"), True, ("analysts", "ap-southeast-2"))
    athena = plan[-1]
    assert athena["case"] == "athena-match"
    assert (athena["validate"], athena["run"]) == (0, 0)
    assert (
        '  format: athena\n  database: sales\n  table: t1\n  workgroup: "analysts"\n'
        '  region: ap-southeast-2\n  output_location: "s3://b-bucket/p/athena-results/"'
    ) in athena["spec"]
    assert 'allowlist: ["s3://b-bucket/p", "athena://sales"]' in athena["spec"]


def test_athena_results_are_cleaned_up_with_the_run(tmp_path, monkeypatch):
    import os

    import boto3

    glue = boto3.client(
        "glue", endpoint_url=os.environ["QA_CORE_RECON_GLUE_ENDPOINT"], region_name="us-east-1"
    )
    glue.create_database(DatabaseInput={"Name": "athena_db"})
    module = _module()
    bucket = _bucket("athenaclean")
    seen = []

    def fake_execute(plan, work):
        seen.extend(item["case"] for item in plan)
        # What Athena would leave behind for the query.
        _client().put_object(Bucket=bucket, Key="a/athena-results/q-1.csv", Body=b"x")
        _client().put_object(Bucket=bucket, Key="a/athena-results/q-1.csv.metadata", Body=b"x")
        return []

    monkeypatch.setattr(module, "_execute", fake_execute)
    monkeypatch.setattr(module, "_athena_supported", lambda: True)
    monkeypatch.setattr(module, "_glue_supported", lambda: True)
    monkeypatch.setattr(module, "_write_with_spark", lambda region, bucket, prefix: [])
    monkeypatch.setattr(module, "_create_extended_tables", lambda *args: iter(()))
    code = module.main(
        [
            "--bucket", bucket, "--region", "us-east-1", "--prefix", "a", "--work",
            str(tmp_path), "--glue-database", "athena_db", "--extended",
            "--athena-workgroup", "analysts",
        ]
    )  # fmt: skip
    assert code == 0
    assert "athena-match" in seen
    assert _keys(bucket) == []
    summary = json.loads((tmp_path / "acceptance.json").read_text(encoding="utf-8"))
    assert summary["athena"] == "workgroup analysts"


def test_athena_is_skipped_without_athena_support(tmp_path, monkeypatch):
    module = _module()
    monkeypatch.setattr(module, "_athena_supported", lambda: False)
    monkeypatch.setattr(module, "_glue_supported", lambda: False)
    monkeypatch.setattr(module, "_execute", lambda plan, work: [])
    monkeypatch.setattr(module, "_write_with_spark", lambda region, bucket, prefix: [])
    bucket = _bucket("noathena")
    code = module.main(
        ["--bucket", bucket, "--region", "us-east-1", "--work", str(tmp_path),
         "--glue-database", "db", "--extended"]
    )  # fmt: skip
    assert code == 0
    summary = json.loads((tmp_path / "acceptance.json").read_text(encoding="utf-8"))
    assert summary["athena"].startswith("skipped: qa-core-recon ")


def test_bad_athena_workgroup_is_refused(capsys):
    with pytest.raises(SystemExit) as exc:
        _module().main(["--bucket", "b", "--athena-workgroup", "no spaces"])
    assert exc.value.code == 2
    assert "--athena-workgroup" in capsys.readouterr().err
