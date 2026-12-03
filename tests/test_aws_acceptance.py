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

    def only_glue(bucket, prefix, table):
        plan = real_plan(bucket, prefix, table)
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
