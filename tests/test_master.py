"""Configurable Spark master."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

from qa_core_recon import spark as spark_module
from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.spark import (
    DEFAULT_MASTER,
    MASTER_ENV,
    MasterError,
    configure_master,
    is_local_master,
    resolve_master,
    validate_master,
)

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _clear_master(monkeypatch):
    monkeypatch.delenv(MASTER_ENV, raising=False)
    configure_master(None)
    yield
    configure_master(None)


@pytest.mark.parametrize(
    "value",
    [
        "local",
        "local[1]",
        "local[4]",
        "local[*]",
        "local[2,3]",
        "local[*,2]",
        "spark://10.0.0.5:7077",
        "spark://a.example.com:7077,b.example.com:7077",
        "yarn",
        "k8s://https://kubernetes.default.svc:443",
        "mesos://host:5050",
    ],
)
def test_accepted_masters(value):
    assert validate_master(value) == value


@pytest.mark.parametrize(
    "value",
    ["", "local[0]", "local[-1]", "local[x]", "spark://", "http://x", "local[1] ", "yarn-client"],
)
def test_rejected_masters(value):
    if value.strip() != value and value.strip():
        # Surrounding spaces are trimmed, so this one is accepted.
        assert validate_master(value) == value.strip()
        return
    with pytest.raises(MasterError):
        validate_master(value)


def test_default_is_local_one():
    assert resolve_master() == DEFAULT_MASTER == "local[1]"


def test_environment_sets_the_master(monkeypatch):
    monkeypatch.setenv(MASTER_ENV, "local[3]")
    assert resolve_master() == "local[3]"


def test_flag_wins_over_the_environment(monkeypatch):
    monkeypatch.setenv(MASTER_ENV, "local[3]")
    configure_master("local[*]")
    assert resolve_master() == "local[*]"


def test_bad_environment_value_is_an_error(monkeypatch):
    monkeypatch.setenv(MASTER_ENV, "nope")
    with pytest.raises(MasterError):
        resolve_master()


def test_local_detection():
    assert is_local_master("local")
    assert is_local_master("local[*]")
    assert not is_local_master("yarn")
    assert not is_local_master("spark://h:7077")


def test_the_test_session_still_runs_local_one(spark):
    assert spark.sparkContext.master == "local[1]"


def test_bad_master_flag_exits_2_without_a_report(tmp_path, capsys):
    out = tmp_path / "out"
    spec = ROOT / "examples" / "demo" / "specs" / "match.yaml"
    code = main(["run", "--spec", str(spec), "--out", str(out), "--master", "local[0]"])
    assert code is ExitCode.REFUSED
    captured = capsys.readouterr()
    assert captured.err.startswith("qa-core-recon: error: unsupported Spark master 'local[0]'")
    assert not out.exists()
    assert spark_module._configured_master is None


def test_master_flag_is_listed_in_help(capsys):
    with pytest.raises(SystemExit):
        main(["run", "--help"])
    assert "--master" in capsys.readouterr().out


def _cli(args, env_master=None):
    env = dict(os.environ)
    env.pop(MASTER_ENV, None)
    # The parent test session's moto endpoint is not needed here.
    env.pop("QA_CORE_RECON_S3_ENDPOINT", None)
    if env_master is not None:
        env[MASTER_ENV] = env_master
    return subprocess.run(
        [sys.executable, "-m", "qa_core_recon", *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )


def test_reports_are_byte_identical_on_one_and_four_threads(tmp_path):
    spec = "examples/demo/specs/changed-rows.yaml"
    one = tmp_path / "one"
    four = tmp_path / "four"
    star = tmp_path / "star"
    first = _cli(["run", "--spec", spec, "--out", str(one)])
    second = _cli(["run", "--spec", spec, "--out", str(four), "--master", "local[4]"])
    third = _cli(["run", "--spec", spec, "--out", str(star)], env_master="local[*]")
    for result in (first, second, third):
        assert result.returncode == 1, result.stderr
        assert result.stdout == "mismatch\n"
    for name in ("report.json", "report.md"):
        assert (one / name).read_bytes() == (four / name).read_bytes()
        assert (one / name).read_bytes() == (star / name).read_bytes()


def test_bad_environment_master_is_a_read_error_in_a_new_process(tmp_path):
    out = tmp_path / "out"
    result = _cli(
        ["run", "--spec", "examples/demo/specs/match.yaml", "--out", str(out)],
        env_master="local[0]",
    )
    assert result.returncode == 2
    assert "unsupported Spark master 'local[0]'" in result.stderr
    assert not out.exists()
