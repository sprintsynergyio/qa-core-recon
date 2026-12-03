"""Runs against a Spark standalone master, when one is given.

CI starts a master and one worker on 127.0.0.1 (see the ``spark-standalone``
job) and sets ``QA_CORE_RECON_TEST_MASTER`` to its ``spark://`` URL. Without
that variable these tests are skipped. Each demo spec runs in a fresh process
with ``--master`` and again with the default ``local[1]``; the exit codes and
``report.json`` bytes must be the same.
"""

import json
import os
import subprocess
import sys
import urllib.request
from pathlib import Path

import pytest

MASTER = os.environ.get("QA_CORE_RECON_TEST_MASTER", "").strip()
MASTER_UI = os.environ.get("QA_CORE_RECON_TEST_MASTER_UI", "").strip()
ROOT = Path(__file__).resolve().parents[1]
DEMOS = {
    "match": 0,
    "changed-rows": 1,
    "missing-rows": 1,
    "extra-rows": 1,
    "sum-mismatch": 1,
}

pytestmark = pytest.mark.skipif(not MASTER, reason="QA_CORE_RECON_TEST_MASTER is not set")


def _run(spec: Path, out: Path, *extra: str) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT / "src"), env.get("PYTHONPATH", "")])
    env.pop("QA_CORE_RECON_SPARK_MASTER", None)
    return subprocess.run(
        [sys.executable, "-m", "qa_core_recon", "run", "--spec", str(spec), "--out", str(out),
         *extra],
        capture_output=True, text=True, cwd=ROOT, env=env, check=False, timeout=900,
    )  # fmt: skip


def _finished_apps() -> int:
    with urllib.request.urlopen(f"{MASTER_UI}/json/", timeout=10) as response:
        state = json.load(response)
    return sum(1 for app in state["completedapps"] if app["name"] == "qa-core-recon")


@pytest.mark.parametrize(("demo", "code"), sorted(DEMOS.items()))
def test_standalone_master_writes_the_same_report_as_local(demo, code, tmp_path):
    spec = ROOT / "examples" / "demo" / "specs" / f"{demo}.yaml"
    before = _finished_apps() if MASTER_UI else None
    cluster = _run(spec, tmp_path / "cluster", "--master", MASTER)
    assert cluster.returncode == code, cluster.stderr
    if MASTER_UI:
        # The run registered with the master as an application and finished.
        assert _finished_apps() == before + 1
    local = _run(spec, tmp_path / "local")
    assert local.returncode == code, local.stderr
    assert cluster.stdout == local.stdout
    assert (tmp_path / "cluster" / "report.json").read_bytes() == (
        tmp_path / "local" / "report.json"
    ).read_bytes()
