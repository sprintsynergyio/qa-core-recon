"""Workflow files pin every GitHub Action to a commit SHA."""

import re
from pathlib import Path

import yaml

_PINNED = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+@[0-9a-f]{40}$")


def uses_values(text: str) -> list[str]:
    """Return every string `uses` value in a workflow document.

    The document is parsed as YAML, so quoted, single-quoted, and flow-style
    values are included. A regex that stops at a quote would miss them.
    """
    found: list[str] = []

    def walk(node: object) -> None:
        if isinstance(node, dict):
            value = node.get("uses")
            if isinstance(value, str):
                found.append(value)
            for item in node.values():
                walk(item)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(yaml.safe_load(text))
    return found


def workflow_files(directory: Path) -> list[Path]:
    """Return `.yml` and `.yaml` workflow files in `directory`."""
    return sorted(directory.glob("*.yml")) + sorted(directory.glob("*.yaml"))


def test_quoted_and_flow_style_uses_are_read():
    sha = "c" * 40
    action = f"actions/checkout@{sha}"
    samples = [
        f'uses: "{action}"\n',
        f"uses: '{action}'\n",
        f'- {{uses: "{action}"}}\n',
        f"- {{uses: '{action}'}}\n",
        "jobs:\n  build:\n    steps:\n"
        f'      - uses: "{action}"\n'
        "      - name: plain\n"
        f"        uses: '{action}'\n",
    ]
    for sample in samples[:-1]:
        assert uses_values(sample) == [action]
    assert uses_values(samples[-1]) == [action, action]
    quoted_tag = 'jobs:\n  build:\n    steps:\n      - uses: "actions/checkout@v5"\n'
    assert uses_values(quoted_tag) == ["actions/checkout@v5"]
    assert _PINNED.fullmatch("actions/checkout@v5") is None


def test_yaml_workflow_files_are_scanned(tmp_path):
    sha = "b" * 40
    path = tmp_path / "extra.yaml"
    path.write_text(
        f'jobs:\n  build:\n    steps:\n      - uses: "actions/setup-java@{sha}"\n',
        encoding="utf-8",
    )
    files = workflow_files(tmp_path)
    assert files == [path]
    assert uses_values(path.read_text(encoding="utf-8")) == [f"actions/setup-java@{sha}"]


def test_workflow_actions_are_pinned_to_commit_shas():
    root = Path(__file__).resolve().parents[1] / ".github" / "workflows"
    files = workflow_files(root)
    assert files, "expected workflow files"
    for path in files:
        uses = uses_values(path.read_text(encoding="utf-8"))
        assert uses, f"{path.name} has no actions"
        for action in uses:
            if action == "./":
                # This repository's own action.yml, at the checked-out commit.
                continue
            assert _PINNED.fullmatch(action), f"{path.name} uses {action}"
            _owner, sha = action.split("@", 1)
            assert len(sha) == 40


def test_action_yml_pins_its_actions():
    path = Path(__file__).resolve().parents[1] / "action.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert document["runs"]["using"] == "composite"
    uses = uses_values(path.read_text(encoding="utf-8"))
    assert uses
    for action in uses:
        assert _PINNED.fullmatch(action), f"action.yml uses {action}"
    assert set(document["inputs"]) == {
        "spec",
        "out",
        "junit",
        "fail-on-mismatch",
        "python-version",
        "setup",
    }
    assert document["inputs"]["spec"]["required"] is True
    for step in document["runs"]["steps"]:
        script = step.get("run", "")
        # Inputs reach the shell through env, never by direct expansion.
        assert "${{ inputs." not in script


def test_jars_are_warmed_once_before_the_jobs_that_use_them():
    path = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci.yml"
    jobs = yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"]
    assert "warm-jars" in jobs

    def cache_keys(job: dict) -> set[str]:
        return {
            step["with"]["key"]
            for step in job["steps"]
            if str(step.get("uses", "")).startswith("actions/cache@")
        }

    warm_keys = cache_keys(jobs["warm-jars"])
    assert len(warm_keys) == 1
    for name, job in jobs.items():
        keys = cache_keys(job)
        if name == "warm-jars" or not keys:
            continue
        assert job.get("needs") == "warm-jars", name
        assert keys == warm_keys, name


def test_test_job_enforces_the_coverage_floor():
    import tomllib

    root = Path(__file__).resolve().parents[1]
    jobs = yaml.safe_load((root / ".github" / "workflows" / "ci.yml").read_text())["jobs"]
    runs = [step.get("run", "") for step in jobs["test"]["steps"]]
    assert "pytest -q --cov --cov-report=term" in runs
    config = tomllib.loads((root / "pyproject.toml").read_text())["tool"]["coverage"]
    assert config["report"]["fail_under"] >= 88
    assert config["run"]["source"] == ["qa_core_recon"]


def test_standalone_master_job_runs_the_gated_tests():
    workflow = yaml.safe_load(
        (Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci.yml").read_text()
    )
    job = workflow["jobs"]["spark-standalone"]
    steps = job["steps"]
    run = next(
        step for step in steps if step.get("name") == "Run the demo specs on the standalone master"
    )
    assert run["env"]["QA_CORE_RECON_TEST_MASTER"] == "spark://127.0.0.1:7077"
    assert run["run"] == "pytest -q tests/test_standalone_master.py"


def test_default_test_job_pins_pyspark_3_5():
    jobs = yaml.safe_load(
        (Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci.yml").read_text()
    )["jobs"]
    runs = [step.get("run", "") for step in jobs["test"]["steps"]]
    assert 'pip install -e ".[dev]" "pyspark>=3.5,<4"' in runs
    assert any("pyspark.__version__.startswith('3.5.')" in run for run in runs)

    if "platforms" in jobs:
        platform_runs = [step.get("run", "") for step in jobs["platforms"]["steps"]]
        assert 'pip install -e ".[dev]" "pyspark>=3.5,<4"' in platform_runs
        assert any("pyspark.__version__.startswith('3.5.')" in run for run in platform_runs)

    if "spark-standalone" in jobs:
        standalone_runs = [step.get("run", "") for step in jobs["spark-standalone"]["steps"]]
        assert 'pip install -e ".[dev]" "pyspark>=3.5,<4"' in standalone_runs
        assert any("pyspark.__version__.startswith('3.5.')" in run for run in standalone_runs)
