"""Migration mode: many table pairs from one config."""

import json
import re
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.html_report import FOOTER_URL
from qa_core_recon.migrate import MigrationError, load_config

ROOT = Path(__file__).resolve().parents[1]
SPECS = ROOT / "examples" / "demo" / "specs"
EXPECTED = ROOT / "examples" / "demo" / "expected"

REFUSED_SPEC = """\
version: 1
source: {path: examples/demo/data/match/source.csv, format: csv}
target: {path: examples/demo/data/match/target.csv, format: csv}
keys: [txn_id]
amounts: [{column: amount, scale: 2}]
group_by: []
hash_columns: [account_id, txn_type, amount, currency, txn_date]
tolerance: {value: "0", reason: ""}
sampled: false
allowlist: ["examples/demo/data/changed-rows"]
"""


def _config(tmp_path: Path, tables: list[tuple[str, str]], name="migration.yaml") -> Path:
    lines = ["version: 1", "tables:"]
    for table, spec in tables:
        lines.append(f"  - name: {table}")
        lines.append(f"    spec: {json.dumps(spec)}")
    path = tmp_path / name
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _spec(name: str) -> str:
    return str(SPECS / f"{name}.yaml")


def _run(config: Path, out: Path, *extra: str) -> ExitCode:
    return main(["migrate", "--config", str(config), "--out", str(out), *extra])


@pytest.fixture
def at_root(monkeypatch):
    monkeypatch.chdir(ROOT)


def test_mixed_tables_give_one_summary_and_exit_2(tmp_path, at_root, capsys):
    refused = tmp_path / "refused.yaml"
    refused.write_text(REFUSED_SPEC, encoding="utf-8")
    config = _config(
        tmp_path,
        [
            ("orders", _spec("match")),
            ("payments", _spec("changed-rows")),
            ("ledger", "refused.yaml"),
            ("missing", "no-such-spec.yaml"),
        ],
    )
    out = tmp_path / "out"
    code = _run(config, out)
    captured = capsys.readouterr()
    assert code is ExitCode.REFUSED
    lines = captured.out.splitlines()
    assert lines[0] == "orders: matched"
    assert lines[1] == "payments: drifted"
    assert lines[2].startswith("ledger: refused (path-not-allowed: ")
    assert lines[3].startswith("missing: error (spec file not found: ")
    assert lines[4] == "matched 1, drifted 1, refused 1, error 1"

    tables = out / "tables"
    for name, case in (("orders", "match"), ("payments", "changed-rows")):
        assert (tables / name / "report.json").read_bytes() == (
            EXPECTED / case / "report.json"
        ).read_bytes()
        assert (tables / name / "report.md").read_bytes() == (
            EXPECTED / case / "report.md"
        ).read_bytes()
    assert (tables / "payments" / "report.html").read_bytes() == (
        EXPECTED / "changed-rows" / "report.html"
    ).read_bytes()
    refused_report = json.loads((tables / "ledger" / "report.json").read_text(encoding="utf-8"))
    assert refused_report["status"] == "refused"
    assert (tables / "ledger" / "report.html").is_file()
    assert not (tables / "missing").exists()

    summary = json.loads((out / "summary.json").read_text(encoding="utf-8"))
    assert summary["kind"] == "migration"
    assert summary["status"] == "error"
    assert summary["counts"] == {"match": 1, "mismatch": 1, "refused": 1, "error": 1}
    by_name = {entry["name"]: entry for entry in summary["tables"]}
    assert [entry["name"] for entry in summary["tables"]] == [
        "orders",
        "payments",
        "ledger",
        "missing",
    ]
    assert by_name["orders"]["row_counts"] == {"source": 200, "target": 200}
    assert by_name["payments"]["mismatched_checks"] == [
        "amount_sum",
        "key_diff",
        "changed_columns",
    ]
    assert by_name["ledger"]["report"] == "tables/ledger/report.json"
    assert by_name["missing"]["report"] is None
    assert by_name["missing"]["spec"] == "no-such-spec.yaml"

    root = ET.fromstring((out / "junit.xml").read_text(encoding="utf-8"))
    suite = root.find("testsuite")
    assert (suite.get("tests"), suite.get("failures"), suite.get("errors")) == ("4", "1", "2")
    cases = {case.get("name"): case for case in suite.findall("testcase")}
    assert list(cases) == ["orders", "payments", "ledger", "missing"]
    assert cases["orders"].find("failure") is None and cases["orders"].find("error") is None
    assert cases["payments"].find("failure").get("message") == (
        "payments drifted: amount_sum, key_diff, changed_columns"
    )
    assert cases["ledger"].find("error").get("type") == "refused"
    assert cases["missing"].find("error").get("type") == "error"

    page = (out / "summary.html").read_text(encoding="utf-8")
    assert re.findall(r"https?://[^\s\"'<>]+", page) == [FOOTER_URL]
    assert "<script" not in page.lower()
    assert '<a href="tables/orders/report.html">orders</a>' in page
    assert '<a href="tables/missing/report.html">' not in page
    markdown = (out / "summary.md").read_text(encoding="utf-8")
    assert "Status: Error" in markdown
    assert "- `payments`: Drifted. Source rows: 200. Target rows: 200." in markdown


def test_all_matching_tables_exit_0(tmp_path, at_root, capsys):
    config = _config(tmp_path, [("a", _spec("match")), ("b", _spec("match"))])
    assert _run(config, tmp_path / "out") is ExitCode.MATCH
    assert capsys.readouterr().out.splitlines()[-1] == "matched 2, drifted 0, refused 0, error 0"
    summary = json.loads((tmp_path / "out" / "summary.json").read_text(encoding="utf-8"))
    assert summary["status"] == "match"


def test_drift_without_refusals_exits_1(tmp_path, at_root, capsys):
    config = _config(tmp_path, [("a", _spec("match")), ("b", _spec("missing-rows"))])
    assert _run(config, tmp_path / "out") is ExitCode.MISMATCH
    assert capsys.readouterr().out.splitlines()[-1] == "matched 1, drifted 1, refused 0, error 0"


def test_refused_without_errors_exits_2_with_status_refused(tmp_path, at_root):
    (tmp_path / "refused.yaml").write_text(REFUSED_SPEC, encoding="utf-8")
    config = _config(tmp_path, [("a", _spec("match")), ("b", "refused.yaml")])
    assert _run(config, tmp_path / "out") is ExitCode.REFUSED
    summary = json.loads((tmp_path / "out" / "summary.json").read_text(encoding="utf-8"))
    assert summary["status"] == "refused"


def test_two_runs_write_identical_files(tmp_path, at_root):
    config = _config(tmp_path, [("a", _spec("changed-rows")), ("b", _spec("extra-rows"))])
    _run(config, tmp_path / "one")
    _run(config, tmp_path / "two")
    for name in ("summary.json", "summary.md", "summary.html", "junit.xml"):
        assert (tmp_path / "one" / name).read_bytes() == (tmp_path / "two" / name).read_bytes()
    for table in ("a", "b"):
        for name in ("report.json", "report.md", "report.html"):
            first = tmp_path / "one" / "tables" / table / name
            assert first.read_bytes() == (tmp_path / "two" / "tables" / table / name).read_bytes()


def test_a_non_empty_out_needs_force(tmp_path, at_root, capsys):
    config = _config(tmp_path, [("a", _spec("match"))])
    out = tmp_path / "out"
    assert _run(config, out) is ExitCode.MATCH
    capsys.readouterr()
    assert _run(config, out) is ExitCode.REFUSED
    assert "not empty; use --force" in capsys.readouterr().err
    assert _run(config, out, "--force") is ExitCode.MATCH


def test_force_clears_a_stale_report_for_a_table_that_now_fails(tmp_path, at_root):
    good = _config(tmp_path, [("a", _spec("match"))])
    out = tmp_path / "out"
    _run(good, out)
    broken = _config(tmp_path, [("a", "gone.yaml")], name="broken.yaml")
    assert _run(broken, out, "--force") is ExitCode.REFUSED
    assert not (out / "tables" / "a" / "report.json").exists()
    assert not (out / "tables" / "a" / "report.html").exists()


def test_spec_paths_are_relative_to_the_config(tmp_path, at_root):
    nested = tmp_path / "cfg"
    nested.mkdir()
    (nested / "match.yaml").write_bytes((SPECS / "match.yaml").read_bytes())
    config = _config(nested, [("a", "match.yaml")])
    assert _run(config, tmp_path / "out") is ExitCode.MATCH


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("tables: []\n", "version must be 1"),
        ("version: 1\ntables: []\n", "non-empty list"),
        ("version: 2\ntables: [{name: a, spec: a.yaml}]\n", "version must be 1"),
        ("version: true\ntables: [{name: a, spec: a.yaml}]\n", "version must be 1"),
        ("version: 1\ntables: [{name: a, spec: a.yaml}]\nextra: 1\n", "unknown keys: extra"),
        ("version: 1\ntables: [a.yaml]\n", "tables[1] must be a mapping"),
        ("version: 1\ntables: [{name: a, spec: a.yaml, x: 1}]\n", "tables[1] has unknown keys: x"),
        ("version: 1\ntables: [{name: '../a', spec: a.yaml}]\n", "tables[1].name must be"),
        ("version: 1\ntables: [{name: 'a.', spec: a.yaml}]\n", "tables[1].name must be"),
        ("version: 1\ntables: [{name: a, spec: ''}]\n", "tables[1].spec must be"),
        ("version: 1\ntables: [{name: NUL, spec: a.yaml}]\n", "reserved Windows device name"),
        ("version: 1\ntables: [{name: com1.x, spec: a.yaml}]\n", "reserved Windows device name"),
        (
            "version: 1\ntables: [{name: Orders, spec: a.yaml}, {name: orders, spec: b.yaml}]\n",
            "used twice",
        ),
        ("- 1\n", "config must be a mapping"),
        ("version: 1\nversion: 1\n", "duplicate key"),
        ("version: [\n", "invalid YAML"),
    ],
)
def test_bad_configs_are_rejected_before_any_output(tmp_path, capsys, text, message):
    config = tmp_path / "migration.yaml"
    config.write_text(text, encoding="utf-8")
    out = tmp_path / "out"
    assert _run(config, out) is ExitCode.REFUSED
    err = capsys.readouterr().err
    assert err.startswith("qa-core-recon: error: ")
    assert message in err
    assert not out.exists()


def test_too_many_tables(tmp_path):
    rows = "".join(f"  - {{name: t{i}, spec: s.yaml}}\n" for i in range(501))
    config = tmp_path / "m.yaml"
    config.write_text("version: 1\ntables:\n" + rows, encoding="utf-8")
    with pytest.raises(MigrationError, match="more than 500"):
        load_config(config)


@pytest.mark.parametrize(
    ("setup", "message"),
    [
        ("missing", "migration config not found"),
        ("directory", "migration config is a directory"),
        ("latin1", "not valid UTF-8"),
    ],
)
def test_unreadable_configs(tmp_path, setup, message):
    path = tmp_path / "m.yaml"
    if setup == "directory":
        path.mkdir()
    elif setup == "latin1":
        path.write_bytes(b"version: 1\n# \xff\n")
    with pytest.raises(MigrationError, match=message):
        load_config(path)


def test_an_unexpected_table_failure_does_not_stop_the_others(tmp_path, at_root, monkeypatch):
    import qa_core_recon.cli as cli

    real = cli.run_spec

    def flaky(spec_path, out):
        if out.name == "boom":
            raise RuntimeError("synthetic failure")
        return real(spec_path, out)

    monkeypatch.setattr(cli, "run_spec", flaky)
    config = _config(tmp_path, [("boom", _spec("match")), ("ok", _spec("match"))])
    assert _run(config, tmp_path / "out") is ExitCode.REFUSED
    summary = json.loads((tmp_path / "out" / "summary.json").read_text(encoding="utf-8"))
    assert [e["status"] for e in summary["tables"]] == ["error", "match"]
    assert summary["tables"][0]["message"] == "unexpected error: synthetic failure"


def test_the_shipped_example_config(tmp_path, at_root, capsys):
    config = ROOT / "examples" / "demo" / "migration.yaml"
    assert _run(config, tmp_path / "out") is ExitCode.MISMATCH
    assert capsys.readouterr().out.splitlines() == [
        "payments: matched",
        "refunds: drifted",
        "ledger: drifted",
        "matched 1, drifted 2, refused 0, error 0",
    ]
