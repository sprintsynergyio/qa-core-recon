"""JUnit XML from report.json."""

import json
import xml.etree.ElementTree as ET

import pytest

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.junit import JUnitError, load_report, render_junit


def _report(status="mismatch", checks=None, refusals=None):
    return {
        "tool": "qa-core-recon",
        "version": "0.1.1",
        "spec_sha256": "ab" * 32,
        "status": status,
        "refusals": refusals or [],
        "checks": checks
        if checks is not None
        else [
            {"name": "row_count", "status": "match", "details": {"source": 2, "target": 2}},
            {
                "name": "key_diff",
                "status": "mismatch",
                "details": {"missing": {"count": 1, "examples": [["<a&b>"]]}},
            },
        ],
        "row_counts": {"source": 2, "target": 2},
    }


def _write(tmp_path, report):
    path = tmp_path / "report.json"
    path.write_text(json.dumps(report), encoding="utf-8")
    return path


def test_mismatch_becomes_a_failure():
    xml = render_junit(_report())
    root = ET.fromstring(xml)
    suite = root.find("testsuite")
    assert suite.get("tests") == "2"
    assert suite.get("failures") == "1"
    assert suite.get("errors") == "0"
    cases = suite.findall("testcase")
    assert [case.get("name") for case in cases] == ["row_count", "key_diff"]
    assert cases[0].find("failure") is None
    failure = cases[1].find("failure")
    assert failure.get("message") == "key_diff does not match"
    assert json.loads(failure.text) == {"missing": {"count": 1, "examples": [["<a&b>"]]}}
    props = {item.get("name"): item.get("value") for item in suite.iter("property")}
    assert props == {"spec_sha256": "ab" * 32, "status": "mismatch", "version": "0.1.1"}


def test_refused_report_is_one_error_case():
    report = _report(
        status="refused",
        checks=[],
        refusals=[{"code": "sample-only", "message": 'the spec "declares" sampling'}],
    )
    suite = ET.fromstring(render_junit(report)).find("testsuite")
    assert suite.get("errors") == "1"
    case = suite.find("testcase")
    assert case.get("name") == "refused"
    error = case.find("error")
    assert error.get("message") == "sample-only"
    assert error.text == 'the spec "declares" sampling'


def test_output_is_deterministic_and_has_no_timestamp():
    first = render_junit(_report())
    assert first == render_junit(_report())
    assert "timestamp" not in first
    assert "hostname" not in first
    assert first.endswith("</testsuites>\n")


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ("{", "report is not valid JSON"),
        ('{"tool": "other"}', "not a qa-core-recon report"),
        ('{"tool": "qa-core-recon", "status": "odd"}', "report has an unknown status"),
        ('{"tool": "qa-core-recon", "status": "match"}', "report is missing checks or refusals"),
    ],
)
def test_bad_reports_are_rejected(tmp_path, content, message):
    path = tmp_path / "report.json"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(JUnitError) as caught:
        load_report(path)
    assert str(caught.value).startswith(message)


def test_cli_writes_the_file(tmp_path, capsys):
    report = _write(tmp_path, _report())
    out = tmp_path / "junit.xml"
    assert main(["junit", "--report", str(report), "--out", str(out)]) is ExitCode.MATCH
    assert capsys.readouterr().out == f"{out}\n"
    ET.parse(out)


@pytest.mark.parametrize(
    ("status", "code"),
    [("match", ExitCode.MATCH), ("mismatch", ExitCode.MISMATCH), ("refused", ExitCode.REFUSED)],
)
def test_exit_status_flag_mirrors_the_report(tmp_path, status, code):
    checks = [] if status == "refused" else None
    refusals = [{"code": "missing-key", "message": "x"}] if status == "refused" else None
    report = _write(tmp_path, _report(status=status, checks=checks, refusals=refusals))
    out = tmp_path / "junit.xml"
    argv = ["junit", "--report", str(report), "--out", str(out), "--exit-status"]
    assert main(argv) is code
    assert out.exists()


def test_missing_report_exits_2(tmp_path, capsys):
    code = main(["junit", "--report", str(tmp_path / "nope.json"), "--out", str(tmp_path / "j")])
    assert code is ExitCode.REFUSED
    assert capsys.readouterr().err.startswith("qa-core-recon: error: report not found:")


def test_end_to_end_from_a_real_run(tmp_path):
    source = tmp_path / "source.csv"
    target = tmp_path / "target.csv"
    header = "txn_id,amount,day,note\n"
    source.write_text(header + "1,1.00,2024-01-01,a\n2,1.00,2024-01-01,b\n", encoding="utf-8")
    target.write_text(header + "1,1.00,2024-01-01,a\n", encoding="utf-8")
    from tests.support import spec_data, write_spec_file

    spec = write_spec_file(tmp_path, spec_data(tmp_path, source, target, target_format="csv"))
    out = tmp_path / "out"
    assert main(["run", "--spec", str(spec), "--out", str(out)]) is ExitCode.MISMATCH
    junit = tmp_path / "junit.xml"
    argv = ["junit", "--report", str(out / "report.json"), "--out", str(junit)]
    assert main(argv) is ExitCode.MATCH
    suite = ET.parse(junit).getroot().find("testsuite")
    names = [case.get("name") for case in suite.findall("testcase")]
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    assert names == [check["name"] for check in report["checks"]]
    cases = suite.findall("testcase")
    failed = {case.get("name") for case in cases if case.find("failure") is not None}
    assert failed == {c["name"] for c in report["checks"] if c["status"] == "mismatch"}
    assert "key_diff" in failed
