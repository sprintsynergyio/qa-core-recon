"""Self-contained HTML from report.json."""

import json
import re
from pathlib import Path

import pytest

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.html_report import (
    FOOTER_TEXT,
    FOOTER_URL,
    HtmlError,
    inline,
    markdown_body,
    render_html,
    write_html,
)

EXPECTED = Path(__file__).resolve().parent.parent / "examples" / "demo" / "expected"
DEMO_CASES = sorted(path.name for path in EXPECTED.iterdir() if path.is_dir())


def _report(status="mismatch", checks=None, refusals=None):
    return {
        "tool": "qa-core-recon",
        "version": "0.3.0",
        "spec_sha256": "ab" * 32,
        "status": status,
        "refusals": refusals or [],
        "checks": checks if checks is not None else [],
        "row_counts": {"source": 2, "target": 2}
        if status != "refused"
        else {"source": None, "target": None},
    }


def _load(case: str) -> dict:
    return json.loads((EXPECTED / case / "report.json").read_text(encoding="utf-8"))


def _write(tmp_path, report) -> Path:
    path = tmp_path / "report.json"
    path.write_text(json.dumps(report), encoding="utf-8")
    return path


@pytest.mark.parametrize("case", DEMO_CASES)
def test_demo_reports_render_byte_identical_and_self_contained(case):
    report = _load(case)
    first = render_html(report)
    assert first == render_html(json.loads(json.dumps(report)))
    lowered = first.lower()
    for banned in ("<script", "src=", "@import", "url(", "<link", "<img", "<iframe", "<form"):
        assert banned not in lowered, banned
    assert re.findall(r"https?://[^\s\"'<>]+", first) == [FOOTER_URL]
    assert first.count(FOOTER_TEXT) == 1
    assert "default-src 'none'" in first
    assert first.endswith("</html>\n")
    assert "\r" not in first


def test_changed_rows_matches_the_committed_page():
    expected = (EXPECTED / "changed-rows" / "report.html").read_bytes()
    assert render_html(_load("changed-rows")).encode("utf-8") == expected


@pytest.mark.parametrize("case", DEMO_CASES)
def test_every_markdown_line_has_its_text_in_the_page(case):
    from qa_core_recon.report import render_markdown

    report = _load(case)
    page = render_html(report)
    for line in render_markdown(report).splitlines():
        if line.startswith("#"):
            text = line.lstrip("#").strip()
        elif line.startswith("- "):
            text = line[2:]
        else:
            text = line
        plain = re.sub(r"<[^>]+>", "", inline(text)) if text else ""
        if plain:
            assert plain in re.sub(r"<[^>]+>", "", page), line


def test_dataset_text_is_escaped():
    hostile = "<script>alert(1)</script> & \"q\" 'x'"
    report = _report(
        status="refused",
        refusals=[{"code": "outside-allowlist", "message": hostile}],
    )
    page = render_html(report)
    assert "<script>" not in page
    assert "&lt;script&gt;alert(1)&lt;/script&gt; &amp; &quot;q&quot; &#x27;x&#x27;" in page
    assert '<span class="status refused">Refused</span>' in page
    assert "<title>qa-core-recon report: Refused</title>" in page


def test_status_badges_follow_the_report_status():
    page = render_html(_load("match"))
    assert '<span class="status match">Match</span>' in page
    assert 'class="status mismatch"' not in page
    assert "<title>qa-core-recon report: Match</title>" in page


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("plain <b>", "plain &lt;b&gt;"),
        ("a `b` c", "a <code>b</code> c"),
        ("``a`b``", "<code>a`b</code>"),
        ("`` `x` ``", "<code>`x`</code>"),
        ("`  `", "<code>  </code>"),
        ("open ` only", "open ` only"),
        ("`a` and ``unclosed", "<code>a</code> and ``unclosed"),
        ("`<&>`", "<code>&lt;&amp;&gt;</code>"),
        ("", ""),
    ],
)
def test_inline_code_spans(text, expected):
    assert inline(text) == expected


def test_markdown_body_groups_lists_and_paragraphs():
    body = markdown_body("# T\n\nline one\nline two\n- a\n- b\ntext\n\n## H\n")
    assert body == [
        "<h1>T</h1>",
        "<p>line one<br>\nline two</p>",
        "<ul>",
        "<li>a</li>",
        "<li>b</li>",
        "</ul>",
        "<p>text</p>",
        "<h2>H</h2>",
    ]


def test_cli_writes_the_page_and_prints_the_path(tmp_path, capsys):
    report_path = tmp_path / "report.json"
    report_path.write_bytes((EXPECTED / "changed-rows" / "report.json").read_bytes())
    out = tmp_path / "report.html"
    assert main(["html", "--report", str(report_path), "--out", str(out)]) is ExitCode.MATCH
    assert capsys.readouterr().out == f"{out}\n"
    assert out.read_bytes() == (EXPECTED / "changed-rows" / "report.html").read_bytes()


@pytest.mark.parametrize(
    ("status", "code"),
    [("match", ExitCode.MATCH), ("mismatch", ExitCode.MISMATCH), ("refused", ExitCode.REFUSED)],
)
def test_exit_status_follows_the_report(tmp_path, status, code):
    refusals = [{"code": "outside-allowlist", "message": "m"}] if status == "refused" else []
    path = _write(tmp_path, _report(status=status, refusals=refusals))
    out = tmp_path / "r.html"
    assert main(["html", "--report", str(path), "--out", str(out), "--exit-status"]) is code
    assert out.is_file()


def test_missing_report_is_exit_2(tmp_path, capsys):
    out = tmp_path / "r.html"
    code = main(["html", "--report", str(tmp_path / "nope.json"), "--out", str(out)])
    assert code is ExitCode.REFUSED
    assert "report not found" in capsys.readouterr().err
    assert not out.exists()


def test_not_a_report_is_exit_2(tmp_path, capsys):
    path = tmp_path / "report.json"
    path.write_text('{"tool": "other"}', encoding="utf-8")
    code = main(["html", "--report", str(path), "--out", str(tmp_path / "r.html")])
    assert code is ExitCode.REFUSED
    assert "not a qa-core-recon report" in capsys.readouterr().err


def test_unexpected_report_shape_is_an_html_error(tmp_path):
    report = _report()
    report["row_counts"] = None
    with pytest.raises(HtmlError, match="unexpected shape"):
        write_html(_write(tmp_path, report), tmp_path / "r.html")


def test_unwritable_output_is_exit_2(tmp_path, capsys):
    path = _write(tmp_path, _report(status="match"))
    target = tmp_path / "dir"
    target.mkdir()
    code = main(["html", "--report", str(path), "--out", str(target)])
    assert code is ExitCode.REFUSED
    assert "cannot write" in capsys.readouterr().err
