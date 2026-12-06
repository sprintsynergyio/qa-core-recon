"""Self-contained HTML from report.json.

The page is rendered from the same text as ``report.md`` (headings, bullet
lists, paragraphs, and code spans), so the two never disagree. The file has
inline CSS only: no JavaScript, fonts, images, or requests to other hosts. A
Content-Security-Policy meta tag blocks any load the browser might try. The
one external URL is the footer link. Every value is HTML-escaped, and the same
``report.json`` always gives the same bytes: no timestamps, no host names.
"""

import html
import re
from pathlib import Path

from qa_core_recon.junit import JUnitError, load_report
from qa_core_recon.report import render_markdown

FOOTER_URL = "https://sprintsynergy.com"
FOOTER_TEXT = "Built by SprintSynergy"

_STATUS_LINE = re.compile(r"Status: (Match|Mismatch|Refused)\Z")
_BACKTICKS = re.compile(r"`+")

STYLE = """\
:root{color-scheme:light dark;--fg:#1f2328;--muted:#59636e;--bg:#fff;--card:#f6f8fa;\
--line:#d1d9e0;--ok:#1a7f37;--bad:#cf222e;--warn:#9a6700}
@media (prefers-color-scheme:dark){:root{--fg:#e6edf3;--muted:#9198a1;--bg:#0d1117;\
--card:#151b23;--line:#3d444d;--ok:#3fb950;--bad:#f85149;--warn:#d29922}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);\
font:15px/1.55 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
main{max-width:960px;margin:0 auto;padding:32px 20px 16px}
h1{font-size:1.6rem;margin:0 0 16px}
h2{font-size:1.2rem;margin:28px 0 8px;padding-bottom:4px;border-bottom:1px solid var(--line)}
h3{font-size:1.05rem;margin:22px 0 6px}
p{margin:6px 0}
ul{margin:6px 0 10px;padding-left:22px}
li{margin:2px 0}
code{font:13px/1.4 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;\
background:var(--card);border:1px solid var(--line);border-radius:4px;padding:0 4px;\
overflow-wrap:anywhere}
.status{display:inline-block;font-weight:600;padding:2px 10px;border-radius:999px;\
border:1px solid currentColor}
.match{color:var(--ok)}
.mismatch{color:var(--bad)}
.refused{color:var(--warn)}
footer{max-width:960px;margin:0 auto;padding:16px 20px 32px;color:var(--muted);\
font-size:12px;border-top:1px solid var(--line)}
footer a{color:var(--muted)}
"""

_CSP = "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'"


class HtmlError(ValueError):
    """The report cannot be read, or the HTML file cannot be written."""


def inline(text: str) -> str:
    """Return escaped HTML for one line of report markdown.

    Code spans follow the CommonMark rule the report uses: a run of N
    backticks opens a span that the next run of exactly N backticks closes.
    One space is stripped from each end when both ends have one. A run with
    no closing run is literal text.
    """
    out: list[str] = []
    pos = 0
    while pos < len(text):
        opening = _BACKTICKS.search(text, pos)
        if opening is None:
            out.append(html.escape(text[pos:]))
            break
        fence = opening.group(0)
        closing = None
        for candidate in _BACKTICKS.finditer(text, opening.end()):
            if candidate.group(0) == fence:
                closing = candidate
                break
        if closing is None:
            out.append(html.escape(text[pos:]))
            break
        out.append(html.escape(text[pos : opening.start()]))
        body = text[opening.end() : closing.start()]
        if len(body) >= 2 and body.startswith(" ") and body.endswith(" ") and body.strip():
            body = body[1:-1]
        out.append(f"<code>{html.escape(body)}</code>")
        pos = closing.end()
    return "".join(out)


def _status_html(label: str) -> str:
    return f'<p>Status: <span class="status {label.lower()}">{label}</span></p>'


def markdown_body(markdown: str) -> list[str]:
    """Return HTML lines for the report markdown dialect."""
    lines: list[str] = []
    paragraph: list[str] = []
    items: list[str] = []

    def flush() -> None:
        if paragraph:
            lines.append("<p>" + "<br>\n".join(paragraph) + "</p>")
            paragraph.clear()
        if items:
            lines.append("<ul>")
            lines.extend(f"<li>{item}</li>" for item in items)
            lines.append("</ul>")
            items.clear()

    for raw in markdown.split("\n"):
        line = raw.rstrip()
        heading = re.match(r"(#{1,3}) (.*)\Z", line)
        status = _STATUS_LINE.match(line)
        if not line:
            flush()
        elif heading:
            flush()
            level = len(heading.group(1))
            lines.append(f"<h{level}>{inline(heading.group(2))}</h{level}>")
        elif status:
            flush()
            lines.append(_status_html(status.group(1)))
        elif line.startswith("- "):
            if paragraph:
                flush()
            items.append(inline(line[2:]))
        else:
            if items:
                flush()
            paragraph.append(inline(line))
    flush()
    return lines


def page(title: str, body: list[str], *, extra_style: str = "") -> str:
    """Wrap body lines in the shared page shell, ending with one newline."""
    head = [
        "<!DOCTYPE html>",
        '<html lang="en">',
        "<head>",
        '<meta charset="utf-8">',
        f'<meta http-equiv="Content-Security-Policy" content="{_CSP}">',
        '<meta name="viewport" content="width=device-width, initial-scale=1">',
        '<meta name="generator" content="qa-core-recon">',
        f"<title>{html.escape(title)}</title>",
        "<style>",
        (STYLE + extra_style).rstrip("\n"),
        "</style>",
        "</head>",
        "<body>",
        "<main>",
    ]
    tail = [
        "</main>",
        "<footer>",
        f'<a href="{FOOTER_URL}" rel="noopener">{FOOTER_TEXT}</a>',
        "</footer>",
        "</body>",
        "</html>",
    ]
    return "\n".join(head + body + tail) + "\n"


def render_html(report: dict) -> str:
    """Return the HTML page for ``report``."""
    label = {"match": "Match", "mismatch": "Mismatch", "refused": "Refused"}[report["status"]]
    return page(f"qa-core-recon report: {label}", markdown_body(render_markdown(report)))


def write_html(report_path: Path, out_path: Path) -> str:
    """Write the HTML file and return the report status."""
    try:
        report = load_report(report_path)
        text = render_html(report)
    except JUnitError as exc:
        raise HtmlError(str(exc)) from None
    except (KeyError, TypeError, AttributeError) as exc:
        raise HtmlError(f"report has an unexpected shape: {report_path}: {exc!r}") from None
    try:
        out_path.write_bytes(text.encode("utf-8"))
    except OSError as exc:
        detail = exc.strerror or exc.__class__.__name__
        raise HtmlError(f"cannot write {out_path}: {detail}") from None
    return report["status"]
