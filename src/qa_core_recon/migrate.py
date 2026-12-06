"""Migration mode: many table pairs from one config, one summary.

Each table names an ordinary ``recon.yaml`` spec. Every table runs exactly as
``qa-core-recon run`` would, into ``<out>/tables/<name>/``, and starts its own
local Spark session. A table that is refused or cannot be read is recorded
and does not stop the others. The summary (``summary.json``, ``summary.md``,
``summary.html``, and ``junit.xml``) lists tables in config order and has no
timestamp, so the same inputs give the same bytes.

The aggregate exit code is 2 when any table is refused or fails, else 1 when
any table drifted, else 0. Nothing here asks a model anything.
"""

import hashlib
import html
import json
import os
import re
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr

from qa_core_recon import __version__
from qa_core_recon.exit_codes import ExitCode

SUPPORTED_VERSION = 1
MAX_TABLES = 500
TABLES_DIRECTORY = "tables"
SUMMARY_FILES = ("summary.json", "summary.md", "summary.html", "junit.xml")
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
# Windows device names cannot be directory names, with or without an extension.
_RESERVED = frozenset(
    {"con", "prn", "aux", "nul"}
    | {f"com{n}" for n in range(1, 10)}
    | {f"lpt{n}" for n in range(1, 10)}
)
_TABLE_STYLE = """\
table{border-collapse:collapse;width:100%;margin:8px 0}
th,td{text-align:left;vertical-align:top;padding:6px 10px;border-bottom:1px solid var(--line)}
th{font-weight:600;color:var(--muted)}
"""
_STATUS_ORDER = ("match", "mismatch", "refused", "error")
_STATUS_LABELS = {
    "match": "Matched",
    "mismatch": "Drifted",
    "refused": "Refused",
    "error": "Error",
}
_SUITE = "qa-core-recon migrate"


class MigrationError(ValueError):
    """The migration config cannot be used."""


def config_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_config(path: Path) -> list[dict]:
    """Return ``[{"name", "spec", "spec_path"}]`` in config order, or raise."""
    from qa_core_recon.spec import SpecError, _load_mapping

    # Windows reports opening a directory as "Permission denied", so the
    # directory case is checked before the read on every platform.
    if path.is_dir():
        raise MigrationError(f"migration config is a directory: {path}")
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        raise MigrationError(f"migration config not found: {path}") from None
    except IsADirectoryError:
        raise MigrationError(f"migration config is a directory: {path}") from None
    except UnicodeDecodeError:
        raise MigrationError(f"migration config is not valid UTF-8: {path}") from None
    except OSError as exc:
        detail = exc.strerror or str(exc)
        raise MigrationError(f"cannot read migration config {path}: {detail}") from None
    try:
        mapping = _load_mapping(text)
    except SpecError as exc:
        message = str(exc).replace("spec must be a mapping", "config must be a mapping")
        raise MigrationError(f"migration config {path}: {message}") from None
    unknown = sorted(set(mapping) - {"version", "tables"})
    if unknown:
        raise MigrationError(f"migration config has unknown keys: {', '.join(map(str, unknown))}")
    version = mapping.get("version")
    if version != SUPPORTED_VERSION or isinstance(version, bool):
        raise MigrationError(f"migration config version must be {SUPPORTED_VERSION}")
    tables = mapping.get("tables")
    if not isinstance(tables, list) or not tables:
        raise MigrationError("migration config tables must be a non-empty list")
    if len(tables) > MAX_TABLES:
        raise MigrationError(f"migration config lists more than {MAX_TABLES} tables")
    seen: set[str] = set()
    result = []
    for index, entry in enumerate(tables, start=1):
        label = f"tables[{index}]"
        if not isinstance(entry, dict):
            raise MigrationError(f"{label} must be a mapping with name and spec")
        extra = sorted(set(entry) - {"name", "spec"})
        if extra:
            raise MigrationError(f"{label} has unknown keys: {', '.join(map(str, extra))}")
        name = entry.get("name")
        if not isinstance(name, str) or not _NAME.match(name) or name.endswith("."):
            raise MigrationError(
                f"{label}.name must be 1 to 64 letters, digits, '_', '.', or '-', "
                "starting with a letter or digit and not ending with '.'"
            )
        if name.split(".", 1)[0].casefold() in _RESERVED:
            raise MigrationError(f"{label}.name {name!r} is a reserved Windows device name")
        folded = name.casefold()
        if folded in seen:
            # Folded so two names cannot share one directory on macOS or Windows.
            raise MigrationError(f"{label}.name {name!r} is used twice (names ignore case)")
        seen.add(folded)
        spec = entry.get("spec")
        if not isinstance(spec, str) or not spec.strip():
            raise MigrationError(f"{label}.spec must be a path to a recon.yaml file")
        spec_path = Path(spec)
        if not spec_path.is_absolute():
            spec_path = path.parent / spec_path
        result.append({"name": name, "spec": spec, "spec_path": spec_path})
    return result


def _clear_previous(out: Path, tables: list[dict]) -> None:
    from qa_core_recon.report import OutputError, _cannot_use

    try:
        for name in SUMMARY_FILES:
            (out / name).unlink(missing_ok=True)
        for table in tables:
            directory = out / TABLES_DIRECTORY / table["name"]
            for name in ("report.json", "report.md", "report.html"):
                (directory / name).unlink(missing_ok=True)
    except OSError as exc:
        raise OutputError(_cannot_use(out, exc)) from None


def _one_line(text: str) -> str:
    return " ".join(str(text).split())


def run_table(table: dict, out: Path) -> dict:
    """Run one table and return its summary entry. Never raises for data problems."""
    from qa_core_recon.cli import run_spec
    from qa_core_recon.glue import GlueError
    from qa_core_recon.html_report import render_html
    from qa_core_recon.readers import ReadError
    from qa_core_recon.refusals import RefusalError
    from qa_core_recon.report import OutputError
    from qa_core_recon.spark import SessionStartError
    from qa_core_recon.spec import SpecError

    table_out = out / TABLES_DIRECTORY / table["name"]
    entry = {
        "name": table["name"],
        "spec": table["spec"],
        "status": "error",
        "message": None,
        "row_counts": {"source": None, "target": None},
        "mismatched_checks": [],
        "report": None,
    }
    try:
        report = run_spec(table["spec_path"], table_out)
    except RefusalError as exc:
        refusal = exc.refusal
        entry["status"] = "refused"
        entry["message"] = f"{refusal.code}: {_one_line(refusal.message)}"
        report = None
        if (table_out / "report.json").is_file():
            report = json.loads((table_out / "report.json").read_text(encoding="utf-8"))
    except (SpecError, ReadError, GlueError, SessionStartError, OutputError) as exc:
        entry["message"] = _one_line(exc) or exc.__class__.__name__
        return entry
    except Exception as exc:  # noqa: BLE001 - one table must not stop the others
        detail = _one_line(exc) or exc.__class__.__name__
        entry["message"] = f"unexpected error: {detail}"
        return entry
    if report is None:
        return entry
    if entry["status"] != "refused":
        entry["status"] = report["status"]
        entry["row_counts"] = report["row_counts"]
        entry["mismatched_checks"] = [
            check["name"] for check in report["checks"] if check["status"] == "mismatch"
        ]
    entry["spec_sha256"] = report["spec_sha256"]
    entry["report"] = f"{TABLES_DIRECTORY}/{table['name']}/report.json"
    try:
        (table_out / "report.html").write_bytes(render_html(report).encode("utf-8"))
    except OSError as exc:
        entry["status"] = "error"
        entry["message"] = f"cannot write {table_out / 'report.html'}: {exc.strerror or exc}"
    return entry


def overall(entries: list[dict]) -> str:
    statuses = {entry["status"] for entry in entries}
    for status in ("error", "refused", "mismatch"):
        if status in statuses:
            return status
    return "match"


def exit_code(status: str) -> ExitCode:
    if status == "match":
        return ExitCode.MATCH
    if status == "mismatch":
        return ExitCode.MISMATCH
    return ExitCode.REFUSED


def counts(entries: list[dict]) -> dict[str, int]:
    return {status: sum(1 for e in entries if e["status"] == status) for status in _STATUS_ORDER}


def build_summary(digest: str, entries: list[dict]) -> dict:
    return {
        "tool": "qa-core-recon",
        "kind": "migration",
        "version": __version__,
        "config_sha256": digest,
        "status": overall(entries),
        "counts": counts(entries),
        "tables": entries,
    }


def count_line(summary: dict) -> str:
    c = summary["counts"]
    return (
        f"matched {c['match']}, drifted {c['mismatch']}, refused {c['refused']}, error {c['error']}"
    )


def render_summary_json(summary: dict) -> bytes:
    return (json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()


def _table_detail(entry: dict) -> str:
    if entry["status"] in {"refused", "error"}:
        return entry["message"] or ""
    rows = entry["row_counts"]
    text = f"Source rows: {rows['source']}. Target rows: {rows['target']}."
    if entry["mismatched_checks"]:
        text += " Checks that differ: " + ", ".join(entry["mismatched_checks"]) + "."
    return text


def render_summary_markdown(summary: dict) -> str:
    from qa_core_recon.report import _md

    lines = [
        "# Migration Summary",
        "",
        f"Status: {_STATUS_LABELS[summary['status']]}",
        "",
        f"Tool: {summary['tool']}",
        f"Version: {summary['version']}",
        f"Config Hash: {summary['config_sha256']}",
        "",
        "## Counts",
        "",
        f"Tables: {len(summary['tables'])}.",
        f"Matched: {summary['counts']['match']}.",
        f"Drifted: {summary['counts']['mismatch']}.",
        f"Refused: {summary['counts']['refused']}.",
        f"Error: {summary['counts']['error']}.",
        "",
        "## Tables",
        "",
    ]
    for entry in summary["tables"]:
        report = f" Report: {_md(entry['report'])}." if entry["report"] else ""
        detail = _table_detail(entry)
        detail_text = f" {_md(detail)}" if entry["status"] in {"refused", "error"} else f" {detail}"
        lines.append(
            f"- {_md(entry['name'])}: {_STATUS_LABELS[entry['status']]}.{detail_text}{report}"
        )
    return "\n".join(lines) + "\n"


def render_summary_html(summary: dict) -> str:
    from qa_core_recon.html_report import page

    label = _STATUS_LABELS[summary["status"]]
    css_class = {"match": "match", "mismatch": "mismatch"}.get(summary["status"], "refused")
    c = summary["counts"]
    body = [
        "<h1>Migration Summary</h1>",
        f'<p>Status: <span class="status {css_class}">{label}</span></p>',
        f"<p>Tool: {html.escape(summary['tool'])}<br>\n"
        f"Version: {html.escape(summary['version'])}<br>\n"
        f"Config Hash: <code>{html.escape(summary['config_sha256'])}</code></p>",
        "<h2>Counts</h2>",
        f"<p>Tables: {len(summary['tables'])}. Matched: {c['match']}. Drifted: {c['mismatch']}. "
        f"Refused: {c['refused']}. Error: {c['error']}.</p>",
        "<h2>Tables</h2>",
        "<table>",
        "<thead><tr><th>Table</th><th>Status</th><th>Detail</th></tr></thead>",
        "<tbody>",
    ]
    for entry in summary["tables"]:
        name = html.escape(entry["name"])
        if entry["report"]:
            href = html.escape(f"{TABLES_DIRECTORY}/{entry['name']}/report.html", quote=True)
            name = f'<a href="{href}">{name}</a>'
        status = entry["status"]
        badge = {"match": "match", "mismatch": "mismatch"}.get(status, "refused")
        body.append(
            f'<tr><td><code>{name}</code></td><td><span class="status {badge}">'
            f"{_STATUS_LABELS[status]}</span></td><td>{html.escape(_table_detail(entry))}</td></tr>"
        )
    body.extend(["</tbody>", "</table>"])
    return page(f"qa-core-recon migration: {label}", body, extra_style=_TABLE_STYLE)


def render_summary_junit(summary: dict) -> str:
    cases = []
    failures = 0
    errors = 0
    for entry in summary["tables"]:
        name = quoteattr(entry["name"])
        opening = f'    <testcase classname={quoteattr(_SUITE)} name={name} time="0"'
        status = entry["status"]
        if status == "match":
            cases.append(opening + "/>")
            continue
        if status == "mismatch":
            failures += 1
            message = f"{entry['name']} drifted: {', '.join(entry['mismatched_checks'])}"
            inner = (
                f'      <failure message={quoteattr(message)} type="mismatch">'
                f"{escape(_table_detail(entry))}</failure>"
            )
        else:
            errors += 1
            inner = (
                f"      <error message={quoteattr(entry['message'] or status)} "
                f"type={quoteattr(status)}>{escape(entry['message'] or '')}</error>"
            )
        cases.append("\n".join([opening + ">", inner, "    </testcase>"]))
    tests = len(cases)
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        f'<testsuites name={quoteattr(_SUITE)} tests="{tests}" failures="{failures}" '
        f'errors="{errors}" time="0">',
        f'  <testsuite name={quoteattr(_SUITE)} tests="{tests}" failures="{failures}" '
        f'errors="{errors}" skipped="0" time="0">',
        "    <properties>",
        f'      <property name="config_sha256" value={quoteattr(summary["config_sha256"])}/>',
        f'      <property name="status" value={quoteattr(summary["status"])}/>',
        f'      <property name="version" value={quoteattr(summary["version"])}/>',
        "    </properties>",
        *cases,
        "  </testsuite>",
        "</testsuites>",
    ]
    return "\n".join(lines) + "\n"


def write_summary(out: Path, summary: dict) -> None:
    from qa_core_recon.report import OutputError, _cannot_use

    payloads = {
        "summary.json": render_summary_json(summary),
        "summary.md": render_summary_markdown(summary).encode("utf-8"),
        "summary.html": render_summary_html(summary).encode("utf-8"),
        "junit.xml": render_summary_junit(summary).encode("utf-8"),
    }
    try:
        for name, payload in payloads.items():
            tmp = out / f".{name}.{os.getpid()}.tmp"
            tmp.write_bytes(payload)
            os.replace(tmp, out / name)
    except OSError as exc:
        raise OutputError(_cannot_use(out, exc)) from None


def run_migration(config_path: Path, out_text: str, *, force: bool) -> ExitCode:
    """Run every table, write the summary, print one line per table, return the code."""
    from qa_core_recon.report import OutputError, _cannot_use, ensure_output_available

    tables = load_config(config_path)
    digest = config_sha256(config_path)
    out = ensure_output_available(out_text, force=force)
    try:
        (out / TABLES_DIRECTORY).mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise OutputError(_cannot_use(out, exc)) from None
    _clear_previous(out, tables)
    entries = []
    for table in tables:
        entry = run_table(table, out)
        entries.append(entry)
        tail = f" ({entry['message']})" if entry["message"] else ""
        print(f"{entry['name']}: {_STATUS_LABELS[entry['status']].lower()}{tail}", flush=True)
    summary = build_summary(digest, entries)
    write_summary(out, summary)
    print(count_line(summary))
    return exit_code(summary["status"])
