"""Deterministic reconciliation reports.

``report.json`` is UTF-8 JSON with sorted keys, indent 2, and one trailing
newline. ``report.md`` is a short summary in simple English. Headings are
Title Case. Neither file contains a timestamp, and neither file contains a
path that was not already in the inputs. The output directory itself is not
written into the report.

Two runs on the same inputs therefore write byte-identical files.

``--out`` is a local directory. It is created when it is missing. It is not
checked against the input allowlist. ``s3://`` is rejected. An existing
directory that already holds files is rejected unless ``--force`` is set.
A leftover ``.report.json.<pid>.tmp`` or ``.report.md.<pid>.tmp`` file from
this tool is removed and does not count as content. Other names, and
symlinks, are left in place. Files are written to temporary names in that
directory,
flushed, and then renamed into place. If either rename fails, both final
report files are removed. When this command created the directory and the
write fails, the empty directory is removed.
"""

import errno
import hashlib
import json
import os
import re
from pathlib import Path

from qa_core_recon import __version__
from qa_core_recon.compare import overall_status
from qa_core_recon.refusals import Refusal

_STATUS_LABELS = {"match": "Match", "mismatch": "Mismatch", "refused": "Refused"}
_CHECK_HEADINGS = {
    "row_count": "Row Count",
    "amount_sum": "Amount Sum",
    "null_keys": "Null Keys",
    "duplicate_keys": "Duplicate Keys",
    "key_diff": "Key Diff",
    "changed_columns": "Changed Columns",
    "schema": "Schema",
}


class OutputError(Exception):
    """The report directory cannot be used. No report file is left behind."""


def spec_sha256(path: Path) -> str:
    """Return the hex SHA-256 of the spec file bytes."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


# publish writes ``.report.json.<pid>.tmp`` and ``.report.md.<pid>.tmp``.
# ``\Z`` is the end of the name. ``$`` also matches before a trailing newline.
_REPORT_TEMP = re.compile(r"^\.report\.(json|md)\.\d+\.tmp\Z")


def _is_report_temp(name: str) -> bool:
    """True for a temporary report file left by a crashed publish."""
    return _REPORT_TEMP.fullmatch(name) is not None


def _clear_report_temps(directory: Path) -> None:
    for child in directory.iterdir():
        # is_file follows links. A symlink with this name is the user's file.
        if child.is_symlink() or not _is_report_temp(child.name):
            continue
        if not child.is_file():
            continue
        child.unlink(missing_ok=True)


def ensure_output_available(path_text: str, *, force: bool) -> Path:
    """Return the local output directory, or raise OutputError without creating it.

    A missing directory is accepted here and created later, when the report is
    published. The parent must already exist. Leftover publish temp files
    (``.report.json.<pid>.tmp`` and ``.report.md.<pid>.tmp``) are removed and
    do not make the directory count as non-empty. Other names and symlinks stay.
    """
    if path_text.startswith("s3://") or path_text.startswith("s3:"):
        raise OutputError(f"s3 output is not supported: {path_text}")
    if _has_scheme(path_text):
        raise OutputError(f"output path must be a local directory: {path_text}")
    path = Path(path_text)
    try:
        exists = path.exists()
    except OSError as exc:
        raise OutputError(_cannot_use(path, exc)) from None
    if exists:
        if not path.is_dir():
            raise OutputError(f"{path} is a file")
        try:
            _clear_report_temps(path)
            occupied = any(path.iterdir())
        except OSError as exc:
            raise OutputError(_cannot_use(path, exc)) from None
        if occupied and not force:
            raise OutputError(f"{path} is not empty; use --force to overwrite")
        return path
    parent = path.parent
    if parent.exists() and not parent.is_dir():
        raise OutputError(f"{path} cannot be created because a parent is not a directory")
    if not parent.is_dir():
        raise OutputError(f"parent directory does not exist: {parent}")
    return path


def build_report(
    *,
    spec_sha256: str,
    status: str,
    refusals: list[dict],
    checks: list[dict],
    row_counts: dict,
) -> dict:
    """Return the report object. Keys are sorted later, when the bytes are rendered."""
    return {
        "tool": "qa-core-recon",
        "version": __version__,
        "spec_sha256": spec_sha256,
        "status": status,
        "refusals": refusals,
        "checks": checks,
        "row_counts": row_counts,
    }


def build_result_report(digest: str, checks: list[dict], row_counts: dict) -> dict:
    """Return a match or mismatch report. A mismatch in any check wins."""
    return build_report(
        spec_sha256=digest,
        status=overall_status(check["status"] for check in checks),
        refusals=[],
        checks=checks,
        row_counts=row_counts,
    )


def build_refused_report(digest: str, refusal: Refusal) -> dict:
    """Return a refused report. Checks were not run, so row counts are null."""
    return build_report(
        spec_sha256=digest,
        status="refused",
        refusals=[{"code": refusal.code.value, "message": refusal.message}],
        checks=[],
        row_counts={"source": None, "target": None},
    )


def render_json(report: dict) -> bytes:
    """Return canonical JSON bytes: sorted keys, indent 2, UTF-8, one trailing newline."""
    text = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True)
    return (text + "\n").encode("utf-8")


def render_markdown(report: dict) -> str:
    """Return the markdown summary, ending with one newline."""
    status = report["status"]
    lines = [
        "# Reconciliation Report",
        "",
        "## Result",
        "",
        f"Status: {_STATUS_LABELS[status]}",
        "",
        f"Tool: {report['tool']}",
        f"Version: {report['version']}",
        f"Spec Hash: {report['spec_sha256']}",
        "",
    ]
    if status == "refused":
        lines.extend(
            [
                "The tool declined to reconcile these datasets.",
                "",
                "## Refusals",
                "",
            ]
        )
        for refusal in report["refusals"]:
            lines.append(f"- {refusal['code']}: {_md(refusal['message'])}")
        lines.extend(
            [
                "",
                "## Row Counts",
                "",
                "Source: not counted",
                "Target: not counted",
                "",
                "## Checks",
                "",
                "No checks were run.",
                "",
            ]
        )
    else:
        counts = report["row_counts"]
        lines.extend(
            [
                "## Row Counts",
                "",
                f"Source: {counts['source']}",
                f"Target: {counts['target']}",
                "",
                "## Checks",
                "",
            ]
        )
        for check in report["checks"]:
            lines.extend(_check_lines(check))
    return "\n".join(lines).rstrip("\n") + "\n"


def reject_output_overlap(out: Path, source_path: str, target_path: str) -> None:
    """Raise when ``out`` equals, contains, or sits inside a local dataset path.

    Writing the report into a dataset directory makes the next read treat
    ``report.json`` as another data file. ``s3://`` paths are not local, so
    they do not overlap a local output directory. A symlink loop on the
    output path is an output error. A symlink loop on the source or the
    target is a read error. Neither one is an unexpected error.
    """
    for side, dataset_path in (("source", source_path), ("target", target_path)):
        if _local_paths_overlap(out, dataset_path, side):
            raise OutputError(f"output path {out} overlaps {side} path {dataset_path}")


def _local_paths_overlap(out: Path, dataset_path: str, side: str) -> bool:
    # An empty path is a Glue table that is not resolved yet. Glue locations
    # are s3://, so they never overlap a local output directory.
    # A jdbc: URL names a database, not a local path.
    if dataset_path == "" or _has_scheme(dataset_path) or dataset_path.startswith(("s3:", "jdbc:")):
        return False
    # resolve follows symlinks and folds "..". absolute() leaves both in place,
    # so a link to the dataset, or "<data>/other/../src", would miss the check.
    # A symlink loop raises RuntimeError, not OSError.
    try:
        left = _resolve_parts(out)
    except _PathResolveError as exc:
        raise OutputError(f"cannot write {out}: {exc.detail}") from None
    try:
        right = _resolve_parts(Path(dataset_path))
    except _PathResolveError as exc:
        raise OutputError(f"cannot read {side} path {dataset_path!r}: {exc.detail}") from None
    return left == right or _is_prefix(left, right) or _is_prefix(right, left)


class _PathResolveError(Exception):
    def __init__(self, detail: str) -> None:
        self.detail = detail


def _resolve_checked(path: Path) -> Path:
    """Resolve ``path`` and still fail a symlink cycle on Python 3.13.

    Python 3.11 and 3.12 raise ``RuntimeError`` (``Symlink loop from ...``)
    from ``Path.resolve(strict=False)``. Python 3.13 returns the path. ``stat``
    still raises ``ELOOP`` for that cycle. The message stays the one those
    older versions used, so a loop is not reported as a missing path.
    """
    resolved = path.resolve(strict=False)
    try:
        resolved.stat()
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            filename = (
                exc.filename if isinstance(exc.filename, str) and exc.filename else str(resolved)
            )
            raise RuntimeError(f"Symlink loop from {filename!r}") from None
    return resolved


def _resolve_parts(path: Path) -> tuple[str, ...]:
    try:
        return _resolve_checked(path).parts
    except (OSError, RuntimeError) as exc:
        detail = getattr(exc, "strerror", None) or str(exc) or exc.__class__.__name__
        raise _PathResolveError(detail) from None


def _is_prefix(prefix: tuple[str, ...], path: tuple[str, ...]) -> bool:
    return len(path) > len(prefix) and path[: len(prefix)] == prefix


def publish(
    directory: Path,
    report: dict,
    markdown: str,
    *,
    exports: tuple[Path, str] | None = None,
) -> None:
    """Create ``directory`` if needed and publish both report files.

    Both temporary files are written before either final name is replaced.
    If either rename fails, both final report files are removed so a failed
    publish never leaves one new file beside one old file. ``exports`` is the
    staging directory and format of mismatch files. They are moved under
    ``mismatches/`` before the report is written, and removed again when the
    report cannot be written.
    """
    from qa_core_recon.export import EXPORT_DIRECTORY, move_into, remove_previous

    created = not directory.exists()
    try:
        directory.mkdir(exist_ok=True)
    except OSError as exc:
        raise OutputError(_cannot_use(directory, exc)) from None
    if exports is not None:
        staging, fmt = exports
        try:
            move_into(staging, directory, fmt)
        except OSError as exc:
            remove_previous(directory)
            if created:
                _remove_if_empty(directory)
            raise OutputError(_cannot_use(directory / EXPORT_DIRECTORY, exc)) from None
    tmp_json = directory / f".report.json.{os.getpid()}.tmp"
    tmp_md = directory / f".report.md.{os.getpid()}.tmp"
    final_json = directory / "report.json"
    final_md = directory / "report.md"
    try:
        _write_bytes(tmp_json, render_json(report))
        _write_bytes(tmp_md, markdown.encode("utf-8"))
        os.replace(tmp_json, final_json)
        os.replace(tmp_md, final_md)
    except OSError as exc:
        tmp_json.unlink(missing_ok=True)
        tmp_md.unlink(missing_ok=True)
        final_json.unlink(missing_ok=True)
        final_md.unlink(missing_ok=True)
        if exports is not None:
            remove_previous(directory)
        if created:
            _remove_if_empty(directory)
        raise OutputError(_cannot_use(directory, exc)) from None
    _fsync_directory(directory)


def _check_lines(check: dict) -> list[str]:
    name = check["name"]
    lines = [
        f"### {_CHECK_HEADINGS[name]}",
        "",
        f"Status: {_STATUS_LABELS[check['status']]}",
        "",
    ]
    details = check["details"]
    if name == "row_count":
        lines.extend(_row_count_lines(details))
    elif name == "amount_sum":
        lines.extend(_amount_lines(details))
    elif name == "null_keys":
        lines.extend(
            [
                f"Source rows with a null key: {details['source']}.",
                f"Target rows with a null key: {details['target']}.",
                "",
            ]
        )
    elif name == "duplicate_keys":
        lines.extend(_duplicate_lines(details))
    elif name == "key_diff":
        lines.extend(_key_diff_lines(details))
    elif name == "changed_columns":
        lines.extend(_changed_column_lines(details))
    elif name == "schema":
        lines.extend(_schema_lines(details))
    return lines


def _where_text(item: dict) -> str:
    op = item["op"]
    if op in {"is_null", "not_null"}:
        return f"{_md(item['column'])} {op.replace('_', ' ')}"
    if op in {"in", "not_in"}:
        values = ", ".join(_md(str(value)) for value in item["value"])
        return f"{_md(item['column'])} {op.replace('_', ' ')} ({values})"
    return f"{_md(item['column'])} {op} {_md(str(item['value']))}"


def _row_count_lines(details: dict) -> list[str]:
    where = details.get("where") or []
    if where:
        joined = " and ".join(_where_text(item) for item in where)
        prefix = [f"Both sides were filtered to rows where {joined}.", ""]
    else:
        prefix = []
    lines = prefix + [
        f"Source rows: {details['source']}. Target rows: {details['target']}.",
        "",
    ]
    if not details["group_by"]:
        return lines
    names = ", ".join(_md(name) for name in details["group_by"])
    lines.extend([f"Grouped by {names}.", ""])
    if not details["groups"]:
        lines.extend(["No groups were present on either side.", ""])
        return lines
    lines.extend(["Groups, in sorted order:", ""])
    for group in details["groups"]:
        sentence = (
            f"- {_group_label(group['group'])}. "
            f"Source rows: {group['source']}. Target rows: {group['target']}."
        )
        sentence += _missing_sentence(group["missing"])
        sentence += f" {_STATUS_LABELS[group['status']]}."
        lines.append(sentence)
    lines.append("")
    return lines


def _amount_lines(details: dict) -> list[str]:
    lines: list[str] = []
    if not details["columns"]:
        lines.extend(["No amount columns were declared.", ""])
        return lines
    for column in details["columns"]:
        parts = [
            f"Column {_md(column['column'])}, scale {column['scale']}.",
            f"Source sum: {_shown(column['source'])}.",
            f"Target sum: {_shown(column['target'])}.",
            f"Difference: {_shown(column['difference'])}.",
            f"Tolerance: {column['tolerance']}.",
        ]
        reason = column["reason"].strip()
        if reason:
            parts.append(f"Reason: {_md(reason)}.")
        parts.append(f"{_STATUS_LABELS[column['status']]}.")
        lines.extend([" ".join(parts), ""])
        if not column["groups"]:
            continue
        lines.extend(["Groups, in sorted order:", ""])
        for group in column["groups"]:
            sentence = (
                f"- {_group_label(group['group'])}. "
                f"Source sum: {_shown(group['source'])}. "
                f"Target sum: {_shown(group['target'])}. "
                f"Difference: {_shown(group['difference'])}."
            )
            sentence += _missing_sentence(group["missing"])
            sentence += f" {_STATUS_LABELS[group['status']]}."
            lines.append(sentence)
        lines.append("")
    return lines


def _duplicate_lines(details: dict) -> list[str]:
    lines = [f"Example limit: {details['example_limit']}.", ""]
    lines.extend(_duplicate_side("Source", details["keys"], details["source"]))
    lines.extend(_duplicate_side("Target", details["keys"], details["target"]))
    return lines


def _duplicate_side(label: str, keys: list[str], payload: dict) -> list[str]:
    count = payload["count"]
    examples = payload["examples"]
    lines = [f"{label} duplicate keys: {count}."]
    if count > len(examples):
        lines.append(f"The first {len(examples)} of {count} are listed in sorted order.")
    lines.append("")
    for example in examples:
        lines.append(f"- {_example_label(keys, example)}")
    if examples:
        lines.append("")
    return lines


def _key_diff_lines(details: dict) -> list[str]:
    lines: list[str] = []
    columns = details["columns"]
    if columns:
        shown = ", ".join(_md(name) for name in columns)
        lines.append(f"Compared columns, in hash order: {shown}.")
    else:
        lines.append(details["changed_detection"])
    lines.append("")
    mismatches = details.get("type_mismatches") or []
    if mismatches:
        lines.append("Type mismatches. These columns are compared by their string rendering.")
        lines.append("")
        for item in mismatches:
            lines.append(
                f"- {_md(item['column'])} ({item['role']}). "
                f"Source type: {_md(item['source_type'])}. Target type: {_md(item['target_type'])}."
            )
        lines.append("")
    for rule in details["rules"]:
        lines.append(rule)
    lines.append("")
    if details["duplicates_present"]:
        lines.append("Duplicate keys were found, so each distinct key is counted once.")
        lines.append("")
    lines.append(f"Example limit: {details['example_limit']}.")
    lines.append("")
    export = details.get("export")
    if export is not None:
        lines.append(f"Every mismatch is exported as {export['format']}:")
        lines.append("")
        for item in export["files"]:
            lines.append(f"- {export['directory']}/{item['name']}: {item['rows']} rows")
        lines.append("")
    for label, name in (("Missing", "missing"), ("Extra", "extra"), ("Changed", "changed")):
        lines.extend(_key_bucket_lines(label, details["keys"], details[name]))
    return lines


def _key_bucket_lines(label: str, keys: list[str], payload: dict) -> list[str]:
    count = payload["count"]
    examples = payload["examples"]
    lines = [f"{label} keys: {count}."]
    if count > len(examples):
        lines.append(f"The first {len(examples)} of {count} are listed in sorted order.")
    lines.append("")
    for example in examples:
        lines.append(f"- {_example_label(keys, example)}")
    if examples:
        lines.append("")
    return lines


def _changed_column_lines(details: dict) -> list[str]:
    lines = [
        f"Example limit: {details['example_limit']}.",
        "",
        details["rule"],
        "",
    ]
    for rule in details.get("column_rules") or []:
        lines.append(_column_rule_text(rule))
    if details.get("column_rules"):
        lines.append("")
    columns = details["columns"]
    if not columns:
        lines.extend(["No compared column differs.", ""])
        return lines
    for column in columns:
        count = column["count"]
        examples = column["examples"]
        lines.append(f"Column {_md(column['column'])}. Distinct keys that differ: {count}.")
        if count > len(examples):
            lines.append(f"The first {len(examples)} of {count} are listed in sorted order.")
        lines.append("")
        for example in examples:
            key = _example_label(details["keys"], example["key"])
            lines.append(
                f"- {key}. Source: {_cell(example['source'])}. "
                f"Target: {_cell(example['target'])}. "
                f"Source token: {_md(example['source_token'])}. "
                f"Target token: {_md(example['target_token'])}."
            )
        if examples:
            lines.append("")
    return lines


def _column_rule_text(rule: dict) -> str:
    parts = []
    if rule["normalize"]:
        parts.append("normalized with " + ", ".join(rule["normalize"]))
    tolerance = rule["tolerance"]
    if tolerance is not None:
        limits = []
        if tolerance["absolute"] is not None:
            limits.append(f"absolute {tolerance['absolute']}")
        if tolerance["relative"] is not None:
            limits.append(f"relative {tolerance['relative']}")
        text = "compared as numbers within " + " or ".join(limits)
        if tolerance["reason"].strip():
            text += f" (reason: {_md(tolerance['reason'])})"
        parts.append(text)
    return f"- Column {_md(rule['column'])}: " + "; ".join(parts) + "."


def _missing_sentence(missing: str | None) -> str:
    if missing == "source":
        return " This group is missing on the source."
    if missing == "target":
        return " This group is missing on the target."
    return ""


def _group_label(group: dict) -> str:
    parts = []
    for name, value in group.items():
        shown = "null" if value is None else _md(value)
        parts.append(f"{_md(name)}={shown}")
    return ", ".join(parts)


def _example_label(keys: list[str], example: list) -> str:
    parts = []
    for name, value in zip(keys, example, strict=True):
        shown = "null" if value is None else _md(value)
        parts.append(f"{_md(name)}={shown}")
    return ", ".join(parts)


def _cell(value: object) -> str:
    if value is None:
        return "null"
    return _md(value)


def _schema_lines(details: dict) -> list[str]:
    renamed = details.get("renamed") or []
    prefix: list[str] = []
    for side, info in sorted((details.get("glue") or {}).items()):
        prefix.append(
            f"The {side} is Glue table {_md(info['database'] + '.' + info['table'])}, "
            f"read as {info['format']} from {_md(info['location'])}."
        )
        partitions = info.get("partitions")
        if partitions:
            keys = ", ".join(_md(key) for key in partitions["keys"])
            text = f"It is partitioned by {keys}; {partitions['count']} partitions were read"
            if partitions["filter"]:
                chosen = " and ".join(
                    f"{_md(key)} in {', '.join(_md(v) for v in values)}"
                    for key, values in sorted(partitions["filter"].items())
                )
                text += f", filtered to {chosen}"
            prefix.append(text + ".")
    if prefix:
        prefix.append("")
    if renamed:
        prefix.extend(["Target columns renamed before every check:", ""])
        prefix.extend(f"- {_md(item['target'])} as {_md(item['source'])}" for item in renamed)
        prefix.append("")
    lines = prefix + [
        f"Source columns: {_column_list(details['source_columns'])}.",
        f"Target columns: {_column_list(details['target_columns'])}.",
        "",
        f"Columns only on the source: {_schema_side_summary(details['source_only'])}",
        f"Columns only on the target: {_schema_side_summary(details['target_only'])}",
        f"Type changes: {_type_change_summary(details['type_changes'])}",
        "",
    ]
    if details["source_only"]:
        lines.extend(["Columns only on the source, in sorted order:", ""])
        lines.extend(_schema_side_items(details["source_only"]))
        lines.append("")
    if details["target_only"]:
        lines.extend(["Columns only on the target, in sorted order:", ""])
        lines.extend(_schema_side_items(details["target_only"]))
        lines.append("")
    if details["type_changes"]:
        lines.extend(["Type changes, in sorted order:", ""])
        lines.extend(_type_change_items(details["type_changes"]))
        lines.append("")
    if details["aligned"]:
        lines.extend(
            [
                "Aligned types are a string on one side and a typed column on the other. "
                "They are not a mismatch.",
                "",
                "Aligned types, in sorted order:",
                "",
            ]
        )
        lines.extend(_type_change_items(details["aligned"]))
        lines.append("")
    return lines


def _column_list(names: list[str]) -> str:
    if not names:
        return "none"
    return ", ".join(_md(name) for name in names)


def _schema_side_summary(items: list[dict]) -> str:
    if not items:
        return "none."
    return f"{len(items)}."


def _type_change_summary(items: list[dict]) -> str:
    if not items:
        return "none."
    return f"{len(items)}."


def _nullable_text(nullable: bool) -> str:
    return "nullable" if nullable else "not nullable"


def _schema_side_items(items: list[dict]) -> list[str]:
    lines = []
    for item in items:
        kind = _nullable_text(item["nullable"])
        lines.append(f"- {_md(item['column'])}, type {_md(item['type'])}, {kind}.")
    return lines


def _type_change_items(items: list[dict]) -> list[str]:
    lines = []
    for item in items:
        if item["source_type"] == item["target_type"]:
            lines.append(
                f"- {_md(item['column'])}, type {_md(item['source_type'])}. "
                f"Source {_nullable_text(item['source_nullable'])}. "
                f"Target {_nullable_text(item['target_nullable'])}."
            )
            continue
        source_null = _nullable_text(item["source_nullable"])
        target_null = _nullable_text(item["target_nullable"])
        if item["source_nullable"] == item["target_nullable"]:
            null_clause = f"Both {source_null}."
        else:
            null_clause = f"Source {source_null}. Target {target_null}."
        lines.append(
            f"- {_md(item['column'])}, source type {_md(item['source_type'])}, "
            f"target type {_md(item['target_type'])}. {null_clause}"
        )
    return lines


def _md(value: object) -> str:
    """Return one markdown code span for text that came from the datasets.

    The fence is longer than any run of backticks in the text. Line breaks,
    tabs, other controls, and ``|`` are written as visible escapes, so the
    span stays inside one line and one table cell.
    """
    visible = _visible(str(value))
    longest = 0
    run = 0
    for char in visible:
        if char == "`":
            run += 1
            longest = max(longest, run)
        else:
            run = 0
    fence = "`" * (longest + 1)
    if visible.startswith("`") or visible.endswith("`"):
        visible = f" {visible} "
    return f"{fence}{visible}{fence}"


def _visible(text: str) -> str:
    parts = []
    for char in text:
        code = ord(char)
        if char == "\n":
            parts.append("\\n")
        elif char == "\r":
            parts.append("\\r")
        elif char == "\t":
            parts.append("\\t")
        elif char == "|":
            parts.append("\\|")
        elif code < 32 or code == 127:
            parts.append(f"\\x{code:02x}")
        else:
            parts.append(char)
    return "".join(parts)


def _shown(value: object) -> str:
    if value is None:
        return "none"
    return str(value)


def _has_scheme(path_text: str) -> bool:
    scheme, separator, _rest = path_text.partition("://")
    return bool(separator) and scheme != "" and "/" not in scheme and "\\" not in scheme


def _write_bytes(path: Path, payload: bytes) -> None:
    with path.open("wb") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())


def _fsync_directory(directory: Path) -> None:
    try:
        descriptor = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        return
    finally:
        os.close(descriptor)


def _remove_if_empty(directory: Path) -> None:
    try:
        directory.rmdir()
    except OSError:
        return


def _cannot_use(path: Path, exc: OSError) -> str:
    detail = exc.strerror or exc.__class__.__name__
    return f"cannot write {path}: {detail}"
