"""Turn a ``report.json`` into a JUnit XML file for CI test views.

One ``<testsuite>`` named ``qa-core-recon``. Each check in the report is one
``<testcase>`` with ``classname`` ``qa-core-recon`` and the check name as
``name``. A ``mismatch`` check has a ``<failure>``. A refused report has one
test case, ``refused``, with an ``<error>`` per refusal and no check cases.
The failure body is the check's ``details`` as sorted, indented JSON, so it
holds the same counts and examples as the report.

The file has no timestamp and no host name, and every ``time`` is ``0``, so
two runs on the same report write the same bytes. The report is not
re-checked: the XML only mirrors what ``run`` already decided.
"""

import json
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr

SUITE = "qa-core-recon"


class JUnitError(ValueError):
    """The report cannot be read or is not a qa-core-recon report."""


def load_report(path: Path) -> dict:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        raise JUnitError(f"report not found: {path}") from None
    except IsADirectoryError:
        raise JUnitError(f"report path is a directory: {path}") from None
    except (OSError, UnicodeDecodeError) as exc:
        detail = getattr(exc, "strerror", None) or exc.__class__.__name__
        raise JUnitError(f"cannot read report {path}: {detail}") from None
    try:
        report = json.loads(text)
    except json.JSONDecodeError:
        raise JUnitError(f"report is not valid JSON: {path}") from None
    if not isinstance(report, dict) or report.get("tool") != "qa-core-recon":
        raise JUnitError(f"not a qa-core-recon report: {path}")
    if report.get("status") not in {"match", "mismatch", "refused"}:
        raise JUnitError(f"report has an unknown status: {path}")
    if not isinstance(report.get("checks"), list) or not isinstance(report.get("refusals"), list):
        raise JUnitError(f"report is missing checks or refusals: {path}")
    return report


def render_junit(report: dict) -> str:
    """Return the JUnit XML text for ``report``, ending with one newline."""
    cases: list[str] = []
    failures = 0
    errors = 0
    if report["status"] == "refused":
        errors = len(report["refusals"]) or 1
        body = [
            f"      <error message={quoteattr(str(item.get('code', '')))} "
            f"type={quoteattr('refused')}>{escape(str(item.get('message', '')))}</error>"
            for item in report["refusals"]
        ] or ['      <error message="refused" type="refused"></error>']
        cases.append(_case("refused", body))
    else:
        for check in report["checks"]:
            name = str(check.get("name", ""))
            if check.get("status") == "mismatch":
                failures += 1
                details = json.dumps(
                    check.get("details"), ensure_ascii=False, indent=2, sort_keys=True
                )
                message = f"{name} does not match"
                cases.append(
                    _case(
                        name,
                        [
                            f"      <failure message={quoteattr(message)} "
                            f'type="mismatch">{escape(details)}</failure>'
                        ],
                    )
                )
            else:
                cases.append(_case(name, []))
    tests = len(cases)
    properties = [
        ("spec_sha256", str(report.get("spec_sha256", ""))),
        ("status", str(report["status"])),
        ("version", str(report.get("version", ""))),
    ]
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        f'<testsuites name={quoteattr(SUITE)} tests="{tests}" failures="{failures}" '
        f'errors="{errors}" time="0">',
        f'  <testsuite name={quoteattr(SUITE)} tests="{tests}" failures="{failures}" '
        f'errors="{errors}" skipped="0" time="0">',
        "    <properties>",
        *[
            f"      <property name={quoteattr(key)} value={quoteattr(value)}/>"
            for key, value in properties
        ],
        "    </properties>",
        *cases,
        "  </testsuite>",
        "</testsuites>",
    ]
    return "\n".join(lines) + "\n"


def _case(name: str, body: list[str]) -> str:
    opening = f'    <testcase classname={quoteattr(SUITE)} name={quoteattr(name)} time="0"'
    if not body:
        return opening + "/>"
    return "\n".join([opening + ">", *body, "    </testcase>"])


def write_junit(report_path: Path, out_path: Path) -> str:
    """Write the JUnit file and return the report status."""
    report = load_report(report_path)
    text = render_junit(report)
    try:
        out_path.write_text(text, encoding="utf-8")
    except OSError as exc:
        detail = exc.strerror or exc.__class__.__name__
        raise JUnitError(f"cannot write {out_path}: {detail}") from None
    return report["status"]
