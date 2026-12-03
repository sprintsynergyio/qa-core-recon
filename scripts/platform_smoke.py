"""Run the demo specs through the installed CLI and check every result.

Used by the macOS and Windows CI jobs, and by a person checking a new
machine. It needs Java 17 and an installed qa-core-recon, nothing else: the
demo files are local CSV, so no jar is downloaded and no AWS account is used.

Each demo runs ``validate --check-data`` (exit 0) and ``run`` (the expected
exit code and status). The reports go to ``--out`` (default
``platform-smoke-out``). Exit 0 when every case is as expected, 1 when not.
"""

from __future__ import annotations

import argparse
import json
import platform
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPECS = ROOT / "examples" / "demo" / "specs"
# demo -> (run exit code, report status)
DEMOS = {
    "match": (0, "match"),
    "changed-rows": (1, "mismatch"),
    "missing-rows": (1, "mismatch"),
    "extra-rows": (1, "mismatch"),
    "sum-mismatch": (1, "mismatch"),
}


def _cli(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "qa_core_recon", *args],
        capture_output=True,
        text=True,
        cwd=ROOT,
        check=False,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", type=Path, default=ROOT / "platform-smoke-out")
    args = parser.parse_args(argv)
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    version = _cli("--version")
    print(f"platform: {platform.platform()}")
    print(f"python: {platform.python_version()}")
    print(f"qa-core-recon: {version.stdout.strip() or version.stderr.strip()}")
    failures = 0
    for demo, (code, status) in DEMOS.items():
        spec = SPECS / f"{demo}.yaml"
        checked = _cli("validate", "--spec", str(spec), "--check-data")
        ran = _cli("run", "--spec", str(spec), "--out", str(out / demo), "--force")
        report = out / demo / "report.json"
        got = json.loads(report.read_text(encoding="utf-8"))["status"] if report.is_file() else None
        ok = checked.returncode == 0 and ran.returncode == code and got == status
        failures += not ok
        print(
            f"{demo:<14} validate={checked.returncode} run={ran.returncode} "
            f"status={got} {'ok' if ok else 'FAILED'}"
        )
        if not ok:
            print(checked.stderr.strip()[-2000:], file=sys.stderr)
            print(ran.stderr.strip()[-2000:], file=sys.stderr)
    print("all demo cases as expected" if not failures else f"{failures} demo case(s) failed")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
