"""Print the Snowflake SQL that loads the demo target table for a live check.

The output creates RECON_DEMO.PUBLIC.PAYMENTS with quoted lower-case column
names (so they match the demo CSV header) and inserts every row of
examples/demo/data/match/target.csv. Paste it into a Snowsight worksheet.
The tool itself never runs this SQL; it only reads with SELECT.
"""

from __future__ import annotations

import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "examples" / "demo" / "data" / "match" / "target.csv"
TABLE = "RECON_DEMO.PUBLIC.PAYMENTS"


def _text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def render(path: Path = DATA) -> str:
    with path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    lines = [
        f"CREATE OR REPLACE TABLE {TABLE} (",
        '  "txn_id" STRING, "account_id" STRING, "txn_type" STRING,',
        '  "amount" NUMBER(12,2), "currency" STRING, "txn_date" STRING',
        ");",
        f"INSERT INTO {TABLE}",
        '  ("txn_id", "account_id", "txn_type", "amount", "currency", "txn_date") VALUES',
    ]
    values = [
        f"  ({_text(r['txn_id'])}, {_text(r['account_id'])}, {_text(r['txn_type'])}, "
        f"{r['amount']}, {_text(r['currency'])}, {_text(r['txn_date'])})"
        for r in rows
    ]
    lines.append(",\n".join(values) + ";")
    return "\n".join(lines) + "\n"


def main() -> int:
    sys.stdout.write(render())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
