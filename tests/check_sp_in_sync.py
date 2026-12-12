"""Fail if the stored procedure body inlined in sql/02_bronze.sql drifts from
snowpark/ingest_socrata.py (the source of truth).

Run locally or in CI:  python tests/check_sp_in_sync.py
"""

import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
SQL_FILE = ROOT / "sql" / "02_bronze.sql"
PY_FILE = ROOT / "snowpark" / "ingest_socrata.py"
MARKER = "CREATE OR REPLACE PROCEDURE EV_DEMO.BRONZE.SP_INGEST_SOCRATA"


def inlined_body(sql_text):
    start = sql_text.index("AS\n$$\n", sql_text.index(MARKER)) + len("AS\n$$\n")
    end = sql_text.index("$$;", start)
    return sql_text[start:end]


def main():
    inlined = inlined_body(SQL_FILE.read_text())
    source = PY_FILE.read_text()
    if inlined.strip() != source.strip():
        print(f"DRIFT: {SQL_FILE.name} procedure body differs from {PY_FILE.name}")
        return 1
    print(f"OK: {SQL_FILE.name} procedure body matches {PY_FILE.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
