#!/usr/bin/env python3
"""
Step 3 verification script.
1. Creates OLIST_DW database and BRONZE/SILVER/GOLD schemas
2. Verifies Python can connect to Snowflake
"""

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from etl.config import get_connection_params
from etl.utils.snowflake_io import get_connection, run_sql_file


def check_env() -> None:
    params = get_connection_params()
    missing = [k for k, v in params.items() if k != "role" and not v]
    if missing:
        print("ERROR: Missing values in .env for:", ", ".join(missing))
        print("Copy .env.example to .env and fill in your Snowflake credentials.")
        sys.exit(1)


def main() -> None:
    check_env()

    print("=" * 60)
    print("STEP 3A: Running Snowflake setup SQL...")
    print("=" * 60)
    run_sql_file()

    print("\n" + "=" * 60)
    print("STEP 3B: Verifying connection...")
    print("=" * 60)

    conn = get_connection()
    try:
        cursor = conn.cursor()

        cursor.execute("SELECT CURRENT_VERSION()")
        version = cursor.fetchone()[0]
        print(f"Snowflake version: {version}")

        cursor.execute("SHOW SCHEMAS IN DATABASE OLIST_DW")
        schemas = [row[1] for row in cursor.fetchall()]
        print(f"Schemas in OLIST_DW: {schemas}")

        required = {"BRONZE", "SILVER", "GOLD"}
        found = {s.upper() for s in schemas}
        if not required.issubset(found):
            print(f"ERROR: Missing schemas. Expected {required}, found {found}")
            sys.exit(1)

        cursor.close()
    finally:
        conn.close()

    print("\nSUCCESS: Snowflake is configured and reachable from Python.")
    print("Next step: Bronze layer load (Step 4).")


if __name__ == "__main__":
    main()
