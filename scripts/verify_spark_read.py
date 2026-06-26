#!/usr/bin/env python3
"""
Step 2 verification script.
Reads olist_orders_dataset.csv with PySpark and prints row count + schema.
Expected row count: 99441
"""

import sys
from pathlib import Path

# Allow imports from project root
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from etl.config import DATASET_DIR
from etl.utils.spark_session import get_spark


def main() -> None:
    orders_path = DATASET_DIR / "olist_orders_dataset.csv"

    if not orders_path.exists():
        print(f"ERROR: File not found: {orders_path}")
        sys.exit(1)

    print(f"Reading: {orders_path}")
    spark = get_spark("verify_spark_read")

    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(str(orders_path))
    )

    row_count = df.count()
    print(f"\nRow count: {row_count}")
    print("\nSchema:")
    df.printSchema()
    print("\nSample rows (first 3):")
    df.show(3, truncate=False)

    spark.stop()

    if row_count == 99441:
        print("\nSUCCESS: Row count matches expected value (99441).")
        sys.exit(0)

    print(f"\nWARNING: Expected 99441 rows, got {row_count}.")
    sys.exit(1)


if __name__ == "__main__":
    main()
