"""
Bronze layer loader.
Reads raw Olist CSV files with PySpark and loads them into Snowflake BRONZE schema.
All columns remain strings; metadata columns are appended for lineage.
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql.functions import current_timestamp, lit

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from etl.config import (  # noqa: E402
    BRONZE_SCHEMA,
    BRONZE_TABLES,
    CSV_FILES,
    DATASET_DIR,
    EXPECTED_ROW_COUNTS,
)
from etl.utils.snowflake_io import get_table_row_count, write_dataframe_to_table  # noqa: E402
from etl.utils.spark_session import get_spark  # noqa: E402


def load_bronze_table(spark, csv_key: str) -> tuple[str, int]:
    """Load one CSV into its matching Snowflake BRONZE table."""
    filename = CSV_FILES[csv_key]
    table_name = BRONZE_TABLES[csv_key]
    csv_path = DATASET_DIR / filename

    if not csv_path.exists():
        raise FileNotFoundError(f"CSV not found: {csv_path}")

    print(f"\n--- Loading {filename} -> {BRONZE_SCHEMA}.{table_name} ---")

    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("encoding", "UTF-8")
        .csv(str(csv_path))
    )

    df = df.withColumn("_source_file", lit(filename)).withColumn(
        "_loaded_at", current_timestamp()
    )

    row_count = df.count()
    print(f"PySpark row count: {row_count}")

    # Convert to pandas for reliable Snowflake load without Spark JAR setup
    pdf = df.toPandas()

    success, _chunks, rows_written = write_dataframe_to_table(
        df=pdf,
        table_name=table_name,
        schema=BRONZE_SCHEMA,
        overwrite=True,
    )

    if not success:
        raise RuntimeError(f"Failed to write {table_name} to Snowflake")

    snowflake_count = get_table_row_count(table_name, BRONZE_SCHEMA)
    print(f"Snowflake row count: {snowflake_count} (written={rows_written})")

    if snowflake_count != row_count:
        raise ValueError(
            f"Row count mismatch for {table_name}: "
            f"PySpark={row_count}, Snowflake={snowflake_count}"
        )

    expected = EXPECTED_ROW_COUNTS.get(table_name)
    if expected is not None and row_count != expected:
        print(f"  Note: row count {row_count} differs from wc -l estimate ({expected}) — normal for multiline CSV fields")

    return table_name, snowflake_count


def load_all_bronze() -> dict[str, int]:
    """Load all configured CSV files into Snowflake BRONZE tables."""
    spark = get_spark("bronze_load")
    results: dict[str, int] = {}

    try:
        for csv_key in CSV_FILES:
            table_name, count = load_bronze_table(spark, csv_key)
            results[table_name] = count
    finally:
        spark.stop()

    return results


def main() -> None:
    print("=" * 60)
    print("STEP 4: Bronze layer load")
    print("=" * 60)

    results = load_all_bronze()

    print("\n" + "=" * 60)
    print("BRONZE LOAD SUMMARY")
    print("=" * 60)
    for table_name, count in results.items():
        print(f"  {table_name}: {count:,} rows")

    print("\nSUCCESS: All bronze tables loaded into Snowflake.")


if __name__ == "__main__":
    main()
