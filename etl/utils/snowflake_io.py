"""Snowflake connection helpers."""

from __future__ import annotations

import os

import pandas as pd
import snowflake.connector

from etl.config import PROJECT_ROOT, get_connection_params


def get_connection(**overrides) -> snowflake.connector.SnowflakeConnection:
    """Open a Snowflake connection using credentials from .env."""
    params = get_connection_params()
    params.update(overrides)
    return snowflake.connector.connect(**params)


def write_dataframe_to_table(
    df: pd.DataFrame,
    table_name: str,
    schema: str,
    database: str | None = None,
    overwrite: bool = True,
) -> tuple[bool, int, int]:
    """Write a pandas DataFrame to a Snowflake table via PUT + COPY."""
    import tempfile
    from pathlib import Path

    db = database or os.getenv("SNOWFLAKE_DATABASE", "OLIST_DW")
    temp_dir = Path(tempfile.mkdtemp(prefix="snowflake_load_"))
    csv_path = temp_dir / f"{table_name.lower()}.csv"
    df.to_csv(csv_path, index=False)

    column_defs = ", ".join(f'"{col}" VARCHAR' for col in df.columns)
    conn = get_connection(database=db, schema=schema)
    try:
        cursor = conn.cursor()
        cursor.execute(f"USE DATABASE {db}")
        cursor.execute(f"USE SCHEMA {schema}")

        if overwrite:
            cursor.execute(f"CREATE OR REPLACE TABLE {table_name} ({column_defs})")
        else:
            cursor.execute(f"CREATE TABLE IF NOT EXISTS {table_name} ({column_defs})")

        put_path = str(csv_path.resolve()).replace("\\", "/")
        cursor.execute(
            f"PUT 'file://{put_path}' @%{table_name} AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
        )
        cursor.execute(
            f"""
            COPY INTO {table_name}
            FROM @%{table_name}
            FILE_FORMAT = (
                TYPE = CSV
                SKIP_HEADER = 1
                FIELD_OPTIONALLY_ENCLOSED_BY = '"'
                NULL_IF = ('')
            )
            PURGE = TRUE
            """
        )
        cursor.close()

        row_count = get_table_row_count(table_name, schema, db)
        return True, 1, row_count
    finally:
        conn.close()
        csv_path.unlink(missing_ok=True)
        temp_dir.rmdir()


def get_table_row_count(table_name: str, schema: str, database: str | None = None) -> int:
    """Return row count for a Snowflake table."""
    db = database or os.getenv("SNOWFLAKE_DATABASE", "OLIST_DW")
    conn = get_connection(database=db, schema=schema)
    try:
        cursor = conn.cursor()
        cursor.execute(f"SELECT COUNT(*) FROM {db}.{schema}.{table_name}")
        count = cursor.fetchone()[0]
        cursor.close()
        return int(count)
    finally:
        conn.close()


def read_table_to_pandas(
    table_name: str,
    schema: str,
    database: str | None = None,
    drop_metadata: bool = True,
) -> pd.DataFrame:
    """Read a Snowflake table into a pandas DataFrame."""
    db = database or os.getenv("SNOWFLAKE_DATABASE", "OLIST_DW")
    conn = get_connection(database=db, schema=schema)
    try:
        df = pd.read_sql(f"SELECT * FROM {db}.{schema}.{table_name}", conn)
    finally:
        conn.close()

    if drop_metadata:
        df = df.drop(columns=["_SOURCE_FILE", "_LOADED_AT", "_source_file", "_loaded_at"], errors="ignore")

    # Snowflake NULLs become pandas NaN; Spark may stringify them as "nan"
    df = df.fillna("")
    return df


def write_spark_df_to_snowflake(
    spark_df,
    table_name: str,
    schema: str,
    spark_count: int | None = None,
) -> int:
    """Convert a Spark DataFrame to Snowflake table. Returns Snowflake row count."""
    row_count = spark_count if spark_count is not None else spark_df.count()
    pdf = spark_df.toPandas()
    write_dataframe_to_table(pdf, table_name, schema, overwrite=True)
    snowflake_count = get_table_row_count(table_name, schema)
    if snowflake_count != row_count:
        raise ValueError(
            f"Row count mismatch for {table_name}: PySpark={row_count}, Snowflake={snowflake_count}"
        )
    return snowflake_count


def _parse_sql_statements(sql_text: str) -> list[str]:
    """Split SQL file into executable statements, stripping comments first."""
    cleaned_lines: list[str] = []
    for line in sql_text.splitlines():
        if "--" in line:
            line = line.split("--", 1)[0]
        if line.strip():
            cleaned_lines.append(line)

    cleaned_sql = "\n".join(cleaned_lines)
    statements: list[str] = []
    for raw in cleaned_sql.split(";"):
        stmt = raw.strip()
        if stmt:
            statements.append(stmt)
    return statements


def run_sql_file(path: str | None = None) -> None:
    """Execute a SQL file statement by statement."""
    sql_path = path or str(PROJECT_ROOT / "sql" / "setup" / "01_create_schemas.sql")
    with open(sql_path, encoding="utf-8") as f:
        sql_text = f.read()

    statements = _parse_sql_statements(sql_text)

    conn = get_connection()
    try:
        cursor = conn.cursor()
        for stmt in statements:
            print(f"Running: {stmt[:80]}{'...' if len(stmt) > 80 else ''}")
            cursor.execute(stmt)
        cursor.close()
    finally:
        conn.close()
