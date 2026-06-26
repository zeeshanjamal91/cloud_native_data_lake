"""
Olist Medallion Pipeline DAG
Bronze -> Silver -> Gold

Triggered manually or on schedule. Each task runs a PySpark ETL script
against Snowflake using credentials from /opt/olist/.env (mounted volume).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_DIR = "/opt/olist"
PYTHON = "python"
RUN_PREFIX = f"cd {PROJECT_DIR} && {PYTHON}"

default_args = {
    "owner": "member3",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="olist_medallion_pipeline",
    description="Load Olist data: Bronze -> Silver -> Gold in Snowflake",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,  # manual trigger for demo; change to "@daily" if needed
    catchup=False,
    tags=["olist", "medallion", "snowflake", "pyspark"],
) as dag:
    bronze_load = BashOperator(
        task_id="bronze_load",
        bash_command=f"{RUN_PREFIX} etl/bronze/load_bronze.py",
    )

    silver_transform = BashOperator(
        task_id="silver_transform",
        bash_command=f"{RUN_PREFIX} etl/silver/transform_silver.py",
    )

    gold_build = BashOperator(
        task_id="gold_build",
        bash_command=f"{RUN_PREFIX} etl/gold/build_star_schema.py",
    )

    bronze_load >> silver_transform >> gold_build
