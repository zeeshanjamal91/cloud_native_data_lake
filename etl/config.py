"""Central configuration for paths and Snowflake credentials."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# Project root = parent of etl/
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATASET_DIR = PROJECT_ROOT / "dataset"

load_dotenv(PROJECT_ROOT / ".env")


def get_connection_params() -> dict[str, str]:
    """Return parameters for snowflake.connector.connect()."""
    return {
        "account": os.getenv("SNOWFLAKE_ACCOUNT", ""),
        "user": os.getenv("SNOWFLAKE_USER", ""),
        "password": os.getenv("SNOWFLAKE_PASSWORD", ""),
        "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        "database": os.getenv("SNOWFLAKE_DATABASE", "OLIST_DW"),
        "role": os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    }


def get_snowflake_options(schema: str) -> dict[str, str]:
    """Return Snowflake connector options for Spark or Python connector."""
    return {
        "sfURL": f"{os.getenv('SNOWFLAKE_ACCOUNT', '')}.snowflakecomputing.com",
        "sfAccount": os.getenv("SNOWFLAKE_ACCOUNT", ""),
        "sfUser": os.getenv("SNOWFLAKE_USER", ""),
        "sfPassword": os.getenv("SNOWFLAKE_PASSWORD", ""),
        "sfWarehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        "sfDatabase": os.getenv("SNOWFLAKE_DATABASE", "OLIST_DW"),
        "sfSchema": schema,
        "sfRole": os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    }


# CSV files we will load (geolocation skipped — 1M rows, not needed for star schema)
CSV_FILES: dict[str, str] = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

# Snowflake BRONZE table name per CSV key
BRONZE_TABLES: dict[str, str] = {
    "orders": "RAW_ORDERS",
    "customers": "RAW_CUSTOMERS",
    "products": "RAW_PRODUCTS",
    "order_items": "RAW_ORDER_ITEMS",
    "order_payments": "RAW_ORDER_PAYMENTS",
    "order_reviews": "RAW_ORDER_REVIEWS",
    "sellers": "RAW_SELLERS",
    "category_translation": "RAW_CATEGORY_TRANSLATION",
}

# Expected row counts (data rows only, excluding header)
EXPECTED_ROW_COUNTS: dict[str, int] = {
    "RAW_ORDERS": 99_441,
    "RAW_CUSTOMERS": 99_441,
    "RAW_PRODUCTS": 32_951,
    "RAW_ORDER_ITEMS": 112_650,
    "RAW_ORDER_PAYMENTS": 103_886,
    "RAW_ORDER_REVIEWS": 104_162,
    "RAW_SELLERS": 3_095,
    "RAW_CATEGORY_TRANSLATION": 71,
}

BRONZE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA_BRONZE", "BRONZE")
SILVER_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA_SILVER", "SILVER")
GOLD_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA_GOLD", "GOLD")
