"""
Silver layer transforms.
Reads cleaned-up data from BRONZE (via Snowflake), transforms with PySpark,
and writes standardized tables to SILVER schema.
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    count,
    expr,
    lower,
    max as spark_max,
    sum as spark_sum,
    trim,
    try_to_timestamp,
    when,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from etl.config import BRONZE_SCHEMA, BRONZE_TABLES, SILVER_SCHEMA  # noqa: E402
from etl.utils.snowflake_io import (  # noqa: E402
    read_table_to_pandas,
    write_spark_df_to_snowflake,
)
from etl.utils.spark_session import get_spark  # noqa: E402


def safe_timestamp(column_name: str):
    """Parse timestamps; empty/invalid values become NULL."""
    cleaned = trim(col(column_name))
    return when(
        cleaned.isNull() | (cleaned == "") | (lower(cleaned) == "nan"),
        None,
    ).otherwise(try_to_timestamp(cleaned))


def read_bronze(spark: SparkSession, bronze_key: str) -> DataFrame:
    """Load a BRONZE table from Snowflake into a Spark DataFrame."""
    table_name = BRONZE_TABLES[bronze_key]
    pdf = read_table_to_pandas(table_name, BRONZE_SCHEMA, drop_metadata=True)
    return spark.createDataFrame(pdf)


def transform_orders(df: DataFrame) -> DataFrame:
    """Parse timestamps and standardize order status."""
    date_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]
    for c in date_cols:
        df = df.withColumn(c, safe_timestamp(c))

    return df.withColumn("order_status", lower(trim(col("order_status"))))


def transform_customers(df: DataFrame) -> DataFrame:
    """Standardize customer location text fields."""
    return (
        df.withColumn("customer_city", trim(col("customer_city")))
        .withColumn("customer_state", trim(col("customer_state")))
        .withColumn("customer_zip_code_prefix", trim(col("customer_zip_code_prefix")))
    )


def transform_category_translation(df: DataFrame) -> DataFrame:
    """Standardize category translation keys."""
    # Handle possible BOM in first column name from raw CSV
    cols = df.columns
    if cols[0] != "product_category_name":
        df = df.withColumnRenamed(cols[0], "product_category_name")

    return (
        df.withColumn("product_category_name", lower(trim(col("product_category_name"))))
        .withColumn(
            "product_category_name_english",
            trim(col("product_category_name_english")),
        )
    )


def transform_products(products: DataFrame, categories: DataFrame) -> DataFrame:
    """Join products with English category names and fix typo column name."""
    products = products.withColumn(
        "product_category_name", lower(trim(col("product_category_name")))
    )

    if "product_name_lenght" in products.columns:
        products = products.withColumnRenamed("product_name_lenght", "product_name_length")

    joined = products.join(categories, on="product_category_name", how="left")

    return joined.withColumn(
        "category_english",
        col("product_category_name_english"),
    ).drop("product_category_name_english")


def transform_order_items(df: DataFrame) -> DataFrame:
    """Cast monetary fields and shipping timestamp."""
    return (
        df.withColumn("price", col("price").cast("double"))
        .withColumn("freight_value", col("freight_value").cast("double"))
        .withColumn("shipping_limit_date", safe_timestamp("shipping_limit_date"))
    )


def transform_order_payments_agg(df: DataFrame) -> DataFrame:
    """Aggregate multiple payments per order to order level."""
    payments = df.withColumn("payment_value", col("payment_value").cast("double"))
    return payments.groupBy("order_id").agg(
        spark_sum("payment_value").alias("total_payment_value"),
        count("*").alias("payment_count"),
        spark_max("payment_installments").alias("max_installments"),
    )


def transform_order_reviews(df: DataFrame) -> DataFrame:
    """Cast review score and parse review timestamps."""
    return (
        df.withColumn("review_score", expr("try_cast(review_score as int)"))
        .withColumn("review_creation_date", safe_timestamp("review_creation_date"))
        .withColumn("review_answer_timestamp", safe_timestamp("review_answer_timestamp"))
        .withColumn("review_comment_title", trim(col("review_comment_title")))
    )


def transform_sellers(df: DataFrame) -> DataFrame:
    """Standardize seller location fields."""
    return (
        df.withColumn("seller_city", trim(col("seller_city")))
        .withColumn("seller_state", trim(col("seller_state")))
        .withColumn("seller_zip_code_prefix", trim(col("seller_zip_code_prefix")))
    )


def validate_referential_integrity(orders: DataFrame, order_items: DataFrame) -> None:
    """Ensure order_items reference valid orders."""
    order_ids = orders.select("order_id").distinct()
    orphans = order_items.join(order_ids, on="order_id", how="left_anti").count()
    if orphans > 0:
        raise ValueError(f"Found {orphans} orphan rows in ORDER_ITEMS (no matching ORDERS)")


def transform_all_silver() -> dict[str, int]:
    """Run all silver transformations and load to Snowflake."""
    spark = get_spark("silver_transform")
    results: dict[str, int] = {}

    try:
        print("\n--- Transform: ORDERS ---")
        orders = transform_orders(read_bronze(spark, "orders"))
        results["ORDERS"] = write_spark_df_to_snowflake(orders, "ORDERS", SILVER_SCHEMA)

        print("\n--- Transform: CUSTOMERS ---")
        customers = transform_customers(read_bronze(spark, "customers"))
        results["CUSTOMERS"] = write_spark_df_to_snowflake(customers, "CUSTOMERS", SILVER_SCHEMA)

        print("\n--- Transform: CATEGORY_TRANSLATION + PRODUCTS ---")
        categories = transform_category_translation(read_bronze(spark, "category_translation"))
        products = transform_products(read_bronze(spark, "products"), categories)
        results["PRODUCTS"] = write_spark_df_to_snowflake(products, "PRODUCTS", SILVER_SCHEMA)

        print("\n--- Transform: ORDER_ITEMS ---")
        order_items = transform_order_items(read_bronze(spark, "order_items"))
        results["ORDER_ITEMS"] = write_spark_df_to_snowflake(order_items, "ORDER_ITEMS", SILVER_SCHEMA)

        print("\n--- Transform: ORDER_PAYMENTS_AGG ---")
        payments_agg = transform_order_payments_agg(read_bronze(spark, "order_payments"))
        results["ORDER_PAYMENTS_AGG"] = write_spark_df_to_snowflake(
            payments_agg, "ORDER_PAYMENTS_AGG", SILVER_SCHEMA
        )

        print("\n--- Transform: ORDER_REVIEWS ---")
        reviews = transform_order_reviews(read_bronze(spark, "order_reviews"))
        results["ORDER_REVIEWS"] = write_spark_df_to_snowflake(reviews, "ORDER_REVIEWS", SILVER_SCHEMA)

        print("\n--- Transform: SELLERS ---")
        sellers = transform_sellers(read_bronze(spark, "sellers"))
        results["SELLERS"] = write_spark_df_to_snowflake(sellers, "SELLERS", SILVER_SCHEMA)

        print("\n--- Data quality: referential integrity check ---")
        validate_referential_integrity(orders, order_items)
        print("  OK: no orphan order_items")

    finally:
        spark.stop()

    return results


def main() -> None:
    print("=" * 60)
    print("STEP 5: Silver layer transform")
    print("=" * 60)

    results = transform_all_silver()

    print("\n" + "=" * 60)
    print("SILVER TRANSFORM SUMMARY")
    print("=" * 60)
    for table_name, count in results.items():
        print(f"  {table_name}: {count:,} rows")

    print("\nSUCCESS: All silver tables loaded into Snowflake.")


if __name__ == "__main__":
    main()
