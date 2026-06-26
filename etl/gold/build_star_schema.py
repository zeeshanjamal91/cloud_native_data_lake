"""
Gold layer — star schema build.
Reads SILVER tables from Snowflake, builds dimensions with surrogate keys,
assembles FACT_SALES, and writes to GOLD schema.
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    date_format,
    expr,
    max as spark_max,
    month,
    quarter,
    row_number,
    to_date,
    to_timestamp,
    trim,
    when,
    year,
)
from pyspark.sql.window import Window

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from etl.config import GOLD_SCHEMA, SILVER_SCHEMA  # noqa: E402
from etl.utils.snowflake_io import (  # noqa: E402
    read_table_to_pandas,
    write_spark_df_to_snowflake,
)
from etl.utils.spark_session import get_spark  # noqa: E402


def read_silver(spark: SparkSession, table_name: str) -> DataFrame:
    """Load a SILVER table from Snowflake into Spark."""
    pdf = read_table_to_pandas(table_name, SILVER_SCHEMA, drop_metadata=True)
    return spark.createDataFrame(pdf)


def parse_ts(column_name: str):
    """Parse timestamp stored as string in Snowflake back to timestamp."""
    cleaned = trim(col(column_name))
    return when(
        cleaned.isNull() | (cleaned == "") | (cleaned == "nan"),
        None,
    ).otherwise(to_timestamp(cleaned))


def build_dim_date(orders: DataFrame) -> DataFrame:
    """Build date dimension from order purchase timestamps."""
    purchase_ts = parse_ts("order_purchase_timestamp")
    base = (
        orders.select(to_date(purchase_ts).alias("full_date"))
        .where(col("full_date").isNotNull())
        .distinct()
    )

    return (
        base.withColumn("date_key", date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", year("full_date"))
        .withColumn("month", month("full_date"))
        .withColumn("quarter", quarter("full_date"))
        .withColumn("day_of_week", date_format("full_date", "EEEE"))
        .select("date_key", "full_date", "year", "month", "quarter", "day_of_week")
    )


def build_dim_customer(customers: DataFrame) -> DataFrame:
    """Build customer dimension with surrogate key."""
    window = Window.orderBy("customer_id")
    return customers.select(
        row_number().over(window).alias("customer_key"),
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state",
        "customer_zip_code_prefix",
    )


def build_dim_product(products: DataFrame) -> DataFrame:
    """Build product dimension with surrogate key."""
    window = Window.orderBy("product_id")
    return products.select(
        row_number().over(window).alias("product_key"),
        "product_id",
        "product_category_name",
        "category_english",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    )


def build_dim_seller(sellers: DataFrame) -> DataFrame:
    """Build seller dimension with surrogate key."""
    window = Window.orderBy("seller_id")
    return sellers.select(
        row_number().over(window).alias("seller_key"),
        "seller_id",
        "seller_city",
        "seller_state",
        "seller_zip_code_prefix",
    )


def build_fact_sales(
    order_items: DataFrame,
    orders: DataFrame,
    dim_date: DataFrame,
    dim_customer: DataFrame,
    dim_product: DataFrame,
    dim_seller: DataFrame,
    payments_agg: DataFrame,
    reviews: DataFrame,
) -> DataFrame:
    """Build fact table at order line-item grain."""
    orders_slim = (
        orders.select(
            "order_id",
            "customer_id",
            parse_ts("order_purchase_timestamp").alias("order_purchase_timestamp"),
        )
    )

    fact = order_items.join(orders_slim, on="order_id", how="inner")
    fact = fact.withColumn("full_date", to_date(col("order_purchase_timestamp")))

    fact = fact.join(
        dim_date.select("date_key", "full_date"),
        on="full_date",
        how="inner",
    )
    fact = fact.join(
        dim_customer.select("customer_key", "customer_id"),
        on="customer_id",
        how="inner",
    )
    fact = fact.join(
        dim_product.select("product_key", "product_id"),
        on="product_id",
        how="inner",
    )
    fact = fact.join(
        dim_seller.select("seller_key", "seller_id"),
        on="seller_id",
        how="inner",
    )
    fact = fact.join(
        payments_agg.select("order_id", "total_payment_value", "payment_count"),
        on="order_id",
        how="left",
    )
    reviews_one = reviews.groupBy("order_id").agg(
        spark_max(expr("try_cast(review_score as double)")).alias("review_score")
    )

    fact = fact.join(
        reviews_one,
        on="order_id",
        how="left",
    )

    return fact.select(
        "date_key",
        "customer_key",
        "product_key",
        "seller_key",
        "order_id",
        "order_item_id",
        col("price").cast("double").alias("price"),
        col("freight_value").cast("double").alias("freight_value"),
        col("total_payment_value").cast("double").alias("total_payment_value"),
        expr("try_cast(payment_count as int)").alias("payment_count"),
        expr("try_cast(review_score as int)").alias("review_score"),
    )


def build_all_gold() -> dict[str, int]:
    """Build and load all gold tables."""
    spark = get_spark("gold_star_schema")
    results: dict[str, int] = {}

    try:
        orders = read_silver(spark, "ORDERS")
        customers = read_silver(spark, "CUSTOMERS")
        products = read_silver(spark, "PRODUCTS")
        sellers = read_silver(spark, "SELLERS")
        order_items = read_silver(spark, "ORDER_ITEMS")
        payments_agg = read_silver(spark, "ORDER_PAYMENTS_AGG")
        reviews = read_silver(spark, "ORDER_REVIEWS")

        print("\n--- Build DIM_DATE ---")
        dim_date = build_dim_date(orders)
        results["DIM_DATE"] = write_spark_df_to_snowflake(dim_date, "DIM_DATE", GOLD_SCHEMA)

        print("\n--- Build DIM_CUSTOMER ---")
        dim_customer = build_dim_customer(customers)
        results["DIM_CUSTOMER"] = write_spark_df_to_snowflake(
            dim_customer, "DIM_CUSTOMER", GOLD_SCHEMA
        )

        print("\n--- Build DIM_PRODUCT ---")
        dim_product = build_dim_product(products)
        results["DIM_PRODUCT"] = write_spark_df_to_snowflake(
            dim_product, "DIM_PRODUCT", GOLD_SCHEMA
        )

        print("\n--- Build DIM_SELLER ---")
        dim_seller = build_dim_seller(sellers)
        results["DIM_SELLER"] = write_spark_df_to_snowflake(
            dim_seller, "DIM_SELLER", GOLD_SCHEMA
        )

        print("\n--- Build FACT_SALES ---")
        fact_sales = build_fact_sales(
            order_items,
            orders,
            dim_date,
            dim_customer,
            dim_product,
            dim_seller,
            payments_agg,
            reviews,
        )
        results["FACT_SALES"] = write_spark_df_to_snowflake(
            fact_sales, "FACT_SALES", GOLD_SCHEMA
        )

        # Sanity checks
        item_count = order_items.count()
        fact_count = fact_sales.count()
        if fact_count != item_count:
            raise ValueError(
                f"FACT_SALES row count ({fact_count}) != ORDER_ITEMS ({item_count})"
            )

        total_revenue = (
            fact_sales.select(col("price").cast("double").alias("price"))
            .agg({"price": "sum"})
            .collect()[0][0]
        )
        print(f"\nTotal revenue in FACT_SALES: R$ {total_revenue:,.2f}")

    finally:
        spark.stop()

    return results


def main() -> None:
    print("=" * 60)
    print("STEP 6: Gold star schema build")
    print("=" * 60)

    results = build_all_gold()

    print("\n" + "=" * 60)
    print("GOLD BUILD SUMMARY")
    print("=" * 60)
    for table_name, count in results.items():
        print(f"  {table_name}: {count:,} rows")

    print("\nSUCCESS: Star schema loaded into Snowflake GOLD schema.")
    print("Member 2 can now connect Power BI to GOLD.FACT_SALES + dimensions.")


if __name__ == "__main__":
    main()
