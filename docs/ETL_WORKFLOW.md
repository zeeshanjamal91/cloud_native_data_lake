# ETL Workflow

A layer-by-layer walkthrough of how data moves through this pipeline.

---

## Pipeline Overview

```mermaid
flowchart LR
    CSV[dataset/*.csv]
    B[Bronze ETL]
    S[Silver ETL]
    G[Gold ETL]
    BI[Power BI]

    CSV --> B --> S --> G --> BI
```

| Layer | Script | Input | Output |
|-------|--------|-------|--------|
| Bronze | `etl/bronze/load_bronze.py` | CSV files | 8 `BRONZE.RAW_*` tables |
| Silver | `etl/silver/transform_silver.py` | Bronze tables | 7 `SILVER.*` tables |
| Gold | `etl/gold/build_star_schema.py` | Silver tables | 5 `GOLD.*` tables |

Orchestrated by: `dags/olist_pipeline_dag.py` (Airflow)

---

## Bronze Layer — Raw Ingestion

### Purpose

Land source data in Snowflake with **no business logic**. Preserve lineage for auditing and reprocessing.

### Process

1. Read each CSV with PySpark (`inferSchema=False` — all strings)
2. Append metadata columns:
   - `_source_file` — originating filename
   - `_loaded_at` — load timestamp
3. Convert to pandas DataFrame
4. Write to Snowflake via `PUT` + `COPY INTO` (all VARCHAR columns)
5. Validate row counts match between PySpark and Snowflake

### Tables created

| CSV key | Snowflake table | ~Rows |
|---------|-----------------|-------|
| orders | `RAW_ORDERS` | 99,441 |
| customers | `RAW_CUSTOMERS` | 99,441 |
| products | `RAW_PRODUCTS` | 32,951 |
| order_items | `RAW_ORDER_ITEMS` | 112,650 |
| order_payments | `RAW_ORDER_PAYMENTS` | 103,886 |
| order_reviews | `RAW_ORDER_REVIEWS` | 104,162 |
| sellers | `RAW_SELLERS` | 3,095 |
| category_translation | `RAW_CATEGORY_TRANSLATION` | 71 |

### Key code patterns

```python
# Read raw — no schema inference
df = spark.read.option("header", True).option("inferSchema", False).csv(path)

# Lineage metadata
df = df.withColumn("_source_file", lit(filename)).withColumn("_loaded_at", current_timestamp())
```

---

## Silver Layer — Cleaning & Conforming

### Purpose

Apply **data quality rules** discovered during profiling (`notebooks/01_silver_data_profiling.ipynb`).

### Process

1. Read each Bronze table from Snowflake into Spark
2. Apply transformation functions per entity
3. Write cleaned tables back to Silver schema

### Transformations by table

#### ORDERS (`transform_orders`)

- Parse 5 timestamp columns with `safe_timestamp()` — invalid/empty → NULL
- Lowercase and trim `order_status`

#### CUSTOMERS (`transform_customers`)

- Trim city, state, zip code prefix

#### PRODUCTS (`transform_products`)

- Join English category translation
- Fix column typo: `product_name_lenght` → `product_name_length`

#### ORDER_ITEMS

- Pass-through with numeric fields preserved

#### ORDER_PAYMENTS_AGG (`transform_payments`)

- **Critical:** Aggregate multiple payment rows per order
- Output: `total_payment_value`, `payment_count`, `primary_payment_type`

#### ORDER_REVIEWS (`transform_reviews`)

- Cast `review_score` with safe integer conversion

#### SELLERS (`transform_sellers`)

- Trim location fields

### Why payment aggregation matters

Orders can have multiple payment records (installments, vouchers). Joining payments directly to line items would **inflate revenue**. Aggregation at the order level in Silver prevents this in Gold.

---

## Gold Layer — Dimensional Modeling

### Purpose

Build an **analytics-ready star schema** with surrogate keys and defined grain.

### Process

1. Read Silver tables into Spark
2. Build each dimension with `row_number()` surrogate keys
3. Join dimensions to line items to create the fact table
4. Write all five tables to Gold schema

### Dimension builds

| Function | Source | Output |
|----------|--------|--------|
| `build_dim_date()` | `SILVER.ORDERS` purchase dates | `DIM_DATE` |
| `build_dim_customer()` | `SILVER.CUSTOMERS` | `DIM_CUSTOMER` |
| `build_dim_product()` | `SILVER.PRODUCTS` | `DIM_PRODUCT` |
| `build_dim_seller()` | `SILVER.SELLERS` | `DIM_SELLER` |

### Fact assembly

`build_fact_sales()` joins:

- `ORDER_ITEMS` (grain driver)
- `ORDERS` (for date key)
- `CUSTOMERS`, `PRODUCTS`, `SELLERS` (for dimension keys)
- `ORDER_PAYMENTS_AGG` (payment measures)
- `ORDER_REVIEWS` (review score)

Result: **112,650 rows** at line-item grain.

---

## Configuration & Utilities

All layers share:

| Module | Role |
|--------|------|
| `etl/config.py` | Paths, `.env` credentials, table name mappings |
| `etl/utils/spark_session.py` | `get_spark()` — local Spark session |
| `etl/utils/snowflake_io.py` | Read/write helpers, `PUT`+`COPY`, SQL file runner |

---

## Running the Pipeline

### Manual (development)

```bash
python etl/bronze/load_bronze.py
python etl/silver/transform_silver.py
python etl/gold/build_star_schema.py
```

### Airflow (orchestrated)

```bash
docker compose up -d airflow
# Trigger olist_medallion_pipeline in UI
```

### Idempotency

Each layer uses `overwrite=True` when writing tables. Re-running the pipeline replaces existing data — safe for development and demos.

---

## Validation Checklist

After a full run, verify:

```sql
-- Layer row counts
SELECT COUNT(*) FROM BRONZE.RAW_ORDERS;      -- 99441
SELECT COUNT(*) FROM SILVER.ORDERS;          -- 99441
SELECT COUNT(*) FROM GOLD.FACT_SALES;        -- 112650

-- Revenue sanity check
SELECT SUM(price) FROM GOLD.FACT_SALES;      -- ~13600000

-- No orphan facts
SELECT COUNT(*)
FROM GOLD.FACT_SALES f
LEFT JOIN GOLD.DIM_CUSTOMER c ON f.customer_key = c.customer_key
WHERE c.customer_key IS NULL;                -- 0
```

---

## Related Resources

- Profiling that informed Silver rules: `notebooks/01_silver_data_profiling.ipynb`
- Gold validation: `notebooks/02_gold_star_schema_profiling.ipynb`
- Code walkthrough: [code_reading_guide.md](code_reading_guide.md)
