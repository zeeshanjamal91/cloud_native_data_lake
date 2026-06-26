# Project Overview

## What This Project Is

An end-to-end **cloud data warehouse** implementation that transforms the public Olist Brazilian E-Commerce dataset into analytics-ready tables. It is designed as a **learning resource** and **portfolio project** for data engineering, analytics engineering, and BI roles.

This is not a toy script — it mirrors patterns used in industry:

- Layered data quality (Medallion Architecture)
- Separation of raw, cleaned, and business-modeled data
- Orchestrated batch pipelines
- Dimensional modeling for OLAP workloads
- BI consumption layer

---

## Business Objectives

| Objective | How it is met |
|-----------|---------------|
| Enable revenue and sales analysis | `FACT_SALES` with price, freight, payment, and review measures |
| Analyze product category performance | `DIM_PRODUCT` with English category names |
| Understand customer geography | `DIM_CUSTOMER` with city and state |
| Track seller distribution | `DIM_SELLER` with regional attributes |
| Support time-based trends | `DIM_DATE` with year, month, quarter |

---

## Technical Objectives

| Objective | Implementation |
|-----------|----------------|
| Ingest multi-table source data | `etl/bronze/load_bronze.py` — 8 CSV files |
| Apply data quality rules | `etl/silver/transform_silver.py` — 7 cleaned tables |
| Build dimensional model | `etl/gold/build_star_schema.py` — star schema |
| Automate pipeline execution | `dags/olist_pipeline_dag.py` via Airflow |
| Secure configuration | `.env` file (never committed) |
| Document data lineage | `_source_file` and `_loaded_at` metadata in Bronze |

---

## Scope

### In scope

- Bronze, Silver, and Gold layers in Snowflake
- PySpark-based ETL for all three layers
- Apache Airflow orchestration (Docker)
- Star schema with surrogate keys
- Profiling notebooks
- Power BI connection guide

### Out of scope (by design)

- Real-time streaming ingestion
- SCD Type 2 slowly changing dimensions
- Cloud object storage landing zone (S3/GCS)
- Delta Lake / Iceberg table formats
- Geolocation table (1M+ rows; state-level analytics sufficient)
- Production-grade IAM, secrets management, or monitoring

These exclusions are documented design decisions, not gaps — they keep the project focused on core warehousing concepts.

---

## Dataset

**Source:** [Olist Brazilian E-Commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle)

| File | Entity | Used |
|------|--------|------|
| `olist_orders_dataset.csv` | Orders | Yes |
| `olist_customers_dataset.csv` | Customers | Yes |
| `olist_products_dataset.csv` | Products | Yes |
| `olist_order_items_dataset.csv` | Line items | Yes |
| `olist_order_payments_dataset.csv` | Payments | Yes |
| `olist_order_reviews_dataset.csv` | Reviews | Yes |
| `olist_sellers_dataset.csv` | Sellers | Yes |
| `product_category_name_translation.csv` | Categories | Yes |
| `olist_geolocation_dataset.csv` | Geolocation | No (skipped) |

---

## Related Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — system design
- [SETUP_GUIDE.md](SETUP_GUIDE.md) — how to run locally
- [LEARNING_GUIDE.md](LEARNING_GUIDE.md) — concepts for beginners
- [report/final_report.md](report/final_report.md) — full technical report (academic submission)
