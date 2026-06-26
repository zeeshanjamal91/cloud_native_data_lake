# Project Structure

A reference for every major folder and file in this repository.

```
Cloud_native_data_lakehouse/
├── README.md                    # Project homepage (start here)
├── LICENSE                      # MIT license
├── CONTRIBUTING.md              # Contribution guidelines
├── CODE_OF_CONDUCT.md           # Community standards
├── ROADMAP.md                   # Planned improvements
├── requirements.txt             # Python dependencies (local ETL + notebooks)
├── requirements-airflow.txt     # Python dependencies (Airflow Docker image)
├── .env.example                 # Snowflake credential template
├── .gitignore                   # Ignores .env, .venv, logs, Spark artifacts
├── docker-compose.yml           # Airflow + Postgres services
├── Dockerfile.airflow             # Custom Airflow image (Java + PySpark)
├── project_execution_plan.md    # Original sprint plan (academic reference)
│
├── dataset/                     # Source data (Olist CSV files)
├── etl/                         # ETL pipeline code
├── sql/                         # Snowflake DDL scripts
├── dags/                        # Airflow DAG definitions
├── notebooks/                   # Jupyter profiling and demo notebooks
├── scripts/                     # Setup verification utilities
├── tests/                       # Reserved for automated tests
├── dashboards/                  # Power BI report files (.pbix)
├── docs/                        # Documentation
├── logs/                        # Airflow execution logs
└── plugins/                     # Airflow plugins (empty by default)
```

---

## Root Files

| File | Purpose |
|------|---------|
| `README.md` | Public-facing project overview, quick start, skills demonstrated |
| `requirements.txt` | PySpark, Snowflake connector, Jupyter, pandas, matplotlib |
| `requirements-airflow.txt` | Packages baked into the Airflow Docker image |
| `.env.example` | Template for Snowflake connection settings |
| `docker-compose.yml` | Runs Airflow 3.3 standalone + Postgres metadata DB |
| `Dockerfile.airflow` | Extends Airflow slim image with OpenJDK 17 and ETL deps |
| `project_execution_plan.md` | Internal sprint plan — preserved as academic artifact |

---

## `dataset/`

Olist Brazilian E-Commerce CSV source files from Kaggle.

| File | Description | Loaded to Bronze |
|------|-------------|------------------|
| `olist_orders_dataset.csv` | Order headers and timestamps | Yes |
| `olist_customers_dataset.csv` | Customer locations | Yes |
| `olist_products_dataset.csv` | Product attributes | Yes |
| `olist_order_items_dataset.csv` | Line items (price, freight) | Yes |
| `olist_order_payments_dataset.csv` | Payment records | Yes |
| `olist_order_reviews_dataset.csv` | Customer reviews | Yes |
| `olist_sellers_dataset.csv` | Seller locations | Yes |
| `product_category_name_translation.csv` | PT → EN categories | Yes |
| `olist_geolocation_dataset.csv` | Zip-level coordinates | No (skipped) |

---

## `etl/`

Core ETL pipeline — the main engineering artifact.

```
etl/
├── config.py              # Central config: paths, credentials, table maps
├── utils/
│   ├── spark_session.py   # Local PySpark session factory
│   └── snowflake_io.py    # Snowflake read/write via PUT+COPY
├── bronze/
│   └── load_bronze.py     # CSV → BRONZE tables
├── silver/
│   └── transform_silver.py # BRONZE → SILVER transforms
└── gold/
    └── build_star_schema.py # SILVER → GOLD star schema
```

**Data flow:** `config.py` is imported by all layers. Utilities are shared; each layer has one main script.

---

## `sql/`

Snowflake SQL scripts.

```
sql/
├── setup/
│   └── 01_create_schemas.sql   # Database, schemas, warehouse DDL
└── gold/
    ├── ddl_dimensions.sql      # Reference comments for dimension tables
    └── ddl_fact.sql            # Reference comments for fact table
```

> Gold tables are created programmatically by `build_star_schema.py`. SQL files serve as documentation and reference.

---

## `dags/`

| File | Purpose |
|------|---------|
| `olist_pipeline_dag.py` | Airflow DAG: `bronze_load` → `silver_transform` → `gold_build` |

Mounted into the Airflow container at `/opt/airflow/dags`. Project root is mounted at `/opt/olist` for ETL script execution.

---

## `notebooks/`

| Notebook | Purpose |
|----------|---------|
| `01_silver_data_profiling.ipynb` | Explore raw CSVs; document data quality issues |
| `02_gold_star_schema_profiling.ipynb` | Validate star schema and run sample analytics |
| `03_airflow_pipeline_demo.ipynb` | Orchestration concepts and DAG walkthrough |

Run with: `jupyter notebook notebooks/`

---

## `scripts/`

| Script | Purpose |
|--------|---------|
| `verify_snowflake_connection.py` | Run setup SQL + test Snowflake connectivity |
| `verify_spark_read.py` | Confirm PySpark can read the orders CSV |

---

## `docs/`

### Public documentation (portfolio / learning)

| File | Purpose |
|------|---------|
| `PROJECT_OVERVIEW.md` | Business and technical objectives |
| `ARCHITECTURE.md` | System, medallion, and deployment diagrams |
| `SETUP_GUIDE.md` | Step-by-step installation and execution |
| `LEARNING_GUIDE.md` | Beginner DW/ETL concepts |
| `DATA_MODEL.md` | Source ER and star schema reference |
| `ETL_WORKFLOW.md` | Layer-by-layer pipeline explanation |
| `PROJECT_STRUCTURE.md` | This file |

### Academic / internal documentation (preserved as-is)

| File | Purpose |
|------|---------|
| `report/final_report.md` | Full technical report with findings |
| `code_reading_guide.md` | Guided source code tour |
| `airflow_docker_guide.md` | Detailed Airflow setup and troubleshooting |
| `airflow3_compatibility_fix.md` | Airflow 3 migration notes |
| `power_bi_dashboard_guide.md` | Power BI dashboard build guide |
| `member2_snowflake_handoff.md` | Team handoff sheet |
| `architecture/gold_star_schema_diagram.md` | Exportable Mermaid ER diagrams |

---

## `dashboards/`

Intended for Power BI `.pbix` report files. Add `olist_analytics.pbix` here when available.

See `docs/power_bi_dashboard_guide.md` for build instructions.

---

## `tests/`

Reserved for automated data quality tests (e.g. row count validation). See [ROADMAP.md](../ROADMAP.md).

---

## `logs/` and `plugins/`

| Folder | Purpose |
|--------|---------|
| `logs/` | Airflow task execution logs (gitignored `*.log`) |
| `plugins/` | Custom Airflow plugins (empty by default) |

---

## Environment Files

| File | Committed | Purpose |
|------|-----------|---------|
| `.env.example` | Yes | Credential template |
| `.env` | **No** (gitignored) | Your actual Snowflake credentials |
| `.venv/` | **No** (gitignored) | Local Python virtual environment |

---

## Quick Navigation by Role

| I want to… | Go to |
|------------|-------|
| Understand the project | `README.md` |
| Set up and run | `docs/SETUP_GUIDE.md` |
| Learn DW concepts | `docs/LEARNING_GUIDE.md` |
| Read the code | `docs/code_reading_guide.md` |
| See the data model | `docs/DATA_MODEL.md` |
| Build a dashboard | `docs/power_bi_dashboard_guide.md` |
| Read the full report | `docs/report/final_report.md` |
| Contribute | `CONTRIBUTING.md` |
