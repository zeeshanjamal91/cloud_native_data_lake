# Olist Cloud Data Warehouse

A complete, educational implementation of a **cloud-native data warehouse** for Brazilian e-commerce analytics. This project demonstrates how raw CSV files become a production-inspired analytics platform using the **Medallion Architecture** (Bronze → Silver → Gold), **Apache Spark**, **Snowflake**, **Apache Airflow**, and **Power BI**.

[![Python](https://img.shields.io/badge/Python-3.12%2B-blue)](requirements.txt)
[![PySpark](https://img.shields.io/badge/PySpark-3.5%2B-orange)](etl/)
[![Snowflake](https://img.shields.io/badge/Snowflake-Cloud-29B5E8)](sql/)
[![Airflow](https://img.shields.io/badge/Airflow-3.3-017CEE)](dags/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

---

## Skills Demonstrated

| Area | What this repo shows |
|------|----------------------|
| **Data Warehousing** | Medallion layers, schema design, surrogate keys |
| **ETL Development** | Bronze ingestion, Silver cleansing, Gold modeling |
| **SQL** | Snowflake DDL, setup scripts, analytical queries |
| **Python** | Config-driven ETL, Snowflake I/O utilities |
| **Apache Spark (PySpark)** | Distributed transforms on ~100K+ order records |
| **Docker** | Custom Airflow image with Java + PySpark |
| **Apache Airflow** | DAG orchestration with task dependencies |
| **Data Modeling** | Star schema: 1 fact + 4 dimensions |
| **Business Intelligence** | Power BI dashboard design guide |
| **Analytics Engineering** | Profiling notebooks, data quality rules, lineage metadata |

---

## Business Problem

E-commerce platforms generate fragmented data across orders, customers, products, payments, and reviews. Raw CSV files are not suitable for enterprise analytics because they lack:

- Consistent data quality controls
- Standardized schemas across sources
- Optimized structures for OLAP queries
- Automated, repeatable pipeline execution

**This project solves that** by building an end-to-end pipeline that ingests the public [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), applies progressive quality improvements, models data in a star schema, orchestrates execution with Airflow, and exposes insights through Power BI.

### Key outcomes

- **~100,000 orders** and **112,650 line items** processed through three quality layers
- **8 Bronze** raw tables → **7 Silver** cleaned tables → **5 Gold** star-schema tables
- **R$ 13.6M** total revenue modeled in `FACT_SALES`
- Fully automated pipeline: `bronze_load` → `silver_transform` → `gold_build`

---

## Architecture at a Glance

```mermaid
flowchart LR
    subgraph Sources
        CSV[Olist CSV Files]
    end

    subgraph Processing
        SPARK[PySpark ETL]
        AF[Airflow 3]
    end

    subgraph Snowflake
        B[BRONZE]
        S[SILVER]
        G[GOLD Star Schema]
    end

    subgraph Consumption
        PBI[Power BI]
    end

    CSV --> SPARK
    AF --> SPARK
    SPARK --> B --> S --> G --> PBI
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for deployment diagrams and layer details.

---

## Technology Stack

| Layer | Technology | Role |
|-------|------------|------|
| Source | Olist CSV (local) | Raw multi-table e-commerce data |
| Processing | PySpark | Cleaning, joins, aggregations |
| Warehouse | Snowflake | Cloud storage and SQL analytics |
| Orchestration | Airflow 3 + Docker | Pipeline scheduling and retries |
| Visualization | Power BI Desktop | Dashboards and KPIs |
| Config | `.env` + python-dotenv | Secure credential management |

---

## Quick Start

### Prerequisites

- Python 3.12+ with Java 17 (for PySpark)
- Docker and Docker Compose (for Airflow)
- [Snowflake trial account](https://signup.snowflake.com/)
- Power BI Desktop (optional, for dashboards)

### 1. Clone and configure

```bash
git clone <your-repo-url>
cd Cloud_native_data_lakehouse
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Edit .env with your Snowflake credentials
```

### 2. Initialize Snowflake

```bash
python scripts/verify_snowflake_connection.py
```

### 3. Run the pipeline manually

```bash
python etl/bronze/load_bronze.py
python etl/silver/transform_silver.py
python etl/gold/build_star_schema.py
```

### 4. Or run via Airflow

```bash
mkdir -p logs plugins
docker compose build
docker compose up airflow-init
docker compose up -d airflow
# Open http://localhost:8080 and trigger olist_medallion_pipeline
```

Full instructions: [docs/SETUP_GUIDE.md](docs/SETUP_GUIDE.md)

---

## Project Structure

```
├── dataset/          # Olist source CSV files
├── etl/              # Bronze, Silver, Gold PySpark pipelines
├── sql/              # Snowflake setup and reference DDL
├── dags/             # Airflow DAG definitions
├── notebooks/        # Data profiling and pipeline demos
├── scripts/          # Connection verification utilities
├── docs/             # Architecture, setup, learning guides
├── dashboards/       # Power BI report files (.pbix)
├── docker-compose.yml
└── Dockerfile.airflow
```

See [docs/PROJECT_STRUCTURE.md](docs/PROJECT_STRUCTURE.md) for a complete folder reference.

---

## Gold Layer — Star Schema

**Grain:** one row per order line item (`order_id` + `order_item_id`)

| Table | Type | Rows (approx) |
|-------|------|---------------|
| `FACT_SALES` | Fact | 112,650 |
| `DIM_DATE` | Dimension | 634 |
| `DIM_CUSTOMER` | Dimension | 99,441 |
| `DIM_PRODUCT` | Dimension | 32,951 |
| `DIM_SELLER` | Dimension | 3,095 |

Diagrams and column definitions: [docs/DATA_MODEL.md](docs/DATA_MODEL.md)

---

## Learning Path

New to data warehousing? Start here:

1. [docs/LEARNING_GUIDE.md](docs/LEARNING_GUIDE.md) — concise concepts (DW, ETL, star schema)
2. [docs/ETL_WORKFLOW.md](docs/ETL_WORKFLOW.md) — how data moves through each layer
3. [notebooks/01_silver_data_profiling.ipynb](notebooks/01_silver_data_profiling.ipynb) — explore data quality before coding
4. [docs/code_reading_guide.md](docs/code_reading_guide.md) — guided tour of the source code

---

## Challenges & Lessons Learned

| Challenge | Solution |
|-----------|----------|
| Snowflake Spark connector JAR complexity | Used PySpark for transforms + pandas `PUT`/`COPY` for reliable loads |
| Multiple payments per order | Aggregated to `ORDER_PAYMENTS_AGG` in Silver to prevent revenue double-counting |
| Portuguese product categories | Joined English translation table in Silver |
| Canceled orders with NULL delivery dates | `safe_timestamp()` returns NULL instead of failing |
| Airflow 3 auth changes | SimpleAuthManager for local demo (no legacy `airflow users` CLI) |

---

## Future Improvements

See [ROADMAP.md](ROADMAP.md) for planned enhancements including data quality tests, dbt migration, CI/CD, and dashboard screenshots.

---

## Documentation Index

| Document | Description |
|----------|-------------|
| [docs/PROJECT_OVERVIEW.md](docs/PROJECT_OVERVIEW.md) | Problem, objectives, and scope |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | System and deployment architecture |
| [docs/SETUP_GUIDE.md](docs/SETUP_GUIDE.md) | Step-by-step environment setup |
| [docs/DATA_MODEL.md](docs/DATA_MODEL.md) | Star schema and source entities |
| [docs/ETL_WORKFLOW.md](docs/ETL_WORKFLOW.md) | Layer-by-layer ETL explanation |
| [docs/LEARNING_GUIDE.md](docs/LEARNING_GUIDE.md) | Beginner-friendly DW concepts |
| [docs/PROJECT_STRUCTURE.md](docs/PROJECT_STRUCTURE.md) | Folder and file reference |
| [docs/report/final_report.md](docs/report/final_report.md) | Full technical report with findings |
| [CONTRIBUTING.md](CONTRIBUTING.md) | How to contribute |

---

## Team

| Role | Contributor |
|------|-------------|
| Data Engineering | Zeeshan Jamal |
| Business Intelligence | Arfa Khalid |
| Documentation & Presentation | Ali Raza |

---

## License

This project is licensed under the [MIT License](LICENSE). The Olist dataset is subject to its own [Kaggle terms of use](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).
