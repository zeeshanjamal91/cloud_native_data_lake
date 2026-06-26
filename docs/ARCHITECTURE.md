# Architecture

This document describes the system architecture for the Olist Cloud Data Warehouse. For the Gold layer ER diagram specifically, see [architecture/gold_star_schema_diagram.md](architecture/gold_star_schema_diagram.md).

---

## High-Level Architecture

```mermaid
flowchart LR
    subgraph "Landing Zone"
        D1[orders]
        D2[customers]
        D3[products]
        D4[order_items]
        D5[order_payments]
        D6[order_reviews]
        D7[sellers]
        D8[category_translation]
    end

    subgraph "ETL Engine"
        PY[PySpark Jobs]
    end

    subgraph "Snowflake OLIST_DW"
        B[BRONZE<br/>Raw + metadata]
        S[SILVER<br/>Cleaned & typed]
        G[GOLD<br/>Star schema]
    end

    subgraph "Orchestration"
        AF[Airflow DAG]
    end

    subgraph "Analytics"
        BI[Power BI]
    end

    D1 & D2 & D3 & D4 & D5 & D6 & D7 & D8 --> PY
    AF -->|triggers| PY
    PY --> B --> S --> G --> BI
```

---

## Medallion Layers

```mermaid
flowchart TB
    subgraph BRONZE["BRONZE — Raw Ingestion"]
        B1[8 RAW_* tables]
        B2[All VARCHAR columns]
        B3[_source_file, _loaded_at metadata]
    end

    subgraph SILVER["SILVER — Cleaned & Conformed"]
        S1[7 business tables]
        S2[Parsed timestamps]
        S3[English categories]
        S4[Payment aggregation]
    end

    subgraph GOLD["GOLD — Business Model"]
        G1[4 dimension tables]
        G2[1 fact table]
        G3[Surrogate keys]
    end

    BRONZE --> SILVER --> GOLD
```

### Bronze

- **Purpose:** Preserve raw source data with minimal transformation
- **Tables:** `RAW_ORDERS`, `RAW_CUSTOMERS`, `RAW_PRODUCTS`, `RAW_ORDER_ITEMS`, `RAW_ORDER_PAYMENTS`, `RAW_ORDER_REVIEWS`, `RAW_SELLERS`, `RAW_CATEGORY_TRANSLATION`
- **Script:** `etl/bronze/load_bronze.py`

### Silver

- **Purpose:** Clean, standardize, and prepare data for modeling
- **Tables:** `ORDERS`, `CUSTOMERS`, `PRODUCTS`, `ORDER_ITEMS`, `ORDER_PAYMENTS_AGG`, `ORDER_REVIEWS`, `SELLERS`
- **Script:** `etl/silver/transform_silver.py`

### Gold

- **Purpose:** Analytics-ready star schema for BI tools
- **Tables:** `DIM_DATE`, `DIM_CUSTOMER`, `DIM_PRODUCT`, `DIM_SELLER`, `FACT_SALES`
- **Script:** `etl/gold/build_star_schema.py`

---

## End-to-End Data Flow

```mermaid
sequenceDiagram
    participant CSV as Local CSV Files
    participant AF as Airflow DAG
    participant Spark as PySpark
    participant SF as Snowflake
    participant PBI as Power BI

    AF->>Spark: bronze_load
    Spark->>CSV: Read 8 CSV files
    Spark->>SF: Load BRONZE.RAW_* tables

    AF->>Spark: silver_transform
    Spark->>SF: Read BRONZE
    Spark->>Spark: Clean, cast, aggregate
    Spark->>SF: Write SILVER tables

    AF->>Spark: gold_build
    Spark->>SF: Read SILVER
    Spark->>Spark: Build dims + fact
    Spark->>SF: Write GOLD star schema

    PBI->>SF: Query FACT_SALES + DIMs
```

---

## Deployment Architecture

```mermaid
flowchart TB
    subgraph "Developer Machine"
        VENV[Python venv]
        DOCKER[Docker Compose]
        PROJ[Project root]
    end

    subgraph "Docker Container"
        AF_C[Airflow 3.3 Standalone]
        PG[(Postgres metadata)]
    end

    subgraph "Snowflake Cloud"
        WH[COMPUTE_WH X-SMALL]
        DB[(OLIST_DW)]
    end

    VENV --> PROJ
    DOCKER --> AF_C
    AF_C --> PG
    PROJ -->|volume mount /opt/olist| AF_C
    AF_C -->|PySpark ETL| DB
    WH --> DB
```

### Key deployment decisions

| Decision | Rationale |
|----------|-----------|
| Local PySpark (`local[*]`) | Dataset fits in memory; no cluster needed for learning |
| Snowflake trial | Cloud warehouse experience without infrastructure management |
| Airflow in Docker | Isolated orchestration environment with Postgres metadata |
| PUT + COPY load pattern | Avoids Spark-Snowflake JAR setup complexity |
| Manual DAG trigger | Safer for demos; change `schedule` to `@daily` for automation |

---

## Component Reference

| Component | File(s) | Responsibility |
|-----------|---------|----------------|
| Configuration | `etl/config.py`, `.env` | Paths, credentials, table mappings |
| Spark session | `etl/utils/spark_session.py` | Local Spark initialization |
| Snowflake I/O | `etl/utils/snowflake_io.py` | Read/write via connector |
| Schema setup | `sql/setup/01_create_schemas.sql` | Database and warehouse DDL |
| Orchestration | `dags/olist_pipeline_dag.py` | Task dependencies |
| Container | `Dockerfile.airflow`, `docker-compose.yml` | Airflow + Java + PySpark |

---

## Security Notes

- Credentials live in `.env` (gitignored)
- Airflow uses `SIMPLE_AUTH_MANAGER_ALL_ADMINS=True` — **local demo only**
- Do not expose Snowflake credentials in issues or pull requests
- Use X-SMALL warehouse with auto-suspend to control trial costs
