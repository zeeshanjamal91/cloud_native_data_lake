# Setup Guide

Step-by-step instructions to run the Olist data warehouse pipeline on your machine.

**Estimated time:** 45–90 minutes (first run, including Snowflake account setup)

---

## Prerequisites

| Requirement | Version | Verify |
|-------------|---------|--------|
| Python | 3.12+ | `python --version` |
| Java | 17+ | `java -version` |
| Docker | Latest | `docker --version` |
| Docker Compose | v2+ | `docker compose version` |
| Git | Any | `git --version` |

Optional:

- **Power BI Desktop** — for dashboard development
- **Snowflake account** — [free trial](https://signup.snowflake.com/)

---

## Step 1 — Clone the repository

```bash
git clone <your-repo-url>
cd Cloud_native_data_lakehouse
```

---

## Step 2 — Python environment

```bash
python -m venv .venv
source .venv/bin/activate        # Linux/macOS
# .venv\Scripts\activate         # Windows

pip install -r requirements.txt
```

---

## Step 3 — Snowflake configuration

### 3a. Create a trial account

1. Sign up at [signup.snowflake.com](https://signup.snowflake.com/)
2. Note your account identifier (e.g. `xy12345.us-east-1`)

### 3b. Configure credentials

```bash
cp .env.example .env
```

Edit `.env`:

```env
SNOWFLAKE_ACCOUNT=your_account.region
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=OLIST_DW
SNOWFLAKE_ROLE=ACCOUNTADMIN
```

### 3c. Initialize database and schemas

```bash
python scripts/verify_snowflake_connection.py
```

**Expected output:** `SUCCESS: Snowflake is configured and reachable from Python.`

This runs `sql/setup/01_create_schemas.sql` which creates:

- Database `OLIST_DW`
- Schemas `BRONZE`, `SILVER`, `GOLD`
- Warehouse `COMPUTE_WH` (X-SMALL, auto-suspend 60s)

---

## Step 4 — Verify Spark can read data

```bash
python scripts/verify_spark_read.py
```

**Expected:** Row count of ~99,441 for orders CSV.

---

## Step 5 — Run the ETL pipeline

Run each layer in order:

```bash
python etl/bronze/load_bronze.py
python etl/silver/transform_silver.py
python etl/gold/build_star_schema.py
```

### Verify in Snowflake

```sql
ALTER WAREHOUSE COMPUTE_WH RESUME;

SELECT 'BRONZE' AS layer, COUNT(*) AS cnt FROM BRONZE.RAW_ORDERS
UNION ALL SELECT 'SILVER', COUNT(*) FROM SILVER.ORDERS
UNION ALL SELECT 'GOLD', COUNT(*) FROM GOLD.FACT_SALES;
```

Expected Gold fact count: **112,650**

---

## Step 6 — Run with Apache Airflow (optional)

### 6a. Prepare folders

```bash
mkdir -p logs plugins
```

### 6b. Build and start

```bash
docker compose build
docker compose up airflow-init
docker compose up -d airflow
```

### 6c. Trigger the DAG

1. Open [http://localhost:8080](http://localhost:8080)
2. Find `olist_medallion_pipeline`
3. Click the play button to trigger

The DAG runs: `bronze_load` → `silver_transform` → `gold_build`

For troubleshooting, see the existing [airflow_docker_guide.md](airflow_docker_guide.md).

---

## Step 7 — Explore with notebooks

```bash
source .venv/bin/activate
jupyter notebook notebooks/
```

Recommended order:

1. `01_silver_data_profiling.ipynb` — raw data quality
2. `02_gold_star_schema_profiling.ipynb` — star schema validation
3. `03_airflow_pipeline_demo.ipynb` — orchestration overview

---

## Step 8 — Connect Power BI (optional)

See [power_bi_dashboard_guide.md](power_bi_dashboard_guide.md) for dashboard setup.

Connect to Snowflake schema `GOLD` and load the five star-schema tables.

---

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `Missing values in .env` | Copy `.env.example` and fill all Snowflake fields |
| Java not found | Install OpenJDK 17; set `JAVA_HOME` |
| Docker build fails | Ensure Docker daemon is running; retry `docker compose build` |
| Snowflake connection timeout | Resume warehouse: `ALTER WAREHOUSE COMPUTE_WH RESUME` |
| Row count mismatch in Bronze | Normal for multiline CSV fields; check Snowflake count matches PySpark count |
| Airflow task fails | Check logs in `logs/` or Airflow UI task log |

---

## Cost control (Snowflake trial)

```sql
ALTER WAREHOUSE COMPUTE_WH SET WAREHOUSE_SIZE = 'X-SMALL';
ALTER WAREHOUSE COMPUTE_WH SET AUTO_SUSPEND = 60;
ALTER WAREHOUSE COMPUTE_WH SUSPEND;
```

Always suspend the warehouse when not actively loading or querying.
