# Olist Data Lakehouse — 24-Hour Execution Plan

> **Deadline:** Tomorrow  
> **Mode:** Rapid delivery — working pipeline first, polish second  
> **Owner of this plan:** Member 3 (implementation) with AI technical partner  
> **Status tracker:** Update checkboxes as tasks complete

---

## 1. Project Objective

Build a **production-inspired Cloud Data Warehouse** for Brazilian E-Commerce (Olist) analytics using:

| Layer | Technology | Purpose |
|-------|------------|---------|
| Bronze | PySpark → Snowflake | Raw ingestion, preserve lineage |
| Silver | PySpark | Clean, standardize, join-ready tables |
| Gold | Snowflake SQL | Star schema for BI |
| Orchestration | Apache Airflow (Docker) | Schedule bronze → silver → gold |
| Visualization | Power BI | Dashboards on gold layer |

**What "success" looks like tomorrow:**
- Pipeline runs end-to-end (manually or via Airflow DAG)
- Snowflake contains BRONZE, SILVER, and GOLD schemas with real data
- At least one star-schema fact table + 3 dimension tables
- Power BI dashboard connected to Snowflake (or import from exported data as backup)
- Written report + slides + data dictionary ready for submission
- Live demo script rehearsed

---

## 2. Deliverables

### Must submit (non-negotiable)

| # | Deliverable | Owner | Format |
|---|-------------|-------|--------|
| D1 | Bronze/Silver/Gold pipeline | Member 3 | Python scripts in `etl/` |
| D2 | Airflow DAG | Member 3 | `dags/olist_pipeline_dag.py` |
| D3 | Snowflake data model (star schema) | Member 3 | SQL in `sql/gold/` |
| D4 | Power BI dashboard | Member 2 | `dashboards/olist_analytics.pbix` |
| D5 | Project report | Member 1 | `docs/report/final_report.md` or PDF |
| D6 | Presentation slides | Member 1 | `docs/presentation/slides.pptx` or PDF |
| D7 | Data dictionary / catalog | Member 1 (+ Member 3 fills technical columns) | `docs/data_dictionary/master_dictionary.xlsx` or `.md` |
| D8 | README with setup & run instructions | Member 3 (+ AI drafts content) | `README.md` |
| D9 | Architecture diagram | Member 1 | `docs/architecture/architecture_diagram.png` |

### Nice-to-have (only if time remains)

- Automated data quality tests (`tests/test_row_counts.py`)
- Snowflake views for simplified Power BI modeling
- GitHub repository (explicitly **not required** for now)

---

## 3. Team Member Responsibilities

### Member 3 (You) — Technical Lead & Implementation

**Hours 0–14 (critical path):**
- Environment setup (venv, Snowflake account, Docker Airflow)
- All PySpark ETL scripts (bronze, silver, gold)
- Snowflake DDL and loads
- Airflow DAG wiring
- Hand off Snowflake credentials + table list to Member 2
- Draft technical sections for report (AI-assisted)

**Hours 14–20:**
- Fix bugs from Member 2's Power BI connection issues
- Run full pipeline for demo
- Verify row counts and sample queries

**Hours 20–24:**
- Support demo dry-run
- Final README polish

### Member 2 — Power BI & Visualization

**Starts after Hour ~10** (when GOLD tables exist, or SILVER as fallback)

**Hours 10–18:**
- Install/configure Power BI Desktop
- Connect to Snowflake `GOLD` schema
- Build 4–5 visuals (revenue trend, top categories, sales by state, payment mix, review score KPI)
- Export dashboard PDF as backup

**Hours 18–22:**
- Demo walkthrough practice (5 min section)
- Provide screenshots for report

**Blocked until:** Member 3 confirms `GOLD.FACT_SALES` + dimensions are loaded

### Member 1 — Documentation & Presentation

**Starts Hour 0 in parallel** (does not block pipeline)

**Hours 0–12:**
- Report outline + architecture diagram (v1 from template)
- Data dictionary template (Excel/Google Sheet)
- Slide deck skeleton (title, team, agenda, architecture, pipeline, results, Q&A)

**Hours 12–20:**
- Fill report sections as Member 3 completes each layer
- Finalize data dictionary from Member 3's column list
- Polish slides with screenshots from Member 2

**Hours 20–24:**
- Final report PDF
- Print/submit checklist
- Viva Q&A sheet

---

## 4. Required Software & Tools

| Tool | Status | Action needed |
|------|--------|---------------|
| Python 3.12+ | ✅ Available | Create venv in project root |
| Java (for Spark) | ✅ Available | Use existing `/opt/spark` |
| PySpark | ✅ Working | Verify with one CSV read |
| Docker | ✅ Installed | Run Airflow via compose |
| Snowflake | ⬜ Create account | [signup.snowflake.com](https://signup.snowflake.com/) — do in Hour 1 |
| Snowflake Spark connector JARs | ⬜ Download | Or use CSV → Snowflake `PUT`/`COPY` fallback |
| Power BI Desktop | Member 2 | Free install |
| draw.io / Lucidchart | Member 1 | For architecture diagram |
| Word/Google Docs | Member 1 | Report |

### Python packages (`requirements.txt`)

```
pyspark
snowflake-connector-python
python-dotenv
pandas
```

### Snowflake settings (cost control)

```sql
CREATE WAREHOUSE COMPUTE_WH
  WAREHOUSE_SIZE = 'X-SMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE;
```

---

## 5. Folder Structure

Create this structure at project root (`PBL/`):

```
PBL/
├── README.md
├── project_execution_plan.md          ← this file
├── requirements.txt
├── .env                               ← Snowflake creds (DO NOT SHARE PUBLICLY)
├── .env.example
├── .gitignore
│
├── dataset/                           ← already exists (9 CSV files)
│   ├── olist_orders_dataset.csv
│   ├── olist_customers_dataset.csv
│   ├── olist_products_dataset.csv
│   ├── olist_order_items_dataset.csv
│   ├── olist_order_payments_dataset.csv
│   ├── olist_order_reviews_dataset.csv
│   ├── olist_sellers_dataset.csv
│   ├── olist_geolocation_dataset.csv
│   └── product_category_name_translation.csv
│
├── docker-compose.yml                 ← Airflow
│
├── dags/
│   └── olist_pipeline_dag.py
│
├── etl/
│   ├── config.py
│   ├── utils/
│   │   ├── spark_session.py
│   │   └── snowflake_io.py
│   ├── bronze/
│   │   └── load_bronze.py
│   ├── silver/
│   │   └── transform_silver.py
│   └── gold/
│       └── build_star_schema.py
│
├── sql/
│   ├── setup/
│   │   └── 01_create_schemas.sql
│   └── gold/
│       ├── ddl_dimensions.sql
│       └── ddl_fact.sql
│
├── docs/
│   ├── architecture/
│   │   └── architecture_diagram.png
│   ├── data_dictionary/
│   │   └── master_data_dictionary.md
│   ├── report/
│   │   └── final_report.md
│   ├── presentation/
│   │   └── slides_outline.md
│   └── runbook.md
│
├── dashboards/
│   └── olist_analytics.pbix           ← Member 2
│
└── logs/                              ← pipeline run logs
```

---

## 6. Development Sequence (24-Hour Timeline)

> **Assumption:** Work starts now; submission in ~24 hours.  
> Adjust hour numbers to your actual start time.

### Phase A — Foundation (Hours 0–2) — Member 3

| Task | Time | Output |
|------|------|--------|
| A1. Create folder structure + venv + `requirements.txt` | 30 min | Folders exist, `pip install` done |
| A2. Create Snowflake trial account + run setup SQL | 45 min | DB `OLIST_DW`, schemas BRONZE/SILVER/GOLD |
| A3. Verify PySpark reads `olist_orders_dataset.csv` | 15 min | `count()` = 99441 |
| A4. Create `.env` with Snowflake credentials | 15 min | Connection test passes |
| A5. Member 1 starts report outline + diagram template | parallel | `docs/report/` draft exists |

**Gate:** Snowflake `SELECT CURRENT_VERSION()` works from Python.

---

### Phase B — Bronze Layer (Hours 2–5) — Member 3

| Task | Time | Output |
|------|------|--------|
| B1. Write `etl/config.py` + `spark_session.py` | 30 min | Reusable config |
| B2. Write `load_bronze.py` — load all 9 CSVs | 90 min | 9 tables in `BRONZE` schema |
| B3. Verify row counts vs CSV | 30 min | Counts match (±0) |

**Gate:** `SELECT COUNT(*) FROM BRONZE.RAW_ORDERS` ≈ 99441

**Skip:** S3/GCS landing zone, Delta Lake, geolocation table (optional — see Section 8)

---

### Phase C — Silver Layer (Hours 5–9) — Member 3

| Task | Time | Output |
|------|------|--------|
| C1. `transform_silver.py` — cast timestamps, trim text | 2 hr | `SILVER.ORDERS`, `SILVER.CUSTOMERS`, etc. |
| C2. Join category translation (Portuguese → English) | 30 min | `SILVER.PRODUCTS` with English category |
| C3. Aggregate payments per order | 30 min | `SILVER.ORDER_PAYMENTS_AGG` |
| C4. Row count + orphan checks | 30 min | No orphan order_items |

**Gate:** Silver tables queryable; Member 1 can document columns

---

### Phase D — Gold Layer (Hours 9–12) — Member 3

| Task | Time | Output |
|------|------|--------|
| D1. `ddl_dimensions.sql` — DIM_DATE, DIM_CUSTOMER, DIM_PRODUCT, DIM_SELLER | 1 hr | 4 dimension tables |
| D2. `ddl_fact.sql` + `build_star_schema.py` — FACT_SALES | 1.5 hr | Star schema complete |
| D3. Sanity query: total revenue | 30 min | Reasonable total (~$1M–$5M range) |

**Gate:** ⭐ **UNBLOCK MEMBER 2** — send Snowflake connection details + table names

---

### Phase E — Airflow (Hours 12–14) — Member 3

| Task | Time | Output |
|------|------|--------|
| E1. `docker-compose.yml` for Airflow | 45 min | UI at `localhost:8080` |
| E2. `olist_pipeline_dag.py` — bronze → silver → gold | 60 min | DAG runs green |
| E3. Screenshot successful DAG run | 15 min | For report/slides |

**Simplification:** DAG calls Python scripts via `BashOperator`; no Spark-on-K8s.

---

### Phase F — Power BI (Hours 10–18) — Member 2

| Task | Time | Output |
|------|------|--------|
| F1. Connect Power BI to Snowflake GOLD | 1 hr | Connection works |
| F2. Build data model (star relationships) | 1 hr | Relationships set |
| F3. Create 4–5 visuals + KPIs | 3 hr | `.pbix` file |
| F4. Export PDF backup + screenshots | 30 min | Fallback for demo |

**Fallback if Snowflake connection fails:** Member 3 exports `GOLD` tables to CSV → Member 2 uses Import mode.

---

### Phase G — Documentation (Hours 6–22) — Member 1 (+ AI drafts)

| Task | Time | Output |
|------|------|--------|
| G1. Architecture diagram (Medallion + tools) | 2 hr | PNG in `docs/architecture/` |
| G2. Data dictionary (all gold tables) | 2 hr | Markdown or Excel |
| G3. Report: intro, architecture, implementation, results | 4 hr | 12–18 pages |
| G4. Slides: 12–15 slides | 2 hr | PPT/PDF |
| G5. Viva Q&A sheet | 1 hr | `docs/viva_qa.md` |

**AI provides:** README, runbook, report technical sections, diagram Mermaid source

---

### Phase H — Integration & Submission (Hours 22–24) — All

| Task | Time | Output |
|------|------|--------|
| H1. Full pipeline run + demo dry-run | 45 min | No errors |
| H2. Final report/slides merge | 45 min | PDFs ready |
| H3. Submission package assembly | 30 min | Zip folder or LMS upload |

---

## 7. Critical Path

```
Snowflake account
    → Bronze load (9 tables, skip geolocation)
        → Silver transform (7 tables)
            → Gold star schema (FACT + 4 DIMs)
                → Airflow DAG (screenshot)
                    → Power BI dashboard
                        → Report + Slides
                            → Demo
```

**Single blocker:** Nothing else can be real until **Gold tables exist** (~Hour 12).

**Parallel work (does not block critical path):**
- Member 1: report, slides, dictionary template from Hour 0
- Member 1: architecture diagram from Hour 2

---

## 8. What Can Be Skipped

| Item | Skip? | Impact on grade |
|------|-------|-----------------|
| S3 / GCS landing zone | ✅ Skip | None — local CSVs are fine |
| Delta Lake | ✅ Skip | None — Snowflake tables suffice |
| `geolocation` table (1M rows) | ✅ Skip | Low — use customer/seller state instead |
| `order_reviews` in gold fact | ⚠️ Optional | Low — add `review_score` only if time |
| GitHub repository | ✅ Skip | None per your instructions |
| Automated unit tests | ✅ Skip | Low |
| SCD Type 2 dimensions | ✅ Skip | None — Type 1 is fine |
| Real-time alerting | ✅ Skip | None — Airflow retry is enough |
| 9 dimensions | ✅ Skip | Use 4 dims + 1 fact |
| Kubernetes / cloud VMs | ✅ Skip | Local + Snowflake trial |

---

## 9. What Must Be Completed

| Requirement | Evidence |
|-------------|----------|
| Medallion architecture (Bronze/Silver/Gold) | 3 schemas in Snowflake with data |
| Apache Spark (PySpark) processing | `etl/bronze/` and `etl/silver/` scripts |
| Snowflake storage & gold model | `sql/gold/` + query results |
| Star schema | `FACT_SALES` + `DIM_DATE`, `DIM_CUSTOMER`, `DIM_PRODUCT`, `DIM_SELLER` |
| Surrogate keys | `*_key` columns on dimensions |
| Apache Airflow orchestration | DAG file + screenshot of successful run |
| Power BI dashboard | `.pbix` or PDF export |
| Data catalog | Data dictionary document |
| Written report | PDF/Markdown |
| Presentation | Slides PDF/PPT |

---

## 10. Estimated Time Per Task (Member 3 focus)

| Task ID | Task | Est. time |
|---------|------|-----------|
| T01 | Folder structure + venv | 30 min |
| T02 | Snowflake setup | 45 min |
| T03 | Spark connectivity test | 15 min |
| T04 | `config.py` + utilities | 45 min |
| T05 | Bronze load (9 tables) | 2 hr |
| T06 | Silver transforms | 3 hr |
| T07 | Gold star schema | 2.5 hr |
| T08 | Airflow Docker + DAG | 2 hr |
| T09 | README + runbook (AI draft, you verify) | 45 min |
| T10 | Bug fixes / integration | 1.5 hr |
| **Total Member 3** | | **~13–14 hr** |

---

## 11. Submission Checklist

### Technical package
- [ ] `README.md` — how to install, configure `.env`, run pipeline
- [ ] `requirements.txt`
- [ ] `.env.example` (no real passwords)
- [ ] `etl/bronze/load_bronze.py`
- [ ] `etl/silver/transform_silver.py`
- [ ] `etl/gold/build_star_schema.py`
- [ ] `sql/setup/01_create_schemas.sql`
- [ ] `sql/gold/ddl_dimensions.sql`
- [ ] `sql/gold/ddl_fact.sql`
- [ ] `dags/olist_pipeline_dag.py`
- [ ] `docker-compose.yml`
- [ ] Screenshot: Airflow DAG success
- [ ] Screenshot: Snowflake schemas with row counts

### Analytics package
- [ ] `dashboards/olist_analytics.pbix`
- [ ] Dashboard PDF export (backup)

### Documentation package
- [ ] `docs/report/final_report.pdf`
- [ ] `docs/presentation/slides.pdf`
- [ ] `docs/data_dictionary/master_data_dictionary.md` (or .xlsx)
- [ ] `docs/architecture/architecture_diagram.png`
- [ ] `docs/runbook.md`

### Team
- [ ] Team contribution page in report
- [ ] All member names on slides

---

## 12. Demo Checklist (15–20 min presentation)

### 30 minutes before demo
- [ ] Snowflake warehouse resumed (or `ALTER WAREHOUSE COMPUTE_WH RESUME`)
- [ ] Docker Airflow running: `docker compose up -d`
- [ ] Power BI file opens locally
- [ ] Backup screenshots folder open

### Demo script (suggested order)

| Min | Who | What to show |
|-----|-----|--------------|
| 0–2 | Member 1 | Problem statement + architecture diagram |
| 2–5 | Member 3 | Project folder structure; explain Medallion layers |
| 5–8 | Member 3 | Snowflake: show BRONZE → SILVER → GOLD schemas |
| 8–11 | Member 3 | Airflow UI: DAG graph + successful run log |
| 11–16 | Member 2 | Power BI: 4–5 visuals, filter by state/category |
| 16–18 | Member 1 | Key findings + limitations |
| 18–20 | All | Q&A |

### Sample live queries (Member 3 backup)

```sql
-- Row counts per layer
SELECT 'BRONZE' AS layer, COUNT(*) AS cnt FROM BRONZE.RAW_ORDERS
UNION ALL
SELECT 'SILVER', COUNT(*) FROM SILVER.ORDERS
UNION ALL
SELECT 'GOLD', COUNT(*) FROM GOLD.FACT_SALES;

-- Revenue by state
SELECT d.customer_state, SUM(f.price) AS revenue
FROM GOLD.FACT_SALES f
JOIN GOLD.DIM_CUSTOMER d ON f.customer_key = d.customer_key
GROUP BY 1 ORDER BY 2 DESC LIMIT 5;
```

---

## 13. Risk Mitigation Plan

| Risk | Likelihood | Mitigation |
|------|------------|------------|
| Snowflake Spark connector JAR issues | High | **Fallback:** write Parquet/CSV locally → Snowflake `PUT` + `COPY INTO` via `snowflake-connector-python` |
| Airflow Docker won't start | Medium | **Fallback:** run scripts manually in order; screenshot terminal output; DAG file still submitted |
| Power BI can't connect to Snowflake | Medium | **Fallback:** Member 3 exports GOLD tables to CSV; Import mode in PBI |
| Snowflake trial quota exhausted | Low | Use X-SMALL warehouse; suspend immediately after loads |
| Java/Spark version mismatch | Medium | Use local `spark-submit` with explicit `--driver-memory 2g` |
| Time runs out before gold | High | **Minimum viable:** Bronze + Silver in Snowflake + star schema SQL only on Silver (skip Airflow if needed) |
| Member 2 blocked | High | Unblock at Hour 10 with CSV export even if gold isn't final |
| Demo WiFi failure | Medium | Offline PBI import + screenshots |

### Minimum viable submission (if only 6 hours left)

1. Bronze + Silver in Snowflake (Spark scripts)
2. Gold star schema (SQL only)
3. Power BI on exported CSV
4. Short report + 8 slides
5. Skip Airflow OR include DAG file without live run

---

## 14. Task Tracker

### Member 3 — Implementation

| ID | Task | Status |
|----|------|--------|
| M3-01 | Folder structure + venv | ✅ Done (Python 3.14.6) |
| M3-02 | Snowflake account + schemas | ✅ Done (OLIST_DW + BRONZE/SILVER/GOLD) |
| M3-03 | PySpark read test | ✅ Done (99,441 rows) |
| M3-04 | Bronze load | ✅ Done (8 tables in BRONZE) |
| M3-05 | Silver transform | ✅ Done (7 tables in SILVER) |
| M3-06 | Gold star schema | ✅ Done (5 tables in GOLD) |
| M3-07 | Airflow DAG | ✅ Done — see docs/airflow_docker_guide.md |
| M3-08 | README + runbook | ⬜ Not started |
| M3-09 | Handoff to Member 2 | ⬜ Not started |
| M3-10 | Demo dry-run | ⬜ Not started |

### Member 2 — Power BI

| ID | Task | Status |
|----|------|--------|
| M2-01 | PBI Desktop ready | ⬜ Not started |
| M2-02 | Connect to Snowflake / CSV | ⬜ Not started |
| M2-03 | Dashboard built | ⬜ Not started |
| M2-04 | Screenshots for report | ⬜ Not started |

### Member 1 — Docs & Presentation

| ID | Task | Status |
|----|------|--------|
| M1-01 | Report outline | ⬜ Not started |
| M1-02 | Architecture diagram | ⬜ Not started |
| M1-03 | Data dictionary | ⬜ Not started |
| M1-04 | Final report | ⬜ Not started |
| M1-05 | Slides | ⬜ Not started |
| M1-06 | Viva Q&A sheet | ⬜ Not started |

---

## 15. Gold Layer Design (Locked for Implementation)

**Grain:** One row per order line item (`order_id` + `order_item_id`)

| Table | Key columns |
|-------|-------------|
| `GOLD.DIM_DATE` | `date_key`, `full_date`, `year`, `month`, `quarter` |
| `GOLD.DIM_CUSTOMER` | `customer_key`, `customer_id`, `customer_city`, `customer_state` |
| `GOLD.DIM_PRODUCT` | `product_key`, `product_id`, `category_english`, `weight_g` |
| `GOLD.DIM_SELLER` | `seller_key`, `seller_id`, `seller_city`, `seller_state` |
| `GOLD.FACT_SALES` | `date_key`, `customer_key`, `product_key`, `seller_key`, `order_id`, `order_item_id`, `price`, `freight_value` |

---

## 16. Next Step (Step 2 — awaiting your confirmation)

When you confirm, **Step 2** will be:

> **Create project folder structure, Python virtual environment, `requirements.txt`, `.env.example`, and verify PySpark reads the Olist orders CSV.**

We will not proceed until you reply **"confirmed"** or **"continue to Step 2"**.

---

*Document version: 1.0 — Generated for 24-hour sprint execution*
