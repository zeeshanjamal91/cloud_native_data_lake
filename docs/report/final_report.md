# Cloud-Native Data Lakehouse for E-Commerce Analytics

## Brazilian Olist Dataset — Final Project Report & Presentation Guide

**Course:** Data Warehousing & Business Intelligence  
**Project Type:** Semester Project (PBL)  
**Dataset:** Olist Brazilian E-Commerce (Kaggle)  
**Architecture:** Medallion (Bronze / Silver / Gold) on Snowflake  

---


| Role                         | Team Member   | Contribution                              |
| ---------------------------- | ------------- | ----------------------------------------- |
| Documentation & Presentation | Ali Raza      | Report, slides, diagrams, data dictionary |
| Business Intelligence        | Arfa Khalid   | Power BI dashboards, KPIs, demo narrative |
| Data Engineering             | Zeeshan Jamal | PySpark ETL, Snowflake, Airflow, pipeline |


---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Introduction & Problem Statement](#2-introduction--problem-statement)
3. [Project Objectives](#3-project-objectives)
4. [Technology Stack](#4-technology-stack)
5. [System Architecture](#5-system-architecture)
6. [Data Sources & Understanding](#6-data-sources--understanding)
7. [Medallion Architecture Implementation](#7-medallion-architecture-implementation)
8. [Gold Layer — Star Schema](#8-gold-layer--star-schema)
9. [Orchestration with Apache Airflow](#9-orchestration-with-apache-airflow)
10. [Business Intelligence Layer](#10-business-intelligence-layer)
11. [Results & Key Findings](#11-results--key-findings)
12. [Challenges & Solutions](#12-challenges--solutions)
13. [Limitations & Future Work](#13-limitations--future-work)
14. [Conclusion](#14-conclusion)
15. [References](#15-references)
16. [Appendix — Presentation Outline](#16-appendix--presentation-outline)

---

## 1. Executive Summary

This project implements a **production-inspired cloud data warehouse** for analyzing Brazilian e-commerce transactions from the **Olist** public dataset. The solution follows the **Medallion Architecture** pattern, processing approximately **100,000 orders** and **112,000 order line items** through three quality layers stored in **Snowflake**, orchestrated by **Apache Airflow 3**, and visualized in **Power BI**.

**Key outcomes:**

- End-to-end automated pipeline: Bronze → Silver → Gold
- **8 raw source tables** ingested; **7 silver tables** cleaned; **5 gold tables** (star schema)
- Total revenue in fact table: **R$ 13,591,643.70**
- Interactive dashboards for revenue trends, product categories, customer geography, and reviews

---

## 2. Introduction & Problem Statement

### 2.1 Background

E-commerce platforms generate large volumes of fragmented data across orders, customers, products, payments, and reviews. Raw CSV files are unsuitable for enterprise analytics because they lack:

- Data quality controls
- Consistent schemas
- Historical lineage
- Optimized query structures for BI tools

### 2.2 Problem Statement

Design and implement a scalable data pipeline that:

1. Ingests multi-table e-commerce data reliably
2. Applies progressive data quality improvements
3. Models data for OLAP analytics (star schema)
4. Automates execution with orchestration
5. Delivers actionable insights via dashboards

### 2.3 Why Olist?

The Olist dataset is a real-world, multi-table relational dataset widely used in data engineering education. It mirrors actual e-commerce complexity: multiple payments per order, Portuguese product categories, missing delivery dates for canceled orders, and multiline review text.

---

## 3. Project Objectives


| #   | Objective                                             | Status       |
| --- | ----------------------------------------------------- | ------------ |
| O1  | Implement Medallion architecture (Bronze/Silver/Gold) | ✅            |
| O2  | Process data with Apache Spark (PySpark)              | ✅            |
| O3  | Store and model data in Snowflake                     | ✅            |
| O4  | Build star schema with surrogate keys                 | ✅            |
| O5  | Orchestrate pipeline with Apache Airflow              | ✅            |
| O6  | Create Power BI dashboards                            | ✅ (Member 2) |
| O7  | Document data catalog and architecture                | ✅ (Member 1) |


---

## 4. Technology Stack

```mermaid
flowchart TB
    subgraph Sources
        CSV[Olist CSV Files<br/>8 tables]
    end

    subgraph Processing
        SPARK[Apache Spark<br/>PySpark 4.x]
        AIRFLOW[Apache Airflow 3.3<br/>Docker]
    end

    subgraph Storage
        SF[(Snowflake Cloud<br/>OLIST_DW)]
        BRONZE[BRONZE Schema]
        SILVER[SILVER Schema]
        GOLD[GOLD Schema]
    end

    subgraph Consumption
        PBI[Power BI Desktop]
        USERS[Business Users]
    end

    CSV --> SPARK
    AIRFLOW --> SPARK
    SPARK --> BRONZE
    BRONZE --> SILVER
    SILVER --> GOLD
    SF --- BRONZE
    SF --- SILVER
    SF --- GOLD
    GOLD --> PBI
    PBI --> USERS
```




| Layer         | Technology               | Role                                    |
| ------------- | ------------------------ | --------------------------------------- |
| Source        | Olist CSV (local)        | Raw data landing                        |
| Processing    | PySpark                  | Distributed transforms, cleaning, joins |
| Warehouse     | Snowflake                | Cloud storage, schemas, SQL analytics   |
| Orchestration | Airflow 3 + Docker       | Task scheduling, dependencies, retries  |
| Visualization | Power BI                 | Dashboards, DAX measures                |
| Language      | Python 3.14, SQL         | ETL logic and data modeling             |
| Config        | `.env` + `python-dotenv` | Secure credential management            |


---

## 5. System Architecture

### 5.1 High-Level Architecture

```mermaid
flowchart LR
    subgraph "Landing Zone"
        D1[olist_orders]
        D2[olist_customers]
        D3[olist_products]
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
        B[BRONZE<br/>Raw VARCHAR + metadata]
        S[SILVER<br/>Cleaned & typed]
        G[GOLD<br/>Star Schema]
    end

    subgraph "Orchestration"
        AF[Airflow DAG<br/>olist_medallion_pipeline]
    end

    subgraph "Analytics"
        BI[Power BI]
    end

    D1 & D2 & D3 & D4 & D5 & D6 & D7 & D8 --> PY
    AF -->|triggers| PY
    PY --> B --> S --> G --> BI
```



### 5.2 End-to-End Data Flow (Sequence)

```mermaid
sequenceDiagram
    participant CSV as Local CSV Files
    participant AF as Airflow DAG
    participant Spark as PySpark
    participant SF as Snowflake
    participant PBI as Power BI

    AF->>Spark: bronze_load task
    Spark->>CSV: Read 8 CSV files
    Spark->>SF: Load BRONZE.RAW_* tables
    Note over SF: Add _source_file, _loaded_at

    AF->>Spark: silver_transform task
    Spark->>SF: Read BRONZE tables
    Spark->>Spark: Clean, cast, aggregate payments
    Spark->>SF: Write SILVER tables

    AF->>Spark: gold_build task
    Spark->>SF: Read SILVER tables
    Spark->>Spark: Build dims + fact (surrogate keys)
    Spark->>SF: Write GOLD star schema

    PBI->>SF: Query GOLD.FACT_SALES + DIMs
    PBI->>PBI: Render dashboards
```



### 5.3 Deployment Architecture (Local + Cloud)

```mermaid
flowchart TB
    subgraph "Developer Machine"
        VENV[Python 3.14 venv]
        DOCKER[Docker Compose]
        PROJ[Project /opt/olist]
        DAGS[dags/olist_pipeline_dag.py]
    end

    subgraph "Docker Container"
        AF_C[Airflow 3.3 Standalone]
        PG[(Postgres<br/>Airflow metadata)]
    end

    subgraph "Snowflake Cloud"
        WH[COMPUTE_WH<br/>X-SMALL]
        DB[(OLIST_DW)]
    end

    VENV --> PROJ
    DOCKER --> AF_C
    AF_C --> PG
    DAGS --> AF_C
    PROJ -->|mounted volume| AF_C
    AF_C -->|PySpark ETL| DB
    WH --> DB
```



---

## 6. Data Sources & Understanding

### 6.1 Source Tables


| CSV File                                | Business Entity | Rows (approx) | Used In                |
| --------------------------------------- | --------------- | ------------- | ---------------------- |
| `olist_orders_dataset.csv`              | Orders          | 99,441        | Bronze → Silver → Gold |
| `olist_customers_dataset.csv`           | Customers       | 99,441        | Bronze → Silver → Gold |
| `olist_products_dataset.csv`            | Products        | 32,951        | Bronze → Silver → Gold |
| `olist_order_items_dataset.csv`         | Line items      | 112,650       | Bronze → Silver → Gold |
| `olist_order_payments_dataset.csv`      | Payments        | 103,886       | Bronze → Silver        |
| `olist_order_reviews_dataset.csv`       | Reviews         | 104,162       | Bronze → Silver        |
| `olist_sellers_dataset.csv`             | Sellers         | 3,095         | Bronze → Silver → Gold |
| `product_category_name_translation.csv` | Categories      | 71            | Bronze → Silver        |
| `olist_geolocation_dataset.csv`         | Geolocation     | 1,000,000+    | **Skipped**            |


> **Design decision:** Geolocation was excluded to reduce pipeline complexity; customer and seller state fields provide sufficient geographic analytics.

### 6.2 Entity Relationship (Source Data)

```mermaid
erDiagram
    ORDERS ||--o{ ORDER_ITEMS : contains
    ORDERS ||--|| CUSTOMERS : placed_by
    ORDERS ||--o{ ORDER_PAYMENTS : paid_by
    ORDERS ||--o| ORDER_REVIEWS : reviewed_by
    ORDER_ITEMS }o--|| PRODUCTS : includes
    ORDER_ITEMS }o--|| SELLERS : sold_by
    PRODUCTS }o--o| CATEGORY_TRANSLATION : translates

    ORDERS {
        string order_id PK
        string customer_id FK
        string order_status
        timestamp order_purchase_timestamp
    }

    ORDER_ITEMS {
        string order_id FK
        int order_item_id
        string product_id FK
        string seller_id FK
        float price
        float freight_value
    }

    CUSTOMERS {
        string customer_id PK
        string customer_city
        string customer_state
    }

    PRODUCTS {
        string product_id PK
        string product_category_name
    }

    ORDER_PAYMENTS {
        string order_id FK
        float payment_value
        string payment_type
    }
```



### 6.3 Key Data Quality Findings


| Finding                                 | Impact                        | Silver/Gold Response                |
| --------------------------------------- | ----------------------------- | ----------------------------------- |
| Multiple payment rows per order         | Revenue double-count risk     | `ORDER_PAYMENTS_AGG` (sum by order) |
| NULL delivery dates for canceled orders | Timestamp parse errors        | `safe_timestamp()` → NULL           |
| Portuguese category names               | BI readability                | Join English translation table      |
| Column typo `product_name_lenght`       | Schema inconsistency          | Renamed to `product_name_length`    |
| Multiline review CSV fields             | Row count mismatch vs `wc -l` | `try_cast` for review scores        |


*Documented in profiling notebooks: `notebooks/01_silver_data_profiling.ipynb`, `notebooks/02_gold_star_schema_profiling.ipynb`*

---

## 7. Medallion Architecture Implementation

### 7.1 Medallion Layer Overview

```mermaid
flowchart TB
    subgraph BRONZE["🥉 BRONZE — Raw Ingestion"]
        B1[RAW_ORDERS]
        B2[RAW_CUSTOMERS]
        B3[RAW_PRODUCTS]
        B4[RAW_ORDER_ITEMS]
        B5[RAW_ORDER_PAYMENTS]
        B6[RAW_ORDER_REVIEWS]
        B7[RAW_SELLERS]
        B8[RAW_CATEGORY_TRANSLATION]
    end

    subgraph SILVER["🥈 SILVER — Cleaned & Standardized"]
        S1[ORDERS]
        S2[CUSTOMERS]
        S3[PRODUCTS + category_english]
        S4[ORDER_ITEMS]
        S5[ORDER_PAYMENTS_AGG]
        S6[ORDER_REVIEWS]
        S7[SELLERS]
    end

    subgraph GOLD["🥇 GOLD — Business-Ready"]
        G1[DIM_DATE]
        G2[DIM_CUSTOMER]
        G3[DIM_PRODUCT]
        G4[DIM_SELLER]
        G5[FACT_SALES]
    end

    B1 --> S1
    B2 --> S2
    B3 --> S3
    B4 --> S4
    B5 --> S5
    B6 --> S6
    B7 --> S7
    S1 & S2 & S3 & S4 & S5 & S6 & S7 --> G1 & G2 & G3 & G4 & G5
```



### 7.2 Bronze Layer

**Script:** `etl/bronze/load_bronze.py`


| Property | Value                                 |
| -------- | ------------------------------------- |
| Purpose  | Preserve raw data with lineage        |
| Engine   | PySpark read CSV → Snowflake PUT/COPY |
| Schema   | All columns as VARCHAR                |
| Metadata | `_source_file`, `_loaded_at`          |
| Tables   | 8 `RAW_`* tables                      |


```mermaid
flowchart LR
    A[Read CSV<br/>inferSchema=False] --> B[Add metadata columns]
    B --> C[PySpark count validation]
    C --> D[Export to temp CSV]
    D --> E[Snowflake PUT + COPY]
    E --> F[Verify row count]
```



### 7.3 Silver Layer

**Script:** `etl/silver/transform_silver.py`


| Table                | Key Transformations                        |
| -------------------- | ------------------------------------------ |
| `ORDERS`             | Parse timestamps, lowercase `order_status` |
| `CUSTOMERS`          | Trim city, state, zip                      |
| `PRODUCTS`           | Join English categories, fix typo column   |
| `ORDER_ITEMS`        | Cast price/freight to double               |
| `ORDER_PAYMENTS_AGG` | **Aggregate payments per order**           |
| `ORDER_REVIEWS`      | Safe cast review score, parse dates        |
| `SELLERS`            | Trim location fields                       |


```mermaid
flowchart TD
    A[Read BRONZE from Snowflake] --> B[PySpark transforms]
    B --> C{Data quality check}
    C -->|orphan order_items = 0| D[Write SILVER tables]
    C -->|orphans found| E[Fail pipeline]
```



### 7.4 Row Count Summary


| Layer  | Table              | Rows    |
| ------ | ------------------ | ------- |
| Bronze | RAW_ORDERS         | 99,441  |
| Bronze | RAW_ORDER_ITEMS    | 112,650 |
| Silver | ORDERS             | 99,441  |
| Silver | ORDER_ITEMS        | 112,650 |
| Silver | ORDER_PAYMENTS_AGG | 99,440  |
| Gold   | FACT_SALES         | 112,650 |
| Gold   | DIM_CUSTOMER       | 99,441  |
| Gold   | DIM_PRODUCT        | 32,951  |
| Gold   | DIM_SELLER         | 3,095   |
| Gold   | DIM_DATE           | 634     |


---

## 8. Gold Layer — Star Schema

### 8.1 Dimensional Model

**Script:** `etl/gold/build_star_schema.py`  
**Grain:** One row per **order line item** (`order_id` + `order_item_id`)

```mermaid
erDiagram
    FACT_SALES }o--|| DIM_DATE : date_key
    FACT_SALES }o--|| DIM_CUSTOMER : customer_key
    FACT_SALES }o--|| DIM_PRODUCT : product_key
    FACT_SALES }o--|| DIM_SELLER : seller_key

    FACT_SALES {
        int date_key FK
        int customer_key FK
        int product_key FK
        int seller_key FK
        string order_id
        string order_item_id
        float price
        float freight_value
        float total_payment_value
        int review_score
    }

    DIM_DATE {
        int date_key PK
        date full_date
        int year
        int month
        int quarter
        string day_of_week
    }

    DIM_CUSTOMER {
        int customer_key PK
        string customer_id
        string customer_city
        string customer_state
    }

    DIM_PRODUCT {
        int product_key PK
        string product_id
        string category_english
        string product_category_name
    }

    DIM_SELLER {
        int seller_key PK
        string seller_id
        string seller_city
        string seller_state
    }
```



### 8.2 Star Schema Diagram (Visual)

```mermaid
flowchart TB
    DD[DIM_DATE<br/>634 rows]
    DC[DIM_CUSTOMER<br/>99,441 rows]
    DP[DIM_PRODUCT<br/>32,951 rows]
    DS[DIM_SELLER<br/>3,095 rows]

    FACT[FACT_SALES<br/>112,650 rows<br/>Grain: line item]

    DD -->|date_key| FACT
    DC -->|customer_key| FACT
    DP -->|product_key| FACT
    DS -->|seller_key| FACT

    style FACT fill:#f9a825,stroke:#333,stroke-width:2px
    style DD fill:#42a5f5,stroke:#333
    style DC fill:#42a5f5,stroke:#333
    style DP fill:#42a5f5,stroke:#333
    style DS fill:#42a5f5,stroke:#333
```



### 8.3 Surrogate Keys


| Dimension    | Surrogate Key  | Generation Method                  |
| ------------ | -------------- | ---------------------------------- |
| DIM_DATE     | `date_key`     | `YYYYMMDD` integer from order date |
| DIM_CUSTOMER | `customer_key` | `ROW_NUMBER()` over `customer_id`  |
| DIM_PRODUCT  | `product_key`  | `ROW_NUMBER()` over `product_id`   |
| DIM_SELLER   | `seller_key`   | `ROW_NUMBER()` over `seller_id`    |


**Why surrogate keys?** Stable integer joins in BI tools, independence from business key changes, standard data warehouse practice.

### 8.4 Sample Analytic Query

```sql
SELECT d.customer_state,
       SUM(f.price) AS revenue,
       COUNT(DISTINCT f.order_id) AS orders
FROM OLIST_DW.GOLD.FACT_SALES f
JOIN OLIST_DW.GOLD.DIM_CUSTOMER d ON f.customer_key = d.customer_key
GROUP BY 1
ORDER BY 2 DESC
LIMIT 10;
```

---

## 9. Orchestration with Apache Airflow

### 9.1 DAG Design

**File:** `dags/olist_pipeline_dag.py`  
**DAG ID:** `olist_medallion_pipeline`

```mermaid
flowchart LR
    A[bronze_load<br/>load_bronze.py] --> B[silver_transform<br/>transform_silver.py]
    B --> C[gold_build<br/>build_star_schema.py]

    style A fill:#cd7f32,color:#fff
    style B fill:#c0c0c0,color:#000
    style C fill:#ffd700,color:#000
```




| Task               | Script                           | Retry                |
| ------------------ | -------------------------------- | -------------------- |
| `bronze_load`      | `etl/bronze/load_bronze.py`      | 1 retry, 3 min delay |
| `silver_transform` | `etl/silver/transform_silver.py` | 1 retry, 3 min delay |
| `gold_build`       | `etl/gold/build_star_schema.py`  | 1 retry, 3 min delay |


### 9.2 Airflow 3 Infrastructure

```mermaid
flowchart TB
    subgraph Docker Compose
        PG[(PostgreSQL<br/>Airflow metadata)]
        AF[Airflow 3.3 Standalone<br/>Port 8080]
    end

    INIT[airflow-init<br/>db migrate + dags reserialize]
    INIT --> PG
    AF --> PG
    AF -->|BashOperator| ETL[PySpark ETL Scripts<br/>/opt/olist]
    ETL --> SF[(Snowflake)]
```



**Airflow 3 notes:**

- Uses **SimpleAuthManager** (not Airflow 2 `users create` CLI)
- Requires `airflow dags reserialize` to register DAGs in UI
- Docker image extended with Java 17 + PySpark + Postgres drivers

---

## 10. Business Intelligence Layer

### 10.1 Power BI Data Model

```mermaid
flowchart TB
    FACT[FACT_SALES]
    DD[DIM_DATE]
    DC[DIM_CUSTOMER]
    DP[DIM_PRODUCT]
    DS[DIM_SELLER]

    DD -->|1:N| FACT
    DC -->|1:N| FACT
    DP -->|1:N| FACT
    DS -->|1:N| FACT
```



**Connection:** Snowflake → `OLIST_DW.GOLD` → Import mode

### 10.2 DAX Measures


| Measure              | Formula                               |
| -------------------- | ------------------------------------- |
| Total Revenue        | `SUM(FACT_SALES[price])`              |
| Total Orders         | `DISTINCTCOUNT(FACT_SALES[order_id])` |
| Average Order Value  | `[Total Revenue] / [Total Orders]`    |
| Average Review Score | `AVERAGE(FACT_SALES[review_score])`   |


### 10.3 Dashboard Pages (Member 2)

```mermaid
mindmap
  root((Olist Analytics))
    Overview
      KPI_Cards
      Revenue_Trend_Line
      Year_Slicer
    Products
      Top_Categories_Bar
      Category_Treemap
    Customers
      Revenue_by_State
      State_Map
    Sellers
      Seller_State_Distribution
    Reviews
      Score_Distribution
      Avg_Review_KPI
```




| Page      | Visuals                | Business Question                     |
| --------- | ---------------------- | ------------------------------------- |
| Overview  | KPI cards + line chart | How is business performing over time? |
| Products  | Bar + treemap          | Which categories drive revenue?       |
| Customers | Bar + map              | Where are our customers?              |
| Sellers   | Bar + pie              | Where are sellers located?            |
| Reviews   | Column + card          | How satisfied are customers?          |


*Full guide: `docs/power_bi_dashboard_guide.md`*

---

## 11. Results & Key Findings

### 11.1 Pipeline Metrics


| Metric                       | Value            |
| ---------------------------- | ---------------- |
| Total line items processed   | 112,650          |
| Total unique orders          | ~99,441          |
| Total revenue (sum of price) | R$ 13,591,643.70 |
| Unique order dates           | 634              |
| Product categories (English) | 71               |
| Brazilian states (customers) | 27               |


### 11.2 Layer Verification Query

```sql
SELECT 'BRONZE' AS layer, COUNT(*) AS cnt FROM OLIST_DW.BRONZE.RAW_ORDERS
UNION ALL SELECT 'SILVER', COUNT(*) FROM OLIST_DW.SILVER.ORDERS
UNION ALL SELECT 'GOLD', COUNT(*) FROM OLIST_DW.GOLD.FACT_SALES;
```

### 11.3 Business Insights (for slides)

1. **Revenue concentration:** Top states (SP, RJ, MG) dominate sales — typical Brazilian e-commerce pattern
2. **Category diversity:** Home, health, and sports categories among top performers
3. **Payment complexity:** ~4% of orders have multiple payment methods — aggregation was essential
4. **Review quality:** Majority of reviews score 4–5 stars
5. **Pipeline reliability:** Medallion layers maintain consistent row counts from Silver to Gold fact

---

## 12. Challenges & Solutions

```mermaid
flowchart LR
    subgraph Challenges
        C1[Airflow 3 auth changes]
        C2[No write_pandas on Py 3.14]
        C3[Payment double-count risk]
        C4[Multiline CSV reviews]
        C5[DAG not in UI]
    end

    subgraph Solutions
        S1[SimpleAuthManager config]
        S2[PUT + COPY INTO Snowflake]
        S3[ORDER_PAYMENTS_AGG]
        S4[try_cast + safe_timestamp]
        S5[dags reserialize on init]
    end

    C1 --> S1
    C2 --> S2
    C3 --> S3
    C4 --> S4
    C5 --> S5
```




| Challenge                         | Solution                                             |
| --------------------------------- | ---------------------------------------------------- |
| Airflow 3 removed `users create`  | SimpleAuthManager + `SIMPLE_AUTH_MANAGER_ALL_ADMINS` |
| Missing `psycopg2` / `asyncpg`    | Added to `requirements-airflow.txt`                  |
| Java 21 unavailable in Debian     | Use OpenJDK 17 in Dockerfile                         |
| Snowflake connector + Python 3.14 | PUT/COPY bulk load instead of `write_pandas`         |
| DAG not visible in UI             | `airflow dags reserialize` in init                   |
| NULL timestamps in orders         | `safe_timestamp()` helper in Silver                  |


---

## 13. Limitations & Future Work

### 13.1 Limitations

- Local Spark execution (not a distributed cluster)
- Snowflake trial account (not production SLA)
- Geolocation data excluded
- SCD Type 1 only (no historical dimension tracking)
- Airflow SimpleAuthManager (development auth, not production security)
- No real-time / streaming ingestion

### 13.2 Future Enhancements

```mermaid
timeline
    title Future Roadmap
    section Phase 2
        S3 Landing Zone : Raw file archival
        Delta Lake : ACID bronze layer
    section Phase 3
        dbt : SQL transformations
        Great Expectations : Data quality framework
    section Phase 4
        Kubernetes : Scalable Spark
        CI/CD : GitHub Actions
        SCD Type 2 : Customer history
```



---

## 14. Conclusion

This project successfully demonstrates a **modern data warehouse pipeline** using industry-standard tools and patterns. The Medallion Architecture ensures data quality improves at each layer, while the star schema in Snowflake enables efficient OLAP queries for Power BI dashboards. Apache Airflow provides operational visibility and automated task orchestration.

The solution is **production-inspired** — while deployed locally for academic purposes, the architecture patterns (layered ingestion, surrogate keys, orchestrated ETL, cloud warehouse, BI consumption) mirror real enterprise data platforms.

---

## 15. References

1. Olist Brazilian E-Commerce Dataset — Kaggle: [https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
2. Apache Airflow Documentation — [https://airflow.apache.org/docs/](https://airflow.apache.org/docs/)
3. Apache Spark Documentation — [https://spark.apache.org/docs/latest/](https://spark.apache.org/docs/latest/)
4. Snowflake Documentation — [https://docs.snowflake.com/](https://docs.snowflake.com/)
5. Databricks Medallion Architecture — [https://www.databricks.com/glossary/medallion-architecture](https://www.databricks.com/glossary/medallion-architecture)
6. Microsoft Power BI Documentation — [https://learn.microsoft.com/en-us/power-bi/](https://learn.microsoft.com/en-us/power-bi/)
7. Kimball, R. — *The Data Warehouse Toolkit* (star schema design principles)

---

## 16. Appendix — Presentation Outline

Use this section slide-by-slide. Estimated duration: **15–20 minutes**.

---

### Slide 1 — Title

- **Title:** Cloud-Native Data Lakehouse for E-Commerce Analytics
- **Subtitle:** Olist Dataset | Medallion Architecture on Snowflake
- **Team names + course + date**
- **Speaker:** Member 1 (2 min intro)

---

### Slide 2 — Agenda

1. Problem & Objectives
2. Architecture Overview
3. Data & Medallion Layers
4. Star Schema Design
5. Pipeline Demo (Airflow)
6. Dashboard Insights (Power BI)
7. Challenges & Conclusion
8. Q&A

---

### Slide 3 — Problem Statement

- **Bullet points:** fragmented CSV data, no quality layers, no automation, no BI-ready model
- **Diagram:** Use [Section 5.1 High-Level Architecture](#51-high-level-architecture) mermaid (export as image)
- **Speaker:** Member 1

---

### Slide 4 — Objectives & Tech Stack

- **Table:** objectives from Section 3
- **Diagram:** Use [Section 4 Technology Stack](#4-technology-stack) mermaid
- **Speaker:** Member 1

---

### Slide 5 — Medallion Architecture

- **Explain:** Bronze = raw, Silver = clean, Gold = business model
- **Diagram:** Use [Section 7.1 Medallion Layer Overview](#71-medallion-layer-overview) mermaid
- **Speaker:** Member 3

---

### Slide 6 — Data Profiling Findings

- **Screenshot:** from `notebooks/01_silver_data_profiling.ipynb` (payments per order chart)
- **Key point:** multiple payments → aggregation required
- **Speaker:** Member 3

---

### Slide 7 — Bronze & Silver Implementation

- **Bronze:** 8 tables, VARCHAR, metadata columns
- **Silver:** 7 tables, cleaning rules table from Section 7.3
- **Diagram:** Use [Section 7.2 Bronze Layer](#72-bronze-layer) flowchart
- **Speaker:** Member 3

---

### Slide 8 — Star Schema Design

- **Grain:** one row per line item
- **Diagram:** Use [Section 8.2 Star Schema Diagram](#82-star-schema-diagram-visual) mermaid
- **Screenshot:** from `notebooks/02_gold_star_schema_profiling.ipynb` (revenue by state)
- **Speaker:** Member 3

---

### Slide 9 — Surrogate Keys & Fact Table

- **Table:** from Section 8.3
- **Sample SQL:** revenue by state query
- **Speaker:** Member 3

---

### Slide 10 — Airflow Orchestration

- **DAG:** `olist_medallion_pipeline`
- **Diagram:** Use [Section 9.1 DAG Design](#91-dag-design) mermaid
- **Screenshot:** Airflow UI with 3 green tasks (live demo or screenshot)
- **Speaker:** Member 3 (live demo if possible)

---

### Slide 11 — Pipeline Sequence

- **Diagram:** Use [Section 5.2 End-to-End Data Flow](#52-end-to-end-data-flow-sequence) mermaid
- **Speaker:** Member 3

---

### Slide 12 — Power BI Dashboards

- **Screenshot:** Overview page KPIs + revenue trend
- **Screenshot:** Top categories bar chart
- **Speaker:** Member 2 (5 min)

---

### Slide 13 — Customer & Seller Insights

- **Screenshot:** Revenue by state map/bar
- **Screenshot:** Review score distribution
- **Speaker:** Member 2

---

### Slide 14 — Results Summary

- **KPI table:** from Section 11.1
- **Business insights bullets:** from Section 11.3
- **Speaker:** Member 1

---

### Slide 15 — Challenges & Future Work

- **Diagram:** Use [Section 12 Challenges & Solutions](#12-challenges--solutions) mermaid
- **Future:** S3, Delta, dbt, K8s
- **Speaker:** Member 1

---

### Slide 16 — Conclusion & Q&A

- What we built (one sentence each: pipeline, warehouse, orchestration, dashboards)
- **Team contribution slide**
- **Thank you + Q&A**
- **All members**

---

### Demo Script (if live demo required)


| Min   | Action                                  | Who      |
| ----- | --------------------------------------- | -------- |
| 0:00  | Open architecture slide                 | Member 1 |
| 2:00  | Show project folder + explain layers    | Member 3 |
| 4:00  | Snowflake: SHOW SCHEMAS + row counts    | Member 3 |
| 7:00  | Airflow: trigger DAG or show green run  | Member 3 |
| 10:00 | Power BI: filter by state, show revenue | Member 2 |
| 14:00 | Key findings + limitations              | Member 1 |
| 16:00 | Q&A                                     | All      |


---

### Viva Preparation — Top 10 Questions


| Question                        | Short Answer                                                        |
| ------------------------------- | ------------------------------------------------------------------- |
| What is Medallion architecture? | Three layers: raw (Bronze), cleaned (Silver), business-ready (Gold) |
| Why PySpark?                    | Scalable multi-table transforms; production-standard ETL engine     |
| Why Snowflake?                  | Cloud warehouse, separates storage/compute, BI integration          |
| What is fact table grain?       | One row per order line item                                         |
| Why aggregate payments?         | Multiple payment rows per order — prevents double-counting          |
| What are surrogate keys?        | Integer replacement keys on dimensions for stable joins             |
| How does Airflow help?          | Task dependencies, retries, monitoring UI                           |
| Why skip geolocation?           | 1M rows, not needed for star schema; state fields sufficient        |
| How do you verify pipeline?     | Row counts per layer + referential integrity check                  |
| Production vs this project?     | Production would add S3, monitoring, SCD2, proper auth, CI/CD       |


---

*Document generated for project submission. Member 1: convert to PDF and build slides from Section 16. Export mermaid diagrams at [https://mermaid.live](https://mermaid.live)*