# Roadmap

Planned improvements for this educational data warehouse project. Items are grouped by priority.

---

## Near Term

### Documentation & portfolio

- [ ] Add screenshots to `docs/screenshots/` (Airflow DAG success, Snowflake schemas, Power BI dashboards)
- [ ] Add `dashboards/olist_analytics.pbix` when Power BI report is finalized
- [ ] Add `docs/data_dictionary/master_data_dictionary.md` with column-level definitions
- [ ] Initialize git repository and publish to GitHub

### Data quality

- [ ] Add `tests/test_row_counts.py` — validate Bronze/Silver/Gold counts after pipeline run
- [ ] Add orphan-key checks (fact rows with missing dimension keys)
- [ ] Add revenue range sanity test

---

## Medium Term

### Engineering

- [ ] Migrate Gold layer transforms to **dbt** on Snowflake (analytics engineering pattern)
- [ ] Add **Great Expectations** or similar for data quality contracts
- [ ] Create Snowflake views for simplified Power BI import
- [ ] Add CI workflow (GitHub Actions) to lint Python and validate DAG syntax

### Architecture

- [ ] Optional S3/GCS landing zone for Bronze (cloud-native pattern)
- [ ] Evaluate Delta Lake or Iceberg for local staging
- [ ] Add `ORDER_GEOGRAPHY` dimension from geolocation data (optional)

---

## Long Term

### Production patterns

- [ ] Replace SimpleAuthManager with proper Airflow RBAC for non-demo deployments
- [ ] Secrets management (AWS Secrets Manager, HashiCorp Vault, or Snowflake secrets)
- [ ] Monitoring and alerting (Airflow callbacks, Snowflake query history)
- [ ] SCD Type 2 for `DIM_CUSTOMER` and `DIM_PRODUCT` (slowly changing dimensions)

### Analytics

- [ ] Semantic layer (dbt metrics or Power BI dataset)
- [ ] Additional fact tables: `FACT_PAYMENTS`, `FACT_REVIEWS`
- [ ] Cohort analysis and customer lifetime value models

---

## Completed

- [x] Bronze/Silver/Gold PySpark ETL pipeline
- [x] Snowflake schema setup and star schema
- [x] Apache Airflow 3 DAG with Docker
- [x] Profiling notebooks (Silver, Gold, Airflow)
- [x] Public documentation (README, architecture, setup, learning guides)
- [x] MIT license and contribution guidelines

---

## How to suggest items

Open an issue or pull request referencing this roadmap. See [CONTRIBUTING.md](CONTRIBUTING.md).
