# Power BI Dashboards

Place Power BI report files (`.pbix`) in this folder.

## Expected file

- `olist_analytics.pbix` — main project dashboard

## Build instructions

See [docs/power_bi_dashboard_guide.md](../docs/power_bi_dashboard_guide.md) for step-by-step instructions to connect to Snowflake `GOLD` schema and build visuals.

## If Snowflake is unavailable

Export Gold tables to CSV and use Power BI **Import** mode as a fallback. Column definitions are in [docs/DATA_MODEL.md](../docs/DATA_MODEL.md).
