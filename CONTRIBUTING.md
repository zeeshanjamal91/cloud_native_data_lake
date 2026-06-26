# Contributing

Thank you for your interest in improving this educational data warehouse project. Contributions that help learners and portfolio reviewers are especially welcome.

---

## Ways to Contribute

- Fix bugs in ETL scripts or documentation
- Add data quality tests in `tests/`
- Improve setup guides or troubleshooting sections
- Add Mermaid diagrams or architecture clarifications
- Share Power BI dashboard screenshots (see `docs/screenshots/`)
- Suggest roadmap items via issues

---

## Getting Started

1. Fork the repository
2. Clone your fork locally
3. Follow [docs/SETUP_GUIDE.md](docs/SETUP_GUIDE.md) to configure your environment
4. Create a feature branch: `git checkout -b feature/your-change`
5. Make your changes
6. Test the pipeline if you modified ETL code:
   ```bash
   python etl/bronze/load_bronze.py
   python etl/silver/transform_silver.py
   python etl/gold/build_star_schema.py
   ```
7. Open a pull request with a clear description

---

## Development Guidelines

### Do not modify

These files are preserved as academic artifacts:

- `project_execution_plan.md`
- `docs/report/final_report.md`
- `docs/code_reading_guide.md`
- `docs/airflow_docker_guide.md`
- `docs/power_bi_dashboard_guide.md`
- `docs/member2_snowflake_handoff.md`
- `docs/airflow3_compatibility_fix.md`

If improvements are needed for these, create **new** public-facing docs in `docs/` or update `README.md` instead.

### Code style

- Match existing patterns in `etl/` (type hints, docstrings, `from __future__ import annotations`)
- Keep configuration in `etl/config.py` — no hardcoded credentials
- Use `.env` for secrets; never commit passwords or account identifiers

### Documentation

- Keep explanations concise and practical
- Use Mermaid for diagrams where helpful
- Link to existing docs rather than duplicating content

### Commits

Write clear commit messages:

```
Add row count validation test for Bronze layer
Fix safe_timestamp handling for empty order dates
Document Snowflake warehouse suspend steps in SETUP_GUIDE
```

---

## Reporting Issues

When opening an issue, include:

- What you expected vs. what happened
- Steps to reproduce
- Python version, OS, and whether you used Airflow or manual execution
- Relevant log output (redact credentials)

---

## Code of Conduct

This project follows the [Contributor Covenant](CODE_OF_CONDUCT.md). Be respectful and constructive.

---

## Questions

For conceptual questions about data warehousing, start with [docs/LEARNING_GUIDE.md](docs/LEARNING_GUIDE.md). For setup problems, see [docs/SETUP_GUIDE.md](docs/SETUP_GUIDE.md).
