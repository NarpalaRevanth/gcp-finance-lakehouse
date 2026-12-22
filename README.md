# GCP Finance & Revenue Reconciliation Lakehouse

End-to-end batch data engineering pipeline on Google Cloud demonstrating ingestion, parsing, validation (Dead Letter Queue), Apache Iceberg lakehouse storage, BigQuery reconciliation, Airflow orchestration, and Data Studio reporting.

## Project Structure
- `docs/` — Architecture diagrams, data contracts, and validation rules
- `data_generator/` — Python script creating sample messy finance files
- `spark_jobs/` — PySpark parsing, deduplication, and DLQ cleaning jobs
- `sql/` — BigQuery Iceberg DDL, `MERGE` procedures, and data quality checks
- `dags/` — Apache Airflow DAG orchestrating the end-to-end pipeline
