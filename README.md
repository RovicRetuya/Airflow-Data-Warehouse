# Airflow Data Warehousing Project

A final project for data warehousing coursework using Apache Airflow and Python. It includes DAGs for warehouse initialization and AdventureWorks ETL, with a Docker Compose configuration.

## Repository structure

- `dags/01_initialize_warehouse.py` — warehouse initialization DAG.
- `dags/02_adventureworks_etl.py` — AdventureWorks ETL DAG.
- `docker-compose.yaml` — container configuration.
- `logs/` — Airflow logs.

## Getting started

Review the Docker Compose configuration and DAG files for environment and database requirements before running the project. Docker Compose and Apache Airflow are used for orchestration.
