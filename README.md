# Orchestrator Comparison: Airflow vs Prefect vs Dagster

## 📌 Project Overview
This project provides a hands-on comparison of three popular data orchestration frameworks:
- **Apache Airflow**
- **Prefect**
- **Dagster**

The same ETL pipeline is implemented in all three tools to understand their differences in
developer experience, orchestration concepts, retries, backfills, and operational behavior.

---

## 🧱 ETL Pipeline Description

### Extract
- Reads a CSV file containing synthetic user activity data
- Columns include: `user_id`, `event_type`, `timestamp`, `country`

### Transform
- Filters out events from specified countries
- Calculates session duration per user based on first and last event timestamps
- Aggregates total number of events per user per day
- Includes retry logic to simulate real-world failures

### Load
- Writes the transformed output to a Parquet file
- Output is validated for parity across all orchestrators

---

## ⚙️ Orchestrator Implementations

### Apache Airflow
- Implemented as a DAG using `PythonOperator`
- Supports retries, scheduling, and backfills
- Runs inside Docker using docker-compose

### Prefect
- Implemented as a Flow using `@flow` and `@task`
- Simple local execution with built-in retries
- Minimal setup and clean Python-first experience

### Dagster
- Implemented as a Job using `@op` and `@job`
- Strong typing and asset-oriented design
- Rich UI for observability and debugging

---

## 🔁 Core Features Implemented
- Parameterized input and output paths
- Retry logic on transform step (2 retries, 10s delay)
- Historical runs (backfills)
- Clear task dependencies
- Shared ETL logic reused across all orchestrators

---

## 📊 Output Validation
All three pipelines produce **business-equivalent Parquet outputs** for the same input data.

Minor differences in row ordering or Parquet metadata were observed, which is expected due to
framework-level execution and serialization differences. Output parity was verified through
normalized data comparison.

---

## 📁 Project Structure

orchestrator-comparison/
├── airflow/
│ └── dags/
│ └── etl_dag.py
├── prefect/
│ └── flow.py
├── dagster/
│ └── job.py
├── shared_logic/
│ └── etl_logic.py
├── data/
│ └── input/
│ └── user_events.csv
├── output/
│ └── parquet/
├── screenshots/
│ └── README.md
├── COMPARISON.md
└── README.md

---

## 🖼️ Screenshots
Execution screenshots were not captured due to local environment limitations.
Pipeline correctness was verified through successful runs and output parity checks.

---

## 📝 Comparison Summary
A detailed comparison covering developer experience, core concepts, UI, retries,
backfills, and setup complexity is provided in **COMPARISON.md**.

---

## ✅ Conclusion
This project demonstrates how different orchestration frameworks solve the same problem
using distinct abstractions and operational models, providing practical insight into
choosing the right orchestrator for different data engineering use cases.

