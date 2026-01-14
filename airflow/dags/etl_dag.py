from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
from pathlib import Path

# Add shared logic to PYTHONPATH
PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.append(str(PROJECT_ROOT))

from shared_logic.etl_logic import extract_data, transform_data, load_data

default_args = {
    "retries": 2,
    "retry_delay": timedelta(seconds=10),
}

with DAG(
    dag_id="etl_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=True,
    default_args=default_args,
) as dag:

    extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data,
        op_kwargs={
            "input_path": "/opt/airflow/data/input/user_events.csv"
        },
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        op_kwargs={
            "blocked_countries": ["US"]
        },
    )

    load = PythonOperator(
        task_id="load_data",
        python_callable=load_data,
        op_kwargs={
            "output_path": "/opt/airflow/output/parquet/airflow_output.parquet"
        },
    )

    extract >> transform >> load
