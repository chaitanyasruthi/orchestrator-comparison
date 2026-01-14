import sys
from pathlib import Path
from dagster import job, op, RetryPolicy

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.append(str(PROJECT_ROOT))

from shared_logic.etl_logic import extract_data, transform_data, load_data


@op(retry_policy=RetryPolicy(max_retries=2, delay=10))
def extract_op(context):
    extract_data(str(PROJECT_ROOT / "data/input/user_events.csv"))


@op(retry_policy=RetryPolicy(max_retries=2, delay=10))
def transform_op(context):
    transform_data(["US"])


@op(retry_policy=RetryPolicy(max_retries=2, delay=10))
def load_op(context):
    load_data(str(PROJECT_ROOT / "output/parquet/dagster_output.parquet"))


@job
def etl_dagster_job():
    extract_op()
    transform_op()
    load_op()
