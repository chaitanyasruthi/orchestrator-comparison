import sys
from pathlib import Path
from dagster import job, op, RetryPolicy

# Add project root to Python path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from shared_logic.etl_logic import extract_data, transform_data, load_data


@op(retry_policy=RetryPolicy(max_retries=2, delay=10))
def extract_op():
    extract_data(str(PROJECT_ROOT / "data" / "input" / "user_events.csv"))


@op(retry_policy=RetryPolicy(max_retries=2, delay=10))
def transform_op():
    transform_data(["US"])


@op(retry_policy=RetryPolicy(max_retries=2, delay=10))
def load_op():
    load_data(str(PROJECT_ROOT / "output" / "parquet" / "dagster_output.parquet"))


@job
def etl_dagster_job():
    extract_op()
    transform_op()
    load_op()
