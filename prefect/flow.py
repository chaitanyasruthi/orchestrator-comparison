from prefect import flow, task
from pathlib import Path

from shared_logic.etl_logic import extract_data, transform_data, load_data


@task(retries=2, retry_delay_seconds=10)
def extract(input_path):
    extract_data(input_path)


@task(retries=2, retry_delay_seconds=10)
def transform(blocked_countries):
    transform_data(blocked_countries)


@task(retries=2, retry_delay_seconds=10)
def load(output_path):
    load_data(output_path)


@flow(name="etl_prefect_flow")
def etl_flow(input_path: str, output_path: str):
    extract(input_path)
    transform(["US"])
    load(output_path)


if __name__ == "__main__":
    base = Path(__file__).resolve().parent.parent

    etl_flow(
        input_path=str(base / "data" / "input" / "user_events.csv"),
        output_path=str(base / "output" / "parquet" / "prefect_output.parquet")
    )

    print("Prefect flow finished successfully")
