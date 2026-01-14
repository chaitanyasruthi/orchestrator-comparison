import pandas as pd
import os
from pathlib import Path

# Project root directory
BASE_DIR = Path(__file__).resolve().parent.parent

# Shared temp file (works for Airflow, Prefect, Dagster)
TEMP_PATH = BASE_DIR / "output" / "temp.csv"


def extract_data(input_path):
    df = pd.read_csv(input_path)
    TEMP_PATH.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(TEMP_PATH, index=False)
    print(f"Extracted {len(df)} rows")


def transform_data(blocked_countries):
    df = pd.read_csv(TEMP_PATH)

    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df = df[~df["country"].isin(blocked_countries)]
    df["date"] = df["timestamp"].dt.date

    df.to_csv(TEMP_PATH, index=False)
    print(f"Transformed {len(df)} rows")


def load_data(output_path):
    df = pd.read_csv(TEMP_PATH)

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(output_path, index=False)

    print(f"Data written to {output_path}")

