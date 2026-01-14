### Output Parity Validation

While validating output parity, Airflow and Prefect produced identical Parquet outputs.
Dagster produced the same business data but differed in derived metadata columns
(e.g., execution date) due to differences in runtime context handling.

After normalizing schemas and comparing common business columns, all three
orchestrators were confirmed to produce equivalent results.
