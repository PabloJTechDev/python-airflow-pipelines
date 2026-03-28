"""
ETL CSV Pipeline
================
Daily ETL pipeline that extracts CSV data, transforms it, and loads the result.

Author: Pablo Valverde — pablov.dev
"""

from __future__ import annotations

import os
from datetime import datetime

import pandas as pd
from airflow.decorators import dag, task

DATA_DIR = "/opt/airflow/data"
OUTPUT_DIR = f"{DATA_DIR}/output"


@dag(
    dag_id="etl_csv_pipeline",
    description="ETL pipeline: extract CSV, transform, load to output",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "csv"],
)
def etl_csv_pipeline():
    """Daily ETL pipeline for sales CSV data."""

    @task()
    def extract() -> str:
        """Read raw sales CSV and return the file path."""
        source = f"{DATA_DIR}/sales_data.csv"
        df = pd.read_csv(source)
        print(f"Extracted {len(df)} rows from {source}")
        return source

    @task()
    def transform(source_path: str) -> str:
        """Clean data and add calculated columns."""
        df = pd.read_csv(source_path)

        # Remove rows with null critical fields
        df = df.dropna(subset=["order_id", "product", "quantity", "unit_price"])

        # Add calculated columns
        df["total_amount"] = df["quantity"] * df["unit_price"]
        df["date"] = pd.to_datetime(df["date"])
        df["month"] = df["date"].dt.month
        df["day_of_week"] = df["date"].dt.day_name()

        # Normalize region to lowercase
        df["region"] = df["region"].str.lower().str.strip()

        os.makedirs(OUTPUT_DIR, exist_ok=True)
        output_path = f"{OUTPUT_DIR}/sales_transformed.csv"
        df.to_csv(output_path, index=False)
        print(f"Transformed {len(df)} rows → {output_path}")
        return output_path

    @task()
    def load(transformed_path: str) -> None:
        """Validate and confirm the loaded data."""
        df = pd.read_csv(transformed_path)
        print(f"Loaded {len(df)} rows from {transformed_path}")
        print(f"Columns: {list(df.columns)}")
        print(f"Total revenue: ${df['total_amount'].sum():,.0f} CLP")

    source = extract()
    transformed = transform(source)
    load(transformed)


etl_csv_pipeline()
