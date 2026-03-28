"""
Parallel Processing Pipeline
==============================
Monthly pipeline demonstrating parallel task execution with TaskGroup.

Author: Pablo Valverde — pablov.dev
"""

from __future__ import annotations

import json
import os
from datetime import datetime

import pandas as pd
from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup

DATA_DIR = "/opt/airflow/data"
OUTPUT_DIR = f"{DATA_DIR}/output"


@dag(
    dag_id="parallel_processing",
    description="Parallel regional processing with TaskGroup",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["parallel", "regions"],
)
def parallel_processing():
    """Monthly pipeline with parallel regional processing."""

    @task()
    def start() -> str:
        """Initialize pipeline and validate input data."""
        source = f"{DATA_DIR}/sales_data.csv"
        df = pd.read_csv(source)
        regions = df["region"].str.lower().unique().tolist()
        print(f"Starting parallel processing for regions: {regions}")
        return source

    def _process_region(region: str):
        """Create a task that processes a specific region."""

        @task(task_id=f"process_region_{region}")
        def process(source_path: str) -> dict:
            df = pd.read_csv(source_path)
            df["region"] = df["region"].str.lower().str.strip()
            region_df = df[df["region"] == region]
            region_df = region_df.copy()
            region_df["total_amount"] = region_df["quantity"] * region_df["unit_price"]

            result = {
                "region": region,
                "order_count": len(region_df),
                "total_revenue": int(region_df["total_amount"].sum()),
                "avg_order_value": int(region_df["total_amount"].mean()) if len(region_df) > 0 else 0,
                "top_product": (
                    region_df.groupby("product")["total_amount"]
                    .sum()
                    .idxmax()
                    if len(region_df) > 0
                    else "N/A"
                ),
            }
            print(f"Region {region}: {result['order_count']} orders, ${result['total_revenue']:,} CLP")
            return result

        return process

    @task()
    def merge_results(north: dict, south: dict, central: dict) -> list[dict]:
        """Merge results from all regions."""
        merged = [north, south, central]
        total = sum(r["total_revenue"] for r in merged)
        print(f"Merged {len(merged)} regions. Combined revenue: ${total:,} CLP")
        return merged

    @task()
    def generate_consolidated_output(results: list[dict]) -> None:
        """Generate consolidated output file."""
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%d")
        output_path = f"{OUTPUT_DIR}/regional_report_{timestamp}.json"

        report = {
            "generated_at": datetime.now().isoformat(),
            "regions": results,
            "totals": {
                "total_revenue": sum(r["total_revenue"] for r in results),
                "total_orders": sum(r["order_count"] for r in results),
            },
        }

        with open(output_path, "w") as f:
            json.dump(report, f, indent=2)
        print(f"Consolidated report saved to {output_path}")

    source = start()

    with TaskGroup(group_id="regional_processing") as region_group:
        process_north = _process_region("north")
        process_south = _process_region("south")
        process_central = _process_region("central")

        north_result = process_north(source)
        south_result = process_south(source)
        central_result = process_central(source)

    merged = merge_results(north_result, south_result, central_result)
    generate_consolidated_output(merged)


parallel_processing()
