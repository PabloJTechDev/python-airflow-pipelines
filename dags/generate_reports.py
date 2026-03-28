"""
Generate Reports Pipeline
==========================
Weekly pipeline that reads sales data, calculates KPIs, and generates reports.
Demonstrates XCom for passing data between tasks.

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
    dag_id="generate_reports",
    description="Weekly KPI report generation from sales data",
    schedule="@weekly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["reports", "kpi"],
)
def generate_reports():
    """Weekly report generation pipeline with XCom."""

    @task()
    def read_sales_data() -> dict:
        """Read sales CSV and return basic stats via XCom."""
        df = pd.read_csv(f"{DATA_DIR}/sales_data.csv")
        df["total_amount"] = df["quantity"] * df["unit_price"]
        print(f"Read {len(df)} sales records")
        return {
            "row_count": len(df),
            "source": f"{DATA_DIR}/sales_data.csv",
        }

    @task()
    def calculate_kpis(stats: dict) -> dict:
        """Calculate KPIs: total revenue, avg order value, top products."""
        df = pd.read_csv(stats["source"])
        df["total_amount"] = df["quantity"] * df["unit_price"]

        total_revenue = int(df["total_amount"].sum())
        avg_order_value = int(df["total_amount"].mean())
        total_orders = len(df)

        top_products = (
            df.groupby("product")["total_amount"]
            .sum()
            .sort_values(ascending=False)
            .head(5)
        )

        region_revenue = (
            df.groupby("region")["total_amount"]
            .sum()
            .sort_values(ascending=False)
        )

        kpis = {
            "total_revenue": total_revenue,
            "avg_order_value": avg_order_value,
            "total_orders": total_orders,
            "top_products": top_products.to_dict(),
            "region_revenue": region_revenue.to_dict(),
            "report_date": datetime.now().isoformat(),
        }
        print(f"KPIs calculated: revenue=${total_revenue:,} CLP")
        return kpis

    @task()
    def generate_report(kpis: dict) -> str:
        """Generate a text summary report."""
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%d")
        report_path = f"{OUTPUT_DIR}/weekly_report_{timestamp}.txt"

        lines = [
            "=" * 60,
            "  WEEKLY SALES REPORT",
            f"  Generated: {kpis['report_date']}",
            "=" * 60,
            "",
            "📊 KEY PERFORMANCE INDICATORS",
            f"  Total Revenue:      ${kpis['total_revenue']:>15,} CLP",
            f"  Avg Order Value:    ${kpis['avg_order_value']:>15,} CLP",
            f"  Total Orders:       {kpis['total_orders']:>16}",
            "",
            "🏆 TOP PRODUCTS BY REVENUE",
        ]

        for product, revenue in kpis["top_products"].items():
            lines.append(f"  {product:<25} ${revenue:>12,} CLP")

        lines.extend(["", "🌎 REVENUE BY REGION"])
        for region, revenue in kpis["region_revenue"].items():
            lines.append(f"  {region:<25} ${revenue:>12,} CLP")

        lines.extend(["", "=" * 60])

        report_content = "\n".join(lines)
        with open(report_path, "w") as f:
            f.write(report_content)

        print(f"Report saved to {report_path}")
        print(report_content)
        return report_path

    @task()
    def cleanup(report_path: str) -> None:
        """Cleanup temporary files if any."""
        temp_dir = f"{OUTPUT_DIR}/temp"
        if os.path.exists(temp_dir):
            import shutil
            shutil.rmtree(temp_dir)
            print(f"Cleaned up {temp_dir}")
        print(f"Pipeline complete. Report: {report_path}")

    stats = read_sales_data()
    kpis = calculate_kpis(stats)
    report_path = generate_report(kpis)
    cleanup(report_path)


generate_reports()
