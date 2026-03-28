"""
Data Quality Checks Pipeline
==============================
Daily pipeline that validates data quality with conditional branching.

Author: Pablo Valverde — pablov.dev
"""

from __future__ import annotations

import os
from datetime import datetime

import pandas as pd
from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator

DATA_DIR = "/opt/airflow/data"
TARGET_FILE = f"{DATA_DIR}/sales_data.csv"
REQUIRED_COLUMNS = ["order_id", "customer_name", "product", "quantity", "unit_price", "date", "region"]


def check_file_exists(**kwargs) -> str:
    """Check if the source file exists."""
    if os.path.isfile(TARGET_FILE):
        print(f"✅ File exists: {TARGET_FILE}")
        return "check_row_count"
    print(f"❌ File not found: {TARGET_FILE}")
    return "send_alert"


def check_row_count(**kwargs) -> str:
    """Check that file has more than 0 rows."""
    df = pd.read_csv(TARGET_FILE)
    if len(df) > 0:
        print(f"✅ Row count: {len(df)}")
        return "check_null_values"
    print("❌ File is empty")
    return "send_alert"


def check_null_values(**kwargs) -> str:
    """Check no null values in required columns."""
    df = pd.read_csv(TARGET_FILE)
    nulls = df[REQUIRED_COLUMNS].isnull().sum()
    has_nulls = nulls.sum() > 0
    if not has_nulls:
        print("✅ No null values in required columns")
        return "check_data_types"
    print(f"❌ Null values found:\n{nulls[nulls > 0]}")
    return "send_alert"


def check_data_types(**kwargs) -> str:
    """Check that numeric columns are numeric."""
    df = pd.read_csv(TARGET_FILE)
    try:
        pd.to_numeric(df["quantity"])
        pd.to_numeric(df["unit_price"])
        print("✅ Data types are correct")
        return "quality_passed"
    except (ValueError, TypeError) as e:
        print(f"❌ Data type error: {e}")
        return "send_alert"


def send_alert(**kwargs) -> None:
    """Send alert when quality check fails."""
    print("🚨 DATA QUALITY ALERT: One or more checks failed!")
    print("Action required: review the source data file.")


def quality_passed(**kwargs) -> None:
    """All quality checks passed."""
    print("✅ All data quality checks passed successfully!")


with DAG(
    dag_id="data_quality_checks",
    description="Data quality validation with conditional branching",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["quality", "validation"],
) as dag:

    t_check_file = BranchPythonOperator(
        task_id="check_file_exists",
        python_callable=check_file_exists,
    )

    t_check_rows = BranchPythonOperator(
        task_id="check_row_count",
        python_callable=check_row_count,
    )

    t_check_nulls = BranchPythonOperator(
        task_id="check_null_values",
        python_callable=check_null_values,
    )

    t_check_types = BranchPythonOperator(
        task_id="check_data_types",
        python_callable=check_data_types,
    )

    t_alert = PythonOperator(
        task_id="send_alert",
        python_callable=send_alert,
        trigger_rule="none_failed_min_one_success",
    )

    t_passed = PythonOperator(
        task_id="quality_passed",
        python_callable=quality_passed,
    )

    t_check_file >> [t_check_rows, t_alert]
    t_check_rows >> [t_check_nulls, t_alert]
    t_check_nulls >> [t_check_types, t_alert]
    t_check_types >> [t_passed, t_alert]
