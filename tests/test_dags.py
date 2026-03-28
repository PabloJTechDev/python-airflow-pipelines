"""
DAG Validation Tests
=====================
Basic tests to ensure all DAGs load correctly.

Author: Pablo Valverde — pablov.dev
"""

import importlib
import os
import sys
import unittest

# Add dags directory to path
DAGS_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "dags")
sys.path.insert(0, DAGS_DIR)

DAG_FILES = [
    "etl_csv_pipeline",
    "api_data_ingestion",
    "data_quality_checks",
    "generate_reports",
    "parallel_processing",
]

EXPECTED_SCHEDULES = {
    "etl_csv_pipeline": "@daily",
    "api_data_ingestion": "@hourly",
    "data_quality_checks": "@daily",
    "generate_reports": "@weekly",
    "parallel_processing": "@monthly",
}


class TestDagIntegrity(unittest.TestCase):
    """Test that all DAGs load without errors."""

    def test_dag_files_exist(self):
        """All DAG files should exist."""
        for dag_file in DAG_FILES:
            path = os.path.join(DAGS_DIR, f"{dag_file}.py")
            self.assertTrue(os.path.isfile(path), f"DAG file not found: {path}")

    def test_no_import_errors(self):
        """All DAG files should import without errors."""
        for dag_file in DAG_FILES:
            try:
                importlib.import_module(dag_file)
            except Exception as e:
                self.fail(f"Failed to import {dag_file}: {e}")

    def test_dag_has_correct_schedule(self):
        """Each DAG should have the expected schedule."""
        for dag_file, expected_schedule in EXPECTED_SCHEDULES.items():
            module = importlib.import_module(dag_file)
            # Find the DAG object in the module
            dag_obj = None
            for attr_name in dir(module):
                attr = getattr(module, attr_name)
                if hasattr(attr, "schedule_interval") or hasattr(attr, "timetable"):
                    from airflow.models import DAG as AirflowDAG

                    if isinstance(attr, AirflowDAG):
                        if attr.dag_id == dag_file:
                            dag_obj = attr
                            break

            if dag_obj is not None:
                schedule = dag_obj.schedule_interval
                self.assertEqual(
                    str(schedule),
                    expected_schedule,
                    f"DAG {dag_file} schedule mismatch: {schedule} != {expected_schedule}",
                )


if __name__ == "__main__":
    unittest.main()
