# 🌬️ Python Airflow Pipelines

Collection of Apache Airflow DAG examples for ETL, data quality, and report generation.

## ✨ Features

- **5 production-ready DAG examples** covering common data engineering patterns
- **Docker Compose setup** with LocalExecutor for easy local development
- **Sample Chilean e-commerce data** for realistic demos
- **Modern Airflow 2.x syntax** with `@task` decorator and TaskFlow API

## 🚀 Quick Start

```bash
# Clone and enter project
cd python-airflow-pipelines

# Run setup
chmod +x scripts/setup.sh
./scripts/setup.sh

# Or manually:
mkdir -p data/output logs
docker-compose up -d
```

Open **http://localhost:8080** → Login: `admin` / `admin`

## 📋 DAGs

| DAG | Schedule | Description |
|-----|----------|-------------|
| `etl_csv_pipeline` | Daily | Extract → Transform → Load CSV pipeline with Pandas |
| `api_data_ingestion` | Hourly | Fetch JSONPlaceholder API, transform, save to JSON |
| `data_quality_checks` | Daily | Conditional data validation with BranchPythonOperator |
| `generate_reports` | Weekly | KPI calculation and report generation with XCom |
| `parallel_processing` | Monthly | Regional parallel processing with TaskGroup |

### ETL CSV Pipeline
Classic Extract-Transform-Load: reads sales CSV, cleans data, adds calculated columns (total amount, day of week), outputs transformed CSV.

### API Data Ingestion
Fetches posts from JSONPlaceholder, filters long posts, aggregates by user, saves timestamped JSON summaries.

### Data Quality Checks
Sequential validation with branching: checks file existence → row count → null values → data types. Routes to alert on any failure.

### Generate Reports
Reads sales data, computes KPIs (total revenue, avg order value, top products, regional breakdown), generates formatted text report. Uses XCom to pass data between tasks.

### Parallel Processing
Demonstrates TaskGroup with three parallel branches processing north/south/central regions, then merges results into consolidated JSON report.

## 🏗️ Architecture

```
┌─────────────┐     ┌──────────────┐     ┌────────────────┐
│   Postgres   │◄────│  Airflow     │────►│   Airflow      │
│   (metadata) │     │  Scheduler   │     │   Webserver    │
└─────────────┘     └──────┬───────┘     └────────────────┘
                           │                    :8080
                    ┌──────┴───────┐
                    │    DAGs/     │
                    │  5 pipelines │
                    └──────────────┘
```

## 📁 Project Structure

```
python-airflow-pipelines/
├── dags/
│   ├── etl_csv_pipeline.py
│   ├── api_data_ingestion.py
│   ├── data_quality_checks.py
│   ├── generate_reports.py
│   └── parallel_processing.py
├── data/
│   ├── sales_data.csv
│   └── customers.csv
├── plugins/
├── scripts/
│   └── setup.sh
├── tests/
│   └── test_dags.py
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## 📸 Airflow UI

Once running, the Airflow web UI at `localhost:8080` shows:
- **DAGs List** — All 5 DAGs with toggle, schedule, and last run status
- **Graph View** — Visual task dependencies for each DAG
- **Gantt Chart** — Task execution timeline for parallel processing DAG

## ➕ Adding New DAGs

1. Create a new `.py` file in `dags/`
2. Define your DAG using the `@dag` decorator or `with DAG(...)` context
3. The scheduler auto-detects new files — no restart needed

```python
from airflow.decorators import dag, task
from datetime import datetime

@dag(schedule="@daily", start_date=datetime(2024, 1, 1), catchup=False)
def my_new_pipeline():
    @task()
    def hello():
        print("Hello from my new DAG!")
    
    hello()

my_new_pipeline()
```

## 🛠️ Tech Stack

- **Python 3.11**
- **Apache Airflow 2.8**
- **Pandas** — Data transformation
- **PostgreSQL 15** — Airflow metadata DB
- **Docker & Docker Compose**

## 👤 Author

**Pablo Valverde** — [pablov.dev](https://pablov.dev)
