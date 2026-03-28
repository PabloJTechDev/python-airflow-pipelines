"""
API Data Ingestion Pipeline
============================
Hourly pipeline that fetches data from JSONPlaceholder API, transforms and saves.

Author: Pablo Valverde — pablov.dev
"""

from __future__ import annotations

import json
import os
from datetime import datetime

import requests
from airflow.decorators import dag, task

DATA_DIR = "/opt/airflow/data"
OUTPUT_DIR = f"{DATA_DIR}/output"
API_URL = "https://jsonplaceholder.typicode.com/posts"


@dag(
    dag_id="api_data_ingestion",
    description="Fetch data from JSONPlaceholder API, transform and save",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["api", "ingestion"],
)
def api_data_ingestion():
    """Hourly API data ingestion pipeline."""

    @task()
    def fetch_data() -> list[dict]:
        """Fetch posts from JSONPlaceholder API."""
        response = requests.get(API_URL, timeout=30)
        response.raise_for_status()
        data = response.json()
        print(f"Fetched {len(data)} posts from API")
        return data

    @task()
    def transform_data(posts: list[dict]) -> dict:
        """Filter and aggregate post data."""
        # Filter posts with body > 100 chars
        long_posts = [p for p in posts if len(p.get("body", "")) > 100]

        # Aggregate by userId
        user_post_counts: dict[int, int] = {}
        for post in posts:
            uid = post["userId"]
            user_post_counts[uid] = user_post_counts.get(uid, 0) + 1

        # Top 5 users by post count
        top_users = sorted(user_post_counts.items(), key=lambda x: x[1], reverse=True)[:5]

        summary = {
            "total_posts": len(posts),
            "long_posts_count": len(long_posts),
            "top_users": [{"userId": uid, "post_count": count} for uid, count in top_users],
            "avg_title_length": sum(len(p.get("title", "")) for p in posts) / len(posts),
            "fetched_at": datetime.now().isoformat(),
        }
        print(f"Transformed: {summary['total_posts']} posts, {summary['long_posts_count']} long")
        return summary

    @task()
    def save_results(summary: dict) -> None:
        """Save transformed data to JSON."""
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_path = f"{OUTPUT_DIR}/api_summary_{timestamp}.json"

        with open(output_path, "w") as f:
            json.dump(summary, f, indent=2)
        print(f"Saved summary to {output_path}")

    raw = fetch_data()
    transformed = transform_data(raw)
    save_results(transformed)


api_data_ingestion()
