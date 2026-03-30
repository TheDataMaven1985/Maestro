"""
pipelines/examples/daily_sales_pipeline.py

Example production pipeline definition using the Orchestrator SDK.

This pipeline:
  1. Extracts raw sales data from the source database
  2. Transforms and aggregates it
  3. Loads the result into the data warehouse
  4. Sends a completion notification

Registration:
    python -m pipelines.examples.daily_sales_pipeline

Or via the CLI:
    orchestrator register pipelines/examples/daily_sales_pipeline.py
"""
from __future__ import annotations

import httpx

from orchestrator_sdk import Pipeline, Task

# Pipeline definition

with Pipeline(
    "daily_sales",
    description="Daily ETL: extract raw sales → transform → warehouse load → notify",
    schedule="0 6 * * *",     # 06:00 UTC every day
    tags=["finance", "etl", "daily"],
    default_args={
        "owner": "data-engineering",
        "slack_channel": "#data-alerts",
    },
) as daily_sales:

    extract = Task(
        "extract",
        image="myteam/etl:v2.1.0",
        command=["python", "-m", "jobs.extract_sales"],
        env={
            "SOURCE_DB": "postgresql://source-db:5432/sales",
            "OUTPUT_PATH": "s3://my-bucket/raw/sales/{{logical_date}}",
        },
        retries=3,
        retry_delay_seconds=60,
        timeout_seconds=1800,
        cpu_request="500m",
        memory_request="1Gi",
        memory_limit="2Gi",
    )

    transform = Task(
        "transform",
        image="myteam/etl:v2.1.0",
        command=["python", "-m", "jobs.transform_sales"],
        env={
            "INPUT_PATH":  "s3://my-bucket/raw/sales/{{logical_date}}",
            "OUTPUT_PATH": "s3://my-bucket/transformed/sales/{{logical_date}}",
        },
        depends_on=[extract],
        retries=2,
        retry_delay_seconds=30,
        timeout_seconds=3600,
        cpu_request="1000m",
        cpu_limit="2000m",
        memory_request="2Gi",
        memory_limit="4Gi",
    )

    load = Task(
        "load",
        image="myteam/etl:v2.1.0",
        command=["python", "-m", "jobs.load_warehouse"],
        env={
            "INPUT_PATH": "s3://my-bucket/transformed/sales/{{logical_date}}",
            "TARGET_TABLE": "sales.daily_aggregates",
        },
        depends_on=[transform],
        retries=1,
        timeout_seconds=1800,
        cpu_request="250m",
        memory_request="512Mi",
    )

    notify = Task(
        "notify",
        image="myteam/notifications:v1.0.0",
        command=["python", "-m", "jobs.notify_completion"],
        env={
            "PIPELINE_NAME": "daily_sales",
            "SLACK_WEBHOOK_SECRET": "slack-webhook-secret",
        },
        depends_on=[load],
        retries=2,
        timeout_seconds=60,
        cpu_request="50m",
        memory_request="64Mi",
    )


# Export and register

PIPELINE_DEFINITION = daily_sales.export()


def register(api_base_url: str = "http://localhost:8000") -> None:
    """Register this pipeline with the orchestrator API."""
    response = httpx.post(
        f"{api_base_url}/api/v1/pipelines/",
        json={"definition": PIPELINE_DEFINITION.model_dump(mode="json")},
        timeout=30,
    )
    response.raise_for_status()
    data = response.json()
    print(f"Registered pipeline '{data['name']}' version {data['version']}")


if __name__ == "__main__":
    import os
    api_url = os.getenv("ORCHESTRATOR_API_URL", "http://localhost:8000")
    register(api_url)