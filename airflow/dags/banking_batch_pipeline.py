"""Daily synthetic banking batch workflow; each task can be retried safely."""

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator

from airflow import DAG

PROJECT = "/opt/airflow/project"
RUN_DIR = f"{PROJECT}/data/raw/generated/airflow-{{{{ ds_nodash }}}}"
COMMON = f"cd {PROJECT} && export PYTHONPATH={PROJECT}:$PYTHONPATH && "
ALERT_EMAIL = os.getenv("ALERT_EMAIL_TO", "").strip()

with DAG(
    dag_id="banking_synthetic_batch_pipeline",
    description="Generate, ingest, validate, transform, reconcile, and load synthetic banking data.",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "email": [ALERT_EMAIL] if ALERT_EMAIL else [],
        "email_on_failure": bool(ALERT_EMAIL),
        "email_on_retry": False,
    },
    tags=["banking", "synthetic", "batch"],
) as dag:
    generate = BashOperator(
        task_id="generate_synthetic_sources",
        bash_command=COMMON + f"python -m src.data_generation.generator --profile demo --output {RUN_DIR} --seed {{{{ ds_nodash }}}}",
    )
    ingest = BashOperator(
        task_id="ingest_to_bronze",
        bash_command=COMMON + f"python -m src.ingestion.batch --input {RUN_DIR} --bronze-root {PROJECT}/data/bronze",
    )
    transform = BashOperator(
        task_id="validate_and_build_medallion",
        bash_command=COMMON + f"python -m src.processing.medallion --data-root {PROJECT}/data --rules {PROJECT}/config/anomaly_rules.toml",
    )
    quality = BashOperator(
        task_id="quality_gate_and_reconciliation",
        bash_command=COMMON + f"python {PROJECT}/scripts/check_quality.py --report {PROJECT}/data/silver/quality_report.json",
    )
    warehouse = BashOperator(
        task_id="load_postgres_star_schema",
        bash_command=COMMON + f"python {PROJECT}/database/load_warehouse.py --data-root {PROJECT}/data",
    )
    generate >> ingest >> transform >> quality >> warehouse
