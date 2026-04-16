"""
airflow/dags/job_pipeline_daily.py
-----------------------------------
Main DAG: orchestrates the full ingestion pipeline on a daily schedule.

Task dependency graph:
    fetch_adzuna ──┐
                   ├──> consume_to_minio ──> run_dbt ──> notify_done
    fetch_remotive─┘

Why these dependencies?
- Both producers must finish BEFORE the consumer runs
  (consumer reads what the producers wrote to Kafka)
- dbt runs AFTER the consumer (transforms data already in MinIO/DuckDB)
- notify_done always runs last (success or failure summary)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# ── Default arguments applied to every task ───────────────────────────────────
# retries=2: if a task fails, retry twice before marking it as failed
# retry_delay: wait 5 minutes between retries
# email_on_failure=False: we use logs instead (no SMTP configured)
default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="job_pipeline_daily",
    description="Fetch jobs from Adzuna + Remotive, push to Kafka, consume to MinIO, transform with dbt",
    default_args=default_args,
    # Run every day at 6:00 AM UTC
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,          # don't run missed historical runs on first deploy
    max_active_runs=1,      # prevent overlapping runs
    tags=["ingestion", "daily"],
) as dag:

    # ── Task 1a: fetch from Adzuna ────────────────────────────────────────────
    # Calls adzuna_producer.run() which:
    #   1. Queries Adzuna API for 5 keywords x 3 pages = up to 750 offers
    #   2. Normalizes each offer to the common schema
    #   3. Publishes them to Kafka topic "jobs-raw"
    def fetch_adzuna():
        import sys
        sys.path.insert(0, "/opt/airflow/ingestion")
        from ingestion.adzuna_producer import run
        run()

    task_fetch_adzuna = PythonOperator(
        task_id="fetch_adzuna",
        python_callable=fetch_adzuna,
        execution_timeout=timedelta(minutes=15),
    )

    # ── Task 1b: fetch from Remotive ─────────────────────────────────────────
    # Runs in parallel with fetch_adzuna (no dependency between them).
    # Calls remotive_producer.run() which:
    #   1. Queries Remotive API with 5 search terms
    #   2. Normalizes and deduplicates
    #   3. Publishes to the same Kafka topic "jobs-raw"
    def fetch_remotive():
        import sys
        sys.path.insert(0, "/opt/airflow/ingestion")
        from ingestion.remotive_producer import run
        run()

    task_fetch_remotive = PythonOperator(
        task_id="fetch_remotive",
        python_callable=fetch_remotive,
        execution_timeout=timedelta(minutes=10),
    )

    # ── Task 2: consume Kafka → MinIO ────────────────────────────────────────
    # Reads all messages from the "jobs-raw" topic that haven't been processed
    # yet by the "minio-writer" consumer group.
    # Writes batches of 100 messages as Parquet files in MinIO.
    # Stops after draining the current backlog (max_messages=5000 safety limit).
    def consume_to_minio():
        import sys
        sys.path.insert(0, "/opt/airflow/ingestion")
        from ingestion.kafka_consumer import run
        run(max_messages=5000)

    task_consume = PythonOperator(
        task_id="consume_to_minio",
        python_callable=consume_to_minio,
        execution_timeout=timedelta(minutes=20),
    )

    # ── Task 3: run dbt transformations ──────────────────────────────────────
    # Runs dbt models in order: staging -> marts
    # BashOperator is used because dbt is a CLI tool.
    # --select: run all models
    # --profiles-dir: where dbt looks for connection config (profiles.yml)
    task_dbt = BashOperator(
        task_id="run_dbt",
        bash_command=(
            "cd /opt/airflow/dbt && "
            "dbt run --select staging+ --profiles-dir . && "
            "dbt test --select staging+ --profiles-dir ."
        ),
        execution_timeout=timedelta(minutes=15),
    )

    # ── Task 4: notify done ───────────────────────────────────────────────────
    # Simple log message confirming the pipeline completed.
    # In production you'd send a Slack message or email here.
    task_notify = BashOperator(
        task_id="notify_done",
        bash_command='echo "Pipeline completed at $(date -u). Check MinIO and dashboard."',
        trigger_rule="all_done",  # runs whether upstream tasks succeeded or failed
    )

    # ── Wire up dependencies ──────────────────────────────────────────────────
    # fetch_adzuna  ─┐
    #                ├──> consume_to_minio ──> run_dbt ──> notify_done
    # fetch_remotive─┘
    [task_fetch_adzuna, task_fetch_remotive] >> task_consume >> task_dbt >> task_notify