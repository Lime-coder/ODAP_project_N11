"""
TV3 Module — Daily Airflow DAG: HDFS Streaming -> Gold CSV -> Power BI Exports (STUB).

BRANCH: feat/tv3-airflow-pbi
OWNER:  TV3
"""

from __future__ import annotations

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

from shared.contracts import (
    HDFS_ANALYTICS_STREAM_DIR,
    HDFS_GOLD_DIR,
    HDFS_VALID_STREAM_DIR,
)


def placeholder_compact_task() -> None:
    print(
        f"[TV3 STUB] Sẽ gộp {HDFS_VALID_STREAM_DIR} và {HDFS_ANALYTICS_STREAM_DIR} "
        f"ra {HDFS_GOLD_DIR} và /opt/airflow/exports/"
    )


with DAG(
    dag_id="daily_hdfs_to_powerbi",
    description="Gộp file CSV streaming từ HDFS mỗi ngày và xuất bản sạch cho Power BI",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={
        "owner": "tv3",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["odap", "n11", "hdfs", "powerbi"],
) as dag:
    compact_and_export = PythonOperator(
        task_id="compact_hdfs_and_export_for_powerbi",
        python_callable=placeholder_compact_task,
    )
