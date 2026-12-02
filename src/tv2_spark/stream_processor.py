"""
TV2 Module — PySpark Structured Streaming Processor (STUB).

BRANCH: feat/tv2-spark
OWNER:  TV2

Chạy trong container `odap-spark` (Windows PowerShell 1 dòng):
    docker exec -it odap-spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /workspace/src/tv2_spark/stream_processor.py
"""

from __future__ import annotations

from shared.contracts import (
    ANALYTICS_COLUMNS,
    HDFS_ANALYTICS_STREAM_DIR,
    HDFS_DEFAULT_FS,
    HDFS_VALID_STREAM_DIR,
    KAFKA_BOOTSTRAP_INTERNAL,
    KAFKA_TOPIC,
    VALID_COLUMNS,
)
from tv1_ingestion.vcb_rate import get_usd_to_vnd_rate


def main() -> None:
    fx = get_usd_to_vnd_rate()
    raise NotImplementedError(
        "TV2 TODO: cài đặt job PySpark Structured Streaming.\n"
        f"  Kafka:     {KAFKA_BOOTSTRAP_INTERNAL} / {KAFKA_TOPIC}\n"
        f"  HDFS:      {HDFS_DEFAULT_FS}{HDFS_VALID_STREAM_DIR} ({len(VALID_COLUMNS)} cols)\n"
        f"             {HDFS_DEFAULT_FS}{HDFS_ANALYTICS_STREAM_DIR} ({len(ANALYTICS_COLUMNS)} cols)\n"
        f"  FX sample: {fx}"
    )


if __name__ == "__main__":
    main()
