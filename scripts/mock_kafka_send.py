"""
Mock Kafka Sender for TV2 (Spark Streaming independent testing).

Sends a curated 15-row slice from `data/User0_credit_card_transactions.csv`
containing normal transactions, ONLINE transactions, comma-containing Errors?,
and Is Fraud? = Yes rows so TV2 can test Spark Streaming without waiting for TV1.

Usage:
    python scripts/mock_kafka_send.py
"""

from __future__ import annotations

import csv
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from shared.contracts import CSV_TO_KAFKA_MAP, KAFKA_BOOTSTRAP_HOST, KAFKA_TOPIC


def pick_curated_rows(csv_path: Path, normal_n: int = 10, fraud_n: int = 3, error_n: int = 2) -> list[dict]:
    normal, fraud, errors = [], [], []
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            mapped = {kafka_key: row[csv_col] for csv_col, kafka_key in CSV_TO_KAFKA_MAP.items()}
            if row["Is Fraud?"] == "Yes" and len(fraud) < fraud_n:
                fraud.append(mapped)
            elif "," in row["Errors?"] and len(errors) < error_n:
                errors.append(mapped)
            elif row["Is Fraud?"] == "No" and len(normal) < normal_n:
                normal.append(mapped)
            if len(normal) >= normal_n and len(fraud) >= fraud_n and len(errors) >= error_n:
                break
    return normal + errors + fraud


def main() -> None:
    from kafka import KafkaProducer

    csv_path = ROOT / "data" / "User0_credit_card_transactions.csv"
    rows = pick_curated_rows(csv_path)

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_HOST,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    for i, payload in enumerate(rows, start=1):
        producer.send(KAFKA_TOPIC, value=payload)
        print(
            f"[MOCK {i:02d}/{len(rows)}] Card={payload['card']} Amount={payload['amount']} "
            f"Fraud={payload['is_fraud']} Errors='{payload['errors']}'"
        )
        time.sleep(0.2)
    producer.flush()
    producer.close()
    print(f"[DONE] Sent {len(rows)} curated mock messages to '{KAFKA_TOPIC}'.")


if __name__ == "__main__":
    main()
