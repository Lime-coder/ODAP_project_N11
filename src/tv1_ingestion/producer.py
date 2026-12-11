"""
TV1 Module — Kafka POS Credit Card Transaction Producer.

BRANCH: feat/tv1-ingestion-fx
OWNER:  TV1

Simulates real-time POS credit card swipes by reading `User0_credit_card_transactions.csv`
with `csv.DictReader` and publishing JSON messages to `KAFKA_TOPIC`.
Supports `--mode demo` (1-5s random delay, optional `--demo-curated`) and `--mode bulk`.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import sys
import time
from pathlib import Path

from kafka import KafkaProducer

SRC_DIR = str(Path(__file__).resolve().parents[1])
if SRC_DIR not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from shared.contracts import (  # noqa: E402
    CSV_TO_KAFKA_MAP,
    FRAUD_YES_VALUE,
    KAFKA_BOOTSTRAP_HOST,
    KAFKA_TOPIC,
)


def _map_row(raw: dict[str, str]) -> dict[str, str]:
    return {kafka_key: (raw.get(csv_col) or "").strip() for csv_col, kafka_key in CSV_TO_KAFKA_MAP.items()}


def _load_rows(csv_path: Path, demo_curated: bool = False, limit: int = 0) -> list[dict[str, str]]:
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        all_rows = [_map_row(raw) for raw in csv.DictReader(f)]

    if not demo_curated:
        return all_rows[:limit] if limit > 0 else all_rows

    # Interleave normal, ONLINE, comma-containing Errors?, and Fraud rows at the front
    normal, online, errors, fraud = [], [], [], []
    used_indices: set[int] = set()

    for idx, row in enumerate(all_rows):
        if row["is_fraud"] == FRAUD_YES_VALUE and len(fraud) < 5:
            fraud.append(row)
            used_indices.add(idx)
        elif "," in row["errors"] and len(errors) < 3:
            errors.append(row)
            used_indices.add(idx)
        elif row["merchant_city"].upper() == "ONLINE" and row["is_fraud"] != FRAUD_YES_VALUE and len(online) < 4:
            online.append(row)
            used_indices.add(idx)
        elif row["is_fraud"] != FRAUD_YES_VALUE and not row["errors"] and len(normal) < 10:
            normal.append(row)
            used_indices.add(idx)

    curated: list[dict[str, str]] = []
    buckets = [normal, online, errors, fraud]
    while any(buckets):
        for bucket in buckets:
            if bucket:
                curated.append(bucket.pop(0))

    remaining = [row for idx, row in enumerate(all_rows) if idx not in used_indices]
    combined = curated + remaining
    return combined[:limit] if limit > 0 else combined


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka POS Credit Card Producer")
    parser.add_argument("--mode", choices=["demo", "bulk"], default="demo")
    parser.add_argument("--csv", default="data/User0_credit_card_transactions.csv")
    parser.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP_HOST)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--limit", type=int, default=0, help="0 = send all rows")
    parser.add_argument("--min-delay", type=float, default=1.0)
    parser.add_argument("--max-delay", type=float, default=5.0)
    parser.add_argument(
        "--demo-curated",
        action="store_true",
        help="Interleave normal, ONLINE, comma-error, and Fraud rows at the start for live demos",
    )
    args = parser.parse_args()

    if args.min_delay < 0 or args.max_delay < args.min_delay:
        parser.error("--min-delay must be >= 0 and <= --max-delay")

    csv_path = Path(args.csv)
    if not csv_path.is_absolute():
        csv_path = Path(__file__).resolve().parents[2] / csv_path
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV dataset not found: {csv_path}")

    rows = _load_rows(csv_path, demo_curated=args.demo_curated, limit=args.limit)
    total_rows = len(rows)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
    )

    sent_count = 0
    valid_count = 0
    fraud_count = 0
    error_count = 0
    start_ts = time.time()

    print(
        f"[START] mode={args.mode} | topic={args.topic} | bootstrap={args.bootstrap} | "
        f"rows={total_rows} | curated={args.demo_curated}"
    )

    try:
        for idx, payload in enumerate(rows, start=1):
            key = f"User{payload['user']}_Card{payload['card']}"
            future = producer.send(args.topic, key=key, value=payload)
            if args.mode == "demo":
                future.get(timeout=10)

            sent_count += 1
            if payload["is_fraud"] == FRAUD_YES_VALUE:
                fraud_count += 1
            else:
                valid_count += 1
            if payload["errors"]:
                error_count += 1

            if args.mode == "demo":
                delay = random.uniform(args.min_delay, args.max_delay) if idx < total_rows else 0.0
                date_str = f"{int(payload['day']):02d}/{int(payload['month']):02d}/{payload['year']}"
                err_tag = f" | ERR='{payload['errors']}'" if payload["errors"] else ""
                print(
                    f"[LIVE {idx:03d}/{total_rows}] {key} | {date_str} {payload['time']} | "
                    f"{payload['amount']:>8} | {payload['merchant_city']:<15} | "
                    f"FRAUD={payload['is_fraud']}{err_tag} | next={delay:.2f}s"
                )
                if delay > 0:
                    time.sleep(delay)
            else:
                if idx % 2000 == 0 or idx == total_rows:
                    elapsed = time.time() - start_ts
                    print(f"[BULK] Sent {idx}/{total_rows} rows ({elapsed:.1f}s)")
    except KeyboardInterrupt:
        print("\n[INTERRUPTED] Stopping producer gracefully...")
    finally:
        producer.flush()
        producer.close()
        elapsed = time.time() - start_ts
        print(
            f"[SUMMARY] sent={sent_count} | valid={valid_count} | fraud={fraud_count} | "
            f"errors={error_count} | elapsed={elapsed:.2f}s"
        )


if __name__ == "__main__":
    main()
