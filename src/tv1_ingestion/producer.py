"""
TV1 Module — Kafka POS Transaction Producer (STUB).

BRANCH: feat/tv1-ingestion-fx
OWNER:  TV1
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.contracts import KAFKA_BOOTSTRAP_HOST, KAFKA_TOPIC


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka POS Credit Card Producer")
    parser.add_argument("--mode", choices=["demo", "bulk"], default="demo")
    parser.add_argument("--csv", default="data/User0_credit_card_transactions.csv")
    parser.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP_HOST)
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--limit", type=int, default=0, help="0 = gửi toàn bộ dòng")
    args = parser.parse_args()
    raise NotImplementedError(
        f"TV1 TODO: cài đặt Kafka producer cho mode={args.mode}, topic={args.topic}, csv={args.csv}"
    )


if __name__ == "__main__":
    main()
