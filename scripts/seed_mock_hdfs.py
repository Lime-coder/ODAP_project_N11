"""
Mock HDFS Seeder & Sample Fixture Generator for TV3 (Airflow & Power BI independent testing).

Usage:
  Generate tracked local sample CSVs in `exports/samples/` (no Docker needed):
      python scripts/seed_mock_hdfs.py --local-samples

  Upload realistic `part-0000.csv` & `part-0001.csv` into HDFS `/data/streaming/...`
  so TV3 can build and test the Airflow DAG before TV2 finishes Spark Streaming:
      python scripts/seed_mock_hdfs.py --upload-hdfs
"""

from __future__ import annotations

import argparse
import csv
import io
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from shared.contracts import (
    ANALYTICS_COLUMNS,
    DEFAULT_FALLBACK_USD_VND_RATE,
    FRAUD_YES_VALUE,
    HDFS_ANALYTICS_STREAM_DIR,
    HDFS_GOLD_DIR,
    HDFS_VALID_STREAM_DIR,
    VALID_COLUMNS,
    WEBHDFS_HOST_URL,
)


def transform_row(raw: dict[str, str], rate: float) -> dict[str, object]:
    year, month, day = int(raw["Year"]), int(raw["Month"]), int(raw["Day"])
    dt = datetime(year, month, day)
    hh, mm = raw["Time"].split(":")
    amount_usd = float(raw["Amount"].replace("$", "").strip())
    amount_vnd = round(amount_usd * rate, 2)
    errors = raw["Errors?"].strip()

    return {
        "credit_card": f"User{raw['User']}_Card{raw['Card']}",
        "transaction_date": dt.strftime("%d/%m/%Y"),
        "transaction_time": f"{int(hh):02d}:{int(mm):02d}:00",
        "merchant_name": raw["Merchant Name"],
        "merchant_city": raw["Merchant City"],
        "amount_usd": amount_usd,
        "exchange_rate": rate,
        "amount_vnd": amount_vnd,
        "user_id": int(raw["User"]),
        "card_id": int(raw["Card"]),
        "year": year,
        "month": month,
        "day": day,
        "hour": int(hh),
        "day_of_week": dt.strftime("%a"),
        "is_weekend": 1 if dt.weekday() >= 5 else 0,
        "use_chip": raw["Use Chip"],
        "merchant_state": raw["Merchant State"],
        "mcc": raw["MCC"],
        "errors": errors,
        "has_error": 1 if errors else 0,
        "is_fraud": raw["Is Fraud?"],
    }


def build_sample_datasets(csv_path: Path, max_normal: int = 40, max_fraud: int = 10) -> tuple[list[dict], list[dict]]:
    rate = DEFAULT_FALLBACK_USD_VND_RATE
    normal_rows, fraud_rows = [], []

    with csv_path.open("r", encoding="utf-8", newline="") as f:
        for raw in csv.DictReader(f):
            if raw["Is Fraud?"] == FRAUD_YES_VALUE and len(fraud_rows) < max_fraud:
                fraud_rows.append(transform_row(raw, rate))
            elif raw["Is Fraud?"] != FRAUD_YES_VALUE and len(normal_rows) < max_normal:
                normal_rows.append(transform_row(raw, rate))
            if len(normal_rows) >= max_normal and len(fraud_rows) >= max_fraud:
                break

    analytics = normal_rows + fraud_rows
    valid = [{col: r[col] for col in VALID_COLUMNS} for r in normal_rows]
    return valid, analytics


def to_csv_string(rows: list[dict], columns: list[str]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed mock HDFS streaming CSVs or local sample fixtures")
    parser.add_argument("--local-samples", action="store_true", help="Write tracked sample CSVs to exports/samples/")
    parser.add_argument("--upload-hdfs", action="store_true", help="Upload mock part-*.csv files to HDFS")
    args = parser.parse_args()

    if not args.local_samples and not args.upload_hdfs:
        args.local_samples = True

    csv_path = ROOT / "data" / "User0_credit_card_transactions.csv"
    valid_rows, analytics_rows = build_sample_datasets(csv_path)

    if args.local_samples:
        out_dir = ROOT / "data" / "exports" / "samples"
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "sample_valid_transactions.csv").write_text(
            to_csv_string(valid_rows, VALID_COLUMNS), encoding="utf-8"
        )
        (out_dir / "sample_analytics_transactions.csv").write_text(
            to_csv_string(analytics_rows, ANALYTICS_COLUMNS), encoding="utf-8"
        )
        print(f"[DONE] Wrote {len(valid_rows)} valid & {len(analytics_rows)} analytics sample rows to {out_dir}")

    if args.upload_hdfs:
        from shared.webhdfs import WebHDFSClient

        client = WebHDFSClient(base_url=WEBHDFS_HOST_URL, rewrite_datanode_host="localhost")
        for d in (HDFS_VALID_STREAM_DIR, HDFS_ANALYTICS_STREAM_DIR, HDFS_GOLD_DIR):
            client.mkdirs(d)

        mid_v = len(valid_rows) // 2
        mid_a = len(analytics_rows) // 2
        client.write_text(f"{HDFS_VALID_STREAM_DIR}/part-0000.csv", to_csv_string(valid_rows[:mid_v], VALID_COLUMNS))
        client.write_text(f"{HDFS_VALID_STREAM_DIR}/part-0001.csv", to_csv_string(valid_rows[mid_v:], VALID_COLUMNS))
        client.write_text(
            f"{HDFS_ANALYTICS_STREAM_DIR}/part-0000.csv", to_csv_string(analytics_rows[:mid_a], ANALYTICS_COLUMNS)
        )
        client.write_text(
            f"{HDFS_ANALYTICS_STREAM_DIR}/part-0001.csv", to_csv_string(analytics_rows[mid_a:], ANALYTICS_COLUMNS)
        )
        print("[DONE] Uploaded mock part-0000.csv & part-0001.csv to HDFS streaming directories.")


if __name__ == "__main__":
    main()
