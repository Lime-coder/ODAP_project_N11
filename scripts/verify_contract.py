"""
Contract Validator — Verifies every pluggable module adheres strictly to `shared/contracts.py`.

Usage:
  python scripts/verify_contract.py --module contracts   # Offline check (CI + local)
  python scripts/verify_contract.py --module fx          # TV1: Vietcombank API + scraping fallback
  python scripts/verify_contract.py --module producer    # TV1: Kafka topic JSON contract
  python scripts/verify_contract.py --module spark       # TV2: HDFS streaming CSV contract
  python scripts/verify_contract.py --module airflow     # TV3: HDFS gold + ./exports CSV contract
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from shared.contracts import (
    ANALYTICS_COLUMNS,
    DAILY_MERCHANT_SUMMARY_COLUMNS,
    DATE_REGEX,
    EXPORT_ANALYTICS_FILENAME,
    EXPORT_DAILY_SUMMARY_FILENAME,
    EXPORT_VALID_FILENAME,
    FRAUD_YES_VALUE,
    FX_VALID_SOURCES,
    HDFS_ANALYTICS_STREAM_DIR,
    HDFS_GOLD_ANALYTICS_FILE,
    HDFS_GOLD_DAILY_SUMMARY_FILE,
    HDFS_GOLD_VALID_FILE,
    HDFS_VALID_STREAM_DIR,
    KAFKA_BOOTSTRAP_HOST,
    KAFKA_MESSAGE_FIELDS,
    KAFKA_TOPIC,
    TIME_REGEX,
    VALID_COLUMNS,
    WEBHDFS_HOST_URL,
)


def _assert(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def _validate_csv_rows(
    rows: list[dict[str, str]],
    expected_columns: list[str],
    label: str,
    check_no_fraud: bool = False,
) -> None:
    _assert(len(rows) > 0, f"{label}: CSV has 0 data rows")
    actual_cols = list(rows[0].keys())
    _assert(
        actual_cols == expected_columns,
        f"{label}: header mismatch.\n  Expected: {expected_columns}\n  Actual:   {actual_cols}",
    )
    for idx, row in enumerate(rows[:200], start=1):
        if "transaction_date" in row:
            _assert(
                bool(DATE_REGEX.match(row["transaction_date"])),
                f"{label} row {idx}: invalid date '{row['transaction_date']}' (expected dd/mm/yyyy)",
            )
        if "transaction_time" in row:
            _assert(
                bool(TIME_REGEX.match(row["transaction_time"])),
                f"{label} row {idx}: invalid time '{row['transaction_time']}' (expected hh:mm:ss)",
            )
        if "amount_usd" in row and "exchange_rate" in row and "amount_vnd" in row:
            usd = float(row["amount_usd"])
            rate = float(row["exchange_rate"])
            vnd = float(row["amount_vnd"])
            expected_vnd = round(usd * rate, 2)
            _assert(
                abs(vnd - expected_vnd) <= 1.0,
                f"{label} row {idx}: amount_vnd={vnd} != round({usd}*{rate},2)={expected_vnd}",
            )
        if check_no_fraud and "is_fraud" in row:
            _assert(
                row["is_fraud"] != FRAUD_YES_VALUE,
                f"{label} row {idx}: fraud row leaked into valid dataset!",
            )


def verify_contracts() -> None:
    _assert(len(VALID_COLUMNS) == 8, "VALID_COLUMNS should have 8 fields")
    _assert(ANALYTICS_COLUMNS[: len(VALID_COLUMNS)] == VALID_COLUMNS, "ANALYTICS_COLUMNS must extend VALID_COLUMNS")

    sample_valid = ROOT / "data" / "exports" / "samples" / "sample_valid_transactions.csv"
    sample_analytics = ROOT / "data" / "exports" / "samples" / "sample_analytics_transactions.csv"
    if sample_valid.exists():
        with sample_valid.open("r", encoding="utf-8", newline="") as f:
            _validate_csv_rows(list(csv.DictReader(f)), VALID_COLUMNS, "sample_valid_transactions.csv")
    if sample_analytics.exists():
        with sample_analytics.open("r", encoding="utf-8", newline="") as f:
            _validate_csv_rows(list(csv.DictReader(f)), ANALYTICS_COLUMNS, "sample_analytics_transactions.csv")
    print("[PASS] Shared contracts & sample fixtures are valid.")


def verify_fx() -> None:
    from tv1_ingestion.vcb_rate import get_usd_to_vnd_rate

    live = get_usd_to_vnd_rate(force_refresh=True)
    for key in ("currency", "rate", "source", "fetched_at"):
        _assert(key in live, f"FX response missing key '{key}': {live}")
    _assert(isinstance(live["rate"], (int, float)) and live["rate"] > 10000, f"Unrealistic VND rate: {live}")
    _assert(live["source"] in FX_VALID_SOURCES, f"Invalid FX source: {live['source']}")
    _assert(live["source"] != "stub", "FX module is still returning stub! Implement API + Scraping.")

    # Force API failure to prove Web Scraping fallback works
    fallback_test = get_usd_to_vnd_rate(
        api_url="http://127.0.0.1:1/force-api-failure",
        force_refresh=True,
    )
    _assert(
        fallback_test["source"] in ("scraping", "fallback"),
        f"Expected 'scraping' (or 'fallback') when API fails, got: {fallback_test}",
    )
    print(f"[PASS] FX verified | primary={live['source']} ({live['rate']}) | broken_api={fallback_test['source']} ({fallback_test['rate']})")


def verify_producer() -> None:
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_HOST,
        auto_offset_reset="earliest",
        consumer_timeout_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    messages = []
    for msg in consumer:
        messages.append(msg.value)
        if len(messages) >= 5:
            break
    consumer.close()

    _assert(len(messages) > 0, f"No messages found on Kafka topic '{KAFKA_TOPIC}' at {KAFKA_BOOTSTRAP_HOST}")
    expected_keys = set(KAFKA_MESSAGE_FIELDS)
    for i, payload in enumerate(messages, start=1):
        _assert(isinstance(payload, dict), f"Kafka message #{i} is not a JSON object")
        missing = expected_keys - set(payload.keys())
        _assert(not missing, f"Kafka message #{i} missing required keys: {sorted(missing)}")
    print(f"[PASS] Kafka producer verified ({len(messages)} sample JSON messages checked on '{KAFKA_TOPIC}').")


def _read_hdfs_part_csvs(client, hdfs_dir: str, expected_cols: list[str]) -> list[dict[str, str]]:
    entries = client.list_status(hdfs_dir)
    csv_files = [e["pathSuffix"] for e in entries if e["type"] == "FILE" and e["pathSuffix"].endswith(".csv")]
    _assert(len(csv_files) > 0, f"No .csv part files found in HDFS directory {hdfs_dir}")

    all_rows: list[dict[str, str]] = []
    for fname in csv_files:
        text = client.read_text(f"{hdfs_dir}/{fname}")
        reader = csv.DictReader(io.StringIO(text))
        if reader.fieldnames == expected_cols:
            all_rows.extend(reader)
        else:
            # Handle headerless Spark part files if header=false was used
            raw_reader = csv.reader(io.StringIO(text))
            for raw_row in raw_reader:
                if not raw_row:
                    continue
                _assert(
                    len(raw_row) == len(expected_cols),
                    f"{hdfs_dir}/{fname}: expected {len(expected_cols)} cols, got {len(raw_row)}",
                )
                all_rows.append(dict(zip(expected_cols, raw_row)))
    return all_rows


def verify_spark() -> None:
    from shared.webhdfs import WebHDFSClient

    client = WebHDFSClient(base_url=WEBHDFS_HOST_URL, rewrite_datanode_host="localhost")
    valid_rows = _read_hdfs_part_csvs(client, HDFS_VALID_STREAM_DIR, VALID_COLUMNS)
    analytics_rows = _read_hdfs_part_csvs(client, HDFS_ANALYTICS_STREAM_DIR, ANALYTICS_COLUMNS)

    _validate_csv_rows(valid_rows, VALID_COLUMNS, HDFS_VALID_STREAM_DIR)
    _validate_csv_rows(analytics_rows, ANALYTICS_COLUMNS, HDFS_ANALYTICS_STREAM_DIR)

    fraud_count = sum(1 for r in analytics_rows if r["is_fraud"] == FRAUD_YES_VALUE)
    if fraud_count > 0:
        _assert(
            len(valid_rows) <= len(analytics_rows) - fraud_count,
            f"Fraud filter check failed: valid={len(valid_rows)}, analytics={len(analytics_rows)}, fraud={fraud_count}",
        )
    print(f"[PASS] Spark -> HDFS verified | valid={len(valid_rows)} rows, analytics={len(analytics_rows)} rows (fraud={fraud_count}).")


def verify_airflow() -> None:
    from shared.webhdfs import WebHDFSClient

    exports_dir = ROOT / "data" / "exports"
    checks = [
        (exports_dir / EXPORT_VALID_FILENAME, HDFS_GOLD_VALID_FILE, VALID_COLUMNS),
        (exports_dir / EXPORT_ANALYTICS_FILENAME, HDFS_GOLD_ANALYTICS_FILE, ANALYTICS_COLUMNS),
        (exports_dir / EXPORT_DAILY_SUMMARY_FILENAME, HDFS_GOLD_DAILY_SUMMARY_FILE, DAILY_MERCHANT_SUMMARY_COLUMNS),
    ]
    client = WebHDFSClient(base_url=WEBHDFS_HOST_URL, rewrite_datanode_host="localhost")

    for local_path, hdfs_path, cols in checks:
        _assert(local_path.exists(), f"Missing exported file: {local_path}")
        with local_path.open("r", encoding="utf-8", newline="") as f:
            local_rows = list(csv.DictReader(f))
        _validate_csv_rows(local_rows, cols, str(local_path))

        hdfs_text = client.read_text(hdfs_path)
        hdfs_rows = list(csv.DictReader(io.StringIO(hdfs_text)))
        _validate_csv_rows(hdfs_rows, cols, f"HDFS:{hdfs_path}")

    print("[PASS] Airflow -> HDFS Gold & ./exports CSVs verified.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify ODAP Project N11 module contracts")
    parser.add_argument(
        "--module",
        choices=["contracts", "fx", "producer", "spark", "airflow"],
        default="contracts",
    )
    args = parser.parse_args()

    runners = {
        "contracts": verify_contracts,
        "fx": verify_fx,
        "producer": verify_producer,
        "spark": verify_spark,
        "airflow": verify_airflow,
    }
    try:
        runners[args.module]()
        return 0
    except Exception as exc:
        print(f"[FAIL] Contract check failed for '{args.module}': {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
