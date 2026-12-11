"""
SINGLE SOURCE OF TRUTH — ODAP Project N11 Data & Infrastructure Contracts.

PROTECTED FILE: Only the team lead (@Lime-coder) may modify this file.
All modules MUST import constants from `shared.contracts` instead of hardcoding.
"""

from __future__ import annotations

import os
import re

# 1. NETWORK & SERVICE ENDPOINTS
KAFKA_BOOTSTRAP_HOST = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
KAFKA_BOOTSTRAP_INTERNAL = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "credit_card_transactions"

HDFS_DEFAULT_FS = os.getenv("HDFS_DEFAULT_FS", "hdfs://namenode:9000")
WEBHDFS_INTERNAL_URL = os.getenv("WEBHDFS_URL", "http://namenode:9870")
WEBHDFS_HOST_URL = os.getenv("WEBHDFS_HOST_URL", "http://localhost:9870")
WEBHDFS_USER = os.getenv("WEBHDFS_USER", "root")

VCB_API_URL = os.getenv(
    "VCB_API_URL",
    "https://portal.vietcombank.com.vn/Usercontrols/TVPortal.TyGia/pXML.aspx?b=10",
)
VCB_SCRAPE_URL = os.getenv(
    "VCB_SCRAPE_URL",
    "https://www.vietcombank.com.vn/vi-VN/KHCN/Cong-cu-tien-ich/Ty-gia",
)
VCB_SCRAPE_FALLBACK_URL = os.getenv(
    "VCB_SCRAPE_FALLBACK_URL",
    "https://webgia.com/ty-gia/vietcombank/",
)
DEFAULT_FALLBACK_USD_VND_RATE = 25450.0

# 2. KAFKA MESSAGE CONTRACT (TV1 Producer -> TV2 Spark Streaming)
CSV_TO_KAFKA_MAP: dict[str, str] = {
    "User": "user",
    "Card": "card",
    "Year": "year",
    "Month": "month",
    "Day": "day",
    "Time": "time",
    "Amount": "amount",
    "Use Chip": "use_chip",
    "Merchant Name": "merchant_name",
    "Merchant City": "merchant_city",
    "Merchant State": "merchant_state",
    "Zip": "zip",
    "MCC": "mcc",
    "Errors?": "errors",
    "Is Fraud?": "is_fraud",
}
KAFKA_MESSAGE_FIELDS: list[str] = list(CSV_TO_KAFKA_MAP.values())

# 3. HDFS PATH CONTRACT (TV2 Spark -> HDFS -> TV3 Airflow)
HDFS_ROOT_DIR = "/data"
HDFS_CHECKPOINT_VALID_DIR = "/data/checkpoints/valid"
HDFS_CHECKPOINT_ANALYTICS_DIR = "/data/checkpoints/analytics"

HDFS_VALID_STREAM_DIR = "/data/streaming/valid"
HDFS_ANALYTICS_STREAM_DIR = "/data/streaming/analytics"

HDFS_GOLD_DIR = "/data/gold"
HDFS_GOLD_VALID_FILE = f"{HDFS_GOLD_DIR}/valid_transactions.csv"
HDFS_GOLD_ANALYTICS_FILE = f"{HDFS_GOLD_DIR}/analytics_transactions.csv"
HDFS_GOLD_DAILY_SUMMARY_FILE = f"{HDFS_GOLD_DIR}/daily_merchant_summary.csv"

EXPORT_VALID_FILENAME = "valid_transactions.csv"
EXPORT_ANALYTICS_FILENAME = "analytics_transactions.csv"
EXPORT_DAILY_SUMMARY_FILENAME = "daily_merchant_summary.csv"

# 4. OUTPUT CSV SCHEMAS (EXACT COLUMN NAMES & ORDER)
VALID_COLUMNS: list[str] = [
    "credit_card",
    "transaction_date",
    "transaction_time",
    "merchant_name",
    "merchant_city",
    "amount_usd",
    "exchange_rate",
    "amount_vnd",
]

ANALYTICS_COLUMNS: list[str] = VALID_COLUMNS + [
    "user_id",
    "card_id",
    "year",
    "month",
    "day",
    "hour",
    "day_of_week",
    "is_weekend",
    "use_chip",
    "merchant_state",
    "mcc",
    "errors",
    "has_error",
    "is_fraud",
]

DAILY_MERCHANT_SUMMARY_COLUMNS: list[str] = [
    "transaction_date",
    "year",
    "month",
    "day",
    "merchant_name",
    "merchant_city",
    "transaction_count",
    "total_amount_usd",
    "total_amount_vnd",
]

# 5. FORMATTING & VALIDATION RULES
DATE_FORMAT = "%d/%m/%Y"
TIME_FORMAT = "%H:%M:%S"
DATE_REGEX = re.compile(r"^\d{2}/\d{2}/\d{4}$")
TIME_REGEX = re.compile(r"^\d{2}:\d{2}:\d{2}$")
FRAUD_YES_VALUE = "Yes"
FRAUD_NO_VALUE = "No"
FX_VALID_SOURCES = ("api", "scraping", "fallback", "stub")

# 6. REPO GUARDRAILS — STRICT FOLDER OWNERSHIP BY BRANCH PREFIX
BRANCH_OWNERSHIP_RULES: dict[str, tuple[str, ...]] = {
    "feat/tv1-": ("src/tv1_ingestion/",),
    "feat/tv2-": ("src/tv2_spark/",),
    "feat/tv3-": ("src/tv3_airflow_powerbi/", "docs/analysis/"),
}

FORBIDDEN_COMMIT_REGEXES: tuple[str, ...] = (
    r"(^|/)\.env($|\.(?!example$))",
    r"(^|/)secrets/",
    r"(^|/)credentials/",
    r"\.(pem|key|p12|pfx|jks)$",
    r"\.(log|db)$",
    r"(^|/)checkpoints/",
    r"(^|/)data/exports/(?!samples/|\.gitkeep$).+\.csv$",
    r"\.(mp4|mkv|mov|avi|zip|rar|7z)$",
)
