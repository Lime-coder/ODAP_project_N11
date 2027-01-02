"""
TV3 Module — Daily Airflow DAG: HDFS Streaming -> Gold CSV -> Power BI Exports.

BRANCH: feat/tv3-airflow-pbi
OWNER:  TV3

Pipeline (@daily):
  1. compact_valid_transactions       : Read part-*.csv from HDFS_VALID_STREAM_DIR -> deduplicate & sort
                                        -> write HDFS_GOLD_VALID_FILE + /opt/airflow/exports/valid_transactions.csv
  2. compact_analytics_transactions   : Read part-*.csv from HDFS_ANALYTICS_STREAM_DIR -> deduplicate & sort
                                        -> write HDFS_GOLD_ANALYTICS_FILE + /opt/airflow/exports/analytics_transactions.csv
  3. build_daily_merchant_summary     : Aggregate valid transactions by
                                        (transaction_date, year, month, day, merchant_name, merchant_city)
                                        -> write HDFS_GOLD_DAILY_SUMMARY_FILE + /opt/airflow/exports/daily_merchant_summary.csv
  4. notify_powerbi_refresh           : Trigger Power BI Service REST API refresh when POWERBI_* env vars are set;
                                        otherwise verify local CSV exports are ready for Power BI Desktop.
"""

from __future__ import annotations

import argparse
import csv
import io
import logging
import os
import sys
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Iterable

import requests

# Ensure `shared.*` is importable both inside Airflow container (/opt/airflow/src) and host CLI
_REPO_SRC = Path(__file__).resolve().parents[2]
if str(_REPO_SRC) not in sys.path:
    sys.path.insert(0, str(_REPO_SRC))

from shared.contracts import (
    ANALYTICS_COLUMNS,
    DAILY_MERCHANT_SUMMARY_COLUMNS,
    DATE_FORMAT,
    DATE_REGEX,
    EXPORT_ANALYTICS_FILENAME,
    EXPORT_DAILY_SUMMARY_FILENAME,
    EXPORT_VALID_FILENAME,
    FRAUD_YES_VALUE,
    HDFS_ANALYTICS_STREAM_DIR,
    HDFS_GOLD_ANALYTICS_FILE,
    HDFS_GOLD_DAILY_SUMMARY_FILE,
    HDFS_GOLD_DIR,
    HDFS_GOLD_VALID_FILE,
    HDFS_VALID_STREAM_DIR,
    TIME_FORMAT,
    TIME_REGEX,
    VALID_COLUMNS,
    WEBHDFS_HOST_URL,
    WEBHDFS_INTERNAL_URL,
    WEBHDFS_USER,
)
from shared.webhdfs import WebHDFSClient

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # Allows importing/testing helper functions on Windows host without Airflow installed
    DAG = None  # type: ignore[assignment]
    PythonOperator = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

CONTAINER_AIRFLOW_ROOT = Path("/opt/airflow")
CONTAINER_EXPORTS_DIR = CONTAINER_AIRFLOW_ROOT / "exports"
HOST_FALLBACK_EXPORTS_DIR = Path(__file__).resolve().parents[3] / "data" / "exports"


def resolve_exports_dir(exports_dir: Path | None = None) -> Path:
    """Return `/opt/airflow/exports` inside Docker or `./data/exports` on host CLI."""
    if exports_dir is not None:
        return exports_dir
    env_override = os.getenv("ODAP_EXPORTS_DIR", "").strip()
    if env_override:
        return Path(env_override)
    if CONTAINER_AIRFLOW_ROOT.exists():
        return CONTAINER_EXPORTS_DIR
    return HOST_FALLBACK_EXPORTS_DIR


def build_webhdfs_client(host_mode: bool = False) -> WebHDFSClient:
    """Build WebHDFSClient for Docker network (`namenode:9870`) or host (`localhost:9870`)."""
    if host_mode:
        return WebHDFSClient(
            base_url=WEBHDFS_HOST_URL,
            user=WEBHDFS_USER,
            rewrite_datanode_host="localhost",
        )
    return WebHDFSClient(base_url=WEBHDFS_INTERNAL_URL, user=WEBHDFS_USER)


def _list_csv_part_paths(client: WebHDFSClient, hdfs_dir: str) -> list[str]:
    """List all CSV part files in `hdfs_dir` (including non-hidden partition subdirectories if any)."""
    entries = client.list_status(hdfs_dir)
    if not entries:
        return []

    csv_paths: list[str] = []
    for entry in entries:
        suffix = str(entry.get("pathSuffix", ""))
        if not suffix or suffix.startswith((".", "_")):
            continue
        entry_type = entry.get("type")
        full_path = f"{hdfs_dir.rstrip('/')}/{suffix}"
        if entry_type == "FILE" and suffix.endswith(".csv"):
            csv_paths.append(full_path)
        elif entry_type == "DIRECTORY":
            sub_entries = client.list_status(full_path)
            for sub in sub_entries:
                sub_suffix = str(sub.get("pathSuffix", ""))
                if (
                    sub.get("type") == "FILE"
                    and sub_suffix
                    and not sub_suffix.startswith((".", "_"))
                    and sub_suffix.endswith(".csv")
                ):
                    csv_paths.append(f"{full_path}/{sub_suffix}")

    return sorted(csv_paths)


def _parse_and_validate_row(
    raw_cells: list[str],
    expected_columns: list[str],
    reject_fraud: bool,
    source_label: str,
) -> dict[str, str] | None:
    """Validate a raw CSV row against contract schema, date/time regexes, and numeric rules."""
    cleaned = [cell.strip() for cell in raw_cells]
    if cleaned:
        cleaned[0] = cleaned[0].lstrip("\ufeff")

    if not cleaned or all(c == "" for c in cleaned):
        return None
    if cleaned == expected_columns:
        return None
    if len(cleaned) != len(expected_columns):
        logger.warning(
            "[SKIP] %s: expected %d columns, got %d",
            source_label,
            len(expected_columns),
            len(cleaned),
        )
        return None

    row = dict(zip(expected_columns, cleaned))

    tx_date = row.get("transaction_date", "")
    tx_time = row.get("transaction_time", "")
    if not DATE_REGEX.match(tx_date):
        logger.warning("[SKIP] %s: invalid transaction_date '%s'", source_label, tx_date)
        return None
    try:
        datetime.strptime(tx_date, DATE_FORMAT)
    except ValueError:
        logger.warning("[SKIP] %s: unparseable transaction_date '%s'", source_label, tx_date)
        return None

    if not TIME_REGEX.match(tx_time):
        logger.warning("[SKIP] %s: invalid transaction_time '%s'", source_label, tx_time)
        return None
    try:
        datetime.strptime(tx_time, TIME_FORMAT)
    except ValueError:
        logger.warning("[SKIP] %s: unparseable transaction_time '%s'", source_label, tx_time)
        return None

    try:
        usd = float(row["amount_usd"])
        rate = float(row["exchange_rate"])
        vnd = float(row["amount_vnd"])
    except (KeyError, ValueError) as exc:
        logger.warning("[SKIP] %s: invalid numeric fields (%s)", source_label, exc)
        return None

    expected_vnd = round(usd * rate, 2)
    if abs(vnd - expected_vnd) > 1.0:
        row["amount_vnd"] = str(expected_vnd)

    if reject_fraud and row.get("is_fraud") == FRAUD_YES_VALUE:
        logger.warning("[SKIP] %s: rejected fraud row in valid stream", source_label)
        return None

    return row


def _dedup_key(row: dict[str, str]) -> tuple[str, ...]:
    """
    Build deterministic natural business key for idempotent deduplication across repeated runs or replays.
    Includes `errors` and `is_fraud` when present (analytics stream) so a declined swipe and a
    subsequent approved retry within the same minute do not overwrite each other.
    """
    return (
        row["credit_card"],
        row["transaction_date"],
        row["transaction_time"],
        row["merchant_name"],
        row["merchant_city"],
        f"{float(row['amount_usd']):.2f}",
        row.get("errors", "").strip(),
        row.get("is_fraud", "").strip(),
    )


def _row_sort_key(row: dict[str, str]) -> tuple[datetime, str, str, str]:
    return (
        datetime.strptime(row["transaction_date"], DATE_FORMAT),
        row["transaction_time"],
        row["credit_card"],
        row["merchant_name"],
    )


def _serialize_csv(rows: Iterable[dict[str, object]], columns: list[str]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns, lineterminator="\n", extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def _write_local_csv_atomic(target_path: Path, content: str) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".{target_path.name}.tmp")
    tmp_path.write_text(content, encoding="utf-8", newline="")
    os.replace(tmp_path, target_path)


def _compact_stream_directory(
    client: WebHDFSClient,
    hdfs_stream_dir: str,
    hdfs_gold_file: str,
    local_export_file: Path,
    expected_columns: list[str],
    reject_fraud: bool,
) -> list[dict[str, str]]:
    """Read all `part-*.csv` from `hdfs_stream_dir`, deduplicate, sort, and publish to HDFS Gold + local exports."""
    part_paths = _list_csv_part_paths(client, hdfs_stream_dir)
    deduped: dict[tuple[str, ...], dict[str, str]] = {}

    if not part_paths:
        preserved = 0
        if local_export_file.exists():
            with local_export_file.open("r", encoding="utf-8", newline="") as f:
                for row in csv.DictReader(f):
                    if row:
                        deduped[_dedup_key(row)] = row
                        preserved += 1
        if preserved > 0:
            logger.warning(
                "[COMPACT] No CSV part files found in HDFS '%s'. Republishing %d preserved row(s) from %s to HDFS Gold.",
                hdfs_stream_dir,
                preserved,
                local_export_file,
            )
        else:
            logger.warning(
                "[COMPACT] No CSV part files found in HDFS '%s' and no prior export exists. Writing header-only CSV.",
                hdfs_stream_dir,
            )
    else:
        for part_path in part_paths:
            text = client.read_text(part_path)
            if not text or not text.strip():
                continue
            reader = csv.reader(io.StringIO(text))
            for line_no, raw_cells in enumerate(reader, start=1):
                parsed = _parse_and_validate_row(
                    raw_cells=raw_cells,
                    expected_columns=expected_columns,
                    reject_fraud=reject_fraud,
                    source_label=f"{part_path}#L{line_no}",
                )
                if parsed is not None:
                    deduped[_dedup_key(parsed)] = parsed

    sorted_rows = sorted(deduped.values(), key=_row_sort_key)
    csv_text = _serialize_csv(sorted_rows, expected_columns)

    client.mkdirs(HDFS_GOLD_DIR)
    client.write_text(hdfs_gold_file, csv_text, overwrite=True)
    _write_local_csv_atomic(local_export_file, csv_text)

    logger.info(
        "[COMPACT] %s -> %d unique rows from %d part file(s) | HDFS=%s | Local=%s",
        hdfs_stream_dir,
        len(sorted_rows),
        len(part_paths),
        hdfs_gold_file,
        local_export_file,
    )
    return sorted_rows


def run_compact_valid_transactions(
    client: WebHDFSClient | None = None,
    exports_dir: Path | None = None,
) -> int:
    hdfs_client = client or build_webhdfs_client()
    out_dir = resolve_exports_dir(exports_dir)
    rows = _compact_stream_directory(
        client=hdfs_client,
        hdfs_stream_dir=HDFS_VALID_STREAM_DIR,
        hdfs_gold_file=HDFS_GOLD_VALID_FILE,
        local_export_file=out_dir / EXPORT_VALID_FILENAME,
        expected_columns=VALID_COLUMNS,
        reject_fraud=True,
    )
    return len(rows)


def run_compact_analytics_transactions(
    client: WebHDFSClient | None = None,
    exports_dir: Path | None = None,
) -> int:
    hdfs_client = client or build_webhdfs_client()
    out_dir = resolve_exports_dir(exports_dir)
    rows = _compact_stream_directory(
        client=hdfs_client,
        hdfs_stream_dir=HDFS_ANALYTICS_STREAM_DIR,
        hdfs_gold_file=HDFS_GOLD_ANALYTICS_FILE,
        local_export_file=out_dir / EXPORT_ANALYTICS_FILENAME,
        expected_columns=ANALYTICS_COLUMNS,
        reject_fraud=False,
    )
    return len(rows)


def _load_compacted_valid_rows(
    client: WebHDFSClient,
    local_valid_file: Path,
) -> list[dict[str, str]]:
    """Read compacted valid rows from HDFS Gold (primary source of truth), falling back to local export if needed."""
    try:
        text = client.read_text(HDFS_GOLD_VALID_FILE)
        return list(csv.DictReader(io.StringIO(text)))
    except requests.HTTPError as exc:
        logger.warning("[SUMMARY] Could not read %s directly (%s); falling back to local export.", HDFS_GOLD_VALID_FILE, exc)
    if local_valid_file.exists():
        with local_valid_file.open("r", encoding="utf-8", newline="") as f:
            return list(csv.DictReader(f))
    return []


def run_build_daily_merchant_summary(
    client: WebHDFSClient | None = None,
    exports_dir: Path | None = None,
) -> int:
    """
    Aggregate valid transactions by (transaction_date, year, month, day, merchant_name, merchant_city)
    conforming strictly to DAILY_MERCHANT_SUMMARY_COLUMNS.
    """
    hdfs_client = client or build_webhdfs_client()
    out_dir = resolve_exports_dir(exports_dir)
    valid_rows = _load_compacted_valid_rows(hdfs_client, out_dir / EXPORT_VALID_FILENAME)

    grouped: dict[tuple[str, int, int, int, str, str], list[float]] = defaultdict(
        lambda: [0.0, 0.0, 0.0]
    )
    for row in valid_rows:
        tx_date = row.get("transaction_date", "").strip()
        if not tx_date or not DATE_REGEX.match(tx_date):
            continue
        dt = datetime.strptime(tx_date, DATE_FORMAT)
        key = (
            tx_date,
            dt.year,
            dt.month,
            dt.day,
            row.get("merchant_name", "").strip(),
            row.get("merchant_city", "").strip(),
        )
        bucket = grouped[key]
        bucket[0] += 1
        bucket[1] += float(row["amount_usd"])
        bucket[2] += float(row["amount_vnd"])

    summary_rows: list[dict[str, object]] = []
    sorted_keys = sorted(grouped.keys(), key=lambda k: (k[1], k[2], k[3], k[4], k[5]))
    for key in sorted_keys:
        tx_date, year, month, day, merchant_name, merchant_city = key
        count, total_usd, total_vnd = grouped[key]
        summary_rows.append(
            {
                "transaction_date": tx_date,
                "year": year,
                "month": month,
                "day": day,
                "merchant_name": merchant_name,
                "merchant_city": merchant_city,
                "transaction_count": int(count),
                "total_amount_usd": round(total_usd, 2),
                "total_amount_vnd": round(total_vnd, 2),
            }
        )

    csv_text = _serialize_csv(summary_rows, DAILY_MERCHANT_SUMMARY_COLUMNS)
    hdfs_client.mkdirs(HDFS_GOLD_DIR)
    hdfs_client.write_text(HDFS_GOLD_DAILY_SUMMARY_FILE, csv_text, overwrite=True)
    local_summary_path = out_dir / EXPORT_DAILY_SUMMARY_FILENAME
    _write_local_csv_atomic(local_summary_path, csv_text)

    logger.info(
        "[SUMMARY] Aggregated %d valid row(s) into %d daily merchant summary group(s) | HDFS=%s | Local=%s",
        len(valid_rows),
        len(summary_rows),
        HDFS_GOLD_DAILY_SUMMARY_FILE,
        local_summary_path,
    )
    return len(summary_rows)


def _trigger_powerbi_service_refresh(
    tenant_id: str,
    client_id: str,
    client_secret: str,
    workspace_id: str,
    dataset_id: str,
) -> bool:
    """Authenticate with Microsoft Entra ID and trigger Power BI Service Dataset refresh."""
    token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    token_resp = requests.post(
        token_url,
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "https://analysis.windows.net/powerbi/api/.default",
        },
        timeout=20,
    )
    token_resp.raise_for_status()
    access_token = token_resp.json().get("access_token")
    if not access_token:
        raise RuntimeError("OAuth2 token response did not contain an access_token")

    refresh_url = (
        f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}"
        f"/datasets/{dataset_id}/refreshes"
    )
    refresh_resp = requests.post(
        refresh_url,
        headers={
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        },
        json={"notifyOption": "NoNotification"},
        timeout=20,
    )
    refresh_resp.raise_for_status()
    return True


def run_notify_powerbi_refresh(exports_dir: Path | None = None) -> dict[str, int]:
    """
    Verify exported CSV row counts for Power BI Desktop and optionally trigger Power BI Service REST API
    when POWERBI_* environment variables are configured.
    """
    out_dir = resolve_exports_dir(exports_dir)
    expected_exports = (
        EXPORT_VALID_FILENAME,
        EXPORT_ANALYTICS_FILENAME,
        EXPORT_DAILY_SUMMARY_FILENAME,
    )

    row_counts: dict[str, int] = {}
    for fname in expected_exports:
        fpath = out_dir / fname
        if not fpath.exists():
            raise FileNotFoundError(f"Expected export CSV not found: {fpath}")
        with fpath.open("r", encoding="utf-8", newline="") as f:
            row_counts[fname] = sum(1 for _ in csv.DictReader(f))

    if all(cnt > 0 for cnt in row_counts.values()):
        logger.info(
            "[POWERBI READY] All ./data/exports/*.csv files verified with rows > 0: %s",
            row_counts,
        )
    else:
        logger.warning(
            "[POWERBI READY] Export files exist but at least one has 0 data rows (HDFS stream may be empty): %s",
            row_counts,
        )

    tenant_id = os.getenv("POWERBI_TENANT_ID", "").strip()
    client_id = os.getenv("POWERBI_CLIENT_ID", "").strip()
    client_secret = os.getenv("POWERBI_CLIENT_SECRET", "").strip()
    workspace_id = os.getenv("POWERBI_WORKSPACE_ID", "").strip()
    dataset_id = os.getenv("POWERBI_DATASET_ID", "").strip()

    if all((tenant_id, client_id, client_secret, workspace_id, dataset_id)):
        logger.info(
            "[POWERBI API] Triggering Power BI Service dataset refresh for workspace=%s, dataset=%s",
            workspace_id,
            dataset_id,
        )
        _trigger_powerbi_service_refresh(
            tenant_id=tenant_id,
            client_id=client_id,
            client_secret=client_secret,
            workspace_id=workspace_id,
            dataset_id=dataset_id,
        )
        logger.info("[POWERBI API] Power BI Service dataset refresh triggered successfully.")
    else:
        logger.info(
            "[POWERBI LOCAL] POWERBI_* credentials not set -> Power BI Desktop local mode active. "
            "Files in ./data/exports/*.csv are ready to refresh."
        )

    return row_counts


def run_reconcile_gold_outputs(exports_dir: Path | None = None) -> dict[str, float | int]:
    """
    Automated cross-file reconciliation before Power BI refresh:
      1. Assert `valid_count + fraud_count == analytics_count` (no silent drift between streams).
      2. Assert `SUM(daily_merchant_summary.total_amount_vnd)` matches `SUM(valid_transactions.amount_vnd)`.
      3. Assert `SUM(daily_merchant_summary.transaction_count) == valid_count`.
    """
    out_dir = resolve_exports_dir(exports_dir)
    valid_path = out_dir / EXPORT_VALID_FILENAME
    analytics_path = out_dir / EXPORT_ANALYTICS_FILENAME
    summary_path = out_dir / EXPORT_DAILY_SUMMARY_FILENAME

    with valid_path.open("r", encoding="utf-8", newline="") as f:
        valid_rows = list(csv.DictReader(f))
    with analytics_path.open("r", encoding="utf-8", newline="") as f:
        analytics_rows = list(csv.DictReader(f))
    with summary_path.open("r", encoding="utf-8", newline="") as f:
        summary_rows = list(csv.DictReader(f))

    valid_cnt = len(valid_rows)
    analytics_cnt = len(analytics_rows)
    fraud_cnt = sum(1 for r in analytics_rows if r.get("is_fraud") == FRAUD_YES_VALUE)
    summary_tx_cnt = sum(int(r["transaction_count"]) for r in summary_rows)

    valid_vnd = round(sum(float(r["amount_vnd"]) for r in valid_rows), 2)
    summary_vnd = round(sum(float(r["total_amount_vnd"]) for r in summary_rows), 2)

    if valid_cnt + fraud_cnt != analytics_cnt:
        raise ValueError(
            f"[RECONCILE FAIL] Row count mismatch: valid({valid_cnt}) + fraud({fraud_cnt}) "
            f"!= analytics({analytics_cnt})"
        )
    if summary_tx_cnt != valid_cnt:
        raise ValueError(
            f"[RECONCILE FAIL] Summary tx count ({summary_tx_cnt}) != valid_transactions ({valid_cnt})"
        )
    if abs(valid_vnd - summary_vnd) > 5.0:
        raise ValueError(
            f"[RECONCILE FAIL] VND total mismatch: valid={valid_vnd:,.2f} vs summary={summary_vnd:,.2f}"
        )

    report = {
        "valid_rows": valid_cnt,
        "analytics_rows": analytics_cnt,
        "fraud_rows": fraud_cnt,
        "summary_groups": len(summary_rows),
        "valid_total_vnd": valid_vnd,
        "summary_total_vnd": summary_vnd,
    }
    logger.info("[RECONCILE PASS] Gold outputs reconciled cleanly: %s", report)
    return report


def _on_task_failure(context: dict) -> None:
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "daily_hdfs_to_powerbi")
    task_id = getattr(ti, "task_id", "unknown")
    exc = context.get("exception")
    logger.error(
        "[AIRFLOW ALERT] Task failed | dag=%s | task=%s | error=%s",
        dag_id,
        task_id,
        exc,
    )


# Zero-arg callables wired into Airflow PythonOperator tasks
def compact_valid_transactions_task() -> int:
    return run_compact_valid_transactions()


def compact_analytics_transactions_task() -> int:
    return run_compact_analytics_transactions()


def build_daily_merchant_summary_task() -> int:
    return run_build_daily_merchant_summary()


def reconcile_gold_outputs_task() -> dict[str, float | int]:
    return run_reconcile_gold_outputs()


def notify_powerbi_refresh_task() -> dict[str, int]:
    return run_notify_powerbi_refresh()


if DAG is not None and PythonOperator is not None:
    with DAG(
        dag_id="daily_hdfs_to_powerbi",
        description="Gộp file CSV streaming từ HDFS mỗi ngày, đối soát chất lượng và xuất bản sạch cho Power BI",
        start_date=datetime(2026, 1, 1),
        schedule="@daily",
        catchup=False,
        max_active_runs=1,
        default_args={
            "owner": "tv3",
            "retries": 3,
            "retry_delay": timedelta(minutes=2),
            "retry_exponential_backoff": True,
            "execution_timeout": timedelta(minutes=15),
            "on_failure_callback": _on_task_failure,
        },
        tags=["odap", "n11", "hdfs", "powerbi"],
    ) as dag:
        compact_valid_transactions = PythonOperator(
            task_id="compact_valid_transactions",
            python_callable=compact_valid_transactions_task,
        )

        compact_analytics_transactions = PythonOperator(
            task_id="compact_analytics_transactions",
            python_callable=compact_analytics_transactions_task,
        )

        build_daily_merchant_summary = PythonOperator(
            task_id="build_daily_merchant_summary",
            python_callable=build_daily_merchant_summary_task,
        )

        reconcile_gold_outputs = PythonOperator(
            task_id="reconcile_gold_outputs",
            python_callable=reconcile_gold_outputs_task,
        )

        notify_powerbi_refresh = PythonOperator(
            task_id="notify_powerbi_refresh",
            python_callable=notify_powerbi_refresh_task,
        )

        (
            [compact_valid_transactions, compact_analytics_transactions]
            >> build_daily_merchant_summary
            >> reconcile_gold_outputs
            >> notify_powerbi_refresh
        )


def _cli_main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    parser = argparse.ArgumentParser(
        description="Run daily_hdfs_to_powerbi tasks directly from CLI for local verification"
    )
    parser.add_argument(
        "--host-mode",
        action="store_true",
        help="Connect to WebHDFS via localhost:9870 (use when running outside Docker)",
    )
    args = parser.parse_args()

    client = build_webhdfs_client(host_mode=args.host_mode)
    exports_dir = resolve_exports_dir(HOST_FALLBACK_EXPORTS_DIR if args.host_mode else None)

    run_compact_valid_transactions(client=client, exports_dir=exports_dir)
    run_compact_analytics_transactions(client=client, exports_dir=exports_dir)
    run_build_daily_merchant_summary(client=client, exports_dir=exports_dir)
    run_reconcile_gold_outputs(exports_dir=exports_dir)
    run_notify_powerbi_refresh(exports_dir=exports_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli_main())
