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
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError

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


def _load_checkpoint(checkpoint_path: Path) -> int:
    """Return last successfully sent 1-based row index from checkpoint file (0 if none)."""
    if not checkpoint_path.exists():
        return 0
    try:
        data = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        return max(0, int(data.get("last_sent_index", 0)))
    except Exception:
        return 0


def _save_checkpoint(checkpoint_path: Path, last_sent_index: int, topic: str) -> None:
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = checkpoint_path.with_name(f".{checkpoint_path.name}.tmp")
    payload = {
        "topic": topic,
        "last_sent_index": last_sent_index,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    for attempt in range(5):
        try:
            tmp_path.replace(checkpoint_path)
            return
        except PermissionError:
            if attempt == 4:
                raise
            time.sleep(0.05 * (attempt + 1))


def _append_spool(spool_path: Path, payload: dict[str, str], reason: str) -> None:
    """Persist unsent POS message to local JSONL spool so network outage never drops rows."""
    spool_path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "reason": reason,
        "payload": payload,
    }
    with spool_path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def _send_with_backoff(
    producer: KafkaProducer,
    topic: str,
    key: str,
    payload: dict[str, str],
    max_retries: int,
    base_delay: float,
    ack_timeout: float = 10.0,
) -> bool:
    """Send 1 message with exponential backoff retry on transient Kafka/network failure."""
    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            future = producer.send(topic, key=key, value=payload)
            future.get(timeout=ack_timeout)
            return True
        except (KafkaError, TimeoutError, OSError) as exc:
            last_exc = exc
            if attempt < max_retries:
                wait_sec = base_delay * (2**attempt)
                print(
                    f"[RETRY {attempt + 1}/{max_retries}] Kafka send failed ({exc}); "
                    f"retrying in {wait_sec:.1f}s...",
                    flush=True,
                )
                time.sleep(wait_sec)
    print(f"[SPOOL] Exhausted {max_retries} retries ({last_exc}); spooling row locally.", flush=True)
    return False


def _replay_spool_file(
    producer: KafkaProducer,
    topic: str,
    spool_path: Path,
    max_retries: int,
    base_delay: float,
) -> int:
    """Replay locally spooled rows once Kafka connectivity is restored."""
    if not spool_path.exists():
        print(f"[REPLAY] Spool file not found: {spool_path}")
        return 0
    lines = [line.strip() for line in spool_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not lines:
        print(f"[REPLAY] Spool file is empty: {spool_path}")
        return 0

    replayed = 0
    still_failed: list[str] = []
    for raw_line in lines:
        record = json.loads(raw_line)
        payload = record.get("payload", record)
        key = f"User{payload['user']}_Card{payload['card']}"
        if _send_with_backoff(producer, topic, key, payload, max_retries=max_retries, base_delay=base_delay):
            replayed += 1
        else:
            still_failed.append(raw_line)

    if still_failed:
        spool_path.write_text("\n".join(still_failed) + "\n", encoding="utf-8")
    else:
        spool_path.unlink(missing_ok=True)
    print(f"[REPLAY] Replayed {replayed}/{len(lines)} spooled row(s); remaining={len(still_failed)}")
    return replayed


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
    parser.add_argument(
        "--checkpoint-file",
        default=None,
        help="Optional JSON file path to persist last_sent_index for crash/network resume",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume sending from last_sent_index saved in --checkpoint-file",
    )
    parser.add_argument(
        "--spool-file",
        default=None,
        help="Optional local JSONL spool file for rows that still fail after exponential backoff",
    )
    parser.add_argument(
        "--replay-spool",
        action="store_true",
        help="Replay failed rows stored in --spool-file and exit",
    )
    parser.add_argument("--max-retries", type=int, default=5, help="Max exponential-backoff retries on send failure")
    parser.add_argument("--retry-base-delay", type=float, default=2.0, help="Initial backoff delay in seconds")
    args = parser.parse_args()

    if args.min_delay < 0 or args.max_delay < args.min_delay:
        parser.error("--min-delay must be >= 0 and <= --max-delay")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
    )

    spool_path = Path(args.spool_file) if args.spool_file else None
    checkpoint_path = Path(args.checkpoint_file) if args.checkpoint_file else None

    if args.replay_spool:
        if spool_path is None:
            parser.error("--replay-spool requires --spool-file")
        try:
            _replay_spool_file(
                producer,
                args.topic,
                spool_path,
                max_retries=args.max_retries,
                base_delay=args.retry_base_delay,
            )
        finally:
            producer.flush()
            producer.close()
        return

    csv_path = Path(args.csv)
    if not csv_path.is_absolute():
        csv_path = Path(__file__).resolve().parents[2] / csv_path
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV dataset not found: {csv_path}")

    rows = _load_rows(csv_path, demo_curated=args.demo_curated, limit=args.limit)
    total_rows = len(rows)

    start_index = _load_checkpoint(checkpoint_path) if (args.resume and checkpoint_path) else 0
    if start_index > 0:
        print(f"[RESUME] Skipping rows 1..{start_index} from checkpoint {checkpoint_path}")

    sent_count = 0
    spooled_count = 0
    valid_count = 0
    fraud_count = 0
    error_count = 0
    start_ts = time.time()

    print(
        f"[START] mode={args.mode} | topic={args.topic} | bootstrap={args.bootstrap} | "
        f"rows={total_rows} | curated={args.demo_curated} | start_index={start_index}"
    )

    try:
        bulk_pending: list[tuple[int, dict[str, str], object]] = []
        for idx, payload in enumerate(rows, start=1):
            if idx <= start_index:
                continue
            key = f"User{payload['user']}_Card{payload['card']}"

            if args.mode == "demo":
                ok = _send_with_backoff(
                    producer,
                    args.topic,
                    key,
                    payload,
                    max_retries=args.max_retries,
                    base_delay=args.retry_base_delay,
                )
                if not ok:
                    if spool_path is not None:
                        _append_spool(spool_path, payload, reason="kafka_send_failed_after_retries")
                        spooled_count += 1
                        continue
                    raise RuntimeError(f"Failed to publish row #{idx} after {args.max_retries} retries")

                if checkpoint_path is not None:
                    _save_checkpoint(checkpoint_path, idx, args.topic)
            else:
                future = producer.send(args.topic, key=key, value=payload)
                bulk_pending.append((idx, payload, future))
                if len(bulk_pending) >= 1000 or idx == total_rows:
                    producer.flush(timeout=30)
                    last_ok_idx = 0
                    for pending_idx, pending_payload, pending_future in bulk_pending:
                        try:
                            pending_future.get(timeout=15)
                            last_ok_idx = pending_idx
                        except Exception as exc:
                            if spool_path is not None:
                                _append_spool(spool_path, pending_payload, reason=str(exc))
                                spooled_count += 1
                            else:
                                raise
                    if checkpoint_path is not None and last_ok_idx > 0:
                        _save_checkpoint(checkpoint_path, last_ok_idx, args.topic)
                    bulk_pending.clear()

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
            f"[SUMMARY] sent={sent_count} | spooled={spooled_count} | valid={valid_count} | "
            f"fraud={fraud_count} | errors={error_count} | elapsed={elapsed:.2f}s"
        )


if __name__ == "__main__":
    main()
