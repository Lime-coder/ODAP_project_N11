"""
TV2 Module — PySpark Structured Streaming Processor (Kafka -> HDFS).

BRANCH: feat/tv2-spark
OWNER:  TV2

Chạy trong container `odap-spark` (Windows PowerShell 1 dòng):
    docker exec -it odap-spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /workspace/src/tv2_spark/stream_processor.py

Chức năng chính:
  1. Đọc luồng giao dịch JSON từ Kafka topic `KAFKA_TOPIC` (broker `KAFKA_BOOTSTRAP_INTERNAL`).
  2. Lấy tỷ giá USD -> VND theo ngày thông qua `tv1_ingestion.vcb_rate.get_usd_to_vnd_rate()`
     với cache theo ngày trong driver (tuyệt đối không gọi HTTP trên từng dòng).
  3. Chuẩn hóa dữ liệu đúng hợp đồng `shared.contracts`:
     - `credit_card`: `User<user>_Card<card>`
     - `transaction_date`: `dd/mm/yyyy`, `transaction_time`: `hh:mm:ss`
     - `amount_usd`: bỏ ký tự `$` (an toàn với số âm hoàn tiền), `amount_vnd`: `round(amount_usd * exchange_rate, 2)`
     - Tính đầy đủ các cột phân tích (`hour`, `day_of_week`, `is_weekend`, `has_error`, ...).
  4. Ghi song song 2 nhánh CSV (`header=true`) xuống HDFS kèm checkpoint riêng:
     - `HDFS_VALID_STREAM_DIR`: lọc bỏ `is_fraud == "Yes"`, đúng `VALID_COLUMNS`.
     - `HDFS_ANALYTICS_STREAM_DIR`: giữ toàn bộ (cả Fraud & Errors), đúng `ANALYTICS_COLUMNS`.
  5. Cảnh báo tức thời trên console khi phát hiện giao dịch Fraud hoặc chuỗi giao dịch liên tiếp
     trong thời gian ngắn trên cùng một thẻ (phục vụ câu hỏi phân tích #5).
"""

from __future__ import annotations

import argparse
from collections import defaultdict, deque
from datetime import date, datetime, timedelta, timezone
from typing import Deque

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from shared.contracts import (
    ANALYTICS_COLUMNS,
    DATE_FORMAT,
    FRAUD_NO_VALUE,
    FRAUD_YES_VALUE,
    HDFS_ANALYTICS_STREAM_DIR,
    HDFS_CHECKPOINT_ANALYTICS_DIR,
    HDFS_CHECKPOINT_VALID_DIR,
    HDFS_DEFAULT_FS,
    HDFS_VALID_STREAM_DIR,
    KAFKA_BOOTSTRAP_INTERNAL,
    KAFKA_MESSAGE_FIELDS,
    KAFKA_TOPIC,
    TIME_FORMAT,
    VALID_COLUMNS,
)
from tv1_ingestion.vcb_rate import get_usd_to_vnd_rate


VN_TZ = timezone(timedelta(hours=7))
HDFS_QUARANTINE_DIR = "/data/quarantine/streaming"


class DailyFXCache:
    """Cache tỷ giá USD -> VND theo ngày (UTC+7) trong driver để khớp với `vcb_rate.py`."""

    def __init__(self) -> None:
        self._cached_day: date | None = None
        self._cached_fx: dict | None = None

    def get(self) -> dict:
        today = datetime.now(VN_TZ).date()
        if self._cached_fx is None or self._cached_day != today:
            self._cached_fx = get_usd_to_vnd_rate()
            self._cached_day = today
            print(
                f"[FX] Loaded USD->VND rate for {today.isoformat()}: "
                f"{self._cached_fx['rate']} (source={self._cached_fx['source']}, "
                f"fetched_at={self._cached_fx['fetched_at']})",
                flush=True,
            )
        return self._cached_fx


class BurstTransactionTracker:
    """
    Theo dõi chuỗi giao dịch liên tiếp trong thời gian ngắn theo từng thẻ (`credit_card`)
    nhằm phát hiện bất thường theo thời gian thực (phục vụ câu hỏi phân tích #5).
    """

    def __init__(self, threshold: int = 3, window_minutes: int = 15) -> None:
        self.threshold = threshold
        self.window = timedelta(minutes=window_minutes)
        self._history: dict[str, Deque[datetime]] = defaultdict(deque)

    def record_and_check(self, credit_card: str, tx_dt: datetime) -> tuple[bool, int]:
        bucket = self._history[credit_card]
        bucket.append(tx_dt)

        # Giữ lịch sử theo thứ tự thời gian sự kiện để tính cửa sổ trượt chính xác
        if len(bucket) > 1 and bucket[-1] < bucket[-2]:
            sorted_items = sorted(bucket)
            bucket.clear()
            bucket.extend(sorted_items)

        cutoff = tx_dt - self.window
        while bucket and bucket[0] < cutoff:
            bucket.popleft()

        # Chỉ đếm các giao dịch nằm trong cửa sổ [tx_dt - window, tx_dt] (loại sự kiện tương lai nếu out-of-order)
        count = sum(1 for ts in bucket if cutoff <= ts <= tx_dt)
        return count >= self.threshold, count


def build_kafka_payload_schema() -> StructType:
    """
    Xây dựng schema JSON đầu vào từ `KAFKA_MESSAGE_FIELDS`.
    Đọc tất cả trường dưới dạng StringType để tương thích cả JSON số (`0`, `2002`)
    lẫn JSON chuỗi (`"0"`, `"2002"`), sau đó mới ép kiểu rõ ràng.
    """
    return StructType([StructField(field, StringType(), nullable=True) for field in KAFKA_MESSAGE_FIELDS])


def build_spark_session(app_name: str = "ODAP-N11-CreditCard-Streaming") -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.defaultFS", HDFS_DEFAULT_FS)
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def transform_and_split_quarantine(
    raw_batch_df: DataFrame,
    payload_schema: StructType,
    exchange_rate: float,
) -> tuple[DataFrame, DataFrame]:
    """
    Parse JSON từ Kafka và tách 2 luồng (Data Firewall / Quarantine):
      - `analytics_df`: toàn bộ bản ghi hợp lệ theo `ANALYTICS_COLUMNS`.
      - `quarantine_df`: các bản ghi JSON hỏng hoặc sai ngày/giờ/số tiền kèm `reject_reason` & `raw_payload`,
        tuyệt đối không loại âm thầm (no silent drops).
    """
    with_parsed = raw_batch_df.select(
        F.col("value").cast("string").alias("raw_payload"),
        F.from_json(F.col("value").cast("string"), payload_schema).alias("data"),
    )

    user_str = F.trim(F.col("data.user"))
    card_str = F.trim(F.col("data.card"))
    year_int = F.trim(F.col("data.year")).cast("int")
    month_int = F.trim(F.col("data.month")).cast("int")
    day_int = F.trim(F.col("data.day")).cast("int")

    tx_date = F.make_date(year_int, month_int, day_int)
    dow_num = F.dayofweek(tx_date)
    day_of_week = (
        F.when(dow_num == 1, F.lit("Sun"))
        .when(dow_num == 2, F.lit("Mon"))
        .when(dow_num == 3, F.lit("Tue"))
        .when(dow_num == 4, F.lit("Wed"))
        .when(dow_num == 5, F.lit("Thu"))
        .when(dow_num == 6, F.lit("Fri"))
        .when(dow_num == 7, F.lit("Sat"))
        .otherwise(F.lit(""))
    )
    is_weekend = F.when(dow_num.isin(1, 7), F.lit(1)).otherwise(F.lit(0))

    time_parts = F.split(F.trim(F.col("data.time")), ":")
    hour_int = F.element_at(time_parts, 1).cast("int")
    minute_int = F.coalesce(F.element_at(time_parts, 2).cast("int"), F.lit(0))
    second_int = F.coalesce(F.element_at(time_parts, 3).cast("int"), F.lit(0))
    valid_time_cond = (
        hour_int.between(0, 23) & minute_int.between(0, 59) & second_int.between(0, 59)
    )
    transaction_time = F.concat_ws(
        ":",
        F.lpad(hour_int.cast("string"), 2, "0"),
        F.lpad(minute_int.cast("string"), 2, "0"),
        F.lpad(second_int.cast("string"), 2, "0"),
    )

    amount_usd = F.regexp_replace(F.trim(F.col("data.amount")), r"[\$,\s]", "").cast("double")
    rate_col = F.lit(float(exchange_rate)).cast("double")
    amount_vnd = F.round(amount_usd * rate_col, 2)

    errors_clean = F.coalesce(F.trim(F.col("data.errors")), F.lit(""))
    has_error = F.when(F.length(errors_clean) > 0, F.lit(1)).otherwise(F.lit(0))
    is_fraud_clean = F.when(
        F.length(F.trim(F.coalesce(F.col("data.is_fraud"), F.lit("")))) > 0,
        F.trim(F.col("data.is_fraud")),
    ).otherwise(F.lit(FRAUD_NO_VALUE))

    spark_date_pattern = DATE_FORMAT.replace("%d", "dd").replace("%m", "MM").replace("%Y", "yyyy")

    malformed_json_cond = F.col("data").isNull() | (
        F.col("data.user").isNull()
        & F.col("data.card").isNull()
        & F.col("data.year").isNull()
        & F.col("data.amount").isNull()
    )
    reject_reason = (
        F.when(malformed_json_cond, F.lit("malformed_json"))
        .when(tx_date.isNull(), F.lit("invalid_date"))
        .when(amount_usd.isNull(), F.lit("invalid_amount"))
        .when(~valid_time_cond | valid_time_cond.isNull(), F.lit("invalid_time"))
        .otherwise(F.lit(None).cast("string"))
    )

    quarantine_df = (
        with_parsed.withColumn("reject_reason", reject_reason)
        .filter(F.col("reject_reason").isNotNull())
        .select(
            F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("ingested_at"),
            F.col("reject_reason"),
            F.coalesce(F.col("raw_payload"), F.lit("")).alias("raw_payload"),
        )
    )

    analytics_df = (
        with_parsed.filter(
            F.col("data").isNotNull() & tx_date.isNotNull() & amount_usd.isNotNull() & valid_time_cond
        )
        .select(
            F.concat(F.lit("User"), user_str, F.lit("_Card"), card_str).alias("credit_card"),
            F.date_format(tx_date, spark_date_pattern).alias("transaction_date"),
            transaction_time.alias("transaction_time"),
            F.coalesce(F.trim(F.col("data.merchant_name")), F.lit("")).alias("merchant_name"),
            F.coalesce(F.trim(F.col("data.merchant_city")), F.lit("")).alias("merchant_city"),
            amount_usd.alias("amount_usd"),
            rate_col.alias("exchange_rate"),
            amount_vnd.alias("amount_vnd"),
            user_str.cast("int").alias("user_id"),
            card_str.cast("int").alias("card_id"),
            year_int.alias("year"),
            month_int.alias("month"),
            day_int.alias("day"),
            hour_int.alias("hour"),
            day_of_week.alias("day_of_week"),
            is_weekend.alias("is_weekend"),
            F.coalesce(F.trim(F.col("data.use_chip")), F.lit("")).alias("use_chip"),
            F.coalesce(F.trim(F.col("data.merchant_state")), F.lit("")).alias("merchant_state"),
            F.coalesce(F.trim(F.col("data.mcc")), F.lit("")).alias("mcc"),
            errors_clean.alias("errors"),
            has_error.alias("has_error"),
            is_fraud_clean.alias("is_fraud"),
        )
        .select(*ANALYTICS_COLUMNS)
    )
    return analytics_df, quarantine_df


def transform_transactions(parsed_df: DataFrame, exchange_rate: float) -> DataFrame:
    """Giữ hàm tương thích ngược cho các unit test gọi trực tiếp trên DataFrame đã parse JSON."""
    user_str = F.trim(F.col("user"))
    card_str = F.trim(F.col("card"))
    year_int = F.trim(F.col("year")).cast("int")
    month_int = F.trim(F.col("month")).cast("int")
    day_int = F.trim(F.col("day")).cast("int")

    tx_date = F.make_date(year_int, month_int, day_int)
    dow_num = F.dayofweek(tx_date)  # Spark: 1=Sun, 2=Mon, ..., 7=Sat (locale-independent)
    day_of_week = (
        F.when(dow_num == 1, F.lit("Sun"))
        .when(dow_num == 2, F.lit("Mon"))
        .when(dow_num == 3, F.lit("Tue"))
        .when(dow_num == 4, F.lit("Wed"))
        .when(dow_num == 5, F.lit("Thu"))
        .when(dow_num == 6, F.lit("Fri"))
        .when(dow_num == 7, F.lit("Sat"))
        .otherwise(F.lit(""))
    )
    is_weekend = F.when(dow_num.isin(1, 7), F.lit(1)).otherwise(F.lit(0))

    # Chuẩn hóa & kiểm tra tính hợp lệ của thời gian `HH:MM` / `HH:MM:SS` -> `hh:mm:ss`
    time_parts = F.split(F.trim(F.col("time")), ":")
    hour_int = F.element_at(time_parts, 1).cast("int")
    minute_int = F.coalesce(F.element_at(time_parts, 2).cast("int"), F.lit(0))
    second_int = F.coalesce(F.element_at(time_parts, 3).cast("int"), F.lit(0))
    valid_time_cond = (
        hour_int.between(0, 23) & minute_int.between(0, 59) & second_int.between(0, 59)
    )
    transaction_time = F.concat_ws(
        ":",
        F.lpad(hour_int.cast("string"), 2, "0"),
        F.lpad(minute_int.cast("string"), 2, "0"),
        F.lpad(second_int.cast("string"), 2, "0"),
    )

    # Làm sạch số tiền USD (hỗ trợ cả giao dịch hoàn tiền âm như "$-77.00")
    amount_usd = F.regexp_replace(F.trim(F.col("amount")), r"[\$,\s]", "").cast("double")
    rate_col = F.lit(float(exchange_rate)).cast("double")
    amount_vnd = F.round(amount_usd * rate_col, 2)

    errors_clean = F.coalesce(F.trim(F.col("errors")), F.lit(""))
    has_error = F.when(F.length(errors_clean) > 0, F.lit(1)).otherwise(F.lit(0))
    is_fraud_clean = F.when(
        F.length(F.trim(F.coalesce(F.col("is_fraud"), F.lit("")))) > 0,
        F.trim(F.col("is_fraud")),
    ).otherwise(F.lit(FRAUD_NO_VALUE))

    spark_date_pattern = DATE_FORMAT.replace("%d", "dd").replace("%m", "MM").replace("%Y", "yyyy")

    return (
        parsed_df.filter(tx_date.isNotNull() & amount_usd.isNotNull() & valid_time_cond)
        .select(
            F.concat(F.lit("User"), user_str, F.lit("_Card"), card_str).alias("credit_card"),
            F.date_format(tx_date, spark_date_pattern).alias("transaction_date"),
            transaction_time.alias("transaction_time"),
            F.coalesce(F.trim(F.col("merchant_name")), F.lit("")).alias("merchant_name"),
            F.coalesce(F.trim(F.col("merchant_city")), F.lit("")).alias("merchant_city"),
            amount_usd.alias("amount_usd"),
            rate_col.alias("exchange_rate"),
            amount_vnd.alias("amount_vnd"),
            user_str.cast("int").alias("user_id"),
            card_str.cast("int").alias("card_id"),
            year_int.alias("year"),
            month_int.alias("month"),
            day_int.alias("day"),
            hour_int.alias("hour"),
            day_of_week.alias("day_of_week"),
            is_weekend.alias("is_weekend"),
            F.coalesce(F.trim(F.col("use_chip")), F.lit("")).alias("use_chip"),
            F.coalesce(F.trim(F.col("merchant_state")), F.lit("")).alias("merchant_state"),
            F.coalesce(F.trim(F.col("mcc")), F.lit("")).alias("mcc"),
            errors_clean.alias("errors"),
            has_error.alias("has_error"),
            is_fraud_clean.alias("is_fraud"),
        )
        .select(*ANALYTICS_COLUMNS)
    )


def _write_csv_append(df: DataFrame, hdfs_path: str) -> None:
    (
        df.coalesce(1)
        .write.mode("append")
        .option("header", "true")
        .option("emptyValue", "")
        .option("nullValue", "")
        .csv(hdfs_path)
    )


def _emit_realtime_alerts(
    analytics_df: DataFrame,
    batch_id: int,
    fx: dict,
    burst_tracker: BurstTransactionTracker,
    max_alert_rows: int = 500,
) -> None:
    """In log tóm tắt micro-batch và cảnh báo tức thời (giới hạn số dòng kéo về driver khi chạy bulk)."""
    stats = analytics_df.agg(
        F.count(F.lit(1)).alias("total"),
        F.sum(F.when(F.col("is_fraud") == F.lit(FRAUD_YES_VALUE), F.lit(1)).otherwise(F.lit(0))).alias("fraud_cnt"),
        F.sum(F.col("has_error")).alias("error_cnt"),
    ).first()

    total = int(stats["total"] or 0)
    fraud_cnt = int(stats["fraud_cnt"] or 0)
    error_count = int(stats["error_cnt"] or 0)
    valid_count = total - fraud_cnt

    print(
        f"[BATCH #{batch_id}] total={total} | valid={valid_count} | "
        f"fraud={fraud_cnt} | errors={error_count} | "
        f"fx={fx['rate']} ({fx['source']})",
        flush=True,
    )

    if fraud_cnt > 0:
        fraud_rows = (
            analytics_df.filter(F.col("is_fraud") == F.lit(FRAUD_YES_VALUE))
            .select(
                "credit_card",
                "transaction_date",
                "transaction_time",
                "merchant_name",
                "merchant_city",
                "amount_usd",
                "amount_vnd",
                "errors",
            )
            .limit(50)
            .collect()
        )
        for r in fraud_rows:
            print(
                f"  [FRAUD ALERT] card={r['credit_card']} | {r['transaction_date']} {r['transaction_time']} | "
                f"merchant={r['merchant_name']} ({r['merchant_city']}) | "
                f"USD={r['amount_usd']:.2f} | VND={r['amount_vnd']:,.2f} | errors='{r['errors']}'",
                flush=True,
            )

    dt_fmt = f"{DATE_FORMAT} {TIME_FORMAT}"
    sample_rows = (
        analytics_df.select("credit_card", "transaction_date", "transaction_time", "merchant_name", "amount_usd")
        .limit(max_alert_rows)
        .collect()
    )
    for r in sample_rows:
        try:
            tx_dt = datetime.strptime(
                f"{r['transaction_date']} {r['transaction_time']}",
                dt_fmt,
            )
        except ValueError:
            continue
        is_burst, burst_count = burst_tracker.record_and_check(r["credit_card"], tx_dt)
        if is_burst:
            print(
                f"  [BURST ALERT] card={r['credit_card']} có {burst_count} giao dịch liên tiếp "
                f"trong vòng {int(burst_tracker.window.total_seconds() // 60)} phút "
                f"(mới nhất: {r['transaction_date']} {r['transaction_time']}, "
                f"merchant={r['merchant_name']}, USD={r['amount_usd']:.2f})",
                flush=True,
            )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ODAP N11 TV2 — PySpark Structured Streaming (Kafka -> HDFS)")
    parser.add_argument(
        "--starting-offsets",
        default="earliest",
        choices=["earliest", "latest"],
        help="Kafka startingOffsets khi chạy lần đầu chưa có checkpoint (mặc định: earliest)",
    )
    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=2,
        help="Chu kỳ xử lý micro-batch tính bằng giây (mặc định: 2)",
    )
    parser.add_argument(
        "--burst-threshold",
        type=int,
        default=3,
        help="Ngưỡng số giao dịch liên tiếp để bật cảnh báo BURST (mặc định: 3)",
    )
    parser.add_argument(
        "--burst-window-minutes",
        type=int,
        default=15,
        help="Cửa sổ thời gian (phút) để phát hiện giao dịch liên tiếp (mặc định: 15)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    valid_output_uri = f"{HDFS_DEFAULT_FS}{HDFS_VALID_STREAM_DIR}"
    analytics_output_uri = f"{HDFS_DEFAULT_FS}{HDFS_ANALYTICS_STREAM_DIR}"
    quarantine_output_uri = f"{HDFS_DEFAULT_FS}{HDFS_QUARANTINE_DIR}"
    unified_checkpoint_uri = f"{HDFS_DEFAULT_FS}{HDFS_CHECKPOINT_ANALYTICS_DIR}"

    fx_cache = DailyFXCache()
    burst_tracker = BurstTransactionTracker(
        threshold=args.burst_threshold,
        window_minutes=args.burst_window_minutes,
    )

    # Khởi động trước tỷ giá để log rõ trạng thái ngay khi bật job
    initial_fx = fx_cache.get()
    print(
        "=== ODAP N11 TV2 — PySpark Structured Streaming (Single-Pass + Quarantine) ===\n"
        f"  Kafka broker:          {KAFKA_BOOTSTRAP_INTERNAL}\n"
        f"  Kafka topic:           {KAFKA_TOPIC} (startingOffsets={args.starting_offsets})\n"
        f"  HDFS valid sink:       {valid_output_uri} ({len(VALID_COLUMNS)} cols)\n"
        f"  HDFS analytics sink:   {analytics_output_uri} ({len(ANALYTICS_COLUMNS)} cols)\n"
        f"  HDFS quarantine sink:  {quarantine_output_uri}\n"
        f"  Unified checkpoint:    {unified_checkpoint_uri}\n"
        f"  Initial FX (USD->VND): {initial_fx['rate']} (source={initial_fx['source']})",
        flush=True,
    )

    spark = build_spark_session()
    payload_schema = build_kafka_payload_schema()

    raw_kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_INTERNAL)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    def process_unified_batch(batch_df: DataFrame, batch_id: int) -> None:
        """
        Single-pass foreachBatch: đọc Kafka 1 lần, gọi FX 1 lần, ghi đồng nhất cả
        `analytics`, `valid` (đã lọc Fraud) và `quarantine` (dòng lỗi) trong cùng 1 micro-batch.
        """
        if batch_df.isEmpty():
            return
        fx = fx_cache.get()
        if fx.get("source") == "fallback":
            print(
                f"  [FX FALLBACK ALERT] Batch #{batch_id} đang dùng tỷ giá dự phòng tĩnh "
                f"{fx['rate']} (cả API và Web Scraping đều lỗi).",
                flush=True,
            )

        analytics_df, quarantine_df = transform_and_split_quarantine(batch_df, payload_schema, fx["rate"])
        analytics_df = analytics_df.cache()
        quarantine_df = quarantine_df.cache()
        try:
            quarantined_cnt = quarantine_df.count()
            if quarantined_cnt > 0:
                _write_csv_append(quarantine_df, quarantine_output_uri)
                print(
                    f"  [DQ QUARANTINE] Batch #{batch_id} đã cách ly {quarantined_cnt} dòng lỗi/JSON hỏng "
                    f"-> {quarantine_output_uri}",
                    flush=True,
                )

            if analytics_df.isEmpty():
                return

            _write_csv_append(analytics_df, analytics_output_uri)
            valid_df = analytics_df.filter(F.col("is_fraud") != F.lit(FRAUD_YES_VALUE)).select(*VALID_COLUMNS)
            if not valid_df.isEmpty():
                _write_csv_append(valid_df, valid_output_uri)
            _emit_realtime_alerts(analytics_df, batch_id, fx, burst_tracker)
        finally:
            analytics_df.unpersist()
            quarantine_df.unpersist()

    trigger_interval = f"{args.trigger_seconds} seconds"

    unified_query = (
        raw_kafka_df.writeStream.queryName("odap_unified_transactions_to_hdfs")
        .foreachBatch(process_unified_batch)
        .option("checkpointLocation", unified_checkpoint_uri)
        .trigger(processingTime=trigger_interval)
        .start()
    )

    print("[READY] Streaming query started (single-pass valid + analytics + quarantine). Waiting for Kafka messages...", flush=True)
    try:
        unified_query.awaitTermination()
    except KeyboardInterrupt:
        print("\n[STOP] Received interrupt signal. Stopping streaming query...", flush=True)
    finally:
        if unified_query.isActive:
            unified_query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
