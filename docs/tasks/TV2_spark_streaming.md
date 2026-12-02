# Nhiệm vụ TV2 — PySpark Structured Streaming (`Kafka → HDFS`)

> **Tóm tắt nhanh (Hiểu nhiệm vụ trong 10 giây):**  
> - **Đầu vào:** Luồng message JSON trên Kafka topic `credit_card_transactions` + tỷ giá từ `tv1_ingestion.vcb_rate.get_usd_to_vnd_rate()` *(đã có stub chạy sẵn, KHÔNG cần chờ TV1!)*.  
> - **Việc bạn làm:** Viết job PySpark Streaming chạy trong container `odap-spark` để lọc gian lận (`Is Fraud = Yes`), chuẩn hóa ngày/giờ, đổi USD sang VNĐ và ghi CSV liên tục xuống HDFS.  
> - **Đầu ra:** Các file `part-*.csv` sạch đúng schema trong `/data/streaming/valid/` (không có Fraud) và `/data/streaming/analytics/` (đủ Fraud & Errors) trên HDFS.

- **Branch:** `feat/tv2-spark`
- **Thư mục CHỈ ĐƯỢC PHÉP sửa:** `src/tv2_spark/`
- **Đọc trước khi làm:** `README.md`, `AGENTS.md`, `src/shared/contracts.py`

---

## Bước 0: Tạo nhánh riêng (Windows PowerShell)
```powershell
git checkout main
git pull origin main
git checkout -b feat/tv2-spark
```

---

## Sản phẩm: `src/tv2_spark/stream_processor.py`
Cài đặt job PySpark Structured Streaming chạy bên trong container `odap-spark`:

1. **Đọc luồng từ Kafka:** Kết nối `KAFKA_BOOTSTRAP_INTERNAL` (`kafka:29092`), lắng nghe `KAFKA_TOPIC`, parse JSON theo đúng `KAFKA_MESSAGE_FIELDS` trong `shared.contracts`.
2. **Biến đổi & Chuẩn hóa:**
   - Gọi `tv1_ingestion.vcb_rate.get_usd_to_vnd_rate()` theo ngày (ví dụ trong `foreachBatch`) — **tuyệt đối không** gọi HTTP trên từng dòng.
   - `credit_card`: `User<user>_Card<card>` (vd `User0_Card0`).
   - `transaction_date`: `dd/mm/yyyy` có số 0 ở đầu (vd `01/09/2002`).
   - `transaction_time`: `hh:mm:ss` (vd `06:21` → `06:21:00`).
   - `amount_usd`: bỏ `$`, ép `double` *(chú ý xử lý an toàn cả số âm nếu là giao dịch hoàn tiền `$-77.00` và `Merchant State` rỗng ở giao dịch `ONLINE`!)*.
   - `amount_vnd`: `round(amount_usd * exchange_rate, 2)`.
   - Tính đủ các cột phân tích cho `ANALYTICS_COLUMNS` (`user_id`, `card_id`, `year`, `month`, `day`, `hour`, `day_of_week`, `is_weekend`, `use_chip`, `merchant_state`, `mcc`, `errors`, `has_error`, `is_fraud`).
3. **Ghi song song 2 nhánh CSV (`header=true`) xuống HDFS:**
   - Nhánh `valid`: lọc `is_fraud != "Yes"`, chọn đúng `VALID_COLUMNS` → `HDFS_VALID_STREAM_DIR` (checkpoint: `HDFS_CHECKPOINT_VALID_DIR`).
   - Nhánh `analytics`: giữ toàn bộ dòng (cả Fraud & Errors), chọn đúng `ANALYTICS_COLUMNS` → `HDFS_ANALYTICS_STREAM_DIR` (checkpoint: `HDFS_CHECKPOINT_ANALYTICS_DIR`).
4. **Điểm cộng chất lượng (tránh code mẫu chung chung):** In cảnh báo tức thời trên console khi gặp giao dịch Fraud hoặc phát hiện nhiều giao dịch liên tiếp trong thời gian ngắn (phục vụ câu hỏi phân tích #5), và đảm bảo giải thích được vai trò của thư mục `checkpoint` khi vấn đáp.

## Tự Test Độc lập (Windows PowerShell — Không cần chờ TV1!)
```powershell
# PowerShell 1: chạy Spark Streaming bên trong Docker (1 dòng duy nhất)
docker exec -it odap-spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /workspace/src/tv2_spark/stream_processor.py

# PowerShell 2: bắn 15 dòng dữ liệu mẫu (có sẵn Fraud & Errors chứa dấu phẩy) lên Kafka
python scripts/mock_kafka_send.py

# Kiểm tra dữ liệu trên HDFS & quyền sở hữu trước khi mở PR
python scripts/verify_contract.py --module spark
python scripts/check_ownership.py
```
