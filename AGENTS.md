# AGENTS.md — Quy tắc Nghiêm ngặt cho Thành viên & AI Agent (ODAP Project N11)

> **Tóm tắt nhanh (File này nói về cái gì?):**  
> Đây là **bộ luật chung bắt buộc cho CẢ 3 thành viên lẫn mọi AI Agent** khi làm việc trên repo này. File quy định rõ: (1) mỗi nhánh chỉ được sửa thư mục nào (CI tự động kiểm tra), (2) mọi hằng số phải import từ `src/shared/contracts.py`, (3) hợp đồng đầu vào/đầu ra giữa các module, và (4) quy tắc bảo mật + lệnh kiểm tra trước khi mở Pull Request.

**BẮT BUỘC ĐỌC HẾT FILE NÀY TRƯỚC KHI ĐỌC HOẶC SỬA BẤT KỲ CODE NÀO.**

---

## 1. Quyền sở hữu Thư mục (ĐƯỢC KIỂM TRA TỰ ĐỘNG BỞI CI)

Mỗi nhánh tính năng chỉ được phép sửa đúng thư mục được giao. **GitHub Actions CI (`ci-guardrails.yml`) sẽ tự động FAIL bất kỳ Pull Request nào sửa file ngoài phạm vi.**

| Vai trò | Tiền tố Branch | Thư mục ĐƯỢC PHÉP sửa | Thư mục BỊ CẤM sửa |
| :--- | :--- | :--- | :--- |
| **TV1 (Thu thập & Tỷ giá)** | `feat/tv1-*` | `src/tv1_ingestion/` | Mọi thư mục/file khác |
| **TV2 (Spark Streaming)** | `feat/tv2-*` | `src/tv2_spark/` | Mọi thư mục/file khác |
| **TV3 (Airflow & Power BI)** | `feat/tv3-*` | `src/tv3_airflow_powerbi/`, `docs/analysis/` | Mọi thư mục/file khác |
| **Lead / Hạ tầng** | `feat/infra-*`, `docs/*` | `docker-compose.yml`, `infra/`, `src/shared/`, `scripts/`, `docs/` | Cần `@Lime-coder` duyệt |

**TUYỆT ĐỐI KHÔNG sửa các file được bảo vệ trên nhánh `feat/tv1-*`, `feat/tv2-*`, `feat/tv3-*`:**
- `docker-compose.yml`, `infra/`, `src/shared/`, `scripts/`, `AGENTS.md`, `.github/`
- Thư mục code của thành viên khác!

Nếu cần đổi port Docker hoặc thay đổi schema dữ liệu, **DỪNG LẠI và báo nhóm trưởng (`@Lime-coder`)**.

---

## 2. Nguồn chuẩn Duy nhất (`src/shared/contracts.py`)

**KHÔNG ĐƯỢC hardcode** tên Kafka topic, đường dẫn HDFS, tên cột CSV hay định dạng ngày/giờ. Bắt buộc import từ `shared.contracts`:
- `KAFKA_TOPIC` = `"credit_card_transactions"`
- `HDFS_VALID_STREAM_DIR` = `"/data/streaming/valid"`
- `HDFS_ANALYTICS_STREAM_DIR` = `"/data/streaming/analytics"`
- `HDFS_GOLD_DIR` = `"/data/gold"`
- `VALID_COLUMNS`, `ANALYTICS_COLUMNS`, `DAILY_MERCHANT_SUMMARY_COLUMNS`
- `DATE_FORMAT` (`dd/mm/yyyy`), `TIME_FORMAT` (`hh:mm:ss`)

---

## 3. Hợp đồng Dữ liệu & Giao tiếp Bắt buộc

1. **Kafka Producer (`src/tv1_ingestion/producer.py`):**
   - Đọc CSV bằng `csv.DictReader` và gửi dạng **JSON** (không tách dấu phẩy thô vì `Errors?` chứa dấu phẩy như `"Bad PIN,Insufficient Balance"`).
   - Các key JSON khớp đúng `KAFKA_MESSAGE_FIELDS`.
   - Hỗ trợ `--mode demo` (trễ ngẫu nhiên `1–5s`) và `--mode bulk` (`0s`).

2. **Tỷ giá Vietcombank (`src/tv1_ingestion/vcb_rate.py`):**
   - Cung cấp hàm `get_usd_to_vnd_rate(api_url=None, scrape_url=None, force_refresh=False) -> dict`.
   - Trả về `{"rate": float, "source": "api" | "scraping" | "fallback", "fetched_at": str, "currency": "USD"}`.
   - Gọi API/XML Vietcombank trước, tự động fallback sang **Web Scraping** khi API lỗi/timeout, và **cache theo ngày**.

3. **PySpark Streaming (`src/tv2_spark/stream_processor.py`):**
   - Chạy trong container `odap-spark` trên mạng `odap-net` (tránh hoàn toàn lỗi `winutils.exe` trên Windows).
   - Loại `Is Fraud? == "Yes"` khỏi `HDFS_VALID_STREAM_DIR`, giữ đầy đủ mọi dòng (cả Fraud & Errors) trong `HDFS_ANALYTICS_STREAM_DIR`.
   - Khớp chính xác `VALID_COLUMNS`, `ANALYTICS_COLUMNS`, `dd/mm/yyyy` và `hh:mm:ss`.

4. **Airflow & Power BI (`src/tv3_airflow_powerbi/`):**
   - DAG `@daily` đọc `part-*.csv` từ HDFS qua `shared.webhdfs`, gộp sạch và ghi vào `HDFS_GOLD_DIR` đồng thời đồng bộ ra `/opt/airflow/exports/` (`./data/exports/` trên máy host):
     - `valid_transactions.csv`
     - `analytics_transactions.csv`
     - `daily_merchant_summary.csv`
   - Power BI `.pbix` lưu trong `src/tv3_airflow_powerbi/powerbi/`, đọc từ `./data/exports/*.csv`.

---

## 4. Quy tắc Bảo mật & Tiêu chí Hoàn thành

- **TUYỆT ĐỐI KHÔNG commit** `.env`, API key, token, mật khẩu, `*.pem`/`*.key`, file `.log`/`.db`, checkpoint Spark, file CSV runtime trong `data/exports/`, hay file `.mp4`/`.zip`.
- Trước khi commit / mở PR, **cả thành viên lẫn AI Agent** đều phải chạy và vượt qua:
  ```powershell
  python scripts/check_ownership.py
  python scripts/verify_contract.py --module <contracts|producer|fx|spark|airflow>
  ```
