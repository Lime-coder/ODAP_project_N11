# Hướng dẫn Chạy Toàn bộ Luồng & Kiểm thử Nghiệm thu (End-to-End Guide)

> **Tóm tắt nhanh (File này dùng để làm gì?):**  
> Hướng dẫn từng bước trên **Windows PowerShell** để bất kỳ thành viên nào cũng có thể tự chạy toàn bộ hệ thống từ đầu đến cuối (`CSV → Kafka → PySpark Streaming + Tỷ giá VCB → Hadoop HDFS → Apache Airflow → Power BI`) và đối chiếu với **Bảng Checklist Nghiệm thu Đề bài** (cũng là kịch bản chuẩn để quay **Video Demo** và **Vấn đáp**).

---

## 0. Chuẩn bị Môi trường (Chạy lần đầu)

Mở **Docker Desktop** trước, sau đó mở **Windows PowerShell** tại thư mục repo `ODAP_project_N11`:

```powershell
# 1. Cập nhật code mới nhất
git checkout Dev
git pull origin Dev

# 2. Tạo file .env cá nhân nếu chưa có (file này bị .gitignore, không lên Git)
if (-not (Test-Path ".env")) { Copy-Item .env.example .env }

# 3. Tạo môi trường ảo Python & cài thư viện host (nếu chưa có .venv)
if (-not (Test-Path ".venv")) { python -m venv .venv }
.\.venv\Scripts\python.exe -m pip install -q kafka-python-ng==2.2.3 requests==2.32.3 beautifulsoup4==4.12.3 python-dotenv==1.0.1

# 4. Khởi động toàn bộ 5 container Docker (chờ ~45 giây để Airflow boot xong)
docker compose up -d --build
docker compose ps
```

**Kiểm tra 5 dịch vụ đang chạy:**
| Dịch vụ | Địa chỉ trình duyệt | Ghi chú |
| :--- | :--- | :--- |
| Kafka (`odap-kafka`) | `localhost:9092` | Trạng thái `Up (healthy)` |
| Hadoop NameNode (`odap-namenode`) | http://localhost:9870 | Trạng thái `Up (healthy)` |
| Hadoop DataNode (`odap-datanode1`) | http://localhost:9864 | Trạng thái `Up` |
| Spark (`odap-spark`) | http://localhost:4040 | Mở được khi job Spark đang chạy |
| Apache Airflow (`odap-airflow`) | http://localhost:8081 | Đăng nhập: `admin` / `admin` (`Up (healthy)`) |

---

## 1. Luồng Chạy Demo Thời gian thực (Dùng để Test nhanh, Quay Video & Vấn đáp)

### Bước 1: Kiểm thử Tỷ giá Vietcombank (API chính thức + Web Scraping dự phòng — Mục IV.2)
```powershell
# Gọi API/XML chính thức của Vietcombank -> kỳ vọng "source": "api"
.\.venv\Scripts\python.exe src/tv1_ingestion/vcb_rate.py --force-refresh

# Giả lập API bị sập -> hệ thống tự động chuyển sang Web Scraping -> kỳ vọng "source": "scraping"
.\.venv\Scripts\python.exe src/tv1_ingestion/vcb_rate.py --simulate-api-down
```

### Bước 2: Bật PySpark Structured Streaming (Cửa sổ PowerShell 1)
```powershell
docker exec -it odap-spark /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /workspace/src/tv2_spark/stream_processor.py --starting-offsets earliest --trigger-seconds 2
```
- Chờ đến khi màn hình hiện: `[READY] Streaming queries started. Waiting for Kafka messages...`
- Mở **Spark UI** tại http://localhost:4040 → tab **Structured Streaming** để xem 2 luồng (`odap_valid_transactions_to_hdfs` và `odap_analytics_transactions_to_hdfs`) đang chạy live.

### Bước 3: Bắn giao dịch POS trực tiếp lên Kafka (Cửa sổ PowerShell 2 — Mục IV.1)
```powershell
# Gửi 10 giao dịch với độ trễ ngẫu nhiên 1-5 giây (có trộn sẵn Fraud, ONLINE và Errors)
.\.venv\Scripts\python.exe src/tv1_ingestion/producer.py --mode demo --demo-curated --limit 10
```
- **Quan sát kết quả real-time:**
  - Cửa sổ 1 (Spark) in ngay `[BATCH #...]`, `[FRAUD ALERT]` và tỷ giá `fx=... (api)`.
  - Mở **Hadoop UI** (http://localhost:9870 → *Utilities → Browse the file system*) kiểm tra các file `part-*.csv` mới xuất hiện trong `/data/streaming/valid/` và `/data/streaming/analytics/`.
  - Xem nhanh nội dung file CSV vừa lưu trên HDFS bằng lệnh:
    ```powershell
    docker exec odap-namenode hdfs dfs -cat /data/streaming/valid/part-*.csv | Select-Object -First 10
    ```
    *(Xác nhận: cột ngày `dd/mm/yyyy`, giờ `hh:mm:ss`, tiền `amount_vnd`, và **KHÔNG có** dòng `Is Fraud? = Yes` trong `valid/`).*

### Bước 4: Chạy Apache Airflow gộp dữ liệu mỗi ngày (Mục IV.5)
- **Cách 1 (Trên giao diện Web — khuyến khích khi quay Video Demo):**
  1. Mở http://localhost:8081 (đăng nhập `admin` / `admin`).
  2. Tìm DAG **`daily_hdfs_to_powerbi`** (lịch `@daily`) → bấm nút **▶ (Trigger DAG)**.
  3. Bấm vào tên DAG → tab **Graph** → quan sát cả 4 task chuyển màu **xanh lá** ✅:
     `[compact_valid_transactions, compact_analytics_transactions] → build_daily_merchant_summary → notify_powerbi_refresh`.
- **Cách 2 (Bằng lệnh PowerShell):**
  ```powershell
  docker exec odap-airflow airflow dags test daily_hdfs_to_powerbi 2026-12-11
  ```
- Kiểm tra 3 file CSV sạch đã được xuất ra đồng thời trên HDFS (`/data/gold/`) và thư mục máy host (`./data/exports/`):
  ```powershell
  Get-ChildItem .\data\exports\*.csv
  ```

### Bước 5: Kiểm tra Báo cáo Power BI Desktop (Mục IV.4 & 10 câu hỏi `(*)`)
1. Mở [credit_card_dashboard.pbix](../src/tv3_airflow_powerbi/powerbi/credit_card_dashboard.pbix) bằng **Power BI Desktop**.
2. Kiểm tra lần đầu (*Home → Transform Data*):
   - Tham số `ProjectRoot` trỏ đúng thư mục repo trên máy bạn (vd: `D:\Science\Study\Technology\ODAP\TH9 - TH10 - Final project\ODAP_project_N11`).
   - Đảm bảo 3 truy vấn đã áp dụng bản sửa trong [power_query_m.pq](../src/tv3_airflow_powerbi/powerbi/power_query_m.pq) (`"vi-VN"` cho ngày/giờ, `"en-US"` cho số thập phân dấu chấm).
3. Bấm **Home → Refresh** và kiểm tra:
   - **Trang 1:** Tổng giá trị (VNĐ) và số lượng giao dịch theo `merchant_name`, lọc mượt theo **Ngày / Tháng / Năm**; tỷ giá hiển thị đúng `~26.3K` (không bị `255K`).
   - **Trang 2 & 3:** Biểu đồ trả lời đủ 10 câu hỏi phân tích `(*)` khớp với [docs/analysis/insights.md](./analysis/insights.md).

---

## 2. Luồng Nạp Toàn bộ 19,963 Dòng (Dữ liệu Đầy đủ cho Báo cáo & Power BI)

> **Lưu ý:** Các file đầu ra trong `data/exports/*.csv` là **dữ liệu runtime chạy local** (đã bị `.gitignore`, KHÔNG commit lên Git). Mỗi thành viên có thể tự chạy lại 3 lệnh dưới đây để có đủ 19,963 dòng trên máy mình (~20 giây):

```powershell
# 1. Đảm bảo Spark Streaming đang chạy ở PowerShell 1 (xem Bước 2 ở trên)

# 2. Ở PowerShell 2, nạp nhanh toàn bộ 19,963 dòng từ CSV gốc lên Kafka:
.\.venv\Scripts\python.exe src/tv1_ingestion/producer.py --mode bulk

# 3. Chờ Spark ở PowerShell 1 xử lý xong toàn bộ batch, sau đó kích hoạt Airflow gộp dữ liệu:
docker exec odap-airflow airflow dags test daily_hdfs_to_powerbi 2026-12-11
```

**Con số kỳ vọng sau khi nạp đủ 19,963 dòng:**
- `data/exports/valid_transactions.csv`: **19,936** dòng hợp lệ (`0` dòng Fraud)
- `data/exports/analytics_transactions.csv`: **19,963** dòng đầy đủ (**27** dòng Fraud, **574** dòng Errors)
- `data/exports/daily_merchant_summary.csv`: Bảng tổng hợp sạch theo Merchant + Ngày/Tháng/Năm

---

## 3. Bộ lệnh Kiểm thử Tự động (Automated Verification Suite)

Chạy toàn bộ các lệnh dưới đây — tất cả phải in **`[PASS]`** hoặc **`OK`**:

```powershell
$py = ".\.venv\Scripts\python.exe"
& $py src/tv1_ingestion/test_tv1.py
& $py scripts/verify_contract.py --module contracts
& $py scripts/verify_contract.py --module fx
& $py scripts/verify_contract.py --module producer
& $py scripts/verify_contract.py --module spark
& $py scripts/verify_contract.py --module airflow
& $py scripts/check_ownership.py --check-secrets
```

---

## 4. Bảng Checklist Nghiệm thu theo Đề bài (`TH #9 #10 - CSC17106`)

| Yêu cầu Đề bài | Tiêu chí Đạt (PASS) | Trạng thái |
| :--- | :--- | :---: |
| **IV.1 Kafka (1–5s ngẫu nhiên)** | `producer.py --mode demo` gửi JSON từng dòng cách nhau `1–5s`, `verify_contract.py --module producer` PASS | [ ] |
| **IV.2a Tỷ giá Vietcombank (API + Scraping)** | `vcb_rate.py` trả về `source="api"` khi bình thường và `source="scraping"` khi `--simulate-api-down` | [ ] |
| **IV.2b PySpark Streaming** | Xử lý tức thời từ Kafka, loại `Is Fraud = Yes` khỏi `valid/`, chuẩn hóa `dd/mm/yyyy` & `hh:mm:ss`, quy đổi VNĐ | [ ] |
| **IV.3 Hadoop HDFS** | Lưu thành công các file CSV trong `/data/streaming/*` và `/data/gold/*`, xem được trên `http://localhost:9870` | [ ] |
| **IV.4 Power BI** | Thống kê tổng giá trị & số lượng giao dịch từng Merchant theo Ngày/Tháng/Năm; số liệu chính xác (không lệch 10x/100x) | [ ] |
| **IV.5 Apache Airflow** | DAG `daily_hdfs_to_powerbi` (`@daily`) chạy xanh 4/4 task trên `http://localhost:8081` và cập nhật `./data/exports/*.csv` | [ ] |
| **10 Câu hỏi Phân tích (`*`)** | Trực quan hóa trên Power BI Trang 2–3 + giải thích chi tiết kèm số liệu thật trong `docs/analysis/insights.md` | [ ] |
| **Nộp bài (`ma_nhom_DATH.zip`)** | Đủ 3 thành phần: **Source code** + **Video Demo** (từ thu thập đến Power BI) + **Báo cáo PDF** (kiến trúc, schema/DB, 10 phân tích) | [ ] |

---

## 5. Xử lý Nhanh 3 Lỗi Hay gặp trên Windows

1. **Bấm *"Head the file (first 32K)"* trên Hadoop UI (`:9870`) bị trống trắng:**  
   File không hề rỗng — do NameNode chuyển hướng trình duyệt sang hostname `datanode1:9864` mà Windows chưa nhận diện. Xem bằng `docker exec odap-namenode hdfs dfs -cat ...` hoặc thêm dòng `127.0.0.1 datanode1` vào `C:\Windows\System32\drivers\etc\hosts` (Admin).
2. **`http://localhost:8081` báo *"The connection was reset"*:**  
   Airflow cần ~45–60 giây sau khi khởi động để `gunicorn` mở cổng. Nếu quá 1 phút vẫn không vào được, chạy `docker compose up -d --force-recreate airflow` rồi chờ 45 giây.
3. **Power BI hiển thị tỷ giá `255K` thay vì `26.3K`:**  
   Do `.pbix` cũ đang dùng culture `"vi-VN"` cho cột số thập phân dấu chấm. Mở *Transform Data → Advanced Editor*, dán lại 3 query từ [power_query_m.pq](../src/tv3_airflow_powerbi/powerbi/power_query_m.pq), bấm **Close & Apply** rồi **Save**.
