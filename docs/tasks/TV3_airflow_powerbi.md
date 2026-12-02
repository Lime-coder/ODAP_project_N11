# Nhiệm vụ TV3 — Apache Airflow Daily DAG, Power BI Dashboard & 10 Phân tích

> **Tóm tắt nhanh (Hiểu nhiệm vụ trong 10 giây):**  
> - **Đầu vào:** Các file `part-*.csv` nằm trên HDFS trong `/data/streaming/valid/` và `/data/streaming/analytics/` *(đã có script bơm dữ liệu giả lập + file mẫu trong `data/exports/samples/`, KHÔNG cần chờ TV1 hay TV2!)*.  
> - **Việc bạn làm:** (1) Viết DAG Airflow chạy mỗi ngày để gộp các file nhỏ từ HDFS thành 3 file CSV sạch, (2) vẽ báo cáo Power BI và (3) trả lời 10 câu hỏi phân tích kèm số liệu thật.  
> - **Đầu ra:** DAG `daily_hdfs_to_powerbi`, 3 file CSV trong HDFS `/data/gold/` & `./data/exports/`, file `credit_card_dashboard.pbix`, và báo cáo phân tích `docs/analysis/insights.md`.

- **Branch:** `feat/tv3-airflow-pbi`
- **Thư mục CHỈ ĐƯỢC PHÉP sửa:** `src/tv3_airflow_powerbi/`, `docs/analysis/`
- **Đọc trước khi làm:** `README.md`, `AGENTS.md`, `src/shared/contracts.py`

---

## Bước 0: Tạo nhánh riêng (Windows PowerShell)
```powershell
git checkout main
git pull origin main
git checkout -b feat/tv3-airflow-pbi
```

---

## Sản phẩm 1: `src/tv3_airflow_powerbi/dags/daily_hdfs_to_powerbi.py`
Cài đặt DAG chạy định kỳ `@daily` dùng `shared.webhdfs.WebHDFSClient` và `shared.contracts`:
1. **Task 1 (`compact_valid_transactions`):** Đọc toàn bộ `part-*.csv` trong `HDFS_VALID_STREAM_DIR`, gộp sạch (1 header `VALID_COLUMNS`, đảm bảo chạy lại nhiều lần không bị trùng dòng & xử lý an toàn nếu thư mục chưa có file) → ghi vào `HDFS_GOLD_VALID_FILE` và `/opt/airflow/exports/valid_transactions.csv`.
2. **Task 2 (`compact_analytics_transactions`):** Tương tự cho `HDFS_ANALYTICS_STREAM_DIR` → `HDFS_GOLD_ANALYTICS_FILE` và `/opt/airflow/exports/analytics_transactions.csv`.
3. **Task 3 (`build_daily_merchant_summary`):** Tổng hợp giao dịch hợp lệ theo `(transaction_date, year, month, day, merchant_name, merchant_city)` đúng `DAILY_MERCHANT_SUMMARY_COLUMNS` → `HDFS_GOLD_DAILY_SUMMARY_FILE` và `/opt/airflow/exports/daily_merchant_summary.csv`.
4. **Task 4 (`notify_powerbi_refresh`, tùy chọn):** Nếu có `POWERBI_*` trong `.env` thì gọi Power BI REST API refresh; nếu dùng Power BI Desktop local thì kiểm tra số dòng > 0 và log xác nhận `./data/exports/*.csv` đã sẵn sàng.

## Sản phẩm 2: `src/tv3_airflow_powerbi/powerbi/credit_card_dashboard.pbix` & `docs/analysis/insights.md`
Kết nối Power BI Desktop tới `./data/exports/*.csv` *(có thể bắt đầu thiết kế NGAY HÔM NAY bằng `data/exports/samples/sample_*.csv`!)*:
- **Trang 1 (Mục II đề bài):** Tổng giá trị (VNĐ) & số lượng giao dịch từng `merchant_name`, cho phép lọc theo **Ngày, Tháng, Năm**.
- **Trang 2–3 (10 câu hỏi phân tích `(*)`):** Giờ cao điểm & bất thường (#1), thành phố giá trị cao nhất (#2), top merchant (#3 — *điểm cộng sáng tạo: ánh xạ thêm mã `MCC` như `5411 = Siêu thị`, `5814 = Đồ ăn nhanh`, `4900 = Tiện ích` để biểu đồ dễ hiểu thay vì mã 19 chữ số!*), tỷ lệ fraud cao bất thường (#4), giao dịch liên tiếp thời gian ngắn theo `card_id` (#5 — *ghi chú rõ dataset chỉ có User 0 với 5 thẻ*), thời điểm/địa điểm giao dịch giá trị lớn (#6), xu hướng fraud (#7), ngày thường vs cuối tuần (#8), lỗi/fraud cao hơn trung bình (#9), và đề xuất cải tiến gắn với **con số thực tế từ dataset** (#10, lưu trong `docs/analysis/insights.md`).

## Tự Test Độc lập (Windows PowerShell — Không cần chờ TV1 hay TV2!)
```powershell
# Bơm dữ liệu part-*.csv giả lập trực tiếp lên HDFS
python scripts/seed_mock_hdfs.py --upload-hdfs

# Chạy thử DAG (hoặc bấm Trigger trên http://localhost:8081)
docker exec odap-airflow airflow dags trigger daily_hdfs_to_powerbi

# Kiểm tra các file Gold trên HDFS & ./data/exports trước khi mở PR
python scripts/verify_contract.py --module airflow
python scripts/check_ownership.py
```
