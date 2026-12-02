# Nhiệm vụ TV1 — Kafka POS Producer & Module Tỷ giá Vietcombank

> **Tóm tắt nhanh (Hiểu nhiệm vụ trong 10 giây):**  
> - **Đầu vào:** File CSV gốc `data/User0_credit_card_transactions.csv` + trang tỷ giá Vietcombank.  
> - **Việc bạn làm:** (1) Viết module lấy tỷ giá USD → VNĐ từ Vietcombank (ưu tiên API, tự chuyển sang Web Scraping khi API lỗi, có cache theo ngày), và (2) viết Kafka Producer giả lập máy quẹt thẻ POS bắn từng dòng JSON lên Kafka.  
> - **Đầu ra:** Hàm `get_usd_to_vnd_rate()` cho TV2 gọi trực tiếp + luồng message JSON chuẩn trên topic `credit_card_transactions`.

- **Branch:** `feat/tv1-ingestion-fx`
- **Thư mục CHỈ ĐƯỢC PHÉP sửa:** `src/tv1_ingestion/`
- **Đọc trước khi làm:** `README.md`, `AGENTS.md`, `src/shared/contracts.py`

---

## Bước 0: Tạo nhánh riêng (Windows PowerShell)
```powershell
git checkout main
git pull origin main
git checkout -b feat/tv1-ingestion-fx
```

---

## Sản phẩm 1: `src/tv1_ingestion/vcb_rate.py`
Cài đặt hàm `get_usd_to_vnd_rate(api_url=None, scrape_url=None, force_refresh=False) -> dict`:
1. **Nguồn chính (`source="api"`):** Gọi API/XML chính thức của Vietcombank (`VCB_API_URL` trong `shared.contracts`) và lấy tỷ giá bán/chuyển khoản `USD` dạng `float`.
2. **Dự phòng tự động (`source="scraping"`):** Nếu API lỗi, timeout hoặc parse XML lỗi → tự động chuyển sang **Web Scraping** từ `VCB_SCRAPE_URL` bằng `requests` + `BeautifulSoup`.
3. **Lưới an toàn cuối cùng (`source="fallback"`):** Nếu cả 2 đều lỗi (mất mạng), trả về `DEFAULT_FALLBACK_USD_VND_RATE` kèm log cảnh báo rõ ràng.
4. **Cache theo ngày:** Lưu tạm theo ngày (`YYYY-MM-DD`) trong bộ nhớ để Spark không gọi mạng liên tục trên từng dòng giao dịch. Hỗ trợ `force_refresh=True` để test/demo.
5. **Định dạng trả về bắt buộc:**
   ```python
   {"currency": "USD", "rate": 25450.0, "source": "api" | "scraping" | "fallback", "fetched_at": "<ISO8601>"}
   ```

## Sản phẩm 2: `src/tv1_ingestion/producer.py`
Cài đặt chương trình CLI giả lập máy POS quẹt thẻ:
1. Đọc `data/User0_credit_card_transactions.csv` bằng `csv.DictReader` (xử lý an toàn dấu phẩy trong `Errors?`).
2. Ánh xạ cột theo `CSV_TO_KAFKA_MAP` trong `shared.contracts` và gửi dạng **JSON** lên `KAFKA_TOPIC`.
3. Hỗ trợ 2 chế độ:
   - `--mode demo`: Ngủ ngẫu nhiên `1.0–5.0s` mỗi dòng. Nên thêm cờ `--demo-curated` trộn sẵn giao dịch thường + `ONLINE` + `Errors?` + `Is Fraud? = Yes` ngay từ đầu để quay video demo thấy lọc gian lận ngay lập tức!
   - `--mode bulk`: Gửi nhanh (`0s`) toàn bộ 19,963 dòng để nạp đủ dữ liệu phân tích.

## Kiểm tra Bắt buộc trước khi Mở PR (Windows PowerShell)
```powershell
python scripts/verify_contract.py --module fx
python src/tv1_ingestion/producer.py --mode demo --limit 5
python scripts/verify_contract.py --module producer
python scripts/check_ownership.py
```
