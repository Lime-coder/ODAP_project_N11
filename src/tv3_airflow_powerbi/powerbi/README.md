# Hướng dẫn Thiết kế & Vận hành Power BI Dashboard (`credit_card_dashboard.pbix`)

Thư mục này chứa toàn bộ tài nguyên chuẩn hóa của **TV3** để dựng và cập nhật file báo cáo Power BI Desktop `src/tv3_airflow_powerbi/powerbi/credit_card_dashboard.pbix`, kết nối trực tiếp tới thư mục `./data/exports/*.csv` do Airflow DAG `daily_hdfs_to_powerbi` xuất ra mỗi ngày.

---

## 1. Danh mục File trong `src/tv3_airflow_powerbi/powerbi/`

| File | Công dụng |
| :--- | :--- |
| `mcc_mapping.csv` | Bảng ánh xạ đầy đủ **94/94 mã MCC** trong dataset sang tên ngành hàng Tiếng Việt, nhóm ngành lớn và Tiếng Anh (VD: `5411 = Siêu thị & Cửa hàng tạp hóa`, `5814 = Đồ ăn nhanh`, `4900 = Tiện ích`), giải quyết triệt để vấn đề `merchant_name` là mã số 19 chữ số khó đọc. |
| `power_query_m.pq` | Mã Power Query M dựng sẵn cho 4 bảng (`dim_mcc`, `valid_transactions`, `daily_merchant_summary`, `analytics_transactions`): tự ép chuẩn locale `vi-VN` (`dd/mm/yyyy`), giữ `merchant_name` dạng `Text` (không làm tròn số 19 chữ số), tự tính khoảng cách phút giữa 2 giao dịch liên tiếp trên cùng `card_id` (`minutes_since_prev_tx`) cho Câu hỏi #5, và tự fallback sang `data/exports/samples/` nếu chưa chạy Docker. |
| `dax_measures.dax` | Bộ công thức DAX cho bảng lịch `dim_calendar` và toàn bộ KPI/Measure của Trang 1 (Mục II) + Trang 2–3 (10 câu hỏi phân tích `(*)`). |
| `odap_theme.json` | Theme màu tài chính — ngân hàng đồng bộ (`#1D4ED8` chuẩn giao dịch hợp lệ, `#EF4444` cảnh báo Fraud/Error). |
| `credit_card_dashboard.pbix` | File Power BI Desktop hoàn chỉnh lưu tại thư mục này sau khi import các query trên. |

---

## 2. Quy trình Khởi tạo Nhanh trong Power BI Desktop (5–10 phút)

1. **Áp dụng Theme:** Mở **Power BI Desktop** → tab **View** → **Themes** → **Browse for themes** → chọn `odap_theme.json`.
2. **Tạo Parameter đường dẫn dự án:**
   - Vào **Home** → **Transform data** → **Manage Parameters** → **New Parameter**:
     - **Name:** `ProjectRoot`
     - **Type:** `Text`
     - **Current Value:** đường dẫn tuyệt đối tới thư mục repo trên máy (VD: `C:\Private\2026\HKI - 4th Year\PTXLDLTT\TH\ODAP_project_N11`).
3. **Nạp 4 bảng bằng Power Query M:**
   - Tạo lần lượt 4 **Blank Query** đặt tên đúng `dim_mcc`, `valid_transactions`, `daily_merchant_summary`, `analytics_transactions`.
   - Mở **Advanced Editor** của từng query, dán đoạn mã tương ứng trong `power_query_m.pq` (bỏ cặp `/* ... */`).
   - *Kiểm tra nhanh trước khi bấm **Close & Apply**:* Cột `transaction_date` của cả 3 bảng giao dịch phải hiện icon **Lịch (`Date`)**, còn `amount_usd`, `amount_vnd` hiện icon **Số thập phân (`1.2`)** (không phải `ABC` hay `ABC123`). Sau đó bấm **Close & Apply**.
4. **Tạo bảng Lịch & Thiết lập Model (Star Schema chuẩn — Rất quan trọng):**
   - Vào **Modeling** → **New Table** → dán công thức `dim_calendar` từ `dax_measures.dax`.
   - **Đồng bộ kiểu dữ liệu `Date` cho `dim_calendar[Date]`:** Mặc định hàm `CALENDAR()` của DAX luôn tạo cột kiểu `Date/Time` (có đuôi `12:00:00 AM`), trong khi cột `transaction_date` từ Power Query là kiểu `Date` thuần (Power BI mặc định hiển thị dạng *Thứ, Ngày Tháng Năm*). Hãy chọn cột `dim_calendar[Date]` → tab **Column tools** → đổi **Data type** từ `Date/Time` sang **`Date`** (Format: `dd/MM/yyyy` hoặc `Short Date`), sau đó vào **Table tools** → **Mark as date table** → chọn cột `Date`.
   - **Xóa các quan hệ tự sinh sai (Autodetect Trap):** Mở tab **Model View**. Khi nạp dữ liệu mẫu 40–50 dòng, Power BI rất hay tự nối nhầm quan hệ `1:1` giữa `valid_transactions` và `analytics_transactions` qua cột `amount_usd` hoặc `amount_vnd` (vì 40 dòng mẫu tình cờ chưa có 2 dòng trùng số tiền). **Hãy chuột phải → Delete toàn bộ các đường nối trực tiếp giữa 3 bảng dữ liệu (`valid_transactions`, `daily_merchant_summary`, `analytics_transactions`)** nếu có!
   - Đảm bảo toàn bộ **Model View chỉ có đúng 4 đường nối `1 : *` (nét liền Active, Cross-filter direction = `Single`)** sau:
     1. `dim_calendar[Date]` (`Date`, `1`) $\rightarrow$ (`*`) `valid_transactions[transaction_date]` (`Date`)
     2. `dim_calendar[Date]` (`Date`, `1`) $\rightarrow$ (`*`) `daily_merchant_summary[transaction_date]` (`Date`)
     3. `dim_calendar[Date]` (`Date`, `1`) $\rightarrow$ (`*`) `analytics_transactions[transaction_date]` (`Date`)
     4. `dim_mcc[mcc]` (`Text`, `1`) $\rightarrow$ (`*`) `analytics_transactions[mcc]` (`Text`) *(Lưu ý: `valid_transactions` và `daily_merchant_summary` không có cột `mcc` theo `contracts.py`, nên `dim_mcc` chỉ nối với `analytics_transactions` để phục vụ Trang 2 & 3).*
5. **Tạo DAX Measures:** Tạo bảng chứa measure (hoặc thêm trực tiếp vào `valid_transactions` / `analytics_transactions`) theo danh sách trong `dax_measures.dax`.
6. **Lưu file:** **File** → **Save As** → lưu vào `src/tv3_airflow_powerbi/powerbi/credit_card_dashboard.pbix`.

---

## 3. Thiết kế Chi tiết 3 Trang Báo cáo (Đúng Yêu cầu Đề bài)

### Trang 1 — Thống kê Giao dịch Hợp lệ theo Merchant & Thời gian (Mục II Đề bài)
- **Bộ lọc (Slicers trên đầu trang):** `dim_calendar[Year]` (Năm), `dim_calendar[Month]` (Tháng), `dim_calendar[Day]` / `dim_calendar[Date]` (Ngày), và `valid_transactions[merchant_city]`.
- **4 Thẻ KPI:** `Valid Total Amount (VND)`, `Valid Tx Count`, `Active Merchants (Valid)`, `Latest VCB Exchange Rate`.
- **Biểu đồ cột ngang (Clustered Bar Chart):** Top 15 `merchant_name` (kèm `merchant_short_id`) theo `Valid Total Amount (VND)` và Tooltip `Valid Tx Count`.
- **Biểu đồ kết hợp (Line & Clustered Column Chart):** Xu hướng `Valid Total Amount (VND)` (cột) và `Valid Tx Count` (đường) theo trục thời gian Drill-down `Year` → `Month` → `Date`.
- **Bảng chi tiết (Matrix / Table):** `merchant_name`, `merchant_city`, `Valid Tx Count`, `Valid Total Amount (USD)`, `Valid Total Amount (VND)`, `Valid Avg Ticket (VND)`.

### Trang 2 — Hành vi Chi tiêu, Thành phố, Ngành hàng MCC & Thời điểm (#1, #2, #3, #6, #8)
- **Câu #1 (Giờ cao điểm & bất thường):** Combo Chart trục X = `hour` (`0..23`), Cột = `Total Tx (All)` (đỉnh cao điểm `06h` chiếm `46.36%`, `13h` chiếm `15.55%`, `20h` chiếm `7.89%`), Đường = `Fraud Rate (%)` (bất thường đỉnh `15h` lên tới `5.63%`).
- **Câu #2 (Thành phố giá trị cao nhất):** Bar Chart `merchant_city` theo `Total Amount (VND All)` (`La Verne`, `Mira Loma`, `Monterey Park`, `ONLINE`, `Walnut`).
- **Câu #3 (Top Merchant + Ánh xạ MCC sáng tạo):** Treemap / Bar Chart theo `dim_mcc[mcc_display]` (`5411 - Siêu thị & Cửa hàng tạp hóa`, `5912 - Hiệu thuốc & Dược phẩm`, `5300 - Bán buôn`, `5541 - Trạm xăng`) kết hợp bảng Drill-through xuống `merchant_name`.
- **Câu #6 (Giao dịch giá trị lớn `>= $500`):** Scatter / Matrix lọc `amount_usd >= 500` theo `hour` × `dim_mcc[category_group_vi]` & `merchant_city` (nổi bật khung `19h`, ngành Bảo hiểm `6300` & Hàng không `3000..4511`, tại `La Verne`, `ONLINE`, `Walnut`, `Lakeside`).
- **Câu #8 (Ngày thường vs Cuối tuần):** Clustered Column Chart so sánh `day_type_vi` trên cả tổng lượng (`71.13%` vs `28.87%`) và **chỉ số chuẩn hóa theo ngày** `Normalized Tx per Active Day` (`3.19` vs `3.24` giao dịch/ngày) & `Normalized Spend VND per Active Day`.

### Trang 3 — Giám sát Gian lận (Fraud), Lỗi Thanh toán & Giao dịch Liên tiếp (#4, #5, #7, #9, #10)
- **Câu #4 (Tỷ lệ Fraud cao bất thường):**
  - Donut / Bar theo `use_chip` (`Online Transaction` có `Fraud Rate (%) = 1.14%` — gấp **16.5 lần** Swipe và **31.7 lần** Chip).
  - Bảng cảnh báo nóng theo `merchant_city` (`Claremont`, `Upland`, `Corona`, `ONLINE`) & `dim_mcc[mcc_display]` (`3640 - Hyatt Hotels`, `3722 - Wyndham Hotels`).
- **Câu #5 (Giao dịch liên tiếp thời gian ngắn theo `card_id`):**
  - *Ghi chú Text Box trên trang:* Dataset `User0_credit_card_transactions.csv` gồm **1 User (`User 0`) sử dụng 5 thẻ (`Card 0..4`)**.
  - Bảng / Biểu đồ `card_id` theo `Rapid Consecutive Tx (<= 5 min)` (`720` cặp), `Rapid Cross-City Burst (<= 10 min)` và danh sách các chuỗi quẹt thẻ xuyên thành phố bất khả thi vật lý (VD: `Card 3` ngày `12–13/10/2008` từ `La Verne` sang `Corona` trong `4` phút, từ `Chula Vista` về `Upland` trong `3` phút).
- **Câu #7 (Xu hướng Fraud theo năm & tác động thẻ Chip EMV):** Line & Stacked Column theo `year` (`2002–2020`) thể hiện 3 đợt tấn công (`2008`: 10 vụ Swipe, `2015`: 13 vụ Online khi chuyển đổi EMV Chip, `2016`: 4 vụ) và giảm về **`0%` giai đoạn `2017–2020`**.
- **Câu #9 (Thẻ có tỷ lệ Lỗi & Fraud vượt trung bình):** Matrix theo `credit_card` (`User0_Card0..Card4`) tô màu Conditional Formatting khi `Fraud Rate (%) > Overall Baseline Fraud Rate (%)` (`0.135%` → nổi bật **`Card 0` = `0.259%`**) hoặc `Error Rate (%) > Overall Baseline Error Rate (%)` (`2.875%` → nổi bật **`Card 4` = `3.846%`**, **`Card 1` = `3.242%`**, **`Card 3` = `3.195%`**).
- **Câu #10 (Tóm tắt Khuyến nghị Hành động):** Card tóm tắt 5 quy tắc chặn gian lận thời gian thực (xem phân tích đầy đủ kèm số liệu tại `docs/analysis/insights.md`).

---

## 4. Cập nhật Dữ liệu Hàng ngày sau khi Airflow Chạy
Khi Airflow DAG `daily_hdfs_to_powerbi` hoàn tất (tự động `@daily` hoặc trigger tay trên `http://localhost:8081`), 3 file CSV mới nhất được đồng bộ sẵn vào `./data/exports/`. Chỉ cần mở `credit_card_dashboard.pbix` và nhấn nút **Refresh** trên thanh công cụ **Home** để cập nhật toàn bộ biểu đồ.
