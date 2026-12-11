# ODAP Project N11 — Hệ thống Xử lý Giao dịch Thẻ Tín dụng Thời gian thực

> **Tóm tắt nhanh (Đọc trong 30 giây):**  
> - **Mục tiêu dự án:** Xây dựng hệ thống xử lý giao dịch thẻ tín dụng phát sinh từ máy POS **theo thời gian thực** (lọc giao dịch gian lận `Is Fraud = Yes`, chuẩn hóa ngày/giờ, đổi tiền USD → VNĐ theo tỷ giá Vietcombank), lưu trữ trên Hadoop HDFS, lên lịch tổng hợp mỗi ngày bằng Airflow và trực quan hóa trên Power BI (thống kê theo Merchant + Ngày/Tháng/Năm và trả lời 10 câu hỏi phân tích).  
> - **Dataset:** `data/User0_credit_card_transactions.csv` (19,963 dòng | 2002–2020 | 1 User, 5 thẻ | 27 Fraud | 574 Errors).  
> - **File này dùng để làm gì?** Cho bạn cái nhìn tổng quan toàn hệ thống, luật làm việc chung, cấu trúc thư mục và các bước cài đặt trên **Windows PowerShell** để bắt tay vào code trong 5 phút.

---

## 1. Kiến trúc Hệ thống Tóm tắt

```mermaid
flowchart LR
    CSV["CSV POS<br>(19,963 dòng)"] -->|"TV1: Kafka Producer<br>(1-5s ngẫu nhiên, JSON)"| K["Kafka<br>(KRaft)"]
    K -->|"Subscribe"| SP["TV2: PySpark Streaming<br>(Lọc Fraud + Đổi VNĐ)"]
    FX["TV1: Tỷ giá VCB<br>(API + Scraping dự phòng)"] -.->|"Cache/ngày"| SP
    SP -->|"Ghi CSV (valid & analytics)"| HDFS["Hadoop HDFS<br>(NameNode + DataNode)"]
    AF["TV3: Airflow (@daily)<br>(Gộp file part-*.csv)"] <-->|"Đọc & ghi Gold CSV"| HDFS
    AF -->|"Xuất CSV sạch"| PBI["TV3: Power BI<br>(Dashboard + 10 phân tích)"]
```

---

## 2. Bản đồ Tài liệu (Nên đọc file nào trước?)

| Tài liệu | Tóm tắt nội dung | Ai cần đọc? |
| :--- | :--- | :--- |
| **[README.md](./README.md)** *(file này)* | Tổng quan dự án, kiến trúc tóm tắt, 5 luật vàng, hướng dẫn setup Windows & chia việc. | **Cả 3 thành viên** (đọc đầu tiên) |
| **[AGENTS.md](./AGENTS.md)** | Quy tắc nghiêm ngặt về quyền sở hữu thư mục, hợp đồng dữ liệu, bảo mật & tiêu chí PR cho **cả người và AI Agent**. | **Cả 3 thành viên + AI Agent** |
| **[docs/system_config.md](./docs/system_config.md)** | Giải thích dễ hiểu từng công nghệ (`CSV Schema`, `HDFS Path`, `Data Contract`), bảng cột chi tiết và 9 quyết định cấu hình. | **Cả 3 thành viên** (đọc để hiểu sâu & chuẩn bị vấn đáp) |
| **[docs/huong_dan_chay_va_kiem_thu.md](./docs/huong_dan_chay_va_kiem_thu.md)** | Hướng dẫn chạy trọn luồng từ đầu đến cuối (Demo 1–5s & Bulk 19,963 dòng), bộ lệnh tự test & checklist nghiệm thu đề bài. | **Cả 3 thành viên** (dùng để test, quay Video Demo & vấn đáp) |
| **[docs/tasks/TV1_ingestion_fx.md](./docs/tasks/TV1_ingestion_fx.md)** | Đề bài chi tiết phần **Kafka Producer + Tỷ giá Vietcombank**. | **TV1** |
| **[docs/tasks/TV2_spark_streaming.md](./docs/tasks/TV2_spark_streaming.md)** | Đề bài chi tiết phần **PySpark Streaming → HDFS** (+ cách tự test độc lập). | **TV2** |
| **[docs/tasks/TV3_airflow_powerbi.md](./docs/tasks/TV3_airflow_powerbi.md)** | Đề bài chi tiết phần **Airflow DAG + Power BI + 10 phân tích** (+ cách tự test độc lập). | **TV3** |

---

## 3. 5 Luật Vàng (Bắt buộc cho CẢ Thành viên lẫn AI Agent)

> Chi tiết đầy đủ xem tại [AGENTS.md](./AGENTS.md). Hệ thống **GitHub Actions CI sẽ tự động chặn (FAIL) Pull Request** nếu vi phạm!

1. **Không bao giờ code trực tiếp trên `main`:** Luôn tạo đúng nhánh của mình (`feat/tv1-ingestion-fx`, `feat/tv2-spark`, `feat/tv3-airflow-pbi`).
2. **Chỉ sửa đúng thư mục của mình:** Không tự ý sửa `docker-compose.yml`, `infra/`, `src/shared/`, `scripts/`, hay thư mục của bạn khác. Cần đổi gì chung thì báo Lead (`@Lime-coder`).
3. **Không hardcode tên cột / topic / đường dẫn HDFS:** Mọi module bắt buộc import hằng số từ `src/shared/contracts.py` để 3 phần ghép lại khớp nhau 100%.
4. **Không commit file nhạy cảm hay file sinh ra lúc chạy:** Tuyệt đối không đưa `.env`, mật khẩu, token, file `.log`/`.db`, checkpoint, file CSV chạy ra trong `data/exports/`, hay `.mp4`/`.zip` lên Git.
5. **Chạy đủ 2 lệnh kiểm tra trước khi mở PR:** `python scripts/check_ownership.py` và `python scripts/verify_contract.py --module <ten_module>`.

---

## 4. Cấu trúc Thư mục (Gọn — 6 thư mục chính)

```text
ODAP_project_N11/
├── .github/                        # [GitHub] CI tự chặn sửa sai folder, CODEOWNERS, mẫu PR
├── infra/                          # [Lead] Cấu hình Hadoop (hadoop/*.xml) & spark.Dockerfile
├── src/                            # Toàn bộ mã nguồn (chia rõ 1 người = 1 thư mục)
│   ├── shared/                     #   [Lead] Hợp đồng chung (contracts.py) & client WebHDFS (webhdfs.py)
│   ├── tv1_ingestion/              #   [TV1]  producer.py (Kafka POS) + vcb_rate.py (Tỷ giá API/Scraping)
│   ├── tv2_spark/                  #   [TV2]  stream_processor.py (PySpark Streaming -> HDFS)
│   └── tv3_airflow_powerbi/        #   [TV3]  dags/daily_hdfs_to_powerbi.py + powerbi/*.pbix
├── data/                           # Input CSV gốc + exports/ (CSV sạch cho Power BI, chỉ track samples/)
├── scripts/                        # Script test độc lập (mock_kafka, seed_hdfs, verify_contract, check_ownership)
├── docs/                           # system_config.md, analysis/, tasks/ (TV1..TV3.md)
├── AGENTS.md                       # Bộ luật chi tiết cho thành viên & AI Agent
├── docker-compose.yml              # Khởi chạy Kafka + Hadoop + Spark + Airflow bằng 1 lệnh
├── .env.example                    # Mẫu biến môi trường (copy thành .env trên máy cá nhân)
└── requirements.txt                # Thư viện Python chạy trên Windows
```

---

## 5. Hướng dẫn Bắt đầu trong 5 Phút (Windows PowerShell)

```powershell
# Bước 1: Clone repo & vào thư mục dự án
git clone https://github.com/Lime-coder/ODAP_project_N11.git
cd ODAP_project_N11

# Bước 2: Chuyển sang nhánh riêng của bạn (VD: TV2 dùng feat/tv2-spark, TV3 dùng feat/tv3-airflow-pbi)
git checkout -b feat/tv2-spark

# Bước 3: Tạo file .env cá nhân (tự động bị .gitignore, không lên Git)
Copy-Item .env.example .env

# Bước 4: Khởi động toàn bộ hạ tầng Docker (mở sẵn Docker Desktop trước)
docker compose up -d --build

# Bước 5: Tạo môi trường ảo Python & cài thư viện trên Windows
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

| Dịch vụ | Địa chỉ trên Windows | Tài khoản mặc định |
| :--- | :--- | :--- |
| Kafka (máy host) | `localhost:9092` *(trong Docker: `kafka:29092`)* | — |
| Hadoop NameNode UI / WebHDFS | `http://localhost:9870` *(RPC: `hdfs://namenode:9000`)* | — |
| Spark UI | `http://localhost:4040` | — |
| Apache Airflow UI | `http://localhost:8081` | `admin` / `admin` *(trong `.env`)* |

---

## 6. Phân công Nhiệm vụ & Prompt Mẫu cho AI Agent

| Thành viên | Branch | Thư mục được phép sửa | File nhiệm vụ chi tiết |
| :--- | :--- | :--- | :--- |
| **TV1** | `feat/tv1-ingestion-fx` | `src/tv1_ingestion/` | [docs/tasks/TV1_ingestion_fx.md](./docs/tasks/TV1_ingestion_fx.md) |
| **TV2** | `feat/tv2-spark` | `src/tv2_spark/` | [docs/tasks/TV2_spark_streaming.md](./docs/tasks/TV2_spark_streaming.md) |
| **TV3** | `feat/tv3-airflow-pbi` | `src/tv3_airflow_powerbi/`, `docs/analysis/` | [docs/tasks/TV3_airflow_powerbi.md](./docs/tasks/TV3_airflow_powerbi.md) |

**Copy-paste câu này cho AI Agent của bạn sau khi đã chuyển sang đúng nhánh:**
```text
Hãy đọc kỹ AGENTS.md, docs/system_config.md, src/shared/contracts.py và docs/tasks/<FILE_NHIEM_VU>.md.
Code đúng module của tôi trên nhánh <TEN_BRANCH>, tuyệt đối không sửa file nào ngoài thư mục được phân công.
Trước khi kết thúc, hãy chạy `python scripts/check_ownership.py` và `python scripts/verify_contract.py --module <TEN_MODULE>` để kiểm tra.
```
