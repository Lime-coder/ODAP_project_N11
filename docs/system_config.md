# Thiết kế Kiến trúc & Cấu hình Hệ thống (System Config)

> **Tóm tắt nhanh (File này nói về cái gì?):**  
> Tài liệu thiết kế kỹ thuật chi tiết của dự án. File giải thích dễ hiểu các khái niệm cốt lõi (`CSV Schema`, `HDFS Path`, `Data Contract`), mô tả chi tiết **đầu vào/đầu ra và tên từng cột** của 6 thành phần trong hệ thống, và giải thích **9 quyết định cấu hình** để cả nhóm hiểu chung một bức tranh trước khi code và tự tin trả lời vấn đáp.

**Đồ án:** CSC17106 – Xử lý & Phân tích Dữ liệu Trực tuyến (Hệ thống giao dịch thẻ tín dụng thời gian thực)  
**Dataset:** `User0_credit_card_transactions.csv` (19,963 dòng | 2002–2020 | 1 User, 5 Cards | 27 Fraud | 574 Errors)  
**Nhóm:** 3 thành viên | **Mục tiêu tài liệu:** Chốt khung môi trường + "hợp đồng dữ liệu" (Data Contract) trước khi chia task code song song.

---

## 1. Tổng quan Kiến trúc (Architecture Overview)

Hệ thống gồm **2 luồng chính**:
- **Luồng Real-time (Tức thời):** CSV → Kafka → PySpark Streaming (+ Tỷ giá VCB) → Hadoop HDFS.
- **Luồng Batch mỗi ngày (Scheduled):** Apache Airflow tự động tổng hợp dữ liệu từ HDFS mỗi ngày để Power BI đọc và cập nhật biểu đồ.

```mermaid
flowchart LR
    subgraph Local["Máy Host (Windows)"]
        CSV["User0_credit_card_transactions.csv"]
        PBI["Power BI Desktop / Service"]
    end

    subgraph Docker["Docker Network: odap-net"]
        K["Kafka (KRaft 4.3.1)"]
        FX["Module Tỷ giá VCB (API + Scraping)"]
        SP["PySpark Streaming (Spark 3.5)"]
        HDFS["Hadoop HDFS (NameNode + DataNode)"]
        AF["Apache Airflow (2.8.1)"]
    end

    CSV -->|"Producer (1-5s ngẫu nhiên, JSON)"| K
    K -->|"Subscribe topic"| SP
    FX -.->|"Tỷ giá USD-VND (cache/ngày)"| SP
    SP -->|"Ghi CSV (Valid & Analytics)"| HDFS
    AF -->|"Lịch mỗi ngày: Gộp CSV từ HDFS"| HDFS
    HDFS -->|"WebHDFS / CSV đã gộp"| PBI
    AF -.->|"Đồng bộ file / Refresh"| PBI
```

---

## 2. Giải thích Dễ hiểu từng Thành phần & Các thứ cần Cấu hình

### Khái niệm nền tảng cần thống nhất trước khi code
- **CSV Schema** = *Tên cột, thứ tự cột và định dạng dữ liệu chính xác của file CSV.*
  - *Ví dụ:* Nếu bạn làm Spark xuất cột `amount_vnd`, nhưng bạn làm Power BI lại viết công thức cho cột `AmountVND` → Power BI báo lỗi. Chốt tên cột từ đầu sẽ tránh sửa đi sửa lại.
- **HDFS Path** = *Đường dẫn thư mục bên trong Hadoop (giống folder Windows nhưng bắt đầu bằng `hdfs://...`).*
  - *Ví dụ:* Spark ghi vào `/data/transactions/valid/`, thì Airflow/Power BI bắt buộc đọc đúng đường dẫn đó.
- **Data Contract (Hợp đồng dữ liệu)** = *Quy ước giao tiếp giữa bước trước và bước sau* (Kafka gửi định dạng gì cho Spark? Spark ghi cột gì vào HDFS? Airflow gộp ra file nào cho Power BI?). Chốt xong hợp đồng, 3 người code độc lập vẫn khớp nhau 100%.

---

### Chi tiết 6 thành phần & Các cấu hình bắt buộc

| Thành phần | Hiểu đơn giản là gì? | Cần cấu hình những gì? |
| :--- | :--- | :--- |
| **1. Kafka Producer** | Giả lập máy quẹt thẻ POS: đọc từng dòng CSV và bắn sự kiện sang hệ thống theo chu kỳ ngẫu nhiên `1–5s`. | - Broker address (`kafka:29092` nội bộ, `localhost:9092` ngoài host)<br>- Tên Topic (`credit_card_transactions`)<br>- Định dạng message (**JSON**)<br>- 2 chế độ chạy: `demo` (1–5s) và `bulk` (0s nạp nhanh toàn bộ 19,963 dòng) |
| **2. Module Tỷ giá (API + Scraping)** | Lấy tỷ giá `USD → VND` mới nhất từ Vietcombank để đổi cột `Amount`. | - Nguồn chính: **Vietcombank XML/API**<br>- Nguồn dự phòng: **Web Scraping** trang tỷ giá (tự chạy khi API lỗi/timeout)<br>- Cơ chế **Cache theo ngày** + giá trị fallback an toàn |
| **3. PySpark Streaming** | "Bộ não xử lý tức thì": nhận từng giao dịch từ Kafka, lọc gian lận, chuẩn hóa ngày/giờ, đổi tiền sang VNĐ, rồi lưu xuống HDFS. | - Package `spark-sql-kafka-0-10`<br>- Logic lọc `Is Fraud? = Yes`<br>- Chuẩn hóa `dd/mm/yyyy` và `hh:mm:ss`<br>- 2 nhánh ghi HDFS (`valid` và `analytics`) + thư mục `checkpoint` |
| **4. Hadoop HDFS** | "Kho lưu trữ phân tán": giữ toàn bộ file CSV đã xử lý làm nguồn dữ liệu gốc (Single Source of Truth). | - `fs.defaultFS = hdfs://namenode:9000`<br>- `dfs.replication = 1` (nhẹ máy)<br>- Cấu trúc thư mục `/data/...` và quyền ghi cho Spark/Airflow |
| **5. Apache Airflow** | "Đồng hồ báo thức tự động": mỗi ngày chạy đúng giờ để gộp các file CSV nhỏ lẻ do Spark sinh ra thành file sạch cho Power BI. | - Lịch chạy DAG: `@daily` (vd: `0 0 * * *`)<br>- Kết nối tới HDFS (WebHDFS `http://namenode:9870`)<br>- Task gộp file + xuất CSV sạch + (tùy chọn) trigger refresh |
| **6. Power BI** | "Bảng điều khiển trực quan": đọc CSV để vẽ báo cáo theo Merchant, Ngày/Tháng/Năm và trả lời 10 câu hỏi phân tích. | - Nguồn kết nối (CSV từ HDFS/Airflow export)<br>- Kiểu dữ liệu cột (Date, Decimal VNĐ, Text)<br>- Các bảng/biểu đồ thống kê & 10 câu hỏi phân tích `(*)` |

---

## 3. Hợp đồng Dữ liệu (Data Contract)

```mermaid
sequenceDiagram
    participant P as Kafka Producer
    participant K as Kafka Topic
    participant S as PySpark Streaming
    participant H as Hadoop HDFS
    participant A as Airflow (Daily)
    participant B as Power BI

    P->>K: JSON 1 dòng giao dịch (1-5s)
    K->>S: Đọc stream tức thời
    S->>S: Đổi USD sang VND + Format ngày/giờ
    alt Is Fraud? == No
        S->>H: Ghi CSV vào /data/streaming/valid/
    end
    S->>H: Ghi CSV (đủ Fraud & Errors) vào /data/streaming/analytics/
    Note over A,H: Cuối ngày (hoặc chạy tay khi demo)
    A->>H: Đọc & gộp nhiều file part-*.csv thành 2 file chuẩn
    A->>H: Lưu /data/gold/valid_transactions.csv & analytics_transactions.csv
    A->>B: Đồng bộ bản CSV sạch / Refresh báo cáo
```

### 3.1. Contract Kafka → Spark (Message JSON)
- **Topic:** `credit_card_transactions` (1 partition đủ dùng, giữ đúng thứ tự thời gian).
- **Ví dụ 1 message gửi lên Kafka:**
```json
{
  "user": 0,
  "card": 0,
  "year": 2002,
  "month": 9,
  "day": 1,
  "time": "06:21",
  "amount": "$134.09",
  "use_chip": "Swipe Transaction",
  "merchant_name": "3527213246127876953",
  "merchant_city": "La Verne",
  "merchant_state": "CA",
  "zip": "91750.0",
  "mcc": "5300",
  "errors": "",
  "is_fraud": "No"
}
```

### 3.2. Contract Spark → HDFS (Đường dẫn & CSV Schema)

**Cấu trúc thư mục trên HDFS (`hdfs://namenode:9000`):**
```text
/data/
├── checkpoints/
│   ├── valid/                       # Checkpoint lưu trạng thái Spark (luồng valid)
│   └── analytics/                   # Checkpoint lưu trạng thái Spark (luồng analytics)
├── streaming/
│   ├── valid/                       # Spark ghi liên tục các part-*.csv (chỉ giao dịch thành công)
│   └── analytics/                   # Spark ghi liên tục các part-*.csv (gồm cả Fraud & Errors)
└── gold/                            # Airflow gộp mỗi ngày thành file CSV hoàn chỉnh cho Power BI
    ├── valid_transactions.csv       # File sạch đúng yêu cầu phần II (lưu trữ giao dịch thành công)
    ├── analytics_transactions.csv   # File đầy đủ để trả lời 10 câu hỏi phân tích (*)
    └── daily_merchant_summary.csv   # Bảng tổng hợp sẵn theo Merchant + Ngày/Tháng/Năm
```

**Schema 1 — `valid_transactions.csv` (Đúng yêu cầu mục II của đề bài):**
| Tên cột | Kiểu dữ liệu | Ví dụ | Quy tắc biến đổi |
| :--- | :--- | :--- | :--- |
| `credit_card` | String | `User0_Card0` | Ghép `User` + `Card` (vì dataset có 1 User nhưng 5 thẻ) |
| `transaction_date` | String | `01/09/2002` | Định dạng `dd/mm/yyyy` (từ `Day`, `Month`, `Year`) |
| `transaction_time` | String | `06:21:00` | Định dạng `hh:mm:ss` (nối `:00` vào `HH:MM`) |
| `merchant_name` | String | `3527213246127876953` | Giữ dạng chuỗi (tránh lỗi số lớn trong Excel/Power BI) |
| `merchant_city` | String | `La Verne` | Giữ nguyên (kể cả `ONLINE`) |
| `amount_usd` | Double | `134.09` | Bỏ ký tự `$`, ép kiểu số thực |
| `exchange_rate` | Double | `25450.0` | Tỷ giá USD→VND lấy từ Vietcombank trong ngày |
| `amount_vnd` | Double | `3412590.5` | `round(amount_usd * exchange_rate, 2)` |

**Schema 2 — `analytics_transactions.csv` (Phục vụ đủ 10 câu hỏi phân tích `(*)`):**
Gồm toàn bộ cột của Schema 1 **cộng thêm**:
`user_id`, `card_id`, `year`, `month`, `day`, `hour`, `day_of_week`, `is_weekend`, `use_chip`, `merchant_state`, `mcc`, `errors`, `has_error`, `is_fraud`.

---

## 4. Các Quyết định Cấu hình & Lý do (Design Decisions)

| # | Hạng mục | Quyết định đề xuất | Lý do tại sao nên chọn cách này |
| :-: | :--- | :--- | :--- |
| **1** | **Hạ tầng Docker** | Gộp tất cả vào **1 file `docker-compose.yml`** duy nhất trên cùng network `odap-net`. Tái sử dụng đúng image các bài lab cũ: `apache/kafka:4.3.1`, `apache/hadoop:3.3.6`, `apache/airflow:2.8.1-python3.10`, thêm `apache/spark:3.5.3`. | - Không cần cài ZooKeeper (Kafka 4.x dùng KRaft).<br>- Chạy Spark **bên trong Docker** giúp triệt tiêu 100% lỗi kinh điển `winutils.exe` / `HADOOP_HOME` trên Windows khi ghi vào HDFS.<br>- Mọi container gọi nhau trực tiếp bằng hostname (`kafka:29092`, `namenode:9000`). |
| **2** | **Cấu hình Hadoop** | Chỉ chạy **1 NameNode + 1 DataNode** (`dfs.replication = 1`), bỏ YARN (`resourcemanager`, `nodemanager`). | - Đồ án dùng Spark Streaming ở chế độ local/standalone, không chạy MapReduce trên YARN.<br>- Tiết kiệm ~2–3 GB RAM, laptop 8–16 GB chạy mượt cả 4 công cụ cùng lúc. |
| **3** | **Bảng Port chuẩn** | - Kafka host: `9092` (internal: `29092`)<br>- Hadoop UI: `9870`, HDFS RPC: `9000`, DataNode: `9864`<br>- Airflow UI: `8081` (`8081:8080`)<br>- Spark UI: `4040` | - Khớp y hệt các bài `TH3`, `TH4`, `TH8` nhóm đã quen.<br>- Tránh đụng port `8080` giữa Spark/Airflow/Windows. |
| **4** | **Định dạng Kafka** | Producer đọc CSV bằng Python `csv.DictReader` rồi gửi **JSON** lên Kafka (thay vì gửi chuỗi CSV thô). | - Cột `Errors?` trong dataset có dấu phẩy bên trong như `"Bad PIN,Insufficient Balance"`. Nếu gửi chuỗi CSV thô rồi dùng `split(",")` ở Spark sẽ **bị lệch cột**! Dùng JSON giải quyết triệt để lỗi này. |
| **5** | **2 Luồng ghi HDFS** | Tách 2 đường dẫn `/streaming/valid/` (bỏ Fraud) và `/streaming/analytics/` (giữ cả Fraud + Errors). | - Yêu cầu II nói rõ: `Is Fraud = Yes` là giao dịch lỗi, không lưu vào giao dịch thành công.<br>- Nhưng câu hỏi phân tích #4, #7, #9 lại hỏi **tỷ lệ Fraud và xu hướng Fraud**. Ghi song song 2 nhánh giúp thỏa mãn 100% cả 2 yêu cầu mà không mâu thuẫn. |
| **6** | **Lấy Tỷ giá VCB** | Ưu tiên **API/XML chính thức của Vietcombank** (`portal.vietcombank.com.vn/.../exratedetailsxml.aspx`) → nếu lỗi/timeout thì tự động fallback sang **Web Scraping** (BeautifulSoup/requests) → **Cache theo ngày** (chỉ gọi 1 lần/ngày hoặc khi đổi ngày). | - Không gọi mạng cho từng dòng giao dịch (nếu gọi mỗi dòng sẽ chậm Spark và dễ bị Vietcombank chặn IP).<br>- Dễ quay video demo kịch bản fallback: cố tình truyền sai URL API để chứng minh hệ thống tự chuyển sang Web Scraping. |
| **7** | **Kết nối HDFS → Airflow → Power BI** | Airflow chạy DAG mỗi ngày (`@daily`) làm 2 việc:<br>1. Đọc toàn bộ các file nhỏ `part-*.csv` từ HDFS, **gộp thành 1 file CSV chuẩn** lưu ngược lên `/data/gold/` trên HDFS.<br>2. Đồng bộ file CSV đó ra thư mục chia sẻ `./exports/` (hoặc qua WebHDFS) để Power BI Desktop đọc trực tiếp (+ tùy chọn gọi Power BI REST API nếu publish lên Power BI Service). | - **Giải quyết 2 vấn đề lớn:**<br>  (a) Spark Streaming tạo ra hàng trăm file `part-*.csv` nhỏ không có header thống nhất — Airflow gộp lại giúp Power BI đọc cực nhanh và sạch.<br>  (b) Power BI Desktop trên Windows hay gặp lỗi redirect hostname `datanode1` khi đọc trực tiếp WebHDFS từ Docker. Việc Airflow chạy trong `odap-net` đọc HDFS nội bộ rồi xuất file sạch đảm bảo chạy ổn định trên mọi máy Windows. |
| **8** | **Chế độ Demo vs Toàn bộ dữ liệu** | Kafka Producer có tham số `--mode`:<br>- `--mode demo`: gửi chậm ngẫu nhiên `1–5s/dòng`, ưu tiên chọn lát cắt có sẵn cả giao dịch thường + giao dịch Fraud.<br>- `--mode bulk`: gửi nhanh (`0s`) toàn bộ 19,963 dòng. | - 19,963 dòng × trung bình 3s ≈ **16.6 tiếng** (không thể chờ khi quay demo/vấn đáp).<br>- Dùng `bulk` để nạp đủ dữ liệu lịch sử (đủ 27 dòng Fraud để biểu đồ Power BI có ý nghĩa), và dùng `demo` khi quay video / vấn đáp trực tiếp với giảng viên. |
| **9** | **Lưu ý Dataset chỉ có 1 User** | Trong câu #5 và #9 (*"Người dùng nào..."*), phân tích theo **từng thẻ (`Card 0..4`)** và giải thích rõ trong báo cáo rằng file mẫu `User0_credit_card_transactions.csv` chỉ chứa dữ liệu của `User = 0`. | - Thể hiện nhóm đã kiểm tra kỹ dữ liệu thực tế (điểm cộng lớn khi vấn đáp), đồng thời hệ thống code vẫn nhóm theo `(user_id, card_id)` nên mở rộng được ngay khi có nhiều User. |

---

## 5. Cấu trúc Thư mục Dự án Đề xuất (Gọn — 6 thư mục chính)

```text
ODAP_project_N11/
├── .github/                        # [GitHub] CI guardrails, CODEOWNERS, mẫu PR
├── infra/                          # [Lead] Cấu hình Hadoop (hadoop/*.xml) & spark.Dockerfile
├── src/                            # Toàn bộ mã nguồn chia rõ theo từng thành viên
│   ├── shared/                     #   [Lead] contracts.py & webhdfs.py
│   ├── tv1_ingestion/              #   [TV1]  producer.py (Kafka) & vcb_rate.py (Tỷ giá VCB)
│   ├── tv2_spark/                  #   [TV2]  stream_processor.py (PySpark Streaming -> HDFS)
│   └── tv3_airflow_powerbi/        #   [TV3]  dags/daily_hdfs_to_powerbi.py & powerbi/*.pbix
├── data/                           # Input CSV gốc + exports/ (CSV sạch cho Power BI)
├── scripts/                        # Mock, seed, verify_contract.py, check_ownership.py
└── docs/                           # system_config.md, analysis/, tasks/ (TV1..TV3.md)
```

> **Mẹo để cả 3 người chạy song song ngay từ Ngày 4:** Đã có sẵn `data/exports/samples/sample_valid_transactions.csv` và `sample_analytics_transactions.csv` (40–50 dòng đúng Schema mục 3.2) để **TV3 vẽ Power BI luôn** mà không phải chờ TV1 & TV2 code xong!
