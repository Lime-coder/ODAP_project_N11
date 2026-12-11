# Báo cáo Phân tích Chuyên sâu Giao dịch Thẻ Tín dụng & 10 Câu hỏi Nghiệp vụ (`*`)

> **Tóm tắt nhanh (Executive Summary):**
> - **Nguồn dữ liệu:** `data/User0_credit_card_transactions.csv` đã qua chuẩn hóa theo hợp đồng `src/shared/contracts.py` (`valid_transactions.csv`, `analytics_transactions.csv`, `daily_merchant_summary.csv`).
> - **Quy mô dữ liệu:** **19,963 giao dịch** từ `01/09/2002` đến `28/02/2020` (~17.5 năm) của **1 chủ tài khoản (`User 0`) sử dụng 5 thẻ (`Card 0` → `Card 4`)** tại **552 Merchant**, **295 thành phố/kênh** và **94 mã ngành MCC**.
> - **Tỷ giá quy chiếu báo cáo:** Để đối chiếu nhất quán trên toàn bộ lịch sử 19,963 dòng, các số liệu VNĐ dưới đây quy đổi theo tỷ giá chuẩn Vietcombank tham chiếu `25,450 VNĐ/USD` (`DEFAULT_FALLBACK_USD_VND_RATE`; khi chạy real-time, Spark lấy tỷ giá trực tiếp từ API/Web Scraping Vietcombank trong ngày).
> - **Tổng quan chất lượng giao dịch:**
>   - **Giao dịch hợp lệ (`Is Fraud? = No`):** `19,936` giao dịch (`99.865%`), tổng giá trị **`$1,620,374.41`** (**`41,238,528,734.50 VNĐ`**).
>   - **Giao dịch gian lận (`Is Fraud? = Yes`):** `27` giao dịch (`0.135%`), giá trị ròng **`$2,617.28`** (**`66,609,776.00 VNĐ`**; tổng dương trước hoàn tiền là `$3,388.28`).
>   - **Giao dịch phát sinh lỗi (`Errors? != ""`):** `574` giao dịch (`2.875%`), trong đó lỗi `Insufficient Balance` chiếm tới **`81.88%`** (`470/574` vụ).

---

## Tổng quan Thống kê Mục II (Theo Thẻ & Kênh Thanh toán)

| Mã thẻ (`credit_card`) | Giai đoạn hoạt động | Tổng GD | GD Hợp lệ | Tổng giá trị (USD) | Tổng giá trị Hợp lệ (VNĐ) | Số lỗi (`Errors`) | Số vụ `Fraud` |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `User0_Card3` | `2003 – 2020` | 9,391 | 9,379 | `$928,081.34` | `23,601,259,886 VNĐ` | 300 (`3.195%`) | 12 (`0.128%`) |
| `User0_Card0` | `2002 – 2020` | 5,011 | 4,998 | `$331,814.32` | `8,412,980,722 VNĐ` | 127 (`2.534%`) | 13 (`0.259%`) |
| `User0_Card2` | `2003 – 2020` | 4,332 | 4,330 | `$284,509.53` | `7,231,081,568 VNĐ` | 107 (`2.470%`) | 2 (`0.046%`) |
| `User0_Card1` | `2014 – 2020` | 1,203 | 1,203 | `$78,233.24` | `1,991,035,958 VNĐ` | 39 (`3.242%`) | 0 (`0.000%`) |
| `User0_Card4` | `2008 – 2009` | 26 | 26 | `$353.26` | `8,990,467 VNĐ` | 1 (`3.846%`) | 0 (`0.000%`) |
| **Tổng cộng** | **`2002 – 2020`** | **19,963** | **19,936** | **`$1,622,991.69`** | **`41,238,528,735 VNĐ`** | **574 (`2.875%`)** | **27 (`0.135%`)** |

---

## Trả lời Chi tiết 10 Câu hỏi Phân tích Nghiệp vụ (`*`)

### Câu 1. Khung giờ nào trong ngày có lượng giao dịch cao nhất và có bất thường nào không?

**1. Ba khung giờ cao điểm rõ rệt (chiếm gần 70% tổng giao dịch cả ngày):**
- **Đỉnh số 1 — `06:00 – 06:59` (Cao điểm sáng sớm):** Đạt **`9,255` giao dịch (`46.36%` toàn bộ dataset)** với tổng giá trị **`$875,628.94`** (`22.28 tỷ VNĐ`), trung bình `$94.61`/giao dịch. Đây là thói quen sinh hoạt cố định buổi sáng của `User 0` (mua sắm tạp hóa, hiệu thuốc, đổ xăng trước giờ làm).
- **Đỉnh số 2 — `13:00 – 13:59` (Giờ nghỉ trưa):** Đạt **`3,104` giao dịch (`15.55%`)**, tổng giá trị **`$112,868.81`**, giá trị trung bình nhỏ (`$36.36`/giao dịch — chủ yếu ăn trưa, mua lẻ).
- **Đỉnh số 3 — `20:00 – 20:59` (Buổi tối):** Đạt **`1,576` giao dịch (`7.89%`)**, tổng giá trị **`$154,059.78`** (`$97.75`/giao dịch — thanh toán hóa đơn Online, ăn tối, giải trí).

| Khung giờ (`hour`) | Số lượng GD | Tỷ trọng (%) | Tổng giá trị (USD) | Giá trị TB (USD) | Số vụ Fraud | Tỷ lệ Fraud (%) | Số GD Lỗi |
| :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`06h` (Đỉnh #1)** | **9,255** | **46.36%** | **`$875,628.94`** | `$94.61` | 0 | `0.00%` | 365 |
| **`13h` (Đỉnh #2)** | **3,104** | **15.55%** | **`$112,868.81`** | `$36.36` | 2 | `0.06%` | 43 |
| **`20h` (Đỉnh #3)** | **1,576** | **7.89%** | **`$154,059.78`** | `$97.75` | 0 | `0.00%` | 31 |
| `09h` | 970 | 4.86% | `$82,654.54` | `$85.21` | 5 | `0.52%` | 20 |
| `05h` | 771 | 3.86% | `$90,361.78` | `$117.20` | 0 | `0.00%` | 45 |
| **`15h` (Bất thường #1)** | **71** | **0.36%** | **`$15,532.88`** | **`$218.77`** | **4** | **`5.63%`** | 0 |
| **`08h` (Bất thường #2)** | **188** | **0.94%** | **`$13,651.02`** | `$72.61` | **2** | **`1.06%`** | 0 |
| **`11h` (Bất thường #3)** | **387** | **1.94%** | **`$16,898.11`** | `$43.66` | **4** | **`1.03%`** | 1 |
| **`02h` (Bất thường #4)** | **19** | **0.10%** | **`-$476.60`** | `-$25.08` | 0 | `0.00%` | 1 |

**2. Bốn điểm bất thường quan trọng phát hiện được:**
1. **Bất thường Fraud ngược pha hoàn toàn với giờ cao điểm:** Khung giờ bận rộn nhất `06h` (`9,255` giao dịch) và buổi tối `17h – 06h` có **`0` vụ gian lận (`0.00%`)**. Toàn bộ **`27/27` (`100%`) vụ Fraud chỉ xảy ra trong dải `07:00 – 16:05`**, khi chủ thẻ đang đi làm và ít để ý thông báo thẻ.
2. **Đỉnh rủi ro đột biến lúc `15:00`:** Chỉ có `71` giao dịch nhưng ghi nhận tới **`4` vụ Fraud (`5.63%`)** — cao gấp **`41.7` lần** mức trung bình toàn cục (`0.135%`), đồng thời có giá trị giao dịch trung bình cao nhất ngày (**`$218.77`**, gấp `2.7` lần trung bình `$81.30`).
3. **Giá trị tổng âm lúc `02:00` sáng (`-$476.60`):** Khung `00h – 04h` cực vắng (`126` giao dịch, `0.63%`), nhưng riêng `02h` có tổng tiền âm do hệ thống batch đối soát ngân hàng xử lý các giao dịch hoàn tiền/chargeback (giao dịch `< $0`) vào rạng sáng.

---

### Câu 2. Những thành phố nào có tổng giá trị giao dịch cao nhất?

Trong tổng số **295 thành phố / kênh giao dịch**, chi tiêu tập trung rất mạnh tại khu vực Nam California (vùng Greater Los Angeles, nơi cư trú của `User 0`) và kênh trực tuyến `ONLINE`. **Top 4 địa điểm đầu bảng chiếm tới `86.77%` tổng giá trị toàn hệ thống:**

| Hạng | Thành phố (`merchant_city`) | Bang | Số GD Hợp lệ | Tổng giá trị Hợp lệ (USD) | Tổng giá trị Hợp lệ (VNĐ) | Tỷ trọng Giá trị | Giá trị TB / GD |
| :-: | :--- | :-: | ---: | ---: | ---: | ---: | ---: |
| **1** | **La Verne** | CA | 10,873 | **`$887,832.99`** | **`22,595,349,596 VNĐ`** | **54.79%** | `$81.65` |
| **2** | **Mira Loma** | CA | 2,406 | **`$193,326.29`** | **`4,920,154,081 VNĐ`** | **11.93%** | `$80.35` |
| **3** | **Monterey Park** | CA | 2,864 | **`$178,956.88`** | **`4,554,452,596 VNĐ`** | **11.04%** | `$62.48` |
| **4** | **ONLINE** *(Trực tuyến)* | — | 1,302 | **`$146,271.76`** | **`3,722,616,292 VNĐ`** | **9.03%** | `$112.34` |
| **5** | **Walnut** | CA | 14 | **`$12,839.12`** | **`326,755,604 VNĐ`** | **0.79%** | **`$917.08`** |
| **6** | **Ontario** | CA | 100 | `$10,260.27` | `261,123,872 VNĐ` | 0.63% | `$102.60` |
| **7** | **Lakeside** | CA | 10 | `$8,548.75` | `217,565,688 VNĐ` | 0.53% | **`$854.88`** |
| **8** | **Cancun** *(Mexico)* | — | 112 | `$7,265.72` | `184,912,574 VNĐ` | 0.45% | `$64.87` |
| **9** | **San Diego** | CA | 22 | `$6,892.62` | `175,417,179 VNĐ` | 0.43% | `$313.30` |
| **10** | **Garden Grove** | CA | 8 | `$6,540.79` | `166,463,106 VNĐ` | 0.40% | **`$817.60`** |

- **Nhận xét nổi bật:** `La Verne` là thành phố cư trú chính (chiếm `54.79%` tổng chi tiêu). Trong khi đó, các thành phố đứng hạng 5 (`Walnut`), hạng 7 (`Lakeside`) và hạng 10 (`Garden Grove`) có số lần quẹt thẻ rất ít (`8–14` lần) nhưng giá trị trung bình mỗi lần lên tới **`$817 – $917`/giao dịch** (chi trả vé máy bay và dịch vụ lớn). Ngoài ra có giao dịch du lịch quốc tế tại `Cancun` (`112` giao dịch, `$7,265.72`).

---

### Câu 3. Top các Merchant có lượng giao dịch và tổng giá trị cao nhất (kèm ánh xạ mã MCC)

Dataset mã hóa `merchant_name` thành chuỗi số nguyên 19 chữ số (552 merchant duy nhất). Bằng cách kết hợp bảng ánh xạ **94 mã MCC (`src/tv3_airflow_powerbi/powerbi/mcc_mapping.csv`)**, bức tranh kinh doanh trở nên hoàn toàn tường minh:

| Hạng (theo Giá trị) | Mã `merchant_name` | Mã `MCC` & Ngành hàng Ánh xạ | Thành phố chính | Số lượng GD (Hợp lệ / Tổng) | Tổng Giá trị Hợp lệ (USD) | Tổng Giá trị Hợp lệ (VNĐ) |
| :-: | :--- | :--- | :--- | ---: | ---: | ---: |
| **1** | `5817218446178736267` | `5912` — Hiệu thuốc & Dược phẩm | La Verne | 1,642 / 1,642 | **`$132,005.93`** | **`3,359,550,919 VNĐ`** |
| **2** | `-727612092139916043` *(Top 1 SL)* | `5411` — Siêu thị & Tạp hóa | Monterey Park | **1,759 / 1,759** | **`$128,023.32`** | **`3,258,193,494 VNĐ`** |
| **3** | `4060646732831064559` | `5411` — Siêu thị & Tạp hóa | La Verne | 1,723 / 1,723 | **`$127,341.41`** | **`3,240,838,885 VNĐ`** |
| **4** | `-34551508091458520` | `5912` — Hiệu thuốc & Dược phẩm | La Verne | 1,542 / 1,542 | **`$123,538.72`** | **`3,144,060,424 VNĐ`** |
| **5** | `1913477460590765860` | `5300` — Bán buôn (Wholesale Club) | La Verne | 984 / 986 | **`$115,414.82`** | **`2,937,307,169 VNĐ`** |
| **6** | `2027553650310142703` | `5541` — Trạm xăng & Nhiên liệu | Mira Loma | 1,601 / 1,601 | **`$112,802.69`** | **`2,870,828,461 VNĐ`** |
| **7** | `3527213246127876953` | `5300` — Bán buôn (Wholesale Club) | La Verne | 898 / 898 | **`$104,316.00`** | **`2,654,842,200 VNĐ`** |
| **8** | `-245178307025547046` | `5311` — Cửa hàng bách hóa | La Verne | 680 / 681 | `$79,402.01` | `2,020,781,155 VNĐ` |
| **9** | `7945328079774550558` | `4900` — Tiện ích (Điện/Nước/Gas) | La Verne | 304 / 304 | `$38,345.25` | `975,886,613 VNĐ` |
| **10** | `-5475680618560174533` | `5942` — Hiệu sách (Book Store) | Monterey Park | 873 / 873 | `$34,720.92` | `883,647,414 VNĐ` |

- **Tổng hợp theo Top Ngành hàng (`MCC`):** Hiệu thuốc `5912` (`$273,414.33` | `3,376` GD) và Siêu thị `5411` (`$272,628.57` | `3,748` GD) dẫn đầu về doanh số, theo sau là Bán buôn `5300` (`$225,360.22`), Cửa hàng bách hóa `5311` (`$131,560.77`), Trạm xăng `5541` (`$117,055.99`) và Tiện ích `4900` (`$68,723.93`).

---

### Câu 4. Khu vực, phương thức hoặc ngành hàng nào có tỷ lệ gian lận (`Fraud`) cao bất thường?

Tỷ lệ gian lận nền (baseline) của toàn bộ dataset là **`0.135%` (`27 / 19,963`)**. Tuy nhiên, phân rã đa chiều cho thấy **3 cụm rủi ro cao đột biến gấp `16` đến `700` lần mức nền**:

1. **Theo phương thức thanh toán (`use_chip`) — Giao dịch Online rủi ro gấp `16.5` lần Swipe và `31.7` lần Chip:**
   - **`Online Transaction`:** `15 / 1,315` giao dịch là gian lận (**`1.141%`** — chiếm **`55.56%`** tổng số vụ Fraud toàn hệ thống dù chỉ chiếm `6.59%` lưu lượng!).
   - **`Swipe Transaction` (Quẹt từ):** `11 / 15,840` giao dịch (**`0.069%`**).
   - **`Chip Transaction` (Thẻ gắn Chip EMV):** Chỉ `1 / 2,808` giao dịch (**`0.036%`** — an toàn nhất).
2. **Theo vị trí địa lý (`merchant_city`) — Hiện tượng "Thành phố lạ lân cận":**
   - Tại nơi ở `La Verne` (`10,874` GD), tỷ lệ Fraud chỉ là **`0.009%` (`1` vụ)**; tại `Monterey Park` (`2,864` GD) và `Mira Loma` (`2,406` GD) là **`0.000%`**.
   - Ngược lại, các thành phố vệ tinh mà `User 0` bình thường không lui tới có tỷ lệ Fraud cực đoan khi thẻ vật lý bị làm giả: **`Claremont` (`3/3 = 100%`)**, **`Pasadena` (`1/1 = 100%`)**, **`Chula Vista` (`1/1 = 100%`)**, **`Upland` (`3/6 = 50%`)**, **`Corona` (`3/6 = 50%`)**.
3. **Theo ngành hàng (`MCC`) — Tập trung ở Khách sạn, Hàng không, Điện máy & Bách hóa:**
   - Nhóm lưu trú & vé máy bay có tỷ lệ bị kẻ gian thanh toán khống rất cao: `3007` Air France (`1/2 = 50%`), `5732` Điện máy (`1/5 = 20%`), `4121` Taxi (`1/7 = 14.29%`), `3001` American Airlines (`1/9 = 11.11%`), `3640` Hyatt Hotels (`3/30 = 10.00%`), `3722` Wyndham Hotels (`3/52 = 5.77%`).
   - Về số lượng tuyệt đối, Cửa hàng bách hóa `5311` (`5` vụ) và Bán buôn `5300` (`4` vụ) là nơi kẻ gian hay dùng để tiêu thụ thẻ đánh cắp nhất.

---

### Câu 5. Có người dùng / thẻ nào thực hiện nhiều giao dịch liên tiếp trong khoảng thời gian rất ngắn không?

> **Lưu ý quan trọng về cấu trúc Dataset (Design Decision #9):** File gốc `User0_credit_card_transactions.csv` chỉ chứa dữ liệu của **1 người dùng duy nhất (`user_id = 0`)** nhưng sở hữu **5 thẻ tín dụng (`card_id = 0..4`)**. Do đó, hệ thống phân tích độ trễ liên tiếp theo từng cặp `(user_id, card_id)` để vừa phản ánh chính xác hành vi từng thẻ của `User 0`, vừa tự động mở rộng khi nạp dữ liệu đa người dùng.

| Thẻ (`credit_card`) | Tổng GD | Cặp trùng phút (`0` phút) | Cặp liên tiếp `<= 2` phút | Cặp liên tiếp `<= 5` phút | Cặp liên tiếp `<= 10` phút | Cặp Fraud liên tiếp `<= 10` phút |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `User0_Card3` | 9,391 | 43 | 169 | **352** | **639** | **3** |
| `User0_Card0` | 5,011 | 23 | 95 | **186** | **294** | **3** |
| `User0_Card2` | 4,332 | 14 | 75 | 142 | 237 | 0 |
| `User0_Card1` | 1,203 | 4 | 17 | 40 | 63 | 0 |
| `User0_Card4` | 26 | 0 | 0 | 0 | 0 | 0 |
| **Tổng 5 thẻ** | **19,963** | **84** | **356** | **720** | **1,233** | **6** |

**Phát hiện đắt giá — Phân biệt "Thói quen hợp lệ" vs "Di chuyển bất khả thi vật lý (Impossible Travel)":**
- Phần lớn các cặp `<= 5` phút vào `06:00` sáng tại cùng thành phố `La Verne` / `Monterey Park` là giao dịch hợp lệ (quẹt thẻ liên tiếp tại siêu thị/trạm xăng gần nhau).
- Tuy nhiên, khi kết hợp điều kiện **`khoảng cách thời gian <= 10 phút` + `đổi thành phố (Cross-City)` hoặc `Online liên hoàn`**, dữ liệu bắt quả tang chính xác 2 chiến dịch tấn công thẻ:
  1. ** Tấn công nhân bản thẻ từ trên `Card 3` (`12–13/10/2008`):**
     - `12/10/2008 15:54` quẹt tại `La Verne` (`$96.19`, Fraud) $\rightarrow$ chỉ **4 phút sau (`15:58`)** quẹt tại `Corona` (`$298.00`, Fraud) cách đó **~35 km**!
     - `13/10/2008 07:02` quẹt thử thẻ `$3.72` tại `Upland` $\rightarrow$ **6 phút sau (`07:08`)** quẹt `$75.41` tại `Claremont`.
     - `13/10/2008 08:10` quẹt `$245.41` tại `Chula Vista` (sát biên giới Mexico/San Diego) $\rightarrow$ chỉ **3 phút sau (`08:13`)** lại quẹt `$196.10` tại `Upland` cách đó **~190 km** (vận tốc tương đương `3,800 km/h` — bằng chứng không thể chối cãi của nhiều thẻ từ nhân bản quẹt đồng thời!).
  2. **Tấn công Card-Not-Present liên hoàn trên `Card 0` (`16–20/11/2015`):**
     - `16/11/2015 09:41` (`$50.81`) $\rightarrow$ **5 phút sau (`09:46`)** quẹt tiếp `$248.36` Online; `17/11/2015 15:59` (`$97.34`) $\rightarrow$ **6 phút sau (`16:05`)** quẹt tiếp `$17.86` Online.

---

### Câu 6. Các giao dịch giá trị lớn thường diễn ra vào thời điểm nào và ở đâu?

**1. Phân phối giá trị giao dịch:**
- Trung bình: **`$81.30`** (`2,069,085 VNĐ`) | Trung vị (Median): **`$69.45`** | Độ lệch chuẩn: `$94.16` | Lớn nhất: **`$1,409.40`** (`35,869,230 VNĐ`).
- Ngưỡng phân vị (trên `19,313` giao dịch dương): **P90 = `$154.33`**, **P95 = `$173.70`**, **P99 = `$422.24`**.
- Nhóm **Giao dịch giá trị lớn (`>= $500`, tương đương `>= 12.73 triệu VNĐ`)** có **`123` giao dịch (`0.62%` số lượng)** nhưng đóng góp **`$98,095.63` (`6.04%` tổng giá trị)**, trong đó có **`14` giao dịch `>= $1,000`**.

**2. Thời điểm & Địa điểm tập trung của nhóm `>= $500`:**
- **Thời điểm:** Khác hẳn giao dịch thường nhật (tập trung `46.36%` lúc `06h` sáng), các giao dịch `>= $500` đạt đỉnh vào **buổi tối `19:00` (`18` giao dịch — cao nhất ngày)**, tiếp theo là khung hành chính/sáng muộn `07:00` (`12`), `09:00` (`11`), `14:00` (`10`), `10:00` (`9`) và `15:00` (`9`). Khung `06:00` chỉ có đúng `8/9,255` giao dịch vượt `$500` (`0.09%`).
- **Địa điểm & Ngành hàng:** Tập trung tại `La Verne` (`32` GD — chủ yếu đóng phí Bảo hiểm `MCC 6300` với `16` GD và mua sỉ `MCC 5300` với `8` GD), `ONLINE` (`23` GD — đặt vé máy bay `MCC 4511` & đại lý du lịch `MCC 4722`), `Walnut` (`14/14` GD đều `>= $500` — vé United Airlines `MCC 3000`), và `Lakeside` (`9/10` GD `>= $500` — vé Alaska Airlines `MCC 3256`, gồm giao dịch lớn nhất lịch sử **`$1,409.40`** lúc `06:04` ngày `16/07/2013`).
- **Phát hiện hành vi né ngưỡng kiểm duyệt của kẻ gian:** Nhóm `>= $500` có **`0` vụ Fraud (`0.00%`)**, trong khi nhóm cận cao **`$200 – $499`** lại có tỷ lệ Fraud vọt lên **`1.28%` (`7` vụ, gấp `9.5` lần trung bình, đỉnh Fraud là `$473.00`)**. Kẻ gian chủ ý chia nhỏ giao dịch ngay dưới mốc `$500` để né cơ chế xác thực thủ công của ngân hàng!

---

### Câu 7. Xu hướng gian lận thay đổi như thế nào theo thời gian (tăng hay giảm)?

Gian lận **không tăng tuyến tính hàng năm** mà bùng phát theo **3 đợt tấn công tập trung (`2008`, `2015`, `2016`)**, chuyển dịch rõ rệt từ **quẹt thẻ từ vật lý sang Online**, rồi **giảm hẳn về `0.00%` trong suốt 4 năm cuối (`2017 – 2020`)**:

| Giai đoạn / Năm | Tổng số GD | Tỷ trọng Thẻ Chip EMV | Số vụ Fraud | Tỷ lệ Fraud (%) | Giá trị Fraud Ròng (USD) | Hình thức Tấn công Đặc trưng |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `2002 – 2007` | 5,937 | `0.0%` | 0 | `0.000%` | `$0.00` | Chưa ghi nhận tấn công |
| **`2008` (Đợt 1)** | **1,163** | `0.0%` | **10** | **`0.860%`** | **`$726.26`** *(Gross `$1,024.26`)* | **100% Swipe (nhân bản dải từ)** trên `Card 3` (tháng 10/2008) |
| `2009 – 2014` | 6,846 | `0.0%` | 0 | `0.000%` | `$0.00` | Giai đoạn ổn định sau khi xử lý sự cố `Card 3` |
| **`2015` (Đợt 2 - Đỉnh)** | **1,182** | **`43.5%`** | **13** | **`1.100%`** | **`$1,244.60`** *(Gross `$1,717.60`)* | **100% Online (CNP)** trên `Card 0` ngay khi Mỹ chuyển sang thẻ Chip EMV (tháng 11/2015) |
| **`2016` (Đợt 3)** | **1,119** | **`45.4%`** | **4** | **`0.357%`** | **`$646.42`** | Giao thời (`2 Online`, `1 Swipe`, `1 Chip`) trên `Card 2` & `Card 3` |
| **`2017 – 2020`** | **3,716** | **`46.3% – 50.0%`** | **0** | **`0.000%`** | **`$0.00`** | **Giảm triệt để về 0%** nhờ phổ cập thẻ Chip EMV & kiểm soát Online |

- **Giải thích nguyên nhân cốt lõi:** Năm `2015` đánh dấu bước ngoặt công nghệ khi tỷ lệ giao dịch **Chip EMV** tăng vọt từ `0.0%` (`2014`) lên `43.5%` (`2015`). Khi máy POS vật lý thắt chặt bằng thẻ Chip (tương ứng sự kiện *US EMV Liability Shift tháng 10/2015*), tội phạm lập tức dịch chuyển sang tấn công **Online (`13` vụ tháng 11/2015)**. Sau khi thẻ bị khóa/cấp mới và bảo mật CNP ổn định từ `2017–2020`, gian lận giảm bền vững về `0%`.

---

### Câu 8. So sánh hành vi giao dịch giữa Ngày thường (Thứ 2 – Thứ 6) và Cuối tuần (Thứ 7 – Chủ nhật)

Nếu chỉ nhìn tổng thô, ngày thường chiếm `71.13%` số giao dịch dễ gây hiểu lầm là ngày thường mua sắm sôi động hơn. Khi **chuẩn hóa theo số ngày hoạt động thực tế** (`5` ngày thường vs `2` ngày cuối tuần mỗi tuần), hành vi chi tiêu lại cực kỳ cân bằng với khác biệt thú vị về thời điểm gian lận:

| Chỉ số So sánh | Ngày thường (`Mon – Fri`) | Cuối tuần (`Sat – Sun`) | Nhận xét Đối chiếu |
| :--- | ---: | ---: | :--- |
| Tổng số giao dịch | `14,199` (`71.13%`) | `5,764` (`28.87%`) | Khớp sát tỷ lệ tự nhiên `5/7` (`71.43%`) và `2/7` (`28.57%`) |
| Số ngày có phát sinh GD | `4,446` ngày | `1,781` ngày | Tần suất sử dụng thẻ đều đặn suốt cả tuần |
| **Số GD trung bình / ngày hoạt động** | **`3.19` GD/ngày** | **`3.24` GD/ngày** | **Cuối tuần quẹt thẻ dày hơn nhẹ (`+1.57%`)** |
| Tổng giá trị giao dịch (USD) | `$1,157,597.95` | `$465,393.74` | Tương đương `29.46 tỷ VNĐ` vs `11.84 tỷ VNĐ` |
| **Chi tiêu trung bình / ngày hoạt động** | **`$260.37` / ngày** | **`$261.31` / ngày** | Mức chi tiêu mỗi ngày gần như tương đương tuyệt đối |
| Giá trị trung bình / giao dịch | `$81.53` | `$80.74` | Chênh lệch không đáng kể (`-$0.79`/GD) |
| Số vụ Gian lận (`Fraud`) & Tỷ lệ | `20` vụ (`0.141%`) | `7` vụ (`0.121%`) | **88.9% (`24/27` vụ) dồn vào Chủ nhật (`7`) – Thứ Hai (`11`) – Thứ Ba (`6`)** |

- **Quy luật theo thứ trong tuần:** Thứ Tư, Thứ Năm và Thứ Bảy có **`0` vụ gian lận (`0.00%`)**, trong khi **Chủ nhật → Thứ Hai → Thứ Ba** là cửa sổ tấn công ưa thích của kẻ gian (lợi dụng cuối tuần lấy cắp thông tin và xả giao dịch đầu tuần trước khi chủ thẻ sao kê).

---

### Câu 9. Thẻ / người dùng nào có tỷ lệ giao dịch lỗi (`Errors`) và gian lận (`Fraud`) cao hơn mức trung bình?

So với ngưỡng trung bình toàn hệ thống (**Tỷ lệ Fraud TB = `0.135%`**, **Tỷ lệ Lỗi TB = `2.875%`** trên `User 0`):

1. **Thẻ có tỷ lệ Gian lận (`Fraud`) vượt mức trung bình (`> 0.135%`):**
   - **`User0_Card0`:** Đạt **`0.259%` (`13 / 5,011` giao dịch)** — **cao gấp `1.92` lần mức trung bình**, chiếm `48.15%` tổng số vụ Fraud toàn tài khoản (do đợt lộ thông tin thẻ Online tháng 11/2015).
   - *(Lưu ý thêm: `User0_Card3` đứng thứ 2 với `12` vụ Fraud — chiếm `44.44%` tổng số vụ, nhưng do mẫu số giao dịch lớn `9,391` nên tỷ lệ `0.128%` thấp hơn nhẹ so với trung bình `0.135%`).*
2. **Các thẻ có tỷ lệ Lỗi kỹ thuật / thanh toán (`Errors`) vượt mức trung bình (`> 2.875%`):**
   - **`User0_Card4`:** **`3.846%` (`1 / 26` giao dịch)** — gấp `1.34` lần trung bình (cỡ mẫu nhỏ, thẻ phụ chỉ dùng ngắn hạn `2008–2009`, gặp 1 lỗi `Technical Glitch`).
   - **`User0_Card1`:** **`3.242%` (`39 / 1,203` giao dịch)** — gấp `1.13` lần trung bình (`26` lỗi `Insufficient Balance`, `10` lỗi `Bad PIN` — tỷ lệ nhập sai PIN `0.83%` cao gấp `4` lần bình thường!).
   - **`User0_Card3`:** **`3.195%` (`300 / 9,391` giao dịch)** — gấp `1.11` lần trung bình và chiếm tới **`52.26%` (`300/574`)** tổng lượng lỗi toàn hệ thống (`271` lỗi `Insufficient Balance`, `22` lỗi `Technical Glitch`).
3. **Cơ cấu `574` giao dịch lỗi & Mối liên hệ với Fraud:**
   - `Insufficient Balance`: **`469` vụ đơn + `1` vụ kép = `470` vụ (`81.88%`)**; `Technical Glitch`: `47` vụ (`8.19%`); `Bad PIN`: `44` vụ (`7.67%`); `Bad Expiration`: `9` vụ; `Bad Card Number`: `4` vụ; `Bad CVV`: `2` vụ.
   - **Điểm đáng chú ý:** **`0 / 574` giao dịch có `Errors?` bị đánh dấu `Is Fraud? = Yes`**, chứng tỏ các giao dịch lỗi chủ yếu đến từ hạn mức khả dụng của chủ thẻ (`Card 3` chi tiêu lớn `$928k` nên dễ chạm trần số dư) chứ không phải brute-force CVV/PIN thành công. Ngoài ra có **2 dòng lỗi ghép chứa dấu phẩy** (`"Bad PIN,Insufficient Balance"` và `"Bad PIN,Technical Glitch"`), khẳng định quyết định dùng **JSON trên Kafka** thay vì cắt chuỗi dấu phẩy thô của nhóm là hoàn toàn chính xác.

---

### Câu 10. Đề xuất cải tiến hệ thống phát hiện gian lận & tối ưu vận hành (gắn với số liệu thực tế)

Từ các bằng chứng định lượng trên `19,963` giao dịch, nhóm đề xuất **5 luật cải tiến trực tiếp** cho tầng PySpark Streaming Real-time & nghiệp vụ ngân hàng:

1. **Luật Chặn Tức thời "Di chuyển Bất khả thi" (Impossible Geo-Velocity Rule trên Spark Stateful Streaming):**
   - *Cơ sở dữ liệu:* Đợt tấn công `Card 3` (`10/2008`) xuất hiện các cặp quẹt thẻ cách nhau `3–4` phút giữa hai thành phố cách xa `35–190 km` (`La Verne -> Corona` trong `4` phút, `Chula Vista -> Upland` trong `3` phút).
   - *Hành động:* Bổ sung cửa sổ trạng thái theo `card_id` trong PySpark: nếu `minutes_since_prev_tx <= 15` và `merchant_city != prev_city` (ngoại trừ `ONLINE`), tự động gắn cờ `HIGH_RISK_VELOCITY` và tạm khóa quẹt từ (`Swipe`) để yêu cầu xác thực OTP/Push. Luật này bắt chính xác **100% chuỗi tấn công vật lý đa điểm** mà không ảnh hưởng tới `720` cặp quẹt nhanh hợp lệ cùng thành phố buổi sáng.
2. **Xác thực Đa nhân tố Thích ứng (Adaptive 3D-Secure / Step-up Auth) cho Kênh Online & Ngành Du lịch/Điện máy khung `07h–16h`:**
   - *Cơ sở dữ liệu:* Kênh `Online Transaction` có tỷ lệ Fraud **`1.141%`** (chiếm `55.56%` tổng vụ Fraud), các mã MCC Khách sạn/Hàng không/Điện máy (`3640, 3722, 3001, 3007, 5732`) có tỷ lệ Fraud **`5.77% – 50%`**, và **100% vụ Fraud nằm trong khung `07:00 – 16:05`** (đặc biệt `15h` có tỷ lệ Fraud `5.63%`) với mệnh giá né ngưỡng `$500` (tập trung ở vùng `$100 – $499`, tỷ lệ Fraud `>= $200` là `1.28%`).
   - *Hành động:* Hạ ngưỡng kích hoạt 3D-Secure / OTP cho giao dịch `Online` từ `$500` xuống **`$100`** khi rơi vào nhóm MCC rủi ro cao hoặc thực hiện trong khung `07:00 – 16:30` (đặc biệt Chủ nhật – Thứ Ba, nơi tập trung `88.9%` vụ Fraud).
3. **Cảnh báo Thử thẻ Giá trị Nhỏ kế tiếp Giao dịch Lớn (Micro-Probe Detection):**
   - *Cơ sở dữ liệu:* Kẻ gian thường thử thẻ bằng mệnh giá rất nhỏ (`$2.41` trên `Card 0` ngày `15/11/2015`; `$3.72` trên `Card 3` ngày `13/10/2008`) trước khi rút các khoản `$75 – $473`.
   - *Hành động:* Nếu phát sinh giao dịch `< $5` tại thành phố lạ hoặc Online, theo sau bởi giao dịch `>= $50` trong vòng `60` phút trên cùng `card_id`, tăng điểm rủi ro thời gian thực để cảnh báo sớm ngay từ giao dịch thứ hai.
4. **Lộ trình Loại bỏ Quẹt Dải từ (`Swipe Fallback`) tại POS Nội địa:**
   - *Cơ sở dữ liệu:* Khi tỷ lệ thẻ `Chip Transaction` đạt `46.3% – 50.0%` giai đoạn `2017–2020`, tỷ lệ gian lận của `Chip` chỉ là `0.036%` (`1` vụ duy nhất năm `2016`) và tổng Fraud toàn hệ thống giảm về **`0.00%`**.
   - *Hành động:* Chặn quẹt dải từ (`Swipe`) đối với thẻ đã phát hành Chip tại các máy POS hỗ trợ EMV, triệt tiêu hoàn toàn rủi ro nhân bản thẻ từ như sự cố năm `2008`.
5. **Giảm `80%+` Lỗi Thanh toán Hợp lệ bằng Cảnh báo Hạn mức Chủ động & Nhắc PIN:**
   - *Cơ sở dữ liệu:* Có tới `574` giao dịch lỗi (`2.875%`, tất cả đều là khách hàng thật `0% Fraud`), trong đó **`470` vụ (`81.88%`) là `Insufficient Balance`** (riêng `Card 3` bị `271` lần, đặc biệt hay xảy ra vào cao điểm `06:00` sáng với `365` lỗi) và `Card 1` có tỷ lệ `Bad PIN` cao gấp `4` lần bình thường (`0.83%`).
   - *Hành động:* Gửi thông báo đẩy tự động vào `21:00` tối hôm trước hoặc tự động trích nợ (Auto-Topup) khi số dư khả dụng của `Card 3` / `Card 0` xuống dưới `$150` (mức P90 của giao dịch ngày), giúp giảm ước tính **`> 80%`** giao dịch bị từ chối tại quầy POS buổi sáng và cải thiện trực tiếp trải nghiệm chủ thẻ.
