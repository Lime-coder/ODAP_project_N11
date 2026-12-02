## Vai trò & Module
- [ ] TV1 (`feat/tv1-*`): `src/tv1_ingestion/`
- [ ] TV2 (`feat/tv2-*`): `src/tv2_spark/`
- [ ] TV3 (`feat/tv3-*`): `src/tv3_airflow_powerbi/`, `docs/analysis/`
- [ ] Lead (`feat/infra-*` / `docs/*`): hạ tầng chung / tài liệu

## Danh sách Kiểm tra Bắt buộc
- [ ] Tôi CHỈ sửa các file nằm trong thư mục được phân công (KHÔNG đụng `docker-compose.yml`, `infra/`, `src/shared/`, hay thư mục của bạn khác).
- [ ] Không chứa file nhạy cảm (`.env`, mật khẩu, token), log, checkpoint hay file CSV sinh ra lúc chạy.
- [ ] Mọi tên topic, đường dẫn HDFS và tên cột CSV đều import từ `shared.contracts` (không hardcode).
- [ ] Đã vượt qua kiểm tra hợp đồng: `python scripts/verify_contract.py --module <ten_module>`
- [ ] Đã vượt qua kiểm tra quyền sở hữu: `python scripts/check_ownership.py`

## Tóm tắt thay đổi & 1 điểm thiết kế nổi bật tôi đã tự cân nhắc
- 
