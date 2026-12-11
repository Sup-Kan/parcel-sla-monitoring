# Cài phụ thuộc (chạy một lần)
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# Sinh dữ liệu scale L theo PROJECT_16_MEMORY.md
.\.venv\Scripts\python.exe -X utf8 src\generate_logistics_data.py --out-dir data --batch-size 25000

# Audit riêng bộ dữ liệu vừa sinh
.\.venv\Scripts\python.exe -X utf8 src\audit_dataset.py --data-dir data --output-dir audit_output --config configs\audit_config.json

# Audit bộ dữ liệu nguồn mẫu hiện có
.\.venv\Scripts\python.exe -X utf8 src\audit_dataset.py --config configs\audit_config.json

# F01: kiểm tra, loại duplicate và tạo dữ liệu Clean bằng PySpark
# Kết quả gồm clean/{hub,parcel,tracking,parcel_tracking_hub},
# quarantine/{hub,parcel,tracking}, transition_violations/ và clean_summary.json
# trong clean_output/.
\.venv\Scripts\python.exe -X utf8 src\clean_logistics_data.py --data-dir data --output-dir clean_output --config configs\audit_config.json

# F02: trạng thái cuối theo as_of, kiện trễ, FAILED và RETURNED
# --as-of yêu cầu thời điểm ISO-8601 có múi giờ; ví dụ dưới đây là UTC.
\.venv\Scripts\python.exe -X utf8 src\calculate_parcel_status.py --f01-output-dir clean_output --output-dir parcel_status_output --as-of 2026-12-12T00:00:00Z
