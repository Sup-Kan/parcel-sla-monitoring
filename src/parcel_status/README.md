# F02 — Trạng thái kiện tại `as_of`

- `pipeline.py`: đọc Clean parcel và bảng join event-grain của F01, chọn event cuối, phân loại late và ghi báo cáo.
- `cli.py`: tham số chạy và in summary.
- `src/parcel_status/`: package xử lý nghiệp vụ F02.
- `src/calculate_parcel_status.py`: file chính tương thích với cách chạy F01.

## Quy ước

- `--as-of` bắt buộc là thời điểm ISO-8601 có múi giờ. Spark chuẩn hóa xử lý về UTC.
- Đây là snapshot theo thời gian nghiệp vụ: event được tính khi `event_time <= as_of`. `ingest_time` không đặt thêm cutoff trong F02; F01 vẫn giữ trường này để phân tích event đến muộn.
- Sự kiện cuối được chọn theo `event_time DESC, event_id DESC` (tương đương thứ tự nghiệp vụ tăng dần `event_time`, tie-break `event_id`).
- Trạng thái cuối `DELIVERED`, `FAILED`, `RETURNED` được xem là kết thúc. Vì vậy `FAILED` chỉ là cuối nếu không có event đủ điều kiện nào sau đó; `FAILED → RETURNED` cho kết quả cuối `RETURNED`.
- `delivered_time` là thời điểm DELIVERED đầu tiên đến `as_of`. Late nếu `delivered_time > promised_time`, hoặc kiện chưa kết thúc và `as_of > promised_time`. `FAILED` và `RETURNED` là trạng thái kết thúc, không bị phân loại là kiện chưa hoàn tất.
- Kiện không có event đủ điều kiện vẫn có trong đầu ra với `final_status=NO_EVENT`.
- Dùng mọi event Clean của F01, kể cả event được gắn cờ transition không hợp lệ; cờ transition của event cuối được giữ lại để truy soát.

## Đầu ra

- `parcel_status/`: một dòng cho mỗi parcel Clean.
- `late_parcels/`: parcel bị trễ tại cutoff.
- `failed_parcels/`, `returned_parcels/`: danh sách riêng theo trạng thái cuối.
- `parcel_status_summary.json`: cutoff, quy tắc và số lượng theo trạng thái.

Chạy từ thư mục repository:

```powershell
.\.venv\Scripts\python.exe -X utf8 src\calculate_parcel_status.py `
  --f01-output-dir clean_output `
  --output-dir parcel_status_output `
  --as-of 2026-12-12T00:00:00Z
```
