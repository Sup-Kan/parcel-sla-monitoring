# Từ điển dữ liệu

Tài liệu mô tả schema của ba tệp Parquet hiện có trong `logistics_sim_scale_L`. Kiểu dữ liệu và tên cột được lấy từ metadata của tệp; ý nghĩa nghiệp vụ được diễn giải theo tên cột và đặc tả dự án.

## `hub.parquet`

Thông tin các điểm trung chuyển.

| Cột | Kiểu Parquet | Ý nghĩa | Ghi chú |
|---|---|---|---|
| `hub_id` | `string` | Mã định danh hub. | Khóa chính dự kiến; được tham chiếu bởi `parcel.origin_hub`, `parcel.dest_hub` và `tracking.hub_id`. |
| `region` | `string` | Vùng địa lý mà hub thuộc về. | Giá trị quan sát gồm `SOUTH`, `CENTRAL`, `HIGHLAND`; cần kiểm tra danh mục đầy đủ trước khi cố định miền giá trị. |
| `capacity_per_hour` | `int32` | Năng lực xử lý mô phỏng của hub trong một giờ. | Đơn vị theo tên cột là kiện hoặc sự kiện mỗi giờ chưa được xác định trong dữ liệu; cần chốt trước khi dùng làm KPI năng lực. |

## `parcel.parquet`

Thông tin kiện hàng và thời hạn giao dự kiến.

| Cột | Kiểu Parquet | Ý nghĩa | Ghi chú |
|---|---|---|---|
| `parcel_id` | `string` | Mã định danh kiện hàng. | Khóa chính dự kiến; được tham chiếu bởi `tracking.parcel_id`. |
| `created_time` | `timestamp[ns, tz=Asia/Ho_Chi_Minh]` | Thời điểm tạo kiện. | Timestamp độ phân giải nano giây, metadata ghi múi giờ `Asia/Ho_Chi_Minh`. |
| `promised_time` | `timestamp[ns, tz=Asia/Ho_Chi_Minh]` | Thời điểm dự kiến phải giao xong. | Dùng so sánh với thời điểm giao thực tế để xác định trễ SLA. |
| `origin_hub` | `string` | Mã hub xuất phát của kiện. | Khóa ngoại dự kiến đến `hub.hub_id`. |
| `dest_hub` | `string` | Mã hub đích của kiện. | Khóa ngoại dự kiến đến `hub.hub_id`; không nhất thiết là địa chỉ giao cuối. |
| `service_type` | `string` | Loại dịch vụ vận chuyển. | Giá trị quan sát gồm `STANDARD`, `ECONOMY`, `EXPRESS`; ánh xạ từng loại sang SLA 24/48/72 giờ cần cấu hình hoặc tài liệu riêng. |
| `weight_kg` | `double` | Khối lượng kiện, tính bằng kilogram. | Cần kiểm tra giá trị null, âm và miền hợp lệ theo quy tắc dự án. |

## `tracking.parquet`

Lịch sử sự kiện theo dõi của kiện hàng.

| Cột | Kiểu Parquet | Ý nghĩa | Ghi chú |
|---|---|---|---|
| `event_id` | `string` | Mã định danh sự kiện tracking. | Khóa định danh sự kiện; dùng phát hiện bản ghi lặp theo ID. |
| `parcel_id` | `string` | Mã kiện phát sinh sự kiện. | Khóa ngoại dự kiến đến `parcel.parcel_id`. |
| `hub_id` | `string` | Mã hub gắn với sự kiện. | Khóa ngoại dự kiến đến `hub.hub_id`. |
| `event_time` | `timestamp[ns, tz=Asia/Ho_Chi_Minh]` | Thời điểm sự kiện xảy ra theo nghiệp vụ. | Dùng sắp thứ tự sự kiện; nếu trùng thời điểm, đặc tả yêu cầu tie-break bằng `event_id`. |
| `ingest_time` | `timestamp[ns, tz=Asia/Ho_Chi_Minh]` | Thời điểm hệ thống tiếp nhận/ghi nhận sự kiện. | So sánh với `event_time` để phân tích độ trễ đến; cần định nghĩa ngưỡng “đến muộn”. |
| `status` | `string` | Trạng thái kiện được ghi nhận tại sự kiện. | Các giá trị quan sát: `CREATED`, `PICKED`, `IN_TRANSIT`, `OUT_FOR_DELIVERY`, `DELIVERED`, `FAILED`, `RETURNED`. Một kiện có thể có nhiều sự kiện `IN_TRANSIT` tại các hub khác nhau. |

## Quan hệ giữa các bảng

```text
hub.hub_id       ← parcel.origin_hub
hub.hub_id       ← parcel.dest_hub
parcel.parcel_id ← tracking.parcel_id
hub.hub_id       ← tracking.hub_id
```

## Lưu ý khi dùng với bộ dữ liệu khác

- Script audit cần kiểm tra cột bắt buộc và kiểu dữ liệu trước khi tính toán. Có thể hỗ trợ tên cột khác bằng cấu hình mapping.
- Chỉ tên cột giống nhau chưa đảm bảo cùng ý nghĩa, đơn vị, múi giờ hoặc quy tắc nghiệp vụ.
- Theo đặc tả chung, thời gian nên lưu UTC và hiển thị theo `Asia/Ho_Chi_Minh`. Các tệp hiện tại khai báo timestamp với múi giờ `Asia/Ho_Chi_Minh`; cần thống nhất quy ước này với yêu cầu trước khi chuẩn hóa pipeline.
- Schema hiện có không chứa nhãn ground truth, seed, cấu hình tỷ lệ lỗi hay manifest sinh dữ liệu. Các thông tin đó cần lưu riêng nếu muốn tái lập và xác minh tỷ lệ đã chủ đích tạo.
- SLA theo loại dịch vụ, ngưỡng event đến muộn, định nghĩa duplicate và đồ thị chuyển trạng thái cần được khai báo trong cấu hình hoặc tài liệu nghiệp vụ; không thể suy ra đầy đủ chỉ từ schema.
