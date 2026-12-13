# PROJECT 16 — Parcel SLA Monitoring

Mô phỏng theo dõi kiện hàng, kiểm tra chất lượng tracking, phân tích SLA/dwell time và hiển thị dashboard. Dữ liệu sinh là dữ liệu giả lập, không chứa dữ liệu cá nhân.

## Kiến trúc

```text
Generator (Parquet local) ──> HDFS /project16/raw/{S|M|L}
                                      │
                                      ├── Spark F01 ──> HDFS /project16/clean/{S|M|L}
                                      ├── Spark F02 ──> HDFS /project16/serving/{S|M|L}
                                      ├── Spark F03: SLA / median / p95 lead time
                                      ├── Spark F04: hub dwell / open backlog
                                      └── Streamlit F05 dashboard (đọc Serving từ HDFS)

Parquet tracking ──> Kafka topic tracking-events ──> Spark Structured Streaming
                                                       ├── watermark + dedupe ──> HDFS stream/output
                                                       └── late events ─────────> HDFS stream/output/late_events
```

Raw, Clean, Serving, checkpoint và output stream dùng **HDFS**. Spark batch chạy qua Spark Standalone với hai worker trên cùng máy; HDFS dùng một NameNode và một DataNode, replication 1. Đây là cụm mô phỏng một máy, không có dự phòng node. Kafka chạy một broker KRaft qua Docker Compose.

## Phiên bản và tài nguyên

- PySpark **3.5.3** được pin trong `requirements.txt`; nên dùng Java 17 và một bản Python tương thích với PySpark.
- Bản PySpark cài qua pip chứa Hadoop client jars; HDFS server cần một Hadoop distribution đầy đủ. Phiên bản client/server phụ thuộc môi trường cài đặt.
- Hadoop **3.3.6** và Java 17 được dùng bởi script HDFS Windows. `src/check_environment.py` kiểm tra lại môi trường đang hoạt động.
- Cấu hình mặc định cho Spark Standalone là 2 worker × 2 cores × 768 MiB executor, driver 1 GiB. Kafka dùng broker KRaft với heap 384 MiB (container giới hạn 768 MiB); NameNode/DataNode dùng heap 512 MiB mỗi JVM. Giảm worker bằng `-Workers 1` nếu máy thiếu RAM.
- Kafka yêu cầu Docker Desktop/Engine đang chạy.

Đặt `HADOOP_HOME` trỏ tới thư mục cài Hadoop đầy đủ và `JAVA_HOME` trỏ tới JDK 17, hoặc để `hdfs.cmd` và `java.exe` sẵn trên `PATH`. Script môi trường sẽ phát hiện lệnh trên `PATH` khi có thể. Mặc định dữ liệu NameNode/DataNode nằm trong `runtime/hdfs` của repository (được Git bỏ qua); có thể đổi bằng biến môi trường `PROJECT16_HDFS_DATA_DIR`.

## Cài đặt

Mở PowerShell tại thư mục repository:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
$env:HADOOP_HOME = <hadoop-hien-tai>
. .\infra\windows\set-env.ps1
python -X utf8 src\check_environment.py
```

Kết quả kiểm tra cần báo PySpark 3.5.3 và tìm thấy Hadoop server binaries. Script môi trường thêm Hadoop `bin` vào `PATH`, đặt `SPARK_SCALA_VERSION=2.12` và chuyển thư mục temp của Spark sang thư mục tạm của hệ điều hành.

## Khởi động HDFS và Spark workers

Chỉ format NameNode lần đầu; không thêm `-Format` khi HDFS đã có dữ liệu:

```powershell
.\infra\windows\start-hdfs.ps1 -Format
# Các lần khởi động sau:
.\infra\windows\start-hdfs.ps1
hdfs dfs -ls /project16

.\infra\windows\start-spark-workers.ps1
```

Spark Master UI: <http://localhost:8080>. Worker UI: `http://localhost:8081` và `http://localhost:8082`. Tắt bằng `infra\windows\stop-spark-workers.ps1` và `infra\windows\stop-hdfs.ps1`.

## Sinh và xử lý dữ liệu batch

Generator hỗ trợ S = 500.000 event / 60.000 kiện; M = 2.500.000 / 300.000; L = 5.000.000 / 600.000. Đặc tả riêng của dự án đặt mục tiêu L; S/M là mức tùy chọn để thử quy mô nhỏ hơn. Generator ghi theo batch, lưu manifest/checksum và tách ground truth khỏi feature tables.

```powershell
python -X utf8 src\generate_logistics_data.py --scale L --out-dir data\L
python -X utf8 src\upload_raw_to_hdfs.py --input data\L --hdfs hdfs://localhost:9000/project16/raw/L
```

Có thể lặp lại lệnh generator/uploader cho S hoặc M nếu cần so sánh quy mô. Uploader đưa ba bảng Parquet, manifest và ground truth lên HDFS. F01 đọc Raw từ HDFS; timestamp Parquet được tải tạm về local để chuẩn hóa về microsecond, đẩy lại HDFS cho Spark rồi xóa stage tạm.

```powershell
python -X utf8 src\clean_logistics_data.py `
  --data-dir hdfs://localhost:9000/project16/raw/L `
  --output-dir hdfs://localhost:9000/project16/clean/L `
  --config configs\audit_config.json

python -X utf8 src\calculate_parcel_status.py `
  --f01-output-dir hdfs://localhost:9000/project16/clean/L `
  --output-dir hdfs://localhost:9000/project16/serving/L `
  --as-of 2026-12-12T00:00:00Z

python -X utf8 -m delivery_kpi.cli `
  --status hdfs://localhost:9000/project16/serving/L/parcel_status `
  --hub hdfs://localhost:9000/project16/raw/L/hub.parquet `
  --output hdfs://localhost:9000/project16/serving/L

python -X utf8 -m hub_dwell.cli `
  --tracking hdfs://localhost:9000/project16/clean/L/clean/tracking `
  --hub hdfs://localhost:9000/project16/raw/L/hub.parquet `
  --output hdfs://localhost:9000/project16/serving/L `
  --as-of 2026-12-12T00:00:00Z
```

F01 giữ các hàng chuyển trạng thái không hợp lệ với một dấu và xuất chúng riêng; F02 tính trạng thái tại thời điểm `as_of`; F03 tính tỷ lệ đúng hạn và thời gian dẫn trung vị/p95 chính xác; F04 đo thời gian lưu lại đến sự kiện tiếp theo và loại trừ thời gian lưu lại còn mở khỏi p95.

## Kafka and Structured Streaming

Kafka sử dụng một broker KRaft giới hạn ở 768 MiB. Docker Desktop phải đang chạy. Lần chạy Spark Kafka đầu tiên cần Maven để tải connector cho PySpark 3.5.3.

```powershell
docker compose -f infra\kafka.compose.yml up -d
.\infra\windows\create-kafka-topic.ps1
python -X utf8 src\produce_kafka.py --input data\L\tracking.parquet --topic tracking-events --rate 200
```

In another terminal:

```powershell
. .\infra\windows\set-env.ps1
python -X utf8 -m streaming.kafka_f01 `
  --bootstrap-servers localhost:9092 `
  --topic tracking-events `
  --output hdfs://localhost:9000/project16/stream/output `
  --checkpoint hdfs://localhost:9000/project16/stream/checkpoints/f01
```

Dấu ấn mặc định là năm phút; các sự kiện trùng lặp được loại bỏ theo event_id. Kết quả xuất ra và điểm kiểm tra được lưu trên HDFS. Các sự kiện mà ingest_time - event_time > 5 phút sẽ được ghi riêng. Dùng thư mục xuất ra và điểm kiểm tra mới cho lần phát lại độc lập.

Đo throughput, backlog ước lượng, p95 thời gian xử lý micro-batch, late events và dropped-by-watermark ở ít nhất hai tốc độ:

```powershell
python -X utf8 src\benchmark_stream.py --input data\L\tracking.parquet --events 50000 --rates 200 1000
```

Script tạo topic riêng cho từng lần chạy, xóa topic đó sau khi đo, và ghi báo cáo JSON/Markdown. Cần Kafka, Docker Engine và Maven access cho Spark Kafka connector.

## Dashboard F05

Cung cấp các đường dẫn đầu ra chính xác từ F02, F03 và F04. Bảng điều khiển đọc dữ liệu từ HDFS, làm mới mỗi 1–5 phút và hiển thị tối đa 1.000 kiện hàng trễ. Các bản chụp hàng loạt thay đổi khi F02–F04 được chạy lại.

```powershell
python -m streamlit run src\dashboard.py -- `
  --status hdfs://localhost:9000/project16/serving/L/parcel_status `
  --late hdfs://localhost:9000/project16/serving/L/late_parcels `
  --kpi hdfs://localhost:9000/project16/serving/L/delivery_kpi/parcel_status `
  --hub-stats hdfs://localhost:9000/project16/serving/L/hub_dwell/event_asof_20261212T000000/hub_stats `
  --hub hdfs://localhost:9000/project16/raw/L/hub.parquet
```

Dashboard có bộ lọc ngày giao, vùng đích và dịch vụ; hiển thị tổng backlog mở ở hub,
thời điểm tracking mới nhất, KPI theo bộ lọc, danh sách kiện trễ và các hub có p95 dwell cao.
Danh sách kiện trễ được lọc theo vùng và dịch vụ; bảng KPI áp dụng cả ba bộ lọc.

## Audit và kiểm thử

```powershell
python -X utf8 src\audit_dataset.py --data-dir data\L --output-dir audit_output --config configs\audit_config.json
python -m pytest -q
```

Audit DuckDB kiểm tra Parquet local trước khi upload; luồng Spark vận hành đọc/ghi các bảng Raw/Clean/Serving trên HDFS.

## Benchmark batch

Benchmark chạy cùng truy vấn join tracking/parcel/hub và nhóm KPI với baseline, broadcast hub, AQE và shuffle 16 partitions. Đặc tả riêng yêu cầu quy mô L; có thể thêm S/M để so sánh quy mô. Ví dụ dưới đây chạy ba lần mỗi cấu hình để median ổn định hơn; số lần lặp này là lựa chọn đo lường, không phải yêu cầu trong đặc tả riêng. Script ghi thời gian khởi tạo riêng, median, records/s, kích thước/file/partition và checksum đối chiếu kết quả.

```powershell
python -X utf8 -m generation.cli --scale L --out-dir data\L
python -X utf8 src\benchmark_batch.py --data-root data --out benchmark_out --sizes L --reps 3
```

Benchmark hiện chạy trên Parquet local; để dùng làm minh chứng hiệu năng kho triển khai, cần chạy cùng phép đo trên
HDFS và ghi riêng cấu hình máy/cụm. Không suy diễn từ kết quả một máy thành khả năng mở rộng nhiều node.
