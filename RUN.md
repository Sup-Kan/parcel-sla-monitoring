# Lệnh chạy nhanh

1. Tạo `.venv`, cài `requirements.txt`, nạp biến môi trường bằng `. .\infra\windows\set-env.ps1`, rồi chạy `python -X utf8 src\check_environment.py`.
2. Xác nhận `HADOOP_HOME` là Hadoop 3.3.6 đầy đủ (có `share\hadoop\common`). Chỉ lần đầu chạy `infra\windows\start-hdfs.ps1 -Format`; các lần sau bỏ `-Format`.
3. Chạy `infra\windows\start-spark-workers.ps1` để bật Master và hai worker (2 cores, 768 MiB/worker).
4. Sinh và audit cả S/M/L bằng `.\infra\windows\run-scales.ps1`. Script chọn thư mục mới theo timestamp để không ghi đè `data\L`; có thể chỉ định `-OutputRoot data\scales_sml_run1`. Upload từng thư mục S/M/L lên `/project16/raw/{S|M|L}` nếu cần chạy pipeline trên HDFS.
5. Chạy F01 `src\clean_logistics_data.py`, F02 `src\calculate_parcel_status.py`, F03 `python -m delivery_kpi.cli`, F04 `python -m hub_dwell.cli` theo README.
   Các lệnh mặc định mirror kết quả local vào `results/F01/<scale>` đến `results/F04/<scale>`; có thể truyền `--local-output-dir` để chọn vị trí khác.
6. Cài Docker Desktop, bật Kafka bằng `docker compose -f infra\kafka.compose.yml up -d`, tạo topic, replay qua `src\produce_kafka.py`, rồi chạy `python -m streaming.kafka_f01` ở terminal khác.
7. Chạy dashboard `streamlit run src\dashboard.py -- ...` với đúng snapshot F02/F03/F04 và truyền thêm `--hub` tới `hub.parquet` để lọc theo vùng đích.
   Dashboard tự cập nhật snapshot local ở `results/F05/L` (đổi bằng `--local-output-dir`), gồm JSON và CSV các bảng hiển thị.
8. Benchmark batch theo yêu cầu chung ở cả S/M/L, tối thiểu ba lần mỗi cấu hình. Sau khi đã chạy bước 4 với OutputRoot data\scales_sml_run1, gọi `.\infra\windows\run-scales.ps1 -OutputRoot data\scales_sml_run1 -BenchmarkOnly`; hoặc gọi `src\benchmark_batch.py` với `--data-root data\scales_sml_run1 --sizes S M L --reps 3`. Benchmark mặc định dùng Parquet local, không đại diện hiệu năng HDFS.
9. Khi Kafka khả dụng, đo stream ít nhất hai tốc độ: `python src\benchmark_stream.py --input data\L\tracking.parquet --events 50000 --rates 200 1000`.

Nếu máy hạn chế bộ nhớ, dùng `-Workers 1` và dừng Kafka khi chạy batch/benchmark.
