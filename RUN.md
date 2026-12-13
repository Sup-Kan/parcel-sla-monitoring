# Lệnh chạy nhanh

1. Tạo `.venv`, cài `requirements.txt`, nạp biến môi trường bằng `. .\infra\windows\set-env.ps1`, rồi chạy `python -X utf8 src\check_environment.py`.
2. Xác nhận `HADOOP_HOME` là Hadoop 3.3.6 đầy đủ (có `share\hadoop\common`). Chỉ lần đầu chạy `infra\windows\start-hdfs.ps1 -Format`; các lần sau bỏ `-Format`.
3. Chạy `infra\windows\start-spark-workers.ps1` để bật Master và hai worker (2 cores, 768 MiB/worker).
4. Sinh dữ liệu L vào `data\L`, sau đó chạy `src\upload_raw_to_hdfs.py` để lưu Raw trên HDFS. S/M là các mức tùy chọn để so sánh quy mô.
5. Chạy F01 `src\clean_logistics_data.py`, F02 `src\calculate_parcel_status.py`, F03 `python -m delivery_kpi.cli`, F04 `python -m hub_dwell.cli` theo README.
6. Cài Docker Desktop, bật Kafka bằng `docker compose -f infra\kafka.compose.yml up -d`, tạo topic, replay qua `src\produce_kafka.py`, rồi chạy `python -m streaming.kafka_f01` ở terminal khác.
7. Chạy dashboard `streamlit run src\dashboard.py -- ...` với đúng snapshot F02/F03/F04 và truyền thêm `--hub` tới `hub.parquet` để lọc theo vùng đích.
8. Nếu cần benchmark, chạy L: `python -X utf8 src\benchmark_batch.py --data-root data --out benchmark_out --sizes L --reps 3`. Thêm S/M nếu muốn so sánh quy mô; ba lần lặp giúp median ổn định hơn.
9. Khi Kafka khả dụng, đo stream ít nhất hai tốc độ: `python src\benchmark_stream.py --input data\L\tracking.parquet --events 50000 --rates 200 1000`.

Nếu máy hạn chế bộ nhớ, dùng `-Workers 1` và dừng Kafka khi chạy batch/benchmark.
