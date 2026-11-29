# 1/ Setup
```bash
docker compose up -d
pip install -r requirements.txt
```
# 2/ Ingest Data
```bash
python src/ingestion/data_ingest.py
```
# 3/ Batch/Stream data
**Batch: generate historical CSV file by number of days `<days>` and trips per direction/day `<trips>`**
```bash
python src/ingestion/bus_gps_simulator.py batch --days <days> --trips <trips>
```
**Stream: publish GPS stream to Kafka with a `<seconds>` interval between batches**
```bash
python src/ingestion/bus_gps_simulator.py stream --interval <seconds>
```
# 4/ Initialize bucket and load data into Bronze MiniIO
```bash
python src/ingestion/bronze_ingestor.py
```
# 5/ Load seed data into postgres
```bash
python src/ingestion/seed_postgres.py
```
# 6/ Spark: Batch ETL (Bronze -> Silver) và Gold Feature Store
```bash
python -m src.processing.batch.spark_batch_etl
python -m src.processing.batch.create_feature_store
```
Chạy không cần MinIO (ghi vào `data/lake/`): thêm biến môi trường `STORAGE_MODE=local`.

# 7/ Spark Structured Streaming (Kafka -> geofencing -> Postgres + Silver)
```bash
python -m src.processing.streaming.spark_streaming_geofencing
```
Test offline với thư mục JSON thay Kafka:
`... --source json_dir --input-dir <dir> --once --no-postgres`

Chi tiết schema từng tầng: xem `docs/medallion_schema.md`.

# 8/ Benchmark hiệu năng Spark (task 5, Chương 3)
```bash
# Sinh các tập dữ liệu (xem ước lượng dung lượng trong src/benchmark/gen_data.py)
python -m src.benchmark.gen_data --name S --days 1 --trips 4
python -m src.benchmark.gen_data --name M --days 1 --trips 20

# Batch: nhiều kích cỡ + nhiều cấu hình (shuffle partitions, broadcast, cache, nén Parquet)
python -m src.benchmark.run_batch_benchmark --dataset S=data/history/bench_S.csv \
    --dataset M=data/history/bench_M.csv --repeats 2

# Streaming: terminal 1 bật job có ghi số đo, terminal 2 phát tải theo từng mức
STREAM_METRICS_FILE=results/stream_metrics.jsonl python -m src.processing.streaming.spark_streaming_geofencing
python -m src.benchmark.kafka_load_generator --rates 200,500,1000,2000 --duration 60

# Biểu đồ + bảng số -> results/benchmark_report.md, results/figures/
python -m src.benchmark.make_report
```
Biến môi trường cấu hình Spark (ghi đè khi benchmark): `SPARK_SHUFFLE_PARTITIONS`,
`SPARK_BROADCAST_THRESHOLD_MB`, `USE_BROADCAST`, `CACHE_SILVER`, `PARQUET_COMPRESSION`, `SPARK_DRIVER_MEMORY`.
