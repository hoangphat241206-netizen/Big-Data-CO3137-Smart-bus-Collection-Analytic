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
