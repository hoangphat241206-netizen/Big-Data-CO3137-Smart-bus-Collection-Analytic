# Hướng dẫn chạy các lệnh thu thập & khởi tạo dữ liệu

```bash
# 1. Khởi động các container hạ tầng (Kafka, MinIO, Spark, Postgres)
docker compose up -d

# 2. Cài đặt các thư viện Python
pip install -r requirements.txt

# 3. Thu thập 4 bảng danh mục từ API ebms.vn vào data/master/
python src/ingestion/data_ingest.py

# 4. Giả lập GPS & Hành khách: python src/ingestion/bus_gps_simulator.py [batch|stream] [OPTIONS]
# Sinh dữ liệu batch test nhanh (2 ngày, 15 chuyến/tuyến)
python src/ingestion/bus_gps_simulator.py batch --days 2 --trips 15

# Sinh dữ liệu batch đầy đủ ~5GB phục vụ huấn luyện AI
python src/ingestion/bus_gps_simulator.py batch --days 25 --trips 40

# Bắn luồng GPS thời gian thực vào Kafka topic bus-gps-raw
python src/ingestion/bus_gps_simulator.py stream --interval 1.0

# 5. Khởi tạo 3 bucket và nạp dữ liệu lên tầng Bronze MinIO
python src/ingestion/bronze_ingestor.py

# 6. Nạp dữ liệu danh mục vào cơ sở dữ liệu PostgreSQL
python src/ingestion/seed_postgres.py
```

**1/ Setup**
docker compose up -d
pip install -r requirements.txt
**2/ Ingest Data**
python src/ingestion/data_ingest.py
**3/ Batch/Stream data**
# Batch: generate historical CSV file by number of days <days> and trips per direction/day <trips>
python src/ingestion/bus_gps_simulator.py batch --days <days> --trips <trips>
# Stream: publish GPS stream to Kafka with a <seconds> interval between batches
python src/ingestion/bus_gps_simulator.py stream --interval <seconds>
**4/ Initialize bucket and load data into Bronze MiniIO**
python src/ingestion/bronze_ingestor.py
**5/ Load seed data into postgres**
python src/ingestion/seed_postgres.py
