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