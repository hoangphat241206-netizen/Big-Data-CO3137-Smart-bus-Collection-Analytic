# 1/ Setup
docker compose up -d \
pip install -r requirements.txt
# 2/ Ingest Data
python src/ingestion/data_ingest.py
# 3/ Batch/Stream data
**Batch: generate historical CSV file by number of days `<days>` and trips per direction/day `<trips>`**\
python src/ingestion/bus_gps_simulator.py batch --days `<days>` --trips `<trips>`\
**Stream: publish GPS stream to Kafka with a `<seconds>` interval between batches**\
python src/ingestion/bus_gps_simulator.py stream --interval `<seconds>`
# 4/ Initialize bucket and load data into Bronze MiniIO
python src/ingestion/bronze_ingestor.py
# 5/ Load seed data into postgres
python src/ingestion/seed_postgres.py
