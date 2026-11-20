"""PySpark Structured Streaming: Đọc stream Kafka -> Broadcast Geofencing -> Silver/Postgres.

Dành cho: Nhật (Data Engineer 2)

Data Contract Input (Kafka topic: bus-gps-raw):
  {
    "timestamp": "YYYY-MM-DD HH:MM:SS",
    "vehicle_id": string,
    "trip_id": string,
    "route_id": int,
    "route_no": string,
    "route_var_id": int,
    "latitude": float,
    "longitude": float,
    "speed_kmh": float,
    "heading": float,
    "status": "MOVING" | "CONGESTED" | "AT_STOP",
    "stop_id": int,
    "passengers_boarding": int,
    "passengers_alighting": int,
    "passenger_load": int
  }

Data Contract Output:
  - PostgreSQL table: live_bus_status (upsert vị trí mới nhất của từng vehicle_id)
  - MinIO Silver: s3a://silver/live_gps/ (Parquet append)
"""

# TODO [Nhật]:
# 1. Khởi tạo SparkSession với cấu hình Kafka và MinIO S3A
# 2. Định nghĩa StructType schema chuẩn 15 trường cho Kafka JSON payload
# 3. Đọc streaming dataframe: spark.readStream.format("kafka")...
# 4. Parse JSON column và áp dụng Watermarking (ví dụ: .withWatermark("timestamp", "2 minutes"))
# 5. Load dim_stops.csv và áp dụng Broadcast Join (broadcast(df_stops)) với UDF khoảng cách Haversine
# 6. Ghi luồng micro-batch song song:
#    - Sink 1: Ghi vào PostgreSQL table live_bus_status qua JDBC (foreachBatch)
#    - Sink 2: Ghi Parquet vào MinIO s3a://silver/live_gps/


def run_streaming_pipeline():
  """Hàm chính khởi chạy luồng PySpark Structured Streaming."""
  print("[*] Đang khởi chạy luồng Spark Streaming Geofencing...")
  # TODO [Nhật]: Viết logic streaming tại đây
  pass


if __name__ == "__main__":
  run_streaming_pipeline()
