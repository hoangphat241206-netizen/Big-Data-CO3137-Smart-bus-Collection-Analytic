"""PySpark Batch ETL: Xử lý tệp lịch sử 5GB từ Bronze sang Silver.

Dành cho: Nhật (Data Engineer 2)

Input:
  - Bronze: data/history/fact_bus_gps_history.csv (mode local)
            hoặc s3a://bronze/history/fact_bus_gps_history.csv (mode s3a)
Output:
  - Silver: <silver>/fact_bus_gps/ (Parquet Snappy, partition theo date và route_id)

Chạy:
  python -m src.processing.batch.spark_batch_etl
  python -m src.processing.batch.spark_batch_etl --input path.csv --output path_out
"""

import argparse
import os
import time

from pyspark.sql import DataFrame, functions as F

from src.processing import config
from src.processing.schemas import (
    GPS_RAW_SCHEMA,
    LAT_RANGE,
    LNG_RANGE,
    LOAD_RANGE,
    SPEED_RANGE,
    TS_FORMAT,
    VALID_STATUS,
)


def clean_gps(df: DataFrame) -> DataFrame:
  """Làm sạch + chuẩn hóa dữ liệu GPS thô. Hàm thuần (không I/O) để dễ unit test."""
  df = df.withColumn("event_ts", F.to_timestamp("timestamp", TS_FORMAT))

  valid = (
      F.col("event_ts").isNotNull()
      & F.col("vehicle_id").isNotNull()
      & F.col("trip_id").isNotNull()
      & F.col("route_id").isNotNull()
      & F.col("route_var_id").isNotNull()
      & F.col("latitude").between(*LAT_RANGE)
      & F.col("longitude").between(*LNG_RANGE)
      & F.col("speed_kmh").between(*SPEED_RANGE)
      & F.col("passenger_load").between(*LOAD_RANGE)
      & (F.col("passengers_boarding") >= 0)
      & (F.col("passengers_alighting") >= 0)
      & F.col("status").isin(VALID_STATUS)
  )
  df = df.filter(valid)

  # Loại trùng: một ping duy nhất theo (vehicle_id, trip_id, timestamp).
  # Không dedup chỉ theo (timestamp, vehicle_id): simulator chỉ có 10 biển số/tuyến
  # nên cùng 1 xe có thể xuất hiện ở 2 chuyến chồng giờ -> sẽ mất dữ liệu hợp lệ.
  df = df.dropDuplicates(["vehicle_id", "trip_id", "timestamp"])

  return (
      df.withColumn("date", F.to_date("event_ts"))
      .withColumn("hour", F.hour("event_ts"))
      # dayofweek của Spark: 1 = Chủ nhật ... 7 = Thứ bảy
      .withColumn("day_of_week", F.dayofweek("event_ts"))
      .drop("timestamp")
      .withColumnRenamed("event_ts", "timestamp")
  )


def run_batch_etl(input_path=None, output_path=None):
  """Hàm chính khởi chạy tiến trình Spark Batch ETL (Bronze -> Silver)."""
  print("[*] Đang khởi chạy Spark Batch ETL (Bronze -> Silver)...")

  if input_path is None:
    input_path = (
        config.HISTORY_CSV
        if config.STORAGE_MODE == "local"
        else config.layer_path("bronze", "history/fact_bus_gps_history.csv")
    )
  if output_path is None:
    output_path = config.layer_path("silver", "fact_bus_gps")

  spark = config.get_spark_session("SmartBus-BatchETL")
  t0 = time.perf_counter()

  # mode=DROPMALFORMED: bỏ dòng CSV hỏng cấu trúc; dòng sai giá trị do clean_gps xử lý
  raw = (
      spark.read.option("header", "true")
      .option("mode", "DROPMALFORMED")
      .schema(GPS_RAW_SCHEMA)
      .csv(input_path)
  )

  clean = clean_gps(raw)

  # repartition theo khóa partition để mỗi (date, route_id) ghi ra ít file lớn
  # thay vì hàng nghìn file nhỏ.
  (
      clean.repartition("date", "route_id")
      .write.mode("overwrite")
      .partitionBy("date", "route_id")
      .parquet(output_path)
  )
  etl_seconds = time.perf_counter() - t0
  print(f"[✓] Đã ghi Silver Parquet tại: {output_path}")

  # Thống kê chất lượng (đọc lại Parquet đã ghi, rẻ hơn count trên raw)
  written = spark.read.parquet(output_path).count()
  print(f"[✓] Silver có {written:,} bản ghi sạch.")
  print(f"[METRIC] etl_seconds={etl_seconds:.3f}")
  print(f"[METRIC] rows_out={written}")
  spark.stop()


if __name__ == "__main__":
  parser = argparse.ArgumentParser(description="Spark Batch ETL: Bronze -> Silver")
  parser.add_argument("--input", default=None, help="Đường dẫn CSV lịch sử")
  parser.add_argument("--output", default=None, help="Đường dẫn Silver output")
  args = parser.parse_args()
  run_batch_etl(args.input, args.output)
