"""PySpark Structured Streaming: Kafka -> dedup/watermark -> Broadcast Geofencing -> Silver/Postgres.

Dành cho: Nhật (Data Engineer 2)

Kiến trúc 2 query:
  Query A  (Kafka -> foreachBatch):
      parse JSON -> withWatermark(2 phút) -> dropDuplicates
      -> Broadcast Join dim_stops (RouteId, RouteVarId) + Haversine geofencing
      -> Sink 1: UPSERT PostgreSQL live_bus_status (vị trí mới nhất mỗi xe)
      -> Sink 2: append Parquet  <silver>/live_gps/
  Query B  (đọc lại <silver>/live_gps/ như một stream file):
      Sliding Window 5 phút, trượt 1 phút -> tốc độ TB theo đoạn tuyến
      -> <silver>/route_speed_window/

Chạy thật:      python -m src.processing.streaming.spark_streaming_geofencing
Test offline:   python -m src.processing.streaming.spark_streaming_geofencing \
                    --source json_dir --input-dir <thư mục json> --once --no-postgres
"""

import argparse
import json
import os
import time

from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

from src.processing import config
from src.processing.batch.create_feature_store import haversine_m, load_dim_stops
from src.processing.schemas import (
    GPS_RAW_SCHEMA, LAT_RANGE, LNG_RANGE, LOAD_RANGE, SPEED_RANGE, TS_FORMAT, VALID_STATUS,
)

GEOFENCE_RADIUS_M = 30.0   # khớp simulator
WATERMARK = "2 minutes"
WINDOW_DURATION = "5 minutes"
WINDOW_SLIDE = "1 minute"

LIVE_COLS = [
    "vehicle_id", "trip_id", "route_id", "route_no", "route_var_id",
    "latitude", "longitude", "speed_kmh", "heading", "status", "stop_id",
    "passengers_boarding", "passengers_alighting", "passenger_load", "timestamp",
]

# Schema của <silver>/live_gps (đầu vào cho Query B)
LIVE_GPS_SCHEMA = StructType([
    StructField("vehicle_id", StringType()), StructField("trip_id", StringType()),
    StructField("route_id", IntegerType()), StructField("route_no", StringType()),
    StructField("route_var_id", IntegerType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
    StructField("speed_kmh", DoubleType()), StructField("heading", DoubleType()),
    StructField("status", StringType()), StructField("stop_id", IntegerType()),
    StructField("passengers_boarding", IntegerType()),
    StructField("passengers_alighting", IntegerType()),
    StructField("passenger_load", IntegerType()),
    StructField("timestamp", TimestampType()),
    StructField("geo_stop_id", IntegerType()), StructField("geo_dist_m", DoubleType()),
    StructField("geo_at_stop", IntegerType()),
    StructField("next_stop_id", IntegerType()),
    StructField("distance_to_next_stop_m", DoubleType()),
    StructField("segment_from_stop_id", IntegerType()),
    StructField("segment_to_stop_id", IntegerType()),
])


# --------------------------------------------------------------------------
# Geofencing (hàm thuần trên batch DataFrame -> test được)
# --------------------------------------------------------------------------
def enrich_geofence(df: DataFrame, dim_stops: DataFrame) -> DataFrame:
  """Gắn mỗi ping với trạm gần nhất, khoảng cách tới trạm kế tiếp và đoạn tuyến.

  Chỉ so khớp với các trạm CÙNG (route_id, route_var_id) -> mỗi ping chỉ so với
  ~20-60 trạm thay vì toàn bộ 14.139 trạm. dim_stops được broadcast.
  """
  # Dùng thứ tự trạm theo hình học (stop_geo_order, liên tục 0..n-1) nếu dim_stops có,
  # vì nhãn StopOrder của nguồn có trạm lệch/trùng -> trạm kề (k±1) sẽ sai. Đặt lại tên
  # thành stop_order để phần còn lại của hàm không đổi; dim thiếu cột này (test) dùng nhãn gốc.
  order_col = "stop_geo_order" if "stop_geo_order" in dim_stops.columns else "stop_order"
  stops = dim_stops.select(
      "route_id", "route_var_id", "stop_id",
      F.col(order_col).alias("stop_order"), "stop_lat", "stop_lng",
  )
  # Khóa duy nhất của 1 ping (sau dedup). Không dùng monotonically_increasing_id:
  # cột không tất định gây INTERNAL_ERROR khi self-join trong foreachBatch.
  key = ["vehicle_id", "trip_id", "timestamp"]

  cand = df.select(*key, "route_id", "route_var_id", "latitude", "longitude").join(
      F.broadcast(stops), ["route_id", "route_var_id"], "inner"
  ).withColumn("_d", haversine_m("latitude", "longitude", "stop_lat", "stop_lng"))

  w = Window.partitionBy(*key).orderBy("_d")
  nearest = (
      cand.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
      .select(
          *key,
          F.col("stop_id").alias("geo_stop_id"),
          F.col("stop_order").alias("_k"),
          F.col("_d").alias("geo_dist_m"),
          "route_id", "route_var_id", "latitude", "longitude",
      )
  )

  # Đặt tên cột khóa riêng cho nxt/prv để tránh mơ hồ khi join tự tham chiếu `stops`
  nxt = stops.select(
      F.col("route_id").alias("_n_route"), F.col("route_var_id").alias("_n_var"),
      F.col("stop_order").alias("_nk"),
      F.col("stop_id").alias("next_stop_id"),
      F.col("stop_lat").alias("_nlat"), F.col("stop_lng").alias("_nlng"),
  )
  prv = stops.select(
      F.col("route_id").alias("_p_route"), F.col("route_var_id").alias("_p_var"),
      F.col("stop_order").alias("_pk"),
      F.col("stop_id").alias("_prev_stop_id"),
      F.col("stop_lat").alias("_plat"), F.col("stop_lng").alias("_plng"),
  )
  geo = (
      nearest
      .join(F.broadcast(nxt), (F.col("route_id") == F.col("_n_route"))
            & (F.col("route_var_id") == F.col("_n_var"))
            & (F.col("_nk") == F.col("_k") + 1), "left")
      .join(F.broadcast(prv), (F.col("route_id") == F.col("_p_route"))
            & (F.col("route_var_id") == F.col("_p_var"))
            & (F.col("_pk") == F.col("_k") - 1), "left")
      .withColumn("_d_next", haversine_m("latitude", "longitude", "_nlat", "_nlng"))
      .withColumn("_d_prev", haversine_m("latitude", "longitude", "_plat", "_plng"))
      # Xe nằm giữa (k-1,k) hay (k,k+1)? -> chọn phía có trạm kề gần hơn
      .withColumn(
          "_before_k",
          F.col("_prev_stop_id").isNotNull()
          & (F.col("_d_prev").isNotNull())
          & (F.col("_d_next").isNull() | (F.col("_d_prev") < F.col("_d_next"))),
      )
      .withColumn(
          "segment_from_stop_id",
          F.when(F.col("_before_k"), F.col("_prev_stop_id")).otherwise(F.col("geo_stop_id")),
      )
      .withColumn(
          "segment_to_stop_id",
          F.when(F.col("_before_k"), F.col("geo_stop_id")).otherwise(F.col("next_stop_id")),
      )
      # Xe còn ở TRƯỚC trạm gần nhất (k): trạm kế tiếp chính là trạm k, không phải k+1
      .withColumn(
          "next_stop_id",
          F.when(F.col("_before_k"), F.col("geo_stop_id")).otherwise(F.col("next_stop_id")),
      )
      .withColumn(
          "distance_to_next_stop_m",
          F.when(F.col("_before_k"), F.col("geo_dist_m")).otherwise(F.col("_d_next")),
      )
      .withColumn("geo_at_stop", (F.col("geo_dist_m") < GEOFENCE_RADIUS_M).cast("int"))
      .select(
          *key, "geo_stop_id", "geo_dist_m", "geo_at_stop", "next_stop_id",
          "distance_to_next_stop_m", "segment_from_stop_id", "segment_to_stop_id",
      )
  )
  # left: ping của tuyến không có trong dim_stops vẫn được giữ lại (cột geo = null)
  return df.join(geo, key, "left")


# --------------------------------------------------------------------------
# Parse + dedup + watermark
# --------------------------------------------------------------------------
def parse_kafka(raw: DataFrame) -> DataFrame:
  return (
      raw.select(F.from_json(F.col("value").cast("string"), GPS_RAW_SCHEMA).alias("j"))
      .select("j.*")
  )


def prepare_stream(parsed: DataFrame) -> DataFrame:
  """timestamp -> TimestampType, bỏ ping lỗi, watermark, khử trùng."""
  df = (
      parsed.withColumn("timestamp", F.to_timestamp("timestamp", TS_FORMAT))
      # Cùng quy tắc với clean_gps (batch) để Silver streaming và Silver batch cùng chuẩn
      .filter(
          F.col("timestamp").isNotNull() & F.col("vehicle_id").isNotNull()
          & F.col("trip_id").isNotNull() & F.col("route_id").isNotNull()
          & F.col("route_var_id").isNotNull()
          & F.col("latitude").between(*LAT_RANGE)
          & F.col("longitude").between(*LNG_RANGE)
          & F.col("speed_kmh").between(*SPEED_RANGE)
          & F.col("passenger_load").between(*LOAD_RANGE)
          & (F.col("passengers_boarding") >= 0)
          & (F.col("passengers_alighting") >= 0)
          & F.col("status").isin(VALID_STATUS)
      )
  )
  # Phải có cột event-time trong subset để Spark giải phóng state theo watermark
  return df.withWatermark("timestamp", WATERMARK).dropDuplicates(
      ["vehicle_id", "trip_id", "timestamp"]
  )


# --------------------------------------------------------------------------
# Sinks
# --------------------------------------------------------------------------
def upsert_live_bus_status(batch_df: DataFrame):
  """UPSERT vị trí mới nhất của từng xe vào PostgreSQL (INSERT ... ON CONFLICT)."""
  import psycopg2
  from psycopg2.extras import execute_values

  w = Window.partitionBy("vehicle_id").orderBy(F.col("timestamp").desc())
  latest = (
      batch_df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
      .select(*LIVE_COLS)
  )
  rows = [
      (r.vehicle_id, r.trip_id, r.route_id, r.route_no, r.route_var_id,
       r.latitude, r.longitude, r.speed_kmh, r.heading, r.status,
       r.stop_id, r.passengers_boarding, r.passengers_alighting,
       r.passenger_load, r.timestamp)
      for r in latest.collect()  # tối đa 1 dòng/xe -> nhỏ
  ]
  if not rows:
    return
  sql = """
    INSERT INTO live_bus_status
      (vehicle_id, trip_id, route_id, route_no, route_var_id, latitude, longitude,
       speed_kmh, heading, status, stop_id, passengers_boarding, passengers_alighting,
       passenger_load, timestamp)
    VALUES %s
    ON CONFLICT (vehicle_id) DO UPDATE SET
      trip_id=EXCLUDED.trip_id, route_id=EXCLUDED.route_id, route_no=EXCLUDED.route_no,
      route_var_id=EXCLUDED.route_var_id, latitude=EXCLUDED.latitude,
      longitude=EXCLUDED.longitude, speed_kmh=EXCLUDED.speed_kmh,
      heading=EXCLUDED.heading, status=EXCLUDED.status, stop_id=EXCLUDED.stop_id,
      passengers_boarding=EXCLUDED.passengers_boarding,
      passengers_alighting=EXCLUDED.passengers_alighting,
      passenger_load=EXCLUDED.passenger_load, timestamp=EXCLUDED.timestamp,
      updated_at=CURRENT_TIMESTAMP
    WHERE live_bus_status.timestamp <= EXCLUDED.timestamp
  """
  conn = psycopg2.connect(
      host=config.POSTGRES_HOST, port=config.POSTGRES_PORT, dbname=config.POSTGRES_DB,
      user=config.POSTGRES_USER, password=config.POSTGRES_PASSWORD,
  )
  try:
    with conn, conn.cursor() as cur:
      execute_values(cur, sql, rows)
  finally:
    conn.close()


def make_batch_handler(dim_stops, live_gps_path, write_postgres):
  # Nếu đặt STREAM_METRICS_FILE: ghi 1 dòng JSON/micro-batch để đo throughput & độ trễ.
  metrics_file = os.getenv("STREAM_METRICS_FILE")

  def handle(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
      return
    t0 = time.perf_counter()
    batch_df = batch_df.persist()
    n_rows = batch_df.count()
    # Độ trễ chờ: từ lúc sự kiện sinh ra (timestamp) đến lúc micro-batch bắt đầu xử lý
    wait = batch_df.agg(
        F.avg(F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("timestamp")).alias("avg_w"),
        F.max(F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("timestamp")).alias("max_w"),
    ).first()
    enriched = enrich_geofence(batch_df, dim_stops)
    enriched.write.mode("append").parquet(live_gps_path)       # Sink 2: Silver
    if write_postgres:
      upsert_live_bus_status(batch_df)                          # Sink 1: Postgres
    seconds = time.perf_counter() - t0
    print(f"[batch {batch_id}] {n_rows:,} ping trong {seconds:.2f}s")
    if metrics_file:
      os.makedirs(os.path.dirname(metrics_file) or ".", exist_ok=True)
      with open(metrics_file, "a") as f:
        f.write(json.dumps({
            "ts_epoch": time.time(), "batch_id": batch_id, "rows": n_rows,
            "process_seconds": seconds,
            "avg_wait_s": float(wait["avg_w"] or 0), "max_wait_s": float(wait["max_w"] or 0),
        }) + "\n")
    batch_df.unpersist()
  return handle


def run_streaming_pipeline(
    source="kafka", input_dir=None, once=False, write_postgres=True, checkpoint_dir=None,
    enable_window=True,
):
  """Hàm chính khởi chạy luồng PySpark Structured Streaming."""
  print("[*] Đang khởi chạy luồng Spark Streaming Geofencing...")
  spark = config.get_spark_session(
      "SmartBus-StreamingGeofencing",
      with_kafka=(source == "kafka"), with_postgres=False, shuffle_partitions=8,
  )
  ckpt = checkpoint_dir or os.path.join("data", "checkpoints")
  live_gps_path = config.layer_path("silver", "live_gps")
  speed_path = config.layer_path("silver", "route_speed_window")
  dim_stops = load_dim_stops(spark)

  # Query B đọc live_gps như một stream file nên thư mục phải tồn tại ngay từ đầu,
  # kể cả khi Query A chưa kịp ghi batch nào -> tạo sẵn bằng DataFrame rỗng đúng schema.
  spark.createDataFrame([], LIVE_GPS_SCHEMA).write.mode("append").parquet(live_gps_path)

  if source == "kafka":
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", config.KAFKA_TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = parse_kafka(raw)
  else:  # json_dir: test offline, mỗi file là các dòng JSON cùng schema Kafka
    parsed = spark.readStream.schema(GPS_RAW_SCHEMA).json(input_dir)

  stream = prepare_stream(parsed)
  trigger = {"availableNow": True} if once else {"processingTime": "5 seconds"}

  qa = (
      stream.writeStream.foreachBatch(
          make_batch_handler(dim_stops, live_gps_path, write_postgres)
      )
      .option("checkpointLocation", os.path.join(ckpt, "geofence"))
      .trigger(**trigger).start()
  )

  if once:
    qa.awaitTermination()   # Query A phải ghi xong live_gps trước khi B đọc

  if not enable_window:   # chỉ chạy Query A (dùng khi đo thông lượng pipeline chính)
    qa.awaitTermination()
    spark.stop()
    return

  # ---- Query B: sliding window 5 phút / trượt 1 phút trên đoạn tuyến ----
  live = spark.readStream.schema(LIVE_GPS_SCHEMA).parquet(live_gps_path)
  windowed = (
      # Bỏ ping AT_STOP (tốc độ ~0) để không kéo thấp tốc độ trung bình của đoạn tuyến
      live.filter(F.col("segment_from_stop_id").isNotNull() & (F.col("status") != "AT_STOP"))
      .withWatermark("timestamp", WATERMARK)
      .groupBy(
          F.window("timestamp", WINDOW_DURATION, WINDOW_SLIDE),
          "route_id", "route_var_id", "segment_from_stop_id", "segment_to_stop_id",
      )
      .agg(
          F.avg("speed_kmh").alias("avg_speed_kmh"),
          F.min("speed_kmh").alias("min_speed_kmh"),
          F.approx_count_distinct("vehicle_id").alias("n_vehicles"),
          F.count("*").alias("n_pings"),
      )
      .select(
          F.col("window.start").alias("window_start"),
          F.col("window.end").alias("window_end"),
          "route_id", "route_var_id", "segment_from_stop_id", "segment_to_stop_id",
          "avg_speed_kmh", "min_speed_kmh", "n_vehicles", "n_pings",
      )
  )
  qb = (
      windowed.writeStream.outputMode("append").format("parquet")
      .option("path", speed_path)
      .option("checkpointLocation", os.path.join(ckpt, "route_speed_window"))
      .trigger(**trigger).start()
  )

  if once:
    qb.awaitTermination()
    spark.stop()
  else:
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
  parser = argparse.ArgumentParser(description="Spark Streaming Geofencing")
  parser.add_argument("--source", choices=["kafka", "json_dir"], default="kafka")
  parser.add_argument("--input-dir", default=None, help="Thư mục JSON (source=json_dir)")
  parser.add_argument("--once", action="store_true", help="Chạy hết dữ liệu hiện có rồi dừng")
  parser.add_argument("--no-postgres", action="store_true")
  parser.add_argument("--checkpoint-dir", default=None)
  parser.add_argument("--no-window", action="store_true",
                      help="Tắt Query B (sliding window), chỉ chạy geofencing + sink")
  args = parser.parse_args()
  run_streaming_pipeline(
      args.source, args.input_dir, args.once, not args.no_postgres, args.checkpoint_dir,
      enable_window=not args.no_window,
  )
