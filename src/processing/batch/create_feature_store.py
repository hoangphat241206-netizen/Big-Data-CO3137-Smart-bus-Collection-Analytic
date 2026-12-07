"""PySpark Feature Store Creator: Tổng hợp tầng Gold phục vụ huấn luyện AI.

Dành cho: Nhật (Data Engineer 2)

Input:
  - Silver: <silver>/fact_bus_gps/ (Parquet)
  - Master: dim_stops.csv, dim_routes.csv, dim_route_vars.csv (broadcast join)
Output (khớp kế hoạch tuần 4):
  - <silver>/stop_visits/                          (trung gian: 1 dòng = 1 lần xe dừng 1 trạm)
  - <gold>/features/gold_stop_passenger_features/  (đặc trưng khách lên/xuống theo trạm-giờ)
  - <gold>/features/gold_segment_travel_time/      (thời gian di chuyển giữa 2 trạm liên tiếp)

LƯU Ý QUAN TRỌNG: simulator lặp lại passengers_boarding/alighting trên MỌI ping AT_STOP
của cùng một lần dừng (trung bình ~4 ping). Cộng trực tiếp sẽ phóng đại số khách ~5 lần,
nên phải gom về "lần dừng" (trip_id, stop_id) trước khi tổng hợp.

Chạy:
  python -m src.processing.batch.create_feature_store
"""

import argparse
import os
import time

from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.functions import broadcast as _spark_broadcast

from src.processing import config

PING_INTERVAL_SECONDS = 5  # khớp bus_gps_simulator.PING_INTERVAL_SECONDS
GEOFENCE_RADIUS_M = 30.0   # bán kính geofencing của bộ mô phỏng

# Núm vặn cho benchmark (mặc định = cấu hình tối ưu đang dùng)
USE_BROADCAST = os.getenv("USE_BROADCAST", "1") == "1"   # 0 = tắt broadcast hint
CACHE_SILVER = os.getenv("CACHE_SILVER", "0") == "1"      # 1 = persist Silver (đọc 2 lần)


def _bc(df):
  """Broadcast dim nhỏ khi USE_BROADCAST=1; ngược lại để Spark tự chọn (sort-merge)."""
  return _spark_broadcast(df) if USE_BROADCAST else df


# --------------------------------------------------------------------------
# Dimension: dim_stops đã khử trùng, dùng để broadcast
# --------------------------------------------------------------------------
def load_dim_stops(spark, master_dir=None) -> DataFrame:
  """Đọc dim_stops.csv, chuẩn hóa tên cột, khử trùng theo (route, var, stop)."""
  master_dir = master_dir or config.MASTER_DIR
  df = (
      spark.read.option("header", "true")
      .option("inferSchema", "true")
      .option("encoding", "UTF-8")
      .csv(os.path.join(master_dir, "dim_stops.csv"))
  )
  # File CSV có BOM (utf-8-sig) -> cột đầu có thể mang ký tự \ufeff
  df = df.toDF(*[c.replace("\ufeff", "") for c in df.columns])

  df = (
      df.select(
          F.col("StopId").alias("stop_id"),
          F.col("RouteId").alias("route_id"),
          F.col("RouteVarId").alias("route_var_id"),
          F.col("StopOrder").alias("stop_order"),
          F.col("StopType").alias("stop_type"),
          F.col("Zone").alias("zone"),
          F.col("Lat").alias("stop_lat"),
          F.col("Lng").alias("stop_lng"),
          # Số tuyến đi qua trạm: cột Routes dạng "01, 53, 56, 88"
          F.size(F.split(F.coalesce(F.col("Routes"), F.lit("")), r",\s*")).alias("route_count"),
      )
  )
  # 29 trạm xuất hiện >1 lần trong cùng biến thể: add_stop_geo_order giữ lần được đi qua TRƯỚC
  # trên lộ trình (bộ mô phỏng chỉ ghi nhận lần đầu vì visited_stops lưu theo StopId).
  # Nhãn StopOrder của nguồn có thể không khớp hình học (vd trạm 9464 ghi order 40 nhưng nằm
  # giữa order 37 và 38) -> thêm thứ tự theo vị trí thật trên lộ trình.
  return add_stop_geo_order(df, load_dim_paths(spark, master_dir))


def load_dim_paths(spark, master_dir=None) -> DataFrame:
  """Điểm lộ trình (route_id, route_var_id, point_order, lat, lng)."""
  master_dir = master_dir or config.MASTER_DIR
  df = (
      spark.read.option("header", "true").option("encoding", "UTF-8")
      .csv(os.path.join(master_dir, "dim_paths.csv"))
  )
  df = df.toDF(*[c.replace("\ufeff", "") for c in df.columns])
  return df.select(
      F.col("RouteId").cast("int").alias("route_id"),
      F.col("RouteVarId").cast("int").alias("route_var_id"),
      F.col("PointOrder").cast("int").alias("point_order"),
      F.col("Lat").cast("double").alias("path_lat"),
      F.col("Lng").cast("double").alias("path_lng"),
  )


def add_stop_geo_order(stops: DataFrame, paths: DataFrame) -> DataFrame:
  """Thêm `stop_geo_order` (0, 1, 2, ...): thứ tự trạm theo vị trí thật trên lộ trình.

  Mỗi trạm được gán vào điểm lộ trình gần nhất (cùng route_id, route_var_id), rồi xếp hạng
  trong từng biến thể theo vị trí đó. Mỗi biến thể chỉ có vài chục trạm x vài trăm điểm nên
  phép ghép chéo theo biến thể rất nhẹ. 
  """
  keys = ["route_id", "route_var_id"]
  cand = stops.select(*keys, "stop_id", "stop_order", "stop_lat", "stop_lng").join(paths, keys)
  cand = cand.withColumn("_d", haversine_m("stop_lat", "stop_lng", "path_lat", "path_lng"))
  # Lộ trình quay vòng/đi-về có thể đi gần một trạm hai lần. Bộ mô phỏng (và xe thật) ghi
  # nhận trạm ở LẦN ĐẦU vào bán kính geofence, nên ưu tiên điểm đầu tiên trong bán kính;
  # nếu không có điểm nào trong bán kính thì lấy điểm gần nhất.
  in_radius = F.col("_d") <= GEOFENCE_RADIUS_M
  w = Window.partitionBy(*keys, "stop_id", "stop_order").orderBy(
      F.when(in_radius, 0).otherwise(1),
      F.when(in_radius, F.col("point_order")).otherwise(F.col("_d")),
      "point_order",
  )
  pos = (
      cand.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
      .select(*keys, "stop_id", "stop_order", F.col("point_order").alias("_path_pos"))
  )
  # Cùng StopId xuất hiện nhiều lần trong một biến thể: giữ lần được đi qua trước
  w_first = Window.partitionBy(*keys, "stop_id").orderBy(
      F.col("_path_pos").asc_nulls_last(), "stop_order")
  pos = pos.withColumn("_rk", F.row_number().over(w_first)).filter("_rk = 1").drop("_rk")
  ranked = stops.join(pos, keys + ["stop_id", "stop_order"], "inner")
  w2 = Window.partitionBy(*keys).orderBy(F.col("_path_pos").asc_nulls_last(), "stop_order")
  return ranked.withColumn("stop_geo_order", F.row_number().over(w2) - 1).drop("_path_pos")


ROUTE_INFO_COLS = [
    "route_no", "route_name", "is_outbound", "route_var_distance_m",
    "route_var_running_time_min", "start_stop_name", "end_stop_name",
]


def load_dim_route_info(spark, master_dir=None) -> DataFrame:
  """Gộp dim_routes + dim_route_vars thành 1 bảng nhỏ khóa (route_id, route_var_id) để broadcast.

  Đọc toàn bộ cột dạng chuỗi rồi ép kiểu thủ công: nếu để Spark tự suy kiểu thì RouteNo
  "01" bị đọc thành số 1 (mất số 0 đứng đầu).
  """
  master_dir = master_dir or config.MASTER_DIR

  def _read(name):
    df = (
        spark.read.option("header", "true").option("encoding", "UTF-8")
        .csv(os.path.join(master_dir, name))
    )
    return df.toDF(*[c.replace("\ufeff", "") for c in df.columns])

  routes = _read("dim_routes.csv").select(
      F.col("RouteId").cast("int").alias("route_id"),
      F.col("RouteNo").alias("route_no"),
      F.col("RouteName").alias("route_name"),
  )
  route_vars = _read("dim_route_vars.csv").select(
      F.col("RouteId").cast("int").alias("route_id"),
      F.col("RouteVarId").cast("int").alias("route_var_id"),
      (F.lower(F.col("Outbound")) == "true").cast("int").alias("is_outbound"),
      F.col("Distance").cast("double").alias("route_var_distance_m"),
      F.col("RunningTime").cast("int").alias("route_var_running_time_min"),
      F.col("StartStop").alias("start_stop_name"),
      F.col("EndStop").alias("end_stop_name"),
  )
  return route_vars.join(routes, "route_id", "left")


def haversine_m(lat1, lon1, lat2, lon2):
  """Khoảng cách Haversine (mét) bằng biểu thức Spark SQL thuần (không UDF -> nhanh)."""
  r = 6371000.0
  lat1, lon1, lat2, lon2 = (F.col(c) if isinstance(c, str) else c for c in (lat1, lon1, lat2, lon2))
  phi1, phi2 = F.radians(lat1), F.radians(lat2)
  dphi = F.radians(lat2 - lat1)
  dlmb = F.radians(lon2 - lon1)
  a = F.pow(F.sin(dphi / 2), 2) + F.cos(phi1) * F.cos(phi2) * F.pow(F.sin(dlmb / 2), 2)
  return F.lit(2 * r) * F.asin(F.sqrt(a))


# --------------------------------------------------------------------------
# Bước 1: gom ping -> lần dừng trạm (stop visit)
# --------------------------------------------------------------------------
def build_stop_visits(silver: DataFrame) -> DataFrame:
  """Mỗi dòng = 1 lần xe dừng tại 1 trạm: giờ đến, giờ rời, dwell time, khách lên/xuống."""
  at_stop = silver.filter((F.col("status") == "AT_STOP") & (F.col("stop_id") > 0))
  visits = at_stop.groupBy(
      "trip_id", "vehicle_id", "route_id", "route_var_id", "stop_id"
  ).agg(
      F.min("timestamp").alias("arrival_ts"),
      F.max("timestamp").alias("last_stop_ping_ts"),
      F.count("*").alias("n_pings"),
      # Các giá trị này lặp lại trên mọi ping của lần dừng -> lấy 1 lần
      F.first("passengers_boarding").alias("boarding"),
      F.first("passengers_alighting").alias("alighting"),
      F.first("passenger_load").alias("passenger_load_after"),
  )
  return (
      visits.withColumn(
          "departure_ts",
          F.col("last_stop_ping_ts") + F.expr(f"INTERVAL {PING_INTERVAL_SECONDS} SECONDS"),
      )
      .withColumn(
          "dwell_seconds",
          F.unix_timestamp("departure_ts") - F.unix_timestamp("arrival_ts"),
      )
      .drop("last_stop_ping_ts")
      .withColumn("date", F.to_date("arrival_ts"))
      .withColumn("hour", F.hour("arrival_ts"))
      .withColumn("day_of_week", F.dayofweek("arrival_ts"))
      .withColumn("is_rush_hour", _is_rush_hour("arrival_ts").cast("int"))
      # Số khách trên xe TRƯỚC khi tới trạm = tải sau khi rời trạm trước trong cùng chuyến.
      # Trạm đầu tiên của chuyến: xe xuất phát rỗng nên là 0 (đúng với bộ mô phỏng).
      .withColumn(
          "passenger_load_before",
          F.coalesce(
              F.lag("passenger_load_after").over(
                  Window.partitionBy("trip_id").orderBy("arrival_ts")),
              F.lit(0),
          ),
      )
  )


def _is_rush_hour(ts_col):
  t = F.hour(ts_col) + F.minute(ts_col) / 60.0
  return ((t >= 7.0) & (t <= 8.5)) | ((t >= 16.5) & (t <= 18.5))


# --------------------------------------------------------------------------
# Gold 1: đặc trưng khách lên/xuống theo (trạm, tuyến, giờ)
# --------------------------------------------------------------------------
def build_passenger_features(
    visits: DataFrame, dim_stops: DataFrame, dim_routes: DataFrame = None
) -> DataFrame:
  agg = visits.groupBy(
      "stop_id", "route_id", "route_var_id", "date", "hour", "day_of_week"
  ).agg(
      F.sum("boarding").alias("sum_boarding"),
      F.sum("alighting").alias("sum_alighting"),
      F.avg("boarding").alias("avg_boarding_per_visit"),
      F.avg("alighting").alias("avg_alighting_per_visit"),
      F.avg("passenger_load_after").alias("avg_passenger_load"),
      F.avg("passenger_load_before").alias("avg_load_before"),
      F.avg("dwell_seconds").alias("avg_dwell_seconds"),
      F.avg("is_rush_hour").alias("rush_share"),
      F.count("*").alias("n_visits"),
  )
  feats = agg.join(
      _bc(dim_stops.select(
          "stop_id", "route_id", "route_var_id",
          "stop_order", "stop_type", "zone", "route_count",
          *[c for c in ["stop_geo_order"] if c in dim_stops.columns],
      )),
      on=["stop_id", "route_id", "route_var_id"],
      how="left",
  )
  if dim_routes is not None:
    feats = feats.join(_bc(dim_routes), ["route_id", "route_var_id"], "left")
  # Giờ cao điểm là 7:00-8:30 và 16:30-18:30 nên một "giờ nguyên" có thể chỉ cao điểm một phần;
  # rush_share = tỉ lệ lần dừng trong giờ đó nằm trong khung cao điểm, is_rush_hour = rush_share >= 0.5.
  return feats.withColumn("is_rush_hour", (F.col("rush_share") >= 0.5).cast("int"))


# --------------------------------------------------------------------------
# Gold 2: thời gian di chuyển giữa 2 trạm liên tiếp (segment travel time)
# --------------------------------------------------------------------------
def build_segment_travel_time(
    silver: DataFrame, visits: DataFrame, dim_stops: DataFrame, dim_routes: DataFrame = None
) -> DataFrame:
  # (a) Cặp trạm liên tiếp trong cùng chuyến
  w = Window.partitionBy("trip_id").orderBy("arrival_ts")
  seg = (
      visits.withColumn("next_stop_id", F.lead("stop_id").over(w))
      .withColumn("next_arrival_ts", F.lead("arrival_ts").over(w))
      .filter(F.col("next_stop_id").isNotNull())
      .withColumn(
          "travel_seconds",
          F.unix_timestamp("next_arrival_ts") - F.unix_timestamp("departure_ts"),
      )
      .filter(F.col("travel_seconds") > 0)
  )

  # (b) Tốc độ trung bình các ping đang chạy giữa 2 trạm: gán mỗi ping vào
  # trạm gần nhất đã đi qua (forward-fill stop_id trong từng chuyến).
  wp = (
      Window.partitionBy("trip_id").orderBy("timestamp")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)
  )
  moving = (
      silver.withColumn(
          "from_stop_id",
          F.last(F.when(F.col("stop_id") > 0, F.col("stop_id")), ignorenulls=True).over(wp),
      )
      .filter((F.col("status") != "AT_STOP") & F.col("from_stop_id").isNotNull())
      .groupBy("trip_id", "from_stop_id")
      .agg(
          F.avg("speed_kmh").alias("avg_speed_kmh"),
          F.min("speed_kmh").alias("min_speed_kmh"),
          F.avg((F.col("status") == "CONGESTED").cast("double")).alias("congested_ratio"),
      )
  )
  seg = seg.join(
      moving,
      (seg["trip_id"] == moving["trip_id"]) & (seg["stop_id"] == moving["from_stop_id"]),
      "left",
  ).drop(moving["trip_id"]).drop("from_stop_id")

  # (c) Thuộc tính không gian của trạm đi và trạm đến (broadcast dim_stops)
  src = dim_stops.select(
      F.col("stop_id").alias("stop_id"),
      "route_id", "route_var_id",
      F.col("stop_order").alias("from_stop_order"),
      *[F.col("stop_geo_order").alias("from_stop_geo_order")
        for _ in [0] if "stop_geo_order" in dim_stops.columns],
      F.col("stop_type").alias("from_stop_type"),
      F.col("zone").alias("zone"),
      F.col("stop_lat").alias("from_lat"),
      F.col("stop_lng").alias("from_lng"),
  )
  dst = dim_stops.select(
      F.col("stop_id").alias("next_stop_id"),
      "route_id", "route_var_id",
      F.col("stop_order").alias("to_stop_order"),
      *[F.col("stop_geo_order").alias("to_stop_geo_order")
        for _ in [0] if "stop_geo_order" in dim_stops.columns],
      F.col("stop_lat").alias("to_lat"),
      F.col("stop_lng").alias("to_lng"),
  )
  seg = (
      seg.join(_bc(src), ["stop_id", "route_id", "route_var_id"], "left")
      .join(_bc(dst), ["next_stop_id", "route_id", "route_var_id"], "left")
  )

  if dim_routes is not None:
    seg = seg.join(_bc(dim_routes), ["route_id", "route_var_id"], "left")

  return (
      seg.withColumnRenamed("stop_id", "from_stop_id")
      .withColumn("distance_m", haversine_m("from_lat", "from_lng", "to_lat", "to_lng"))
      # Số trạm bị bỏ sót giữa hai lần dừng liên tiếp, tính theo thứ tự hình học (không dùng
      # nhãn StopOrder của nguồn vì có trạm bị gán thứ tự lệch, gây giá trị âm).
      .withColumn(
          "stops_skipped",
          F.col("to_stop_geo_order" if "to_stop_geo_order" in seg.columns else "to_stop_order")
          - F.col("from_stop_geo_order" if "from_stop_geo_order" in seg.columns else "from_stop_order")
          - 1,
      )
      # 0 nếu thứ tự ghé trạm ngược với thứ tự hình học (xảy ra khi bộ mô phỏng bỏ qua một trạm ở
      # lượt đi qua đầu tiên rồi mới nhận ở lượt sau); distance_m và travel_seconds vẫn đúng.
      .withColumn("is_sequential", (F.col("stops_skipped") >= 0).cast("int"))
      .withColumn("hour", F.hour("departure_ts"))
      .withColumn("day_of_week", F.dayofweek("departure_ts"))
      .withColumn("is_rush_hour", _is_rush_hour("departure_ts").cast("int"))
      .withColumn("date", F.to_date("departure_ts"))
      .select(
          "trip_id", "vehicle_id", "route_id", "route_var_id",
          "from_stop_id", F.col("next_stop_id").alias("to_stop_id"),
          "from_stop_order", "to_stop_order",
          *[c for c in ["from_stop_geo_order", "to_stop_geo_order"] if c in seg.columns],
          "stops_skipped", "is_sequential",
          "from_stop_type", "zone", "distance_m",
          "dwell_seconds", F.col("boarding").alias("boarding_at_from"),
          F.col("alighting").alias("alighting_at_from"),
          F.col("passenger_load_after").alias("passenger_load"),
          "avg_speed_kmh", "min_speed_kmh", "congested_ratio",
          "departure_ts", "next_arrival_ts", "date", "hour", "day_of_week",
          "is_rush_hour",
          *[c for c in ROUTE_INFO_COLS if c in seg.columns],
          "travel_seconds",  # nhãn (target) cho mô hình ETA
      )
  )


# --------------------------------------------------------------------------
def create_feature_store(silver_path=None, gold_dir=None, visits_path=None):
  """Hàm chính tổng hợp bảng đặc trưng tầng Gold."""
  print("[*] Đang tổng hợp Gold Feature Store cho AI...")
  silver_path = silver_path or config.layer_path("silver", "fact_bus_gps")
  visits_path = visits_path or config.layer_path("silver", "stop_visits")
  gold_dir = gold_dir or config.layer_path("gold", "features")

  spark = config.get_spark_session("SmartBus-FeatureStore")
  silver = spark.read.parquet(silver_path)
  if CACHE_SILVER:
    silver = silver.persist()
  dim_stops = load_dim_stops(spark)
  dim_routes = load_dim_route_info(spark)

  # Lưu stop_visits ra Silver: dùng lại cho cả Gold 1 và 2, và để debug
  t = time.perf_counter()
  visits = build_stop_visits(silver)
  visits.repartition("date").write.mode("overwrite").partitionBy("date").parquet(visits_path)
  visits = spark.read.parquet(visits_path)
  n_visits = visits.count()
  print(f"[✓] stop_visits: {n_visits:,} lần dừng trạm -> {visits_path}")
  print(f"[METRIC] visits_seconds={time.perf_counter() - t:.3f}")
  print(f"[METRIC] visits_rows={n_visits}")

  p_path = f"{gold_dir}/gold_stop_passenger_features"
  t = time.perf_counter()
  build_passenger_features(visits, dim_stops, dim_routes).write.mode("overwrite").parquet(p_path)
  print(f"[METRIC] gold_passenger_seconds={time.perf_counter() - t:.3f}")
  print(f"[✓] Gold passenger features -> {p_path}")

  s_path = f"{gold_dir}/gold_segment_travel_time"
  t = time.perf_counter()
  build_segment_travel_time(silver, visits, dim_stops, dim_routes).write.mode("overwrite").parquet(s_path)
  print(f"[METRIC] gold_segment_seconds={time.perf_counter() - t:.3f}")
  print(f"[✓] Gold segment travel time -> {s_path}")

  spark.stop()


if __name__ == "__main__":
  parser = argparse.ArgumentParser(description="Tạo Gold Feature Store")
  parser.add_argument("--silver", default=None)
  parser.add_argument("--gold", default=None)
  parser.add_argument("--visits", default=None)
  args = parser.parse_args()
  create_feature_store(args.silver, args.gold, args.visits)
