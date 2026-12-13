"""Unit tests cho các hàm thuần của Spark job (chạy SparkSession local, không cần MinIO/Kafka)."""

import os
from datetime import datetime

import pytest

os.environ.setdefault("STORAGE_MODE", "local")
pyspark = pytest.importorskip("pyspark")

from src.processing import config  # noqa: E402
from src.processing.batch.create_feature_store import (  # noqa: E402
    build_passenger_features,
    build_stop_visits,
    haversine_m,
    add_stop_geo_order,
    load_dim_route_info,
)
from src.processing.batch.spark_batch_etl import clean_gps  # noqa: E402
from src.processing.schemas import GPS_RAW_SCHEMA  # noqa: E402


@pytest.fixture(scope="module")
def spark():
  s = config.get_spark_session("pytest-spark", shuffle_partitions=2)
  yield s
  s.stop()


def _row(ts="2026-10-01 07:00:00", vid="V1", trip="T1", lat=10.77, lng=106.7,
         speed=20.0, status="MOVING", stop_id=-1, board=0, alight=0, load=5):
  return (ts, vid, trip, 1, "01", 1, lat, lng, speed, 90.0, status,
          stop_id, board, alight, load)


def test_clean_gps_drops_invalid_and_duplicates(spark):
  rows = [
      _row(),                                  # hợp lệ
      _row(),                                  # trùng hoàn toàn
      _row(ts="2026-10-01 07:00:05", lat=99.0),     # lat ngoài vùng
      _row(ts="2026-10-01 07:00:10", speed=150.0),  # tốc độ vô lý
      _row(ts="2026-10-01 07:00:15", load=500),     # tải vô lý
      _row(ts="not-a-date"),                        # timestamp lỗi
  ]
  out = clean_gps(spark.createDataFrame(rows, GPS_RAW_SCHEMA)).collect()
  assert len(out) == 1
  r = out[0]
  assert r["date"].isoformat() == "2026-10-01" and r["hour"] == 7
  assert r["day_of_week"] == 5  # Thứ Năm (Spark: 1=CN)


def test_same_vehicle_two_trips_same_timestamp_is_kept(spark):
  rows = [_row(trip="T1"), _row(trip="T2")]  # cùng xe, cùng giờ, khác chuyến
  out = clean_gps(spark.createDataFrame(rows, GPS_RAW_SCHEMA))
  assert out.count() == 2


def test_stop_visits_do_not_multiply_passengers(spark):
  # 4 ping AT_STOP cùng lặp boarding=10 -> phải tính 1 lần dừng = 10 khách (không phải 40)
  rows = [
      _row(ts=f"2026-10-01 07:00:{s:02d}", status="AT_STOP", stop_id=111,
           board=10, alight=2, load=8, speed=0.0)
      for s in (0, 5, 10, 15)
  ]
  silver = clean_gps(spark.createDataFrame(rows, GPS_RAW_SCHEMA))
  visits = build_stop_visits(silver)
  v = visits.collect()
  assert len(v) == 1
  assert v[0]["boarding"] == 10 and v[0]["alighting"] == 2
  assert v[0]["n_pings"] == 4
  assert v[0]["dwell_seconds"] == 20  # 15s giữa ping đầu-cuối + 5s ping cuối

  dim = spark.createDataFrame(
      [(111, 1, 1, 3, "Nhà chờ", "Quận 1", 10.77, 106.7, 4)],
      "stop_id int, route_id int, route_var_id int, stop_order int, stop_type string,"
      " zone string, stop_lat double, stop_lng double, route_count int",
  )
  p = build_passenger_features(visits, dim).collect()
  assert len(p) == 1 and p[0]["sum_boarding"] == 10 and p[0]["stop_type"] == "Nhà chờ"


def test_haversine_matches_python_reference(spark):
  # Nhà thờ Đức Bà <-> Chợ Bến Thành ~815 m (giống test của simulator)
  df = spark.createDataFrame([(10.779785, 106.699018, 10.772545, 106.698006)],
                             "a double, b double, c double, d double")
  d = df.select(haversine_m("a", "b", "c", "d").alias("d")).first()["d"]
  assert 750 < d < 880


def test_load_dim_route_info_keeps_route_no_and_outbound(spark):
  info = load_dim_route_info(spark)
  assert info.count() == 340                      # 1 dòng / biến thể tuyến
  r = info.filter("route_id = 1 AND route_var_id = 2").first()
  assert r["route_no"] == "01"                    # không bị đọc thành số 1
  assert r["is_outbound"] == 0                    # "Lượt về" (Outbound = False)
  assert r["route_var_running_time_min"] == 40
  assert info.filter("route_id = 1 AND route_var_id = 1").first()["is_outbound"] == 1


def test_passenger_features_join_route_info_without_duplicating_rows(spark):
  rows = [_row(ts=f"2026-10-01 07:00:{s:02d}", status="AT_STOP", stop_id=111,
               board=10, alight=2, load=8, speed=0.0) for s in (0, 5)]
  visits = build_stop_visits(clean_gps(spark.createDataFrame(rows, GPS_RAW_SCHEMA)))
  dim_stops = spark.createDataFrame(
      [(111, 1, 1, 3, "Nhà chờ", "Quận 1", 10.77, 106.7, 4)],
      "stop_id int, route_id int, route_var_id int, stop_order int, stop_type string,"
      " zone string, stop_lat double, stop_lng double, route_count int")
  out = build_passenger_features(visits, dim_stops, load_dim_route_info(spark)).collect()
  assert len(out) == 1                            # join không nhân đôi bản ghi
  assert out[0]["route_no"] == "01" and out[0]["route_var_running_time_min"] == 40
  assert out[0]["sum_boarding"] == 10


def test_rush_hour_flag_follows_simulator_definition(spark):
  # 7:30 và 8:45 trong cùng "giờ" khác nhau: 7:00-8:30 là cao điểm, 8:45 thì không
  rows = [
      _row(ts="2026-10-01 07:30:00", trip="T1", status="AT_STOP", stop_id=1, board=1, load=1, speed=0.0),
      _row(ts="2026-10-01 08:45:00", trip="T2", status="AT_STOP", stop_id=1, board=1, load=1, speed=0.0),
      _row(ts="2026-10-01 16:45:00", trip="T3", status="AT_STOP", stop_id=1, board=1, load=1, speed=0.0),
  ]
  v = {r["trip_id"]: r["is_rush_hour"] for r in
       build_stop_visits(clean_gps(spark.createDataFrame(rows, GPS_RAW_SCHEMA))).collect()}
  assert v == {"T1": 1, "T2": 0, "T3": 1}


def test_passenger_load_before_is_previous_stop_load_after(spark):
  rows = [
      _row(ts="2026-10-01 10:00:00", status="AT_STOP", stop_id=1, board=10, alight=0, load=10, speed=0.0),
      _row(ts="2026-10-01 10:02:00", status="AT_STOP", stop_id=2, board=2, alight=3, load=9, speed=0.0),
      _row(ts="2026-10-01 10:04:00", status="AT_STOP", stop_id=3, board=1, alight=1, load=9, speed=0.0),
  ]
  v = {r["stop_id"]: r["passenger_load_before"] for r in
       build_stop_visits(clean_gps(spark.createDataFrame(rows, GPS_RAW_SCHEMA))).collect()}
  assert v == {1: 0, 2: 10, 3: 9}      # trạm đầu = 0; các trạm sau = tải sau của trạm trước


def test_stop_geo_order_follows_geometry_not_label(spark):
  # Lộ trình chạy theo vĩ độ 10.00 -> 10.10. Trạm C ghi nhãn order 2 nhưng nằm giữa A và B.
  paths = spark.createDataFrame(
      [(1, 1, i, 10.0 + i * 0.01, 106.0) for i in range(11)],
      "route_id int, route_var_id int, point_order int, path_lat double, path_lng double")
  stops = spark.createDataFrame(
      [(1, 1, 100, 0, 10.00, 106.0), (1, 1, 200, 1, 10.08, 106.0), (1, 1, 300, 2, 10.04, 106.0)],
      "route_id int, route_var_id int, stop_id int, stop_order int, stop_lat double, stop_lng double")
  out = {r["stop_id"]: r["stop_geo_order"] for r in add_stop_geo_order(stops, paths).collect()}
  assert out == {100: 0, 300: 1, 200: 2}   # A, C, B theo vị trí thật


def test_stop_geo_order_uses_first_pass_when_route_returns_near_stop(spark):
  # Lộ trình đi từ 10.00 lên 10.05 rồi quay lại 10.00: trạm X ở 10.02 được đi qua 2 lần.
  pts = [10.00 + i * 0.01 for i in range(6)] + [10.04 - i * 0.01 for i in range(5)]
  paths = spark.createDataFrame(
      [(1, 1, i, lat, 106.0) for i, lat in enumerate(pts)],
      "route_id int, route_var_id int, point_order int, path_lat double, path_lng double")
  stops = spark.createDataFrame(
      [(1, 1, 1, 0, 10.00, 106.0), (1, 1, 2, 1, 10.02, 106.0), (1, 1, 3, 2, 10.05, 106.0)],
      "route_id int, route_var_id int, stop_id int, stop_order int, stop_lat double, stop_lng double")
  out = {r["stop_id"]: r["stop_geo_order"] for r in add_stop_geo_order(stops, paths).collect()}
  assert out == {1: 0, 2: 1, 3: 2}      # X xếp ở lượt đi đầu tiên, không bị đẩy ra sau trạm cuối


def test_stop_geo_order_keeps_first_visited_duplicate_stop_id(spark):
  paths = spark.createDataFrame(
      [(1, 1, i, 10.0 + i * 0.01, 106.0) for i in range(11)],
      "route_id int, route_var_id int, point_order int, path_lat double, path_lng double")
  # StopId 7 xuất hiện 2 lần (nhãn 5 ở vĩ độ 10.08, nhãn 9 ở vĩ độ 10.02): lần ở 10.02 được đi qua trước
  stops = spark.createDataFrame(
      [(1, 1, 7, 5, 10.08, 106.0), (1, 1, 7, 9, 10.02, 106.0), (1, 1, 8, 6, 10.05, 106.0)],
      "route_id int, route_var_id int, stop_id int, stop_order int, stop_lat double, stop_lng double")
  out = {r["stop_id"]: (r["stop_order"], r["stop_geo_order"]) for r in add_stop_geo_order(stops, paths).collect()}
  assert out == {7: (9, 0), 8: (6, 1)}


# ---------------- Streaming geofencing: next_stop / distance_to_next_stop ----------------
def _geofence_fixture(spark):
  from src.processing.streaming.spark_streaming_geofencing import enrich_geofence
  # 3 trạm thẳng hàng theo vĩ độ, cách nhau ~1,1 km: A=10.00, B=10.01, C=10.02
  stops = spark.createDataFrame(
      [(1, 1, 100, 0, 10.00, 106.0), (1, 1, 200, 1, 10.01, 106.0), (1, 1, 300, 2, 10.02, 106.0)],
      "route_id int, route_var_id int, stop_id int, stop_order int, stop_lat double, stop_lng double")

  def run(lat):
    ping = spark.createDataFrame(
        [("V1", "T1", datetime(2026, 10, 1, 7, 0, 0), 1, 1, lat, 106.0)],
        "vehicle_id string, trip_id string, timestamp timestamp, route_id int, "
        "route_var_id int, latitude double, longitude double")
    return enrich_geofence(ping, stops).collect()[0]
  return run


def test_geofence_after_nearest_stop_next_is_following_stop(spark):
  run = _geofence_fixture(spark)
  r = run(10.0108)    # đã qua B một chút, gần B nhất, đang đi tới C
  assert r["geo_stop_id"] == 200
  assert (r["segment_from_stop_id"], r["segment_to_stop_id"]) == (200, 300)
  assert r["next_stop_id"] == 300
  assert 800 < r["distance_to_next_stop_m"] < 1100      # khoảng cách tới C


def test_geofence_before_nearest_stop_next_is_nearest_stop(spark):
  run = _geofence_fixture(spark)
  r = run(10.0092)    # chưa tới B, đang ở giữa A và B
  assert r["geo_stop_id"] == 200
  assert (r["segment_from_stop_id"], r["segment_to_stop_id"]) == (100, 200)
  assert r["next_stop_id"] == 200                        # trạm kế tiếp là B, không phải C
  assert r["distance_to_next_stop_m"] == pytest.approx(r["geo_dist_m"])
  assert r["distance_to_next_stop_m"] < 150


def test_geofence_uses_geometric_order_not_source_label(spark):
  from src.processing.streaming.spark_streaming_geofencing import enrich_geofence
  # Nhãn nguồn: A=0, B=1, C=2 nhưng hình học: A(10.00) -> C(10.04) -> B(10.08)
  stops = spark.createDataFrame(
      [(1, 1, 100, 0, 0, 10.00, 106.0), (1, 1, 200, 1, 2, 10.08, 106.0),
       (1, 1, 300, 2, 1, 10.04, 106.0)],
      "route_id int, route_var_id int, stop_id int, stop_order int, stop_geo_order int, "
      "stop_lat double, stop_lng double")
  ping = spark.createDataFrame(
      [("V1", "T1", datetime(2026, 10, 1, 7, 0, 0), 1, 1, 10.0008, 106.0)],
      "vehicle_id string, trip_id string, timestamp timestamp, route_id int, "
      "route_var_id int, latitude double, longitude double")
  r = enrich_geofence(ping, stops).collect()[0]
  assert r["geo_stop_id"] == 100
  assert r["next_stop_id"] == 300                       # C theo hình học, không phải B theo nhãn
  assert (r["segment_from_stop_id"], r["segment_to_stop_id"]) == (100, 300)


def test_prepare_stream_applies_same_rules_as_batch_clean(spark):
  from src.processing.streaming.spark_streaming_geofencing import prepare_stream
  ok = _row(ts="2026-10-01 07:00:00")
  bad = [
      _row(ts="2026-10-01 07:00:05", trip=None),                   # thiếu trip_id
      _row(ts="2026-10-01 07:00:10", status="WEIRD"),              # status lạ
      _row(ts="2026-10-01 07:00:15", load=500),                    # tải ngoài khoảng
      _row(ts="2026-10-01 07:00:20", board=-1),                    # khách lên âm
  ]
  df = spark.createDataFrame([ok] + bad, GPS_RAW_SCHEMA)
  out = prepare_stream(df).collect()
  assert len(out) == 1 and out[0]["vehicle_id"] == "V1"
