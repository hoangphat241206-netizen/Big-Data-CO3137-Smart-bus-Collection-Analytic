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
  assert info.count() == 338                      # 1 dòng / biến thể tuyến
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
