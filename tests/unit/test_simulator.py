"""Unit tests for bus_gps_simulator module."""

from datetime import datetime
import pytest

from src.ingestion import bus_gps_simulator
from src.ingestion.bus_gps_simulator import (
    haversine_m,
    calculate_bearing,
    is_rush_hour,
    simulate_trip_pings,
    make_vehicle_id,
    fleet_size,
    SERVICE_HOURS,
    MAX_TRIP_HOURS,
)


def test_haversine_zero_distance():
  """Kiểm tra khoảng cách giữa hai tọa độ trùng nhau phải bằng 0."""
  lat, lng = 10.775, 106.700
  assert haversine_m(lat, lng, lat, lng) == 0.0


def test_haversine_known_distance():
  """Kiểm tra khoảng cách giữa Nhà thờ Đức Bà và Chợ Bến Thành (~815m)."""
  lat_dmb, lng_dmb = 10.779785, 106.699018
  lat_bt, lng_bt = 10.772545, 106.698006
  dist = haversine_m(lat_dmb, lng_dmb, lat_bt, lng_bt)
  assert 750.0 < dist < 880.0


def test_calculate_bearing():
  """Kiểm tra tính góc hướng (bearing) hợp lệ trong khoảng [0, 360)."""
  # Hướng đi lên phía Bắc (lat tăng, lng giữ nguyên)
  bearing_north = calculate_bearing(10.0, 106.0, 11.0, 106.0)
  assert abs(bearing_north - 0.0) < 1.0 or abs(bearing_north - 360.0) < 1.0

  # Hướng đi sang phía Đông (lat giữ nguyên, lng tăng)
  bearing_east = calculate_bearing(10.0, 106.0, 10.0, 107.0)
  assert abs(bearing_east - 90.0) < 1.0


def test_is_rush_hour():
  """Kiểm tra nhận diện khung giờ cao điểm TP.HCM."""
  # 07:15 sáng -> Giờ cao điểm
  dt_rush_am = datetime(2026, 10, 1, 7, 15, 0)
  assert is_rush_hour(dt_rush_am) is True

  # 12:00 trưa -> Ngoài giờ cao điểm
  dt_noon = datetime(2026, 10, 1, 12, 0, 0)
  assert is_rush_hour(dt_noon) is False

  # 17:30 chiều -> Giờ cao điểm
  dt_rush_pm = datetime(2026, 10, 1, 17, 30, 0)
  assert is_rush_hour(dt_rush_pm) is True

  # 21:00 tối -> Ngoài giờ cao điểm
  dt_night = datetime(2026, 10, 1, 21, 0, 0)
  assert is_rush_hour(dt_night) is False


def test_simulate_trip_pings_contract_and_constraints():
  """Kiểm tra tính toàn vẹn 15 trường và ràng buộc sức chứa hành khách [0, 80]."""
  route_id = 999
  route_no = "99"
  var_id = 1
  vehicle_id = "51B-99001"
  trip_id = "TEST_TRIP_01"
  start_time = datetime(2026, 10, 1, 7, 30, 0)

  # Tạo lộ trình giả lập với 3 điểm
  path_points = [
      {"Lat": 10.770000, "Lng": 106.690000},
      {"Lat": 10.772000, "Lng": 106.692000},
      {"Lat": 10.774000, "Lng": 106.694000},
  ]

  # Đăng ký một trạm dừng giả lập gần điểm thứ 2
  bus_gps_simulator.CACHED_STOPS[(route_id, var_id)] = [{
      "StopId": 99901,
      "StopType": "Nhà chờ",
      "Lat": 10.772010,
      "Lng": 106.692010,
      "StopOrder": 1,
  }]

  expected_fields = {
      "timestamp",
      "vehicle_id",
      "trip_id",
      "route_id",
      "route_no",
      "route_var_id",
      "latitude",
      "longitude",
      "speed_kmh",
      "heading",
      "status",
      "stop_id",
      "passengers_boarding",
      "passengers_alighting",
      "passenger_load",
  }

  pings = list(
      simulate_trip_pings(
          route_id,
          route_no,
          var_id,
          vehicle_id,
          trip_id,
          start_time,
          path_points,
      )
  )

  assert len(pings) > 0

  at_stop_count = 0
  for ping in pings:
    # 1. Kiểm tra Data Contract đủ 15 trường
    assert set(ping.keys()) == expected_fields

    # 2. Ràng buộc sức chứa hành khách không âm và tối đa 80
    assert 0 <= ping["passenger_load"] <= 80

    # 3. Trạng thái AT_STOP
    if ping["status"] == "AT_STOP":
      at_stop_count += 1
      assert ping["stop_id"] == 99901
      assert ping["speed_kmh"] == 0.0
    else:
      # Khi đang di chuyển
      assert ping["status"] in ("MOVING", "CONGESTED")
      assert ping["stop_id"] == -1
      assert ping["passengers_boarding"] == 0
      assert ping["passengers_alighting"] == 0

  # Đảm bảo đã dừng trạm ít nhất một lần
  assert at_stop_count > 0


def test_vehicle_ids_unique_per_route_direction():
  """Mỗi (tuyến, lượt, số xe) cho ra 1 biển số riêng; 2 lượt của cùng tuyến không trùng xe."""
  ids = set()
  for route_id in [1, 10, 99, 100, 101, 438]:
    for var_idx in [1, 2]:
      for b in range(1, 100):
        ids.add(make_vehicle_id(route_id, var_idx, b))
  assert len(ids) == 6 * 2 * 99
  assert all(len(v) <= 20 for v in ids)  # vừa cột VARCHAR(20) của live_bus_status


def test_fleet_never_runs_two_trips_at_once():
  """Với lịch xuất bến của simulator, một xe chỉ được dùng lại sau >= MAX_TRIP_HOURS."""
  for trips in [6, 10, 30, 60]:
    n = fleet_size(trips)
    headway_h = SERVICE_HOURS / trips
    # chuyến k và k+n dùng cùng xe; trừ 5 phút do giờ xuất bến có thêm ngẫu nhiên 0-5 phút
    if trips > n:
      assert n * headway_h - 5 / 60 >= MAX_TRIP_HOURS - 0.1, (trips, n)
