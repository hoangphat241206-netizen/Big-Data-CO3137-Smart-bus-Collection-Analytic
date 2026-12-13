"""Integration tests for Master Data sanity and Ingestion Pipeline."""

import os
import pandas as pd
import pytest

from src.ingestion.bus_gps_simulator import (
    load_grouped_paths,
    load_grouped_stops,
    simulate_trip_pings,
)

MASTER_DIR = os.path.join("data", "master")


def test_dim_routes_sanity():
  """Kiểm tra tính toàn vẹn của danh mục tuyến dim_routes.csv."""
  file_path = os.path.join(MASTER_DIR, "dim_routes.csv")
  assert os.path.exists(file_path), f"Không tìm thấy file {file_path}"

  df = pd.read_csv(file_path)
  assert len(df) >= 180, f"Kỳ vọng ít nhất 180 tuyến, nhưng có {len(df)}"
  assert "RouteId" in df.columns
  assert "RouteNo" in df.columns
  assert df["RouteId"].isnull().sum() == 0
  assert df["RouteNo"].isnull().sum() == 0
  assert df["RouteId"].is_unique, "RouteId không được trùng lặp trong dim_routes.csv"


def test_dim_route_vars_sanity():
  """Kiểm tra biến thể lượt đi/về dim_route_vars.csv."""
  file_path = os.path.join(MASTER_DIR, "dim_route_vars.csv")
  assert os.path.exists(file_path)

  df = pd.read_csv(file_path)
  assert len(df) >= 300, f"Kỳ vọng ít nhất 300 biến thể, nhưng có {len(df)}"
  assert "RouteId" in df.columns
  assert "RouteVarId" in df.columns
  assert df["RouteId"].isnull().sum() == 0
  assert df["RouteVarId"].isnull().sum() == 0


def test_dim_stops_sanity():
  """Kiểm tra danh mục trạm dừng dim_stops.csv và phạm vi tọa độ TP.HCM."""
  file_path = os.path.join(MASTER_DIR, "dim_stops.csv")
  assert os.path.exists(file_path)

  df = pd.read_csv(file_path)
  assert len(df) >= 10000, f"Kỳ vọng ít nhất 10000 lượt trạm dừng, nhưng có {len(df)}"
  for col in ("StopId", "RouteId", "RouteVarId", "Lat", "Lng"):
    assert col in df.columns, f"Thiếu cột {col} trong dim_stops.csv"
    assert df[col].isnull().sum() == 0, f"Cột {col} có giá trị null"

  # Hơn 95% trạm dừng tập trung tại khu vực TP.HCM ([10.3, 11.2] và [106.3, 107.1])
  hcm_stops = df[
      (df["Lat"] >= 10.3)
      & (df["Lat"] <= 11.2)
      & (df["Lng"] >= 106.3)
      & (df["Lng"] <= 107.1)
  ]
  assert len(hcm_stops) / len(df) > 0.95, "Hơn 95% trạm phải thuộc vùng lõi TP.HCM"

  # Toàn bộ danh mục (bao gồm trạm Côn Đảo và liên tỉnh) nằm trong miền Nam [8.5, 12.0]
  assert df["Lat"].min() >= 8.5, "Tọa độ Lat ngoài giới hạn Việt Nam"
  assert df["Lat"].max() <= 12.0, "Tọa độ Lat ngoài giới hạn miền Nam"
  assert df["Lng"].min() >= 106.0, "Tọa độ Lng ngoài giới hạn"
  assert df["Lng"].max() <= 108.0, "Tọa độ Lng ngoài giới hạn"


def test_dim_paths_sanity():
  """Kiểm tra bảng tọa độ lộ trình dim_paths.csv."""
  file_path = os.path.join(MASTER_DIR, "dim_paths.csv")
  assert os.path.exists(file_path)

  df = pd.read_csv(file_path)
  assert len(df) >= 100000, f"Kỳ vọng ít nhất 100000 điểm lộ trình, nhưng có {len(df)}"
  for col in ("RouteId", "RouteVarId", "PointOrder", "Lat", "Lng"):
    assert col in df.columns, f"Thiếu cột {col} trong dim_paths.csv"
    assert df[col].isnull().sum() == 0, f"Cột {col} có giá trị null"


def test_simulation_on_real_route():
  """Kiểm tra chạy giả lập thử nghiệm trên dữ liệu 1 tuyến xe buýt thực tế."""
  grouped_stops = load_grouped_stops(MASTER_DIR)
  grouped_paths = load_grouped_paths(MASTER_DIR)

  assert len(grouped_paths) > 0
  first_key = list(grouped_paths.keys())[0]
  route_id, route_no, var_id = first_key
  path_points = grouped_paths[first_key][:20]  # Thử nghiệm trên 20 điểm đầu

  from datetime import datetime
  pings = list(
      simulate_trip_pings(
          route_id=route_id,
          route_no=route_no,
          var_id=var_id,
          vehicle_id="51B-00101",
          trip_id="INT_TEST_01",
          start_time=datetime(2026, 10, 1, 7, 0, 0),
          path_points=path_points,
      )
  )

  assert len(pings) > 0
  assert all(len(p) == 15 for p in pings)
