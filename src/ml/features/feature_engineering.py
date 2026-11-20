"""Module feature_engineering: Trích xuất đặc trưng không gian & thời gian phục vụ AI.

Dành cho: Nguyên (AI / Data Scientist)
"""

import numpy as np
import pandas as pd


def extract_time_features(df, timestamp_col="timestamp"):
  """Trích xuất đặc trưng thời gian (cyclical sin/cos hour, day_of_week, is_rush_hour)."""
  # TODO [Nguyên]:
  # 1. Chuyển đổi timestamp sang datetime nếu cần
  # 2. Trích xuất hour, day_of_week, month
  # 3. Mã hóa chu kỳ 24h:
  #    hour_sin = np.sin(2 * np.pi * hour / 24.0)
  #    hour_cos = np.cos(2 * np.pi * hour / 24.0)
  # 4. Cột nhị phân is_rush_hour (7h-8h30 hoặc 16h30-18h30)
  pass


def extract_spatial_features(df, stops_df):
  """Kết hợp đặc trưng không gian từ dim_stops (Zone, StopType, StopOrder, RouteCount)."""
  # TODO [Nguyên]:
  # 1. Join với stops_df theo stop_id
  # 2. One-hot hoặc target encoding cho StopType, Zone
  # 3. Tính số tuyến đi qua trạm từ cột Routes
  pass


def create_lag_features(df, group_cols, target_col, lags=[1, 2, 3]):
  """Tạo đặc trưng trễ (lags) và rolling averages cho lượng khách/vận tốc."""
  # TODO [Nguyên]:
  # Tạo cột lag_1, lag_2, rolling_mean_3h cho target_col
  pass
