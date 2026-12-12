"""Module feature_engineering: Đọc Gold Feature Store và tạo đặc trưng cho 2 mô hình AI.

Dành cho: Nguyên (AI / Data Scientist)

Hai bảng Gold (do Nhật tạo trong src/processing/batch/create_feature_store.py):
  - gold_stop_passenger_features : 1 dòng = (trạm, tuyến, lượt, ngày, giờ)  -> Mô hình 1 (khách lên/xuống)
  - gold_segment_travel_time     : 1 dòng = 1 lần xe chạy từ trạm A tới trạm B  -> Mô hình 2 (ETA)

NGUYÊN TẮC QUAN TRỌNG (để giải thích khi bảo vệ):
  1. Không dùng cột "rò rỉ nhãn" (data leakage): cột tính ra từ chính đáp án, hoặc
     cột mà lúc dự báo thật chưa thể biết. Xem LEAK_COLS_* bên dưới.
  2. Đặc trưng lịch sử (lag / trung bình quá khứ) luôn chỉ dùng dữ liệu TRƯỚC dòng hiện tại
     (shift 1 rồi mới tính), để mô hình không "nhìn thấy tương lai".
  3. Dùng cột `hour` / `day_of_week` có sẵn (giờ Việt Nam). Khi pandas đọc Parquet,
     các cột timestamp hiển thị theo UTC (lệch 7 tiếng) nên KHÔNG lấy .dt.hour từ timestamp.
"""

import os

import numpy as np
import pandas as pd

from src.processing import config

# ---------------------------------------------------------------------------
# Danh sách cột
# ---------------------------------------------------------------------------
CAT_COLS = ["stop_type", "zone", "from_stop_type"]

# Mô hình 1 - các cột tính ra từ chính nhãn => đưa vào thì R2 = 1.0 (gian lận)
LEAK_COLS_PASSENGER = [
    "sum_boarding", "sum_alighting",                    # nhãn gốc
    "avg_boarding_per_visit", "avg_alighting_per_visit",  # = nhãn / n_visits
    "avg_passenger_load",   # khách SAU khi dừng = load_trước + lên - xuống
    "avg_dwell_seconds",    # simulator tính dwell từ số khách lên/xuống
]

# Mô hình 2 - đo trên CHÍNH đoạn đường cần dự báo => lúc dự báo thật chưa có
LEAK_COLS_SEGMENT = ["avg_speed_kmh", "min_speed_kmh", "congested_ratio", "next_arrival_ts"]

# Nhãn
PASSENGER_TARGETS = {"boarding": "avg_boarding_per_visit", "alighting": "avg_alighting_per_visit"}
SEGMENT_TARGET = "travel_seconds"

PASSENGER_FEATURES = [
    # thời gian
    "hour_sin", "hour_cos", "day_of_week", "is_weekend", "is_rush_hour",
    # không gian / trạm
    "stop_order", "stop_type", "zone", "route_count",
    # tuyến
    "is_outbound", "route_var_distance_m", "route_var_running_time_min",
    # lịch sử (chỉ dùng quá khứ)
    "hist_boarding_stop", "hist_alighting_stop",
]
# Cột này cần Nhật bổ sung vào Gold (số khách đang trên xe TRƯỚC khi tới trạm).
# Có thì dùng, chưa có thì code tự bỏ qua.
OPTIONAL_PASSENGER_FEATURES = ["avg_load_before"]

SEGMENT_FEATURES = [
    "hour_sin", "hour_cos", "day_of_week", "is_weekend", "is_rush_hour",
    "distance_m", "from_stop_order", "from_stop_type", "zone",
    "is_outbound", "route_var_distance_m", "route_var_running_time_min",
    "hist_speed_seg", "hist_speed_seg_rush", "hist_travel_seg", "hist_travel_seg_rush",
]


# ---------------------------------------------------------------------------
# Đọc dữ liệu Gold (local hoặc MinIO)
# ---------------------------------------------------------------------------
def load_lake(layer, name, columns=None, filter=None):
  """Đọc 1 bảng Parquet của data lake (bronze/silver/gold) thành pandas DataFrame.

  STORAGE_MODE=local -> data/lake/<layer>/<name>
  STORAGE_MODE=s3a   -> s3a://<layer>/<name> trên MinIO (đọc bằng pyarrow, không cần Spark)
  filter: biểu thức pyarrow.dataset (vd lọc theo date/timestamp) -> chỉ đọc phần cần,
          tránh nạp cả bảng GPS ~95 triệu dòng vào RAM.
  """
  import pyarrow.dataset as ds
  path = config.layer_path(layer, name)
  filesystem = None
  if config.STORAGE_MODE != "local":
    from pyarrow import fs
    filesystem = fs.S3FileSystem(
        access_key=config.MINIO_ACCESS_KEY,
        secret_key=config.MINIO_SECRET_KEY,
        endpoint_override=config.MINIO_ENDPOINT.split("://")[-1],
        scheme="https" if config.MINIO_SECURE else "http",
    )
    path = path.replace("s3a://", "")
  dataset = ds.dataset(path, format="parquet", partitioning="hive", filesystem=filesystem)
  return dataset.to_table(columns=columns, filter=filter).to_pandas()


def load_gold(name, columns=None):
  """Đọc 1 bảng Gold: gold/features/<name>."""
  return load_lake("gold", f"features/{name}", columns)


# ---------------------------------------------------------------------------
# Đặc trưng thời gian
# ---------------------------------------------------------------------------
def extract_time_features(df, hour_col="hour", dow_col="day_of_week"):
  """Mã hóa giờ theo chu kỳ (sin/cos) để mô hình hiểu 23h gần 0h; thêm cờ cuối tuần.

  day_of_week theo quy ước Spark: 1 = Chủ nhật, ..., 7 = Thứ bảy.
  """
  df = df.copy()
  hour = df[hour_col].astype(float)
  df["hour_sin"] = np.sin(2 * np.pi * hour / 24.0)
  df["hour_cos"] = np.cos(2 * np.pi * hour / 24.0)
  df["is_weekend"] = df[dow_col].isin([1, 7]).astype(int)
  if "is_rush_hour" not in df.columns:
    df["is_rush_hour"] = (((hour >= 7) & (hour < 8.5)) | ((hour >= 16.5) & (hour < 18.5))).astype(int)
  return df


# ---------------------------------------------------------------------------
# Đặc trưng không gian
# ---------------------------------------------------------------------------
def extract_spatial_features(df, categories=None):
  """Chuyển các cột phân loại (loại trạm, quận) sang kiểu category cho LightGBM.

  categories: dict {cột: danh sách giá trị} lưu lúc train. Truyền vào lúc suy luận
  để mã hóa giống hệt lúc huấn luyện (giá trị lạ -> NaN, LightGBM vẫn xử lý được).
  Trả về (df, categories).
  """
  df = df.copy()
  categories = dict(categories or {})
  for c in CAT_COLS:
    if c not in df.columns:
      continue
    if c not in categories:
      categories[c] = sorted(df[c].dropna().astype(str).unique().tolist())
    df[c] = pd.Categorical(df[c].astype(str), categories=categories[c])
  return df, categories


def count_routes(routes_str):
  """Cột Routes trong dim_stops dạng "01, 53, 56" -> 3 tuyến đi qua trạm."""
  if pd.isna(routes_str) or str(routes_str).strip() == "":
    return 0
  return len([r for r in str(routes_str).split(",") if r.strip()])


# ---------------------------------------------------------------------------
# Đặc trưng lịch sử (lag / trung bình quá khứ)
# ---------------------------------------------------------------------------
def past_mean(df, group_cols, value_col, order_cols):
  """Trung bình của value_col trên các dòng TRƯỚC đó trong cùng nhóm (không gồm dòng hiện tại).

  Cách tính vector hóa: (tổng tích lũy - giá trị hiện tại) / số dòng trước đó.
  Dòng đầu tiên của mỗi nhóm chưa có quá khứ -> NaN.
  """
  d = df.sort_values(order_cols)
  g = d.groupby(group_cols, sort=False)[value_col]
  prev_sum = g.cumsum() - d[value_col]
  prev_cnt = g.cumcount()
  return (prev_sum / prev_cnt.replace(0, np.nan)).reindex(df.index)


def create_lag_features(df, group_cols, target_col, order_cols, lags=(1,)):
  """Tạo cột lag_k (giá trị của lần thứ k trước đó) và past_mean cho target_col."""
  d = df.sort_values(order_cols)
  out = pd.DataFrame(index=df.index)
  for k in lags:
    out[f"{target_col}_lag{k}"] = d.groupby(group_cols, sort=False)[target_col].shift(k).reindex(df.index)
  out[f"{target_col}_past_mean"] = past_mean(df, group_cols, target_col, order_cols)
  return out


# ---------------------------------------------------------------------------
# Pipeline hoàn chỉnh cho từng bảng
# ---------------------------------------------------------------------------
def build_passenger_dataset(df):
  """Gold passenger -> bảng đặc trưng + nhãn cho Mô hình 1."""
  df = df.copy()
  df["date"] = pd.to_datetime(df["date"].astype(str))
  df = extract_time_features(df)
  key = ["route_id", "route_var_id", "stop_id"]
  # Lượng khách trung bình của trạm ở các khung giờ TRƯỚC (target encoding theo thời gian)
  df["hist_boarding_stop"] = past_mean(df, key, "avg_boarding_per_visit", ["date", "hour"])
  df["hist_alighting_stop"] = past_mean(df, key, "avg_alighting_per_visit", ["date", "hour"])
  return df


def clean_segments(df):
  """Loại các dòng segment bất thường trước khi huấn luyện ETA.

  - stops_skipped != 0 : cặp trạm không liền kề -> nhãn không còn là "1 đoạn".
    Từ bản Gold mới, stops_skipped tính theo thứ tự HÌNH HỌC trên lộ trình (stop_geo_order),
    và is_sequential = 0 đánh dấu đoạn có thứ tự ghé trạm ngược (~0,3%).
  - Vận tốc suy ra > 90 km/h hoặc thời gian chạy > 3 giờ: không hợp lý về vật lý.
    KHÔNG đặt ngưỡng vận tốc dưới: distance_m là khoảng cách đường chim bay, có đoạn xe
    phải đi vòng xa (1km chim bay nhưng 16km đường thật) nên "vận tốc" tính ra rất thấp
    nhưng vẫn là dữ liệu đúng. Bản đầu tiên lọc < 2 km/h đã bỏ nhầm các đoạn này.
  """
  speed = df["distance_m"] / df["travel_seconds"] * 3.6
  mask = ((df["stops_skipped"] == 0) & (speed <= 90) & (df["travel_seconds"] > 0)
          & (df["travel_seconds"] <= 3 * 3600))
  if "is_sequential" in df.columns:
    mask &= df["is_sequential"] == 1
  return df[mask].copy(), int((~mask).sum())


def build_segment_dataset(df):
  """Gold segment -> bảng đặc trưng + nhãn cho Mô hình 2."""
  df = df.copy()
  df["date"] = pd.to_datetime(df["date"].astype(str))
  df = extract_time_features(df)
  df["seg_speed_ms"] = df["distance_m"] / df["travel_seconds"]
  seg_key = ["route_id", "route_var_id", "from_stop_id", "to_stop_id"]
  order = ["departure_ts"]
  # Vận tốc trung bình các chuyến TRƯỚC trên cùng đoạn (thay cho avg_speed_kmh bị rò rỉ)
  df["hist_speed_seg"] = past_mean(df, seg_key, "seg_speed_ms", order)
  df["hist_speed_seg_rush"] = past_mean(df, seg_key + ["is_rush_hour"], "seg_speed_ms", order)
  # Thời gian chạy trung bình các chuyến trước trên cùng đoạn. Cần thiết khi đường đi thật
  # dài hơn nhiều so với khoảng cách đường chim bay giữa 2 trạm (vd đoạn 1km chim bay nhưng
  # xe phải vòng 16km): distance_m không phản ánh được, còn thời gian lịch sử thì có.
  df["hist_travel_seg"] = past_mean(df, seg_key, "travel_seconds", order)
  df["hist_travel_seg_rush"] = past_mean(df, seg_key + ["is_rush_hour"], "travel_seconds", order)
  return df


# Cột cần đọc từ Gold (bỏ các cột chữ dài như route_name, start/end_stop_name
# để tiết kiệm bộ nhớ: bộ chính thức có ~5 triệu dòng segment)
PASSENGER_READ_COLS = [
    "route_id", "route_var_id", "stop_id", "date", "hour", "day_of_week", "is_rush_hour",
    "avg_boarding_per_visit", "avg_alighting_per_visit", "avg_load_before", "n_visits",
    "stop_order", "stop_type", "zone", "route_count",
    "is_outbound", "route_var_distance_m", "route_var_running_time_min",
]
SEGMENT_READ_COLS = [
    "trip_id", "route_id", "route_var_id", "from_stop_id", "to_stop_id",
    "from_stop_order", "from_stop_geo_order", "stops_skipped", "is_sequential",
    "from_stop_type", "zone", "distance_m", "dwell_seconds", "boarding_at_from", "alighting_at_from",
    "departure_ts", "date", "hour", "day_of_week", "is_rush_hour",
    "is_outbound", "route_var_distance_m", "route_var_running_time_min", "travel_seconds",
]


def read_cols_available(name, wanted):
  """Chỉ giữ các cột thực sự có trong bảng (Gold bản cũ có thể thiếu vài cột mới)."""
  import pyarrow.dataset as ds
  path = config.layer_path("gold", f"features/{name}")
  if config.STORAGE_MODE != "local":
    return wanted
  have = set(ds.dataset(path, format="parquet").schema.names)
  return [c for c in wanted if c in have]


def passenger_feature_list(df):
  return PASSENGER_FEATURES + [c for c in OPTIONAL_PASSENGER_FEATURES if c in df.columns]


def time_split(df, frac_train=0.8, date_col="date"):
  """Chia train/test THEO NGÀY: các ngày đầu để train, các ngày cuối để test.

  Không chia ngẫu nhiên vì dữ liệu chuỗi thời gian: chia ngẫu nhiên làm mô hình
  được học trên tương lai rồi kiểm tra trên quá khứ -> điểm số đẹp giả.
  """
  dates = np.sort(df[date_col].unique())
  n_train = max(1, min(len(dates) - 1, int(round(len(dates) * frac_train))))
  cutoff = dates[n_train]
  return df[df[date_col] < cutoff], df[df[date_col] >= cutoff]


def regression_metrics(y_true, y_pred):
  """MAE, RMSE, R2 và WAPE.

  Không dùng MAPE vì nhiều trạm có 0 khách -> chia cho 0. WAPE = tổng |sai số| / tổng thực tế.
  """
  from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
  y_true, y_pred = np.asarray(y_true, float), np.asarray(y_pred, float)
  return {
      "MAE": float(mean_absolute_error(y_true, y_pred)),
      "RMSE": float(mean_squared_error(y_true, y_pred) ** 0.5),
      "R2": float(r2_score(y_true, y_pred)),
      "WAPE": float(np.abs(y_true - y_pred).sum() / max(np.abs(y_true).sum(), 1e-9)),
  }


def fmt_metrics(name, m):
  return (f"  {name:<34} MAE={m['MAE']:8.3f}  RMSE={m['RMSE']:8.3f}  "
          f"R2={m['R2']:6.3f}  WAPE={m['WAPE']:6.1%}")
