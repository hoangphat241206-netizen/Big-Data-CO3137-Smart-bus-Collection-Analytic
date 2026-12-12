"""Huấn luyện Mô hình 2: dự đoán thời gian xe buýt ghé các trạm tiếp theo (ETA).

Dành cho: Nguyên (AI / Data Scientist)

Ý tưởng: ETA tới trạm thứ k phía trước = tổng thời gian chạy từng đoạn + tổng thời gian dừng
ở các trạm trung gian:

    ETA_k = sum_{i=1..k} travel_i  +  sum_{i=1..k-1} dwell_i

  - travel_i : Mô hình 2a (LightGBM) trên Gold `gold_segment_travel_time`, nhãn travel_seconds
  - dwell_i  : Mô hình 2b (hồi quy tuyến tính) dwell_seconds ~ khách lên + khách xuống,
               fit trên Silver `stop_visits`. Khi suy luận, số khách lấy từ Mô hình 1.

Input : Gold gold_segment_travel_time, Silver stop_visits, (tùy chọn) passenger_model.joblib
Output: src/ml/artifacts/eta_model.joblib, results/ml_eta_metrics.json

Chạy:   STORAGE_MODE=local python -m src.ml.training.train_eta_model
        (nên chạy train_passenger_model trước để đánh giá ETA với số khách dự báo)
"""

import json
import os

from src.ml.artifacts_io import load_bundle, save_bundle
import lightgbm as lgb
import numpy as np
import pandas as pd
from sklearn.linear_model import LinearRegression

from src.ml.features import feature_engineering as fe

ARTIFACT_PATH = os.path.join("src", "ml", "artifacts", "eta_model.joblib")
PASSENGER_ARTIFACT = os.path.join("src", "ml", "artifacts", "passenger_model.joblib")
METRICS_PATH = os.path.join("results", "ml_eta_metrics.json")

LGB_PARAMS = dict(
    objective="regression", n_estimators=400, learning_rate=0.05,
    num_leaves=63, min_child_samples=50, subsample=0.8, subsample_freq=1,
    colsample_bytree=0.8, verbose=-1,
)
STOPS_AHEAD_REPORT = [1, 3, 5, 10, 20, 30]


# ---------------------------------------------------------------------------
# 2b. Dwell time
# ---------------------------------------------------------------------------
def train_dwell_model(visits):
  """dwell_seconds = a + b * khách_lên + c * khách_xuống (đơn giản, dễ giải thích)."""
  x = visits[["boarding", "alighting"]].to_numpy(float)
  model = LinearRegression().fit(x, visits["dwell_seconds"].to_numpy(float))
  return model


def predict_dwell(dwell_model, boarding, alighting):
  x = np.column_stack([np.asarray(boarding, float), np.asarray(alighting, float)])
  return np.clip(dwell_model.predict(x), 0, None)


# ---------------------------------------------------------------------------
# Đánh giá ETA cộng dồn theo chuyến
# ---------------------------------------------------------------------------
def trip_eta_errors(test, pred_travel, pred_dwell):
  """Với mỗi chuyến trong tập test: đứng ở trạm đầu, dự báo giờ đến từng trạm phía sau.

  Chỉ dùng các chuyến mà mọi đoạn đều hợp lệ (sau clean_segments) để chuỗi không bị đứt.
  Trả về DataFrame: trip_id, stops_ahead, abs_err_s.
  """
  d = test.assign(pred_travel=pred_travel, pred_dwell=pred_dwell)
  d["trip_id"] = d["trip_id"].astype(str)  # bỏ kiểu category để groupby chỉ xét chuyến có trong tập test
  # Thứ tự trạm theo hình học lộ trình nếu Gold có (bản mới của Nhật), ngược lại theo StopOrder
  order_col = "from_stop_geo_order" if "from_stop_geo_order" in d.columns else "from_stop_order"
  d = d.sort_values(["trip_id", "departure_ts"])
  d["seq"] = d.groupby("trip_id").cumcount() + 1
  # chuyến liền mạch: thứ tự trạm tăng đúng 1 mỗi đoạn
  gap = d.groupby("trip_id")[order_col].diff().fillna(1)
  broken = d.loc[gap != 1, "trip_id"].unique()
  d = d[~d["trip_id"].isin(broken)]

  g = d.groupby("trip_id")
  actual = g["travel_seconds"].cumsum() + (g["dwell_seconds"].cumsum() - d.groupby("trip_id")["dwell_seconds"].transform("first"))
  pred = g["pred_travel"].cumsum() + (g["pred_dwell"].cumsum() - d.groupby("trip_id")["pred_dwell"].transform("first"))
  return pd.DataFrame({"trip_id": d["trip_id"], "stops_ahead": d["seq"],
                       "abs_err_s": (pred - actual).abs(), "actual_s": actual})


def summarize_eta(err, label):
  out = {}
  print(f"    ETA cộng dồn ({label}):")
  for k in STOPS_AHEAD_REPORT:
    e = err[err["stops_ahead"] == k]
    if len(e) == 0:
      continue
    out[k] = {"MAE_s": float(e["abs_err_s"].mean()), "mean_actual_s": float(e["actual_s"].mean()),
              "n_trips": int(len(e))}
    print(f"      trạm thứ {k:>2} phía trước: MAE = {out[k]['MAE_s']:7.1f}s "
          f"(thời gian thực tế TB {out[k]['mean_actual_s']/60:5.1f} phút, {len(e):,} chuyến)")
  return out


def passenger_predictions_for_segments(seg, passenger_bundle):
  """Dự báo khách lên/xuống tại trạm XUẤT PHÁT của mỗi đoạn bằng Mô hình 1.

  Lấy dòng đặc trưng tương ứng trong Gold passenger (cùng tuyến, lượt, trạm, ngày, giờ).
  """
  name = "gold_stop_passenger_features"
  pas = fe.build_passenger_dataset(
      fe.load_gold(name, columns=fe.read_cols_available(name, fe.PASSENGER_READ_COLS)))
  feats = passenger_bundle["features"]
  key = ["route_id", "route_var_id", "stop_id", "date", "hour"]
  pas = pas[key + feats].drop_duplicates(key)
  x, _ = fe.extract_spatial_features(pas[feats], passenger_bundle["categories"])
  pas["pred_boarding"] = passenger_bundle["models"]["boarding"].predict(x)
  pas["pred_alighting"] = passenger_bundle["models"]["alighting"].predict(x)
  merged = seg.merge(pas[key + ["pred_boarding", "pred_alighting"]],
                     left_on=["route_id", "route_var_id", "from_stop_id", "date", "hour"],
                     right_on=key, how="left")
  merged.index = seg.index
  return merged["pred_boarding"].fillna(0), merged["pred_alighting"].fillna(0)


def train_model():
  """Hàm chính huấn luyện mô hình dự đoán thời gian ghé trạm ETA."""
  print("[*] Đang huấn luyện ETA Prediction Model (LightGBM + Dwell)...")
  name = "gold_segment_travel_time"
  raw = fe.load_gold(name, columns=fe.read_cols_available(name, fe.SEGMENT_READ_COLS))
  raw["trip_id"] = raw["trip_id"].astype("category")  # chuỗi lặp nhiều -> category tiết kiệm RAM
  seg, n_bad = fe.clean_segments(raw)
  print(f"    Đọc {len(raw):,} đoạn, loại {n_bad:,} đoạn bất thường "
        f"({n_bad/len(raw):.1%}: không liền kề / thứ tự ngược / > 90 km/h / > 3 giờ)")

  df = fe.build_segment_dataset(seg)
  train, test = fe.time_split(df)
  train_x, categories = fe.extract_spatial_features(train[fe.SEGMENT_FEATURES])
  test_x, _ = fe.extract_spatial_features(test[fe.SEGMENT_FEATURES], categories)
  target = fe.SEGMENT_TARGET
  metrics = {}

  # ---- 2a. Thời gian chạy từng đoạn ----
  print(f"\n  [segment travel time] nhãn = {target}")
  rush_speed = train.groupby("is_rush_hour")["seg_speed_ms"].median()
  base_pred = test["distance_m"] / test["is_rush_hour"].map(rush_speed)
  metrics["segment_baseline"] = fe.regression_metrics(test[target], base_pred)
  print(fe.fmt_metrics("baseline (distance / v_median)", metrics["segment_baseline"]))

  seg_model = lgb.LGBMRegressor(**LGB_PARAMS).fit(train_x, train[target])
  pred_travel = seg_model.predict(test_x)
  metrics["segment_lightgbm"] = fe.regression_metrics(test[target], pred_travel)
  print(fe.fmt_metrics("LightGBM", metrics["segment_lightgbm"]))
  imp = pd.Series(seg_model.booster_.feature_importance("gain"), index=fe.SEGMENT_FEATURES)
  imp = (imp / imp.sum()).sort_values(ascending=False)
  print("    Top đặc trưng (gain): " + ", ".join(f"{k}={v:.0%}" for k, v in imp.head(5).items()))
  metrics["segment_feature_importance"] = imp.round(4).to_dict()

  # ---- 2b. Dwell time ----
  visits = fe.load_lake("silver", "stop_visits", columns=["boarding", "alighting", "dwell_seconds", "date"])
  visits["date"] = pd.to_datetime(visits["date"].astype(str))  # cột partition -> category, đổi về ngày
  cutoff = test["date"].min()
  dwell_model = train_dwell_model(visits[visits["date"] < cutoff])
  v_test = visits[visits["date"] >= cutoff]
  metrics["dwell_linear"] = fe.regression_metrics(
      v_test["dwell_seconds"], predict_dwell(dwell_model, v_test["boarding"], v_test["alighting"]))
  print(f"\n  [dwell time] dwell = {dwell_model.intercept_:.1f} + {dwell_model.coef_[0]:.2f}*lên "
        f"+ {dwell_model.coef_[1]:.2f}*xuống (giây)")
  print(fe.fmt_metrics("Linear (số khách THỰC TẾ)", metrics["dwell_linear"]))

  # ---- ETA cộng dồn theo chuyến ----
  print("\n  [ETA theo chuyến - tập test]")
  dwell_true_pax = predict_dwell(dwell_model, test["boarding_at_from"], test["alighting_at_from"])
  metrics["eta_dwell_from_actual_passengers"] = summarize_eta(
      trip_eta_errors(test, pred_travel, dwell_true_pax), "dwell từ số khách thực tế")
  if os.path.exists(PASSENGER_ARTIFACT):
    pb, pa = passenger_predictions_for_segments(test, load_bundle(PASSENGER_ARTIFACT))
    metrics["eta_dwell_from_predicted_passengers"] = summarize_eta(
        trip_eta_errors(test, pred_travel, predict_dwell(dwell_model, pb, pa)),
        "dwell từ số khách DỰ BÁO bởi Mô hình 1 - đúng như khi chạy thật")
  else:
    print("    (Chưa có passenger_model.joblib -> bỏ qua đánh giá với số khách dự báo)")

  # ---- Huấn luyện lại trên toàn bộ dữ liệu và lưu ----
  all_x, _ = fe.extract_spatial_features(df[fe.SEGMENT_FEATURES], categories)
  seg_model_full = lgb.LGBMRegressor(**LGB_PARAMS).fit(all_x, df[target])
  dwell_full = train_dwell_model(visits)
  seg_key = ["route_id", "route_var_id", "from_stop_id", "to_stop_id"]
  hist = (df.groupby(seg_key, observed=True)
            .agg(hist_speed_seg=("seg_speed_ms", "mean"), hist_travel_seg=("travel_seconds", "mean"))
            .reset_index())
  hist_rush = (df.groupby(seg_key + ["is_rush_hour"], observed=True)
                 .agg(hist_speed_seg_rush=("seg_speed_ms", "mean"),
                      hist_travel_seg_rush=("travel_seconds", "mean"))
                 .reset_index())

  os.makedirs(os.path.dirname(ARTIFACT_PATH), exist_ok=True)
  save_bundle({"segment_model": seg_model_full, "dwell_model": dwell_full,
               "features": fe.SEGMENT_FEATURES, "categories": categories,
               "hist_speed": hist, "hist_speed_rush": hist_rush,
               "default_speed_ms": float(df["seg_speed_ms"].median()),
               # Vận tốc dự phòng theo giờ cao điểm, dùng cho đoạn CHƯA TỪNG xuất hiện khi train
               "fallback_speed_ms": df.groupby("is_rush_hour")["seg_speed_ms"].median().to_dict()},
              ARTIFACT_PATH)
  os.makedirs(os.path.dirname(METRICS_PATH), exist_ok=True)
  with open(METRICS_PATH, "w", encoding="utf-8") as f:
    json.dump(metrics, f, ensure_ascii=False, indent=2, default=str)
  print(f"\n[✓] Đã lưu mô hình: {ARTIFACT_PATH}")
  print(f"[✓] Đã lưu chỉ số đánh giá: {METRICS_PATH}")
  return metrics


if __name__ == "__main__":
  train_model()
