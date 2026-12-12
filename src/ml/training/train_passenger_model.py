"""Huấn luyện Mô hình 1: dự đoán số khách LÊN / XUỐNG mỗi lần xe ghé trạm.

Dành cho: Nguyên (AI / Data Scientist)

Input : Gold `gold_stop_passenger_features` (STORAGE_MODE=local -> data/lake/gold/features/...)
Nhãn  : avg_boarding_per_visit, avg_alighting_per_visit (số khách mỗi lần xe ghé, theo giờ)
Output: src/ml/artifacts/passenger_model.joblib
        results/ml_passenger_metrics.json

Chạy:   STORAGE_MODE=local python -m src.ml.training.train_passenger_model

Quy trình:
  1. Đọc Gold, tạo đặc trưng (feature_engineering.build_passenger_dataset)
  2. Chia train/test theo ngày (80/20)
  3. Baseline: trung bình theo (giờ cao điểm, loại trạm) - đúng luật sinh dữ liệu của simulator
  4. LightGBM (objective="poisson" vì nhãn là số đếm >= 0), 1 mô hình cho mỗi nhãn
  5. So sánh với baseline, in độ quan trọng đặc trưng, lưu mô hình
"""

import json
import os

from src.ml.artifacts_io import save_bundle
import lightgbm as lgb
import pandas as pd

from src.ml.features import feature_engineering as fe

ARTIFACT_PATH = os.path.join("src", "ml", "artifacts", "passenger_model.joblib")
METRICS_PATH = os.path.join("results", "ml_passenger_metrics.json")

LGB_PARAMS = dict(
    objective="poisson", n_estimators=300, learning_rate=0.05,
    num_leaves=31, min_child_samples=50, subsample=0.8, subsample_freq=1,
    colsample_bytree=0.8, verbose=-1,
)


def baseline_predict(train, test, target):
  """Baseline: trung bình nhãn theo (is_rush_hour, stop_type) tính trên tập train."""
  table = train.groupby(["is_rush_hour", "stop_type"], observed=True)[target].mean()
  pred = test.set_index(["is_rush_hour", "stop_type"]).index.map(table)
  return pd.Series(pred, index=test.index).fillna(train[target].mean())


def train_model():
  """Hàm chính huấn luyện mô hình dự đoán hành khách."""
  print("[*] Đang huấn luyện Passenger Prediction Model (LightGBM)...")
  name = "gold_stop_passenger_features"
  raw = fe.load_gold(name, columns=fe.read_cols_available(name, fe.PASSENGER_READ_COLS))
  print(f"    Đọc {len(raw):,} dòng Gold, {raw['stop_id'].nunique():,} trạm, "
        f"{raw['date'].nunique()} ngày")

  df = fe.build_passenger_dataset(raw)
  features = fe.passenger_feature_list(df)
  if "avg_load_before" not in df.columns:
    print("    [!] Gold chưa có cột avg_load_before -> mô hình khách XUỐNG sẽ yếu "
          "(xem docs/ml_notes.md, mục việc cần Nhật bổ sung)")

  train, test = fe.time_split(df)
  train_x, categories = fe.extract_spatial_features(train[features])
  test_x, _ = fe.extract_spatial_features(test[features], categories)
  print(f"    Train {len(train):,} dòng ({train['date'].min().date()} -> {train['date'].max().date()}), "
        f"Test {len(test):,} dòng ({test['date'].min().date()} -> {test['date'].max().date()})")

  models, metrics = {}, {}
  for name, target in fe.PASSENGER_TARGETS.items():
    print(f"\n  [{name}] nhãn = {target}")
    base = fe.regression_metrics(test[target], baseline_predict(train, test, target))
    print(fe.fmt_metrics("baseline (rush x stop_type)", base))

    model = lgb.LGBMRegressor(**LGB_PARAMS)
    model.fit(train_x, train[target], sample_weight=train["n_visits"])
    pred = model.predict(test_x)
    m = fe.regression_metrics(test[target], pred)
    print(fe.fmt_metrics("LightGBM", m))

    imp = pd.Series(model.booster_.feature_importance("gain"), index=features)
    imp = (imp / imp.sum()).sort_values(ascending=False)
    print("    Top đặc trưng (gain): " + ", ".join(f"{k}={v:.0%}" for k, v in imp.head(5).items()))

    # Huấn luyện lại trên TOÀN BỘ dữ liệu để dùng khi suy luận (đánh giá đã làm ở trên)
    all_x, _ = fe.extract_spatial_features(df[features], categories)
    models[name] = lgb.LGBMRegressor(**LGB_PARAMS).fit(all_x, df[target], sample_weight=df["n_visits"])
    metrics[name] = {"baseline": base, "lightgbm": m,
                     "feature_importance": imp.round(4).to_dict()}

  # Bảng tra cứu lịch sử theo trạm (dùng làm hist_* khi suy luận thời gian thực)
  key = ["route_id", "route_var_id", "stop_id"]
  hist = (df.groupby(key)[["avg_boarding_per_visit", "avg_alighting_per_visit"]].mean()
            .rename(columns={"avg_boarding_per_visit": "hist_boarding_stop",
                             "avg_alighting_per_visit": "hist_alighting_stop"})
            .reset_index())

  os.makedirs(os.path.dirname(ARTIFACT_PATH), exist_ok=True)
  save_bundle({"models": models, "features": features, "categories": categories,
               "hist_lookup": hist}, ARTIFACT_PATH)
  os.makedirs(os.path.dirname(METRICS_PATH), exist_ok=True)
  with open(METRICS_PATH, "w", encoding="utf-8") as f:
    json.dump(metrics, f, ensure_ascii=False, indent=2)
  print(f"\n[✓] Đã lưu mô hình: {ARTIFACT_PATH}")
  print(f"[✓] Đã lưu chỉ số đánh giá: {METRICS_PATH}")
  return metrics


if __name__ == "__main__":
  train_model()
