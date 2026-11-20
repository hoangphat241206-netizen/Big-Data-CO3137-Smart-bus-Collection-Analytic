"""Huấn luyện mô hình dự đoán thời gian xe buýt ghé trạm (ETA & Dwell Time Prediction).

Dành cho: Nguyên (AI / Data Scientist)

Input:
  - Gold Feature Store: s3a://gold/features/eta_features.parquet hoặc data/gold/
Target:
  - next_bus_eta_seconds (thời gian di chuyển tới trạm kế tiếp, đơn vị giây)
Output:
  - Model artifact: src/ml/artifacts/eta_model.joblib
"""

# TODO [Nguyên]:
# 1. Đọc dữ liệu đặc trưng từ Gold Feature Store
# 2. Feature selection: distance_to_next_stop, current_speed, hour_sin/cos, is_rush_hour, predicted_passengers
# 3. Chia tập Train/Test theo thời gian (80% Train, 20% Test)
# 4. Huấn luyện LightGBM / XGBoost Regressor
# 5. Đánh giá: MAE (mục tiêu < 120s), RMSE, R2-score
# 6. Lưu mô hình: joblib.dump(model, "src/ml/artifacts/eta_model.joblib")


def train_model():
  """Hàm chính huấn luyện mô hình dự đoán thời gian ghé trạm ETA."""
  print("[*] Đang huấn luyện ETA Prediction Model (LightGBM/XGBoost)...")
  # TODO [Nguyên]: Viết code huấn luyện tại đây
  pass


if __name__ == "__main__":
  train_model()
