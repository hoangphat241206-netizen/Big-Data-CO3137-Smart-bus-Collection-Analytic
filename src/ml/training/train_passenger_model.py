"""Huấn luyện mô hình dự đoán lượng khách lên/xuống trạm (Passenger Boarding & Alighting).

Dành cho: Nguyên (AI / Data Scientist)

Input:
  - Gold Feature Store: s3a://gold/features/passenger_features.parquet hoặc data/gold/
Targets:
  - predicted_boarding (float / int >= 0)
  - predicted_alighting (float / int >= 0)
Output:
  - Model artifact: src/ml/artifacts/passenger_model.joblib
"""

# TODO [Nguyên]:
# 1. Đọc dữ liệu đặc trưng từ Gold Feature Store
# 2. Chia tập Train/Test theo thời gian (80% Train, 20% Test)
# 3. Huấn luyện mô hình LightGBM / XGBoost Regressor cho 2 targets (boarding & alighting)
# 4. Đánh giá mô hình: tính MAE, RMSE, R2-score (mục tiêu: MAE < 3 khách/trạm)
# 5. Lưu mô hình: joblib.dump(model, "src/ml/artifacts/passenger_model.joblib")


def train_model():
  """Hàm chính huấn luyện mô hình dự đoán hành khách."""
  print("[*] Đang huấn luyện Passenger Prediction Model (LightGBM/XGBoost)...")
  # TODO [Nguyên]: Viết code huấn luyện tại đây
  pass


if __name__ == "__main__":
  train_model()
