"""Module inference_service: Nạp mô hình AI đã train và ghi dự báo vào PostgreSQL.

Dành cho: Nguyên (AI / Data Scientist)

Input:
  - Model artifacts: src/ml/artifacts/passenger_model.joblib, src/ml/artifacts/eta_model.joblib
  - Dữ liệu realtime từ PostgreSQL (live_bus_status) hoặc định kỳ
Output:
  - Ghi kết quả vào PostgreSQL: table stop_predictions
    (stop_id, route_id, route_no, next_bus_eta_seconds, predicted_boarding, predicted_alighting, predicted_at)
"""

import os
import joblib


def load_models(artifacts_dir="src/ml/artifacts"):
  """Nạp các mô hình đã huấn luyện từ thư mục artifacts."""
  # TODO [Nguyên]: Nạp passenger_model và eta_model
  pass


def predict_and_save(engine):
  """Thực hiện dự báo và ghi kết quả vào PostgreSQL stop_predictions."""
  # TODO [Nguyên]:
  # 1. Lấy dữ liệu vị trí xe mới nhất từ live_bus_status
  # 2. Trích xuất features tương ứng
  # 3. Gọi model.predict()
  # 4. Ghi kết quả vào bảng stop_predictions để Minh (Backend) lấy phục vụ Dashboard
  pass


if __name__ == "__main__":
  print("[*] Chạy Inference Service...")
