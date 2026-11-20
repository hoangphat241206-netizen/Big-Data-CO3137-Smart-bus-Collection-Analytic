"""PySpark Feature Store Creator: Tổng hợp tầng Gold phục vụ huấn luyện AI.

Dành cho: Nhật (Data Engineer 2)

Input:
  - Silver: s3a://silver/fact_bus_gps/ (Parquet)
  - Master: dim_routes, dim_route_vars, dim_stops
Output:
  - Gold 1: s3a://gold/features/passenger_features.parquet (đặc trưng lượng khách lên/xuống)
  - Gold 2: s3a://gold/features/eta_features.parquet (đặc trưng thời gian di chuyển & ghé trạm)
"""

# TODO [Nhật]:
# 1. Đọc dữ liệu sạch từ Silver: spark.read.parquet("s3a://silver/fact_bus_gps/")
# 2. Join với Broadcast(dim_stops) để lấy StopType, Zone, StopOrder
# 3. Tạo Feature Store 1 (Passenger Features):
#    - Gom nhóm theo (stop_id, route_id, route_var_id, date, hour)
#    - Tính aggregate: sum(passengers_boarding), sum(passengers_alighting), avg(passenger_load)
#    - Ghi ra: s3a://gold/features/passenger_features.parquet
# 4. Tạo Feature Store 2 (ETA Features):
#    - Lọc các bản ghi AT_STOP để tính Dwell Time thực tế tại trạm
#    - Tính thời gian di chuyển giữa các cặp trạm liên tiếp (Segment Travel Time)
#    - Ghi ra: s3a://gold/features/eta_features.parquet


def create_feature_store():
  """Hàm chính tổng hợp bảng đặc trưng tầng Gold."""
  print("[*] Đang tổng hợp Gold Feature Store cho AI...")
  # TODO [Nhật]: Viết logic tạo Feature Store tại đây
  pass


if __name__ == "__main__":
  create_feature_store()
