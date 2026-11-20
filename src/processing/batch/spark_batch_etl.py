"""PySpark Batch ETL: Xử lý tệp lịch sử 5GB từ Bronze sang Silver.

Dành cho: Nhật (Data Engineer 2)

Input:
  - Bronze: data/history/fact_bus_gps_history.csv hoặc s3a://bronze/history/fact_bus_gps_history.csv (~5.8GB)
Output:
  - Silver: s3a://silver/fact_bus_gps/ (định dạng Parquet, partition theo route_id và date)
"""

# TODO [Nhật]:
# 1. Đọc file CSV 5GB: spark.read.option("header", "true").schema(schema).csv(...)
# 2. Lọc bỏ dữ liệu lỗi (data cleaning):
#    - Tọa độ ngoài khu vực miền Nam / TP.HCM: Lat < 8.5 hoặc Lat > 12.0; Lng < 106.0 hoặc Lng > 108.0
#    - Tốc độ vô lý: speed_kmh < 0 hoặc speed_kmh > 100
#    - passenger_load < 0 hoặc passenger_load > 80
# 3. Loại bỏ bản ghi trùng lặp (dropDuplicates trên timestamp, vehicle_id)
# 4. Thêm các cột trích xuất thời gian: date, hour, day_of_week
# 5. Ghi dữ liệu ra định dạng Parquet (nén Snappy) phân vùng theo date và route_id:
#    df_clean.write.mode("overwrite").partitionBy("date", "route_id").parquet("s3a://silver/fact_bus_gps/")


def run_batch_etl():
  """Hàm chính khởi chạy tiến trình Spark Batch ETL."""
  print("[*] Đang khởi chạy Spark Batch ETL (Bronze -> Silver)...")
  # TODO [Nhật]: Viết logic ETL tại đây
  pass


if __name__ == "__main__":
  run_batch_etl()
