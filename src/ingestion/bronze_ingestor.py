"""Module bronze_ingestor: Khởi tạo bucket MinIO và nạp dữ liệu thô vào tầng Bronze."""

import os
import sys
from minio import Minio
from minio.error import S3Error
from dotenv import load_dotenv

# Nạp biến môi trường nếu có
load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadminpassword")
MINIO_SECURE = os.getenv("MINIO_SECURE", "False").lower() in ("true", "1", "t")

REQUIRED_BUCKETS = ["bronze", "silver", "gold"]


def get_minio_client():
  """Khởi tạo và trả về client kết nối MinIO."""
  return Minio(
      endpoint=MINIO_ENDPOINT,
      access_key=MINIO_ACCESS_KEY,
      secret_key=MINIO_SECRET_KEY,
      secure=MINIO_SECURE,
  )


def ensure_buckets_exist(client, buckets=None):
  """Kiểm tra và tạo mới các bucket nếu chưa tồn tại trên MinIO."""
  if buckets is None:
    buckets = REQUIRED_BUCKETS

  for bucket in buckets:
    try:
      if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
        print(f"[✓] Đã tạo bucket mới: '{bucket}'")
      else:
        print(f"[-] Bucket '{bucket}' đã tồn tại.")
    except S3Error as err:
      print(f"[X] Lỗi kiểm tra/tạo bucket '{bucket}': {err}")
      raise


def upload_master_data(client, master_dir=os.path.join("data", "master")):
  """Đẩy 4 file Master Data vào bucket bronze/master/."""
  master_files = [
      "dim_routes.csv",
      "dim_route_vars.csv",
      "dim_stops.csv",
      "dim_paths.csv",
  ]

  print(f"\n[*] Bắt đầu nạp Master Data từ '{master_dir}' lên 'bronze/master/'...")
  for filename in master_files:
    file_path = os.path.join(master_dir, filename)
    if not os.path.exists(file_path):
      print(f"[!] Bỏ qua '{filename}': Không tìm thấy tệp tại '{file_path}'.")
      continue

    object_name = f"master/{filename}"
    try:
      client.fput_object(
          bucket_name="bronze",
          object_name=object_name,
          file_path=file_path,
          content_type="text/csv",
      )
      file_size_kb = os.path.getsize(file_path) / 1024
      print(f" -> [✓] Đã tải '{filename}' ({file_size_kb:.1f} KB) -> bronze/{object_name}")
    except S3Error as err:
      print(f"[X] Lỗi khi nạp '{filename}' lên MinIO: {err}")


def upload_history_data(
    client, history_file=os.path.join("data", "history", "fact_bus_gps_history.csv")
):
  """Đẩy file lịch sử GPS vào bucket bronze/history/."""
  if not os.path.exists(history_file):
    print(f"[-] Chưa có file lịch sử tại '{history_file}', bỏ qua nạp history.")
    return

  object_name = "history/fact_bus_gps_history.csv"
  file_size_mb = os.path.getsize(history_file) / (1024 * 1024)
  print(f"\n[*] Đang nạp file lịch sử ({file_size_mb:.1f} MB) lên bronze/{object_name}...")
  try:
    client.fput_object(
        bucket_name="bronze",
        object_name=object_name,
        file_path=history_file,
        content_type="text/csv",
    )
    print(f"[✓] Nạp thành công file lịch sử lên MinIO bronze/{object_name}")
  except S3Error as err:
    print(f"[X] Lỗi khi nạp file lịch sử: {err}")


def main():
  """Điểm vào thực thi quy trình ingest tầng Bronze."""
  print("==================================================")
  print("   BRONZE LAYER INGESTOR (MINIO OBJECT STORAGE)   ")
  print("==================================================")
  try:
    client = get_minio_client()
    ensure_buckets_exist(client)
    upload_master_data(client)
    # upload_history_data(client)  # Có thể bật khi cần upload file lớn
    print("\n[✓] Hoàn tất nạp dữ liệu tầng Bronze lên MinIO!\n")
  except Exception as e:
    print(f"[X] Quá trình Ingest Bronze thất bại: {e}")
    sys.exit(1)


if __name__ == "__main__":
  main()
