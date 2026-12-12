"""Module seed_postgres: Nạp 4 bảng Master Data vào PostgreSQL."""

import os
import re
import sys
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "smart_bus_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "busadmin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "buspassword")

"""
[CODE CŨ]
DATABASE_URI = (
    f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@"
    f"{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)
"""
DATABASE_URI = (
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}@"
    f"{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)


def get_db_engine():
  """Tạo SQLAlchemy engine kết nối PostgreSQL."""
  return create_engine(DATABASE_URI)


def to_snake_case(name):
  """Chuyển đổi tên cột từ PascalCase/camelCase sang snake_case."""
  s1 = re.sub("(.)([A-Z][a-z]+)", r"\1_\2", name)
  return re.sub("([a-z0-9])([A-Z])", r"\1_\2", s1).lower()


def seed_table(engine, csv_path, table_name, truncate_first=True):
  """Nạp 1 file CSV vào bảng tương ứng trong PostgreSQL."""
  if not os.path.exists(csv_path):
    print(f"[!] Không tìm thấy file '{csv_path}', bỏ qua nạp bảng '{table_name}'.")
    return

  print(f"[*] Đang đọc '{csv_path}'...")
  df = pd.read_csv(csv_path)

  # Chuẩn hóa tên cột sang snake_case để khớp DDL init_db.sql
  df.columns = [to_snake_case(col) for col in df.columns]

  with engine.begin() as conn:
    if truncate_first:
      print(f" -> Xóa dữ liệu cũ trong bảng '{table_name}'...")
      conn.execute(text(f"TRUNCATE TABLE {table_name} CASCADE;"))

    print(f" -> Nạp {len(df):,} dòng vào bảng '{table_name}'...")
    df.to_sql(
        table_name,
        conn,
        if_exists="append",
        index=False,
        chunksize=max(1, 60000 // len(df.columns)),  # PostgreSQL giới hạn 65.535 tham số/câu lệnh
        method="multi",
    )
  print(f"[✓] Nạp thành công {len(df):,} bản ghi vào '{table_name}'.\n")


def main():
  """Điểm vào thực thi quy trình seed dữ liệu vào PostgreSQL."""
  print("==================================================")
  print("     SEED MASTER DATA TO POSTGRESQL DATABASE      ")
  print("==================================================")
  try:
    engine = get_db_engine()
    # Kiểm tra kết nối
    with engine.connect() as conn:
      res = conn.execute(text("SELECT version();")).scalar()
      print(f"[✓] Kết nối PostgreSQL thành công: {res[:40]}...\n")

    master_dir = os.path.join("data", "master")
    seed_table(engine, os.path.join(master_dir, "dim_routes.csv"), "dim_routes")
    seed_table(engine, os.path.join(master_dir, "dim_route_vars.csv"), "dim_route_vars")
    seed_table(engine, os.path.join(master_dir, "dim_stops.csv"), "dim_stops")
    seed_table(engine, os.path.join(master_dir, "dim_paths.csv"), "dim_paths")

    print("[✓] Hoàn tất nạp toàn bộ Master Data vào PostgreSQL thành công!")
  except Exception as e:
    print(f"[X] Lỗi khi seed dữ liệu vào PostgreSQL: {e}")
    sys.exit(1)


if __name__ == "__main__":
  main()
