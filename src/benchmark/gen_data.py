"""Sinh tập dữ liệu lịch sử GPS cho benchmark (gọi lại simulator batch).

Mỗi 1 giá trị --trips (cho toàn bộ 338 biến thể tuyến, 1 ngày) cho ~25 MB / ~240 nghìn dòng
(đo thực tế). Ví dụ:
  python -m src.benchmark.gen_data --name S --days 1 --trips 4     # ~100 MB
  python -m src.benchmark.gen_data --name M --days 1 --trips 20    # ~500 MB
  python -m src.benchmark.gen_data --name L --days 1 --trips 40    # ~1 GB
  python -m src.benchmark.gen_data --name XL --days 7 --trips 30   # ~5 GB (tập đầy đủ của đồ án)
Dung lượng thật được in ra sau khi sinh xong.
"""

import argparse
import os
import subprocess
import sys
import time


def main():
  ap = argparse.ArgumentParser()
  ap.add_argument("--name", required=True, help="Tên tập dữ liệu, ví dụ S/M/L")
  ap.add_argument("--days", type=int, default=1)
  ap.add_argument("--trips", type=int, default=5, help="Số chuyến/ngày/tuyến")
  ap.add_argument("--out-dir", default=os.path.join("data", "history"))
  a = ap.parse_args()

  os.makedirs(a.out_dir, exist_ok=True)
  out = os.path.join(a.out_dir, f"bench_{a.name}.csv")
  t = time.perf_counter()
  subprocess.run(
      [sys.executable, "-m", "src.ingestion.bus_gps_simulator", "batch",
       "--days", str(a.days), "--trips", str(a.trips), "--output-file", out],
      check=True,
  )
  mb = os.path.getsize(out) / 1024 / 1024
  with open(out, "rb") as f:
    rows = sum(1 for _ in f) - 1
  print(f"[✓] {out}: {mb:,.1f} MB, {rows:,} dòng, sinh trong {time.perf_counter() - t:.0f}s")


if __name__ == "__main__":
  main()
