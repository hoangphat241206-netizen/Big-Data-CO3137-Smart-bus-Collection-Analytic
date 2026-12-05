"""Benchmark Spark Batch (Bronze -> Silver -> Gold) với nhiều cấu hình.

Mỗi lần chạy = 1 tiến trình Python/JVM mới (đo công bằng, không dính cache của lần trước),
ghi ra thư mục lake tạm rồi xóa. Kết quả nối thêm vào CSV sau MỖI lần chạy nên Ctrl+C
giữa chừng vẫn giữ được số đã đo.

Ví dụ:
  python -m src.benchmark.run_batch_benchmark \
      --dataset S=data/history/bench_S.csv --dataset M=data/history/bench_M.csv \
      --experiments scale,shuffle,broadcast,cache,compression --repeats 2
"""

import argparse
import csv
import json
import os
import random
import re
import shutil
import subprocess
import sys
import time

METRIC_RE = re.compile(r"\[METRIC\]\s+(\w+)=([\d.]+)")
FIELDS = [
    "experiment", "dataset", "input_mb", "param", "value", "repeat",
    "etl_seconds", "rows_out", "visits_seconds", "gold_passenger_seconds",
    "gold_segment_seconds", "feature_store_seconds", "total_seconds", "silver_mb",
]

# Cấu hình nền (baseline) = cấu hình đang dùng trong code
BASELINE = {"shuffle_partitions": "64", "broadcast": "on", "cache": "off", "compression": "snappy"}


def to_env(cfg):
  return {
      "SPARK_SHUFFLE_PARTITIONS": str(cfg["shuffle_partitions"]),
      "USE_BROADCAST": "1" if cfg["broadcast"] == "on" else "0",
      "SPARK_BROADCAST_THRESHOLD_MB": "20" if cfg["broadcast"] == "on" else "-1",
      "CACHE_SILVER": "1" if cfg["cache"] == "on" else "0",
      "PARQUET_COMPRESSION": cfg["compression"],
  }


def dir_size_mb(path):
  total = 0
  for root, _, files in os.walk(path):
    for f in files:
      total += os.path.getsize(os.path.join(root, f))
  return total / 1024 / 1024


def run_job(module, env):
  t = time.perf_counter()
  p = subprocess.run([sys.executable, "-m", module], env=env, capture_output=True, text=True)
  sec = time.perf_counter() - t
  out = p.stdout + p.stderr
  if p.returncode != 0:
    raise RuntimeError(f"{module} lỗi:\n" + "\n".join(out.splitlines()[-15:]))
  return sec, {k: float(v) for k, v in METRIC_RE.findall(out)}


def one_run(csv_path, cfg, workdir):
  lake = os.path.join(workdir, "lake")
  shutil.rmtree(lake, ignore_errors=True)
  env = os.environ.copy()
  env.update(STORAGE_MODE="local", LOCAL_LAKE_DIR=lake, HISTORY_CSV=csv_path)
  env.update(to_env(cfg))
  etl_total, m1 = run_job("src.processing.batch.spark_batch_etl", env)
  fs_total, m2 = run_job("src.processing.batch.create_feature_store", env)
  silver_mb = dir_size_mb(os.path.join(lake, "silver", "fact_bus_gps"))
  shutil.rmtree(lake, ignore_errors=True)
  return {
      "etl_seconds": m1.get("etl_seconds"), "rows_out": int(m1.get("rows_out", 0)),
      "visits_seconds": m2.get("visits_seconds"),
      "gold_passenger_seconds": m2.get("gold_passenger_seconds"),
      "gold_segment_seconds": m2.get("gold_segment_seconds"),
      "feature_store_seconds": fs_total,
      "total_seconds": etl_total + fs_total, "silver_mb": round(silver_mb, 2),
  }


def system_info():
  mem_gb = None
  try:
    with open("/proc/meminfo") as f:
      mem_gb = round(int(f.readline().split()[1]) / 1024 / 1024, 1)
  except Exception:
    pass
  return {"cpu_count": os.cpu_count(), "ram_gb": mem_gb, "python": sys.version.split()[0],
          "spark_driver_memory": os.getenv("SPARK_DRIVER_MEMORY", "(mặc định 1g)")}


def main():
  ap = argparse.ArgumentParser()
  ap.add_argument("--dataset", action="append", required=True, help="TÊN=đường_dẫn.csv (lặp lại)")
  ap.add_argument("--experiments", default="scale,shuffle,broadcast,cache,compression")
  ap.add_argument("--tune-dataset", default=None, help="Tập dùng cho các thí nghiệm tinh chỉnh (mặc định: tập lớn nhất)")
  ap.add_argument("--shuffle-values", default="4,8,16,64,200")
  ap.add_argument("--repeats", type=int, default=2)
  ap.add_argument("--out", default=os.path.join("results", "batch_benchmark.csv"))
  ap.add_argument("--workdir", default=os.path.join("data", "bench_tmp"))
  ap.add_argument("--seed", type=int, default=42, help="Seed để xáo trộn thứ tự chạy (lặp lại được)")
  ap.add_argument("--no-shuffle-order", action="store_true",
                  help="Chạy tuần tự theo từng cấu hình (dễ bị trôi hệ thống làm lệch kết quả)")
  ap.add_argument("--dry-run", action="store_true", help="Chỉ in kế hoạch chạy, không chạy")
  a = ap.parse_args()

  datasets = {}
  for item in a.dataset:
    name, path = item.split("=", 1)
    if not os.path.exists(path):
      sys.exit(f"Không thấy file: {path}")
    datasets[name] = (path, os.path.getsize(path) / 1024 / 1024)
  tune = a.tune_dataset or max(datasets, key=lambda k: datasets[k][1])

  plan = []  # (experiment, dataset, param, value, cfg)
  exps = a.experiments.split(",")
  if "scale" in exps:
    for d in datasets:
      plan.append(("scale", d, "dataset", d, dict(BASELINE)))
  tuning = {
      "shuffle": ("shuffle_partitions", a.shuffle_values.split(",")),
      "broadcast": ("broadcast", ["on", "off"]),
      "cache": ("cache", ["off", "on"]),
      "compression": ("compression", ["snappy", "gzip", "none"]),
  }
  for e, (param, values) in tuning.items():
    if e in exps:
      for v in values:
        cfg = dict(BASELINE); cfg[param] = v
        plan.append((e, tune, param, v, cfg))

  # Mỗi lượt lặp là một "vòng"; trong mỗi vòng các cấu hình của cùng một thí nghiệm bị xáo trộn
  # thứ tự. Nhờ vậy hiện tượng trôi hiệu năng của máy theo thời gian (nhiệt độ, cache hệ điều
  # hành, tiến trình nền) không dồn vào một cấu hình duy nhất.
  rng = random.Random(a.seed)
  jobs = []
  for r in range(1, a.repeats + 1):
    rnd = list(plan)
    if not a.no_shuffle_order:
      rng.shuffle(rnd)
    jobs += [(item, r) for item in rnd]

  total = len(jobs)
  if a.dry_run:
    for k, ((exp, d, param, value, _), r) in enumerate(jobs, 1):
      print(f"[{k}/{total}] {exp}: dataset={d} {param}={value} lần {r}")
    return

  os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
  with open(os.path.join(os.path.dirname(a.out) or ".", "system_info.json"), "w") as f:
    json.dump(system_info(), f, indent=2)
  new_file = not os.path.exists(a.out)
  with open(a.out, "a", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=FIELDS)
    if new_file:
      w.writeheader()
    for k, ((exp, d, param, value, cfg), r) in enumerate(jobs, 1):
      path, mb = datasets[d]
      print(f"[{k}/{total}] {exp}: dataset={d} ({mb:.0f} MB) {param}={value} lần {r}", flush=True)
      res = one_run(path, cfg, a.workdir)
      row = {"experiment": exp, "dataset": d, "input_mb": round(mb, 2),
             "param": param, "value": value, "repeat": r, **res}
      w.writerow(row); fh.flush()
      print(f"      -> tổng {res['total_seconds']:.1f}s (ETL {res['etl_seconds']:.1f}s)", flush=True)
  print(f"[✓] Xong. Kết quả: {a.out}")


if __name__ == "__main__":
  main()
