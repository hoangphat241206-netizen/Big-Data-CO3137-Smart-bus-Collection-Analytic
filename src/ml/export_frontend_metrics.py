"""Xuất số liệu đánh giá ML cho frontend chạy offline.

Dành cho: Nguyên (AI / Data Scientist)

Dashboard gọi API `/api/ml/metrics` (backend đọc thẳng 3 file results/ml_*.json). Khi không
có backend, frontend đọc file tĩnh `frontend/public/data/ml-metrics.json`. Script này tạo lại
file tĩnh đó, đúng định dạng của API, để 2 nguồn luôn khớp nhau.

Chạy lại mỗi khi train lại mô hình:
  python -m src.ml.export_frontend_metrics
"""

import json
import os

RESULTS = {
    "passenger": os.path.join("results", "ml_passenger_metrics.json"),
    "eta": os.path.join("results", "ml_eta_metrics.json"),
    "inference_eval": os.path.join("results", "ml_inference_eval.json"),
}
OUT_PATH = os.path.join("frontend", "public", "data", "ml-metrics.json")


def main():
  bundle = {}
  for key, path in RESULTS.items():
    with open(path, encoding="utf-8") as f:
      bundle[key] = json.load(f)
  with open(OUT_PATH, "w", encoding="utf-8") as f:
    json.dump(bundle, f, ensure_ascii=False, separators=(",", ":"))
  print(f"[✓] Đã ghi {OUT_PATH} từ {', '.join(RESULTS.values())}")


if __name__ == "__main__":
  main()
