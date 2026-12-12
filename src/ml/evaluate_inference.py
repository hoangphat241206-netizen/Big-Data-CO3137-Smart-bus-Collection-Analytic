"""Kiểm tra đầu-cuối (end-to-end) inference_service trên dữ liệu lịch sử.

Dành cho: Nguyên (AI / Data Scientist)

Lấy "ảnh chụp" vị trí các xe từ Silver tại vài thời điểm, chạy đúng hàm dự báo của
inference_service, rồi so ETA dự báo với giờ THỰC TẾ chính chiếc xe đó ghé từng trạm
(Silver stop_visits, cùng trip_id). Khác với đánh giá trong train_eta_model (bắt đầu từ
trạm đầu chuyến), ở đây xe đang ở giữa đường nên kiểm tra được cả bước định vị xe trên
lộ trình.

Chạy:  STORAGE_MODE=local python -m src.ml.evaluate_inference --date 2026-10-07
"""

import argparse
import json
import os

import pandas as pd

from src.ml import inference_service as inf
from src.ml.features import feature_engineering as fe

OUT_PATH = os.path.join("results", "ml_inference_eval.json")
SNAPSHOT_HOURS = ["07:30", "10:00", "12:00", "15:00", "17:30", "19:00"]
REPORT_K = [1, 3, 5, 10, 20, 30]
URBAN_MAX_M = 40000  # lộ trình <= 40km xem là nội thành
WARMUP_MINUTES = [8, 4]


def evaluate(date, hours=SNAPSHOT_HOURS, max_stops_ahead=30):
  passenger, eta = inf.load_models()
  network = inf.load_route_network()
  visits = fe.load_lake("silver", "stop_visits", columns=["trip_id", "vehicle_id", "stop_id", "arrival_ts"])
  parts = []
  for h in hours:
    # Mô phỏng service đã chạy vài phút trước đó: gọi định vị ở t-8 và t-4 phút để có
    # vị trí trước của từng chuyến (TRIP_POS), giống khi service chạy liên tục.
    inf.TRIP_POS.clear()
    t = pd.Timestamp(f"{date} {h}")
    for back in WARMUP_MINUTES:
      warm, _ = inf.live_buses_from_silver(str(t - pd.Timedelta(minutes=back)))
      if not warm.empty:
        inf.build_bus_rows(warm, network, 1)
    buses, now_local = inf.live_buses_from_silver(str(t))
    if buses.empty:
      continue
    rows = inf.build_bus_rows(buses, network, max_stops_ahead)
    rows = inf.predict_rows(rows, passenger, eta, now_local)
    rows["trip_id"] = rows["bus_key"]
    now_utc = pd.Timestamp(now_local).tz_convert("UTC").tz_localize(None)
    m = rows.merge(visits, on=["trip_id", "vehicle_id", "stop_id"], how="left")
    m["actual_s"] = (m["arrival_ts"] - now_utc).dt.total_seconds()
    parts.append(m.assign(snapshot=h))
  m = pd.concat(parts, ignore_index=True)

  n = len(m)
  missing = int(m["actual_s"].isna().sum())       # xe không ghé trạm này (simulator bỏ qua)
  passed = int((m["actual_s"] < 0).sum())         # định vị sai: xe đã qua trạm
  ok = m[m["actual_s"] >= 0].copy()
  ok["abs_err_s"] = (ok["eta_s"] - ok["actual_s"]).abs()

  print(f"[*] {len(parts)} ảnh chụp ngày {date}, {m['trip_id'].nunique()} xe (chuyến), {n:,} cặp (xe, trạm)")
  print(f"    không có lần ghé thực tế: {missing} ({missing/n:.1%}) | "
        f"xe thực ra đã qua trạm: {passed} ({passed/n:.1%})")
  report = {"n_pairs": n, "missing_actual": missing, "already_passed": passed}
  # Tuyến liên tỉnh rất dài (vd Sân bay - Vũng Tàu chỉ có 2 trạm, cách ~70km) có ít dữ liệu
  # và sai số lớn -> báo cáo riêng để không che mất kết quả của tuyến nội thành.
  groups = {"all": ok, "urban_le_40km": ok[ok["route_var_distance_m"] <= URBAN_MAX_M],
            "long_gt_40km": ok[ok["route_var_distance_m"] > URBAN_MAX_M]}
  for gname, g in groups.items():
    print(f"  [{gname}] {g['trip_id'].nunique()} xe")
    report[gname] = {}
    for k in REPORT_K:
      e = g[g["k"] == k]
      if e.empty:
        continue
      report[gname][k] = {"MAE_s": float(e["abs_err_s"].mean()),
                          "median_abs_err_s": float(e["abs_err_s"].median()),
                          "mean_actual_s": float(e["actual_s"].mean()), "n": int(len(e))}
      print(f"    trạm thứ {k:>2}: MAE {e['abs_err_s'].mean():7.1f}s | trung vị {e['abs_err_s'].median():6.1f}s "
            f"| thời gian thực tế TB {e['actual_s'].mean()/60:5.1f} phút | n={len(e)}")
  os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
  with open(OUT_PATH, "w", encoding="utf-8") as f:
    json.dump(report, f, ensure_ascii=False, indent=2)
  print(f"[✓] Đã lưu: {OUT_PATH}")
  return report


if __name__ == "__main__":
  ap = argparse.ArgumentParser()
  ap.add_argument("--date", required=True, help="ngày trong tập test, vd 2026-10-07")
  evaluate(ap.parse_args().date)
