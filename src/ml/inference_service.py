"""Module inference_service: Nạp 2 mô hình AI đã train và ghi dự báo vào PostgreSQL.

Dành cho: Nguyên (AI / Data Scientist)

Luồng xử lý mỗi chu kỳ:
  1. Lấy vị trí mới nhất của các xe đang chạy (PostgreSQL `live_bus_status`, do job Spark
     Streaming của Nhật UPSERT liên tục).
  2. Với mỗi xe: xác định trạm kế tiếp trên lộ trình (dim_stops), lấy tối đa N trạm phía trước.
  3. Mô hình 1 dự báo khách lên/xuống tại từng trạm -> dwell time (hồi quy tuyến tính).
     Mô hình 2 dự báo thời gian chạy từng đoạn -> cộng dồn ra ETA tới từng trạm.
  4. Mỗi (trạm, tuyến) giữ ETA nhỏ nhất (= chuyến xe sắp tới gần nhất).
  5. Ghi vào bảng `stop_predictions` cho API của Minh (/api/stops/{stop_id}/predictions).

Chạy:
  python -m src.ml.inference_service --once                  # 1 lần, ghi Postgres
  python -m src.ml.inference_service --interval 30           # lặp mỗi 30 giây
  # Không có Postgres/Kafka: lấy "ảnh chụp" vị trí xe từ Silver, ghi ra CSV để kiểm tra
  STORAGE_MODE=local python -m src.ml.inference_service --once --live-source silver --dry-run
"""

import argparse
import math
import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import joblib
import numpy as np
import pandas as pd

from src.ml.features import feature_engineering as fe
from src.processing import config

ARTIFACTS_DIR = os.path.join("src", "ml", "artifacts")
VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
DRY_RUN_CSV = os.path.join("results", "stop_predictions_preview.csv")


# ---------------------------------------------------------------------------
# Nạp mô hình & danh mục
# ---------------------------------------------------------------------------
def load_models(artifacts_dir=ARTIFACTS_DIR):
  """Nạp passenger_model và eta_model đã huấn luyện."""
  passenger = joblib.load(os.path.join(artifacts_dir, "passenger_model.joblib"))
  eta = joblib.load(os.path.join(artifacts_dir, "eta_model.joblib"))
  return passenger, eta


def load_route_network(master_dir=None):
  """Đọc dim_stops + dim_route_vars + dim_routes thành 1 bảng trạm theo lộ trình."""
  master_dir = master_dir or config.MASTER_DIR
  read = lambda n: pd.read_csv(os.path.join(master_dir, n), encoding="utf-8-sig")
  stops = read("dim_stops.csv").rename(columns={
      "StopId": "stop_id", "RouteId": "route_id", "RouteVarId": "route_var_id",
      "StopOrder": "stop_order", "StopType": "stop_type", "Zone": "zone",
      "Lat": "lat", "Lng": "lng", "Routes": "routes"})
  stops["route_count"] = stops["routes"].map(fe.count_routes)
  stops = (stops.drop_duplicates(["route_id", "route_var_id", "stop_order"])
                .sort_values(["route_id", "route_var_id", "stop_order"]))

  rv = read("dim_route_vars.csv").rename(columns={
      "RouteId": "route_id", "RouteVarId": "route_var_id", "Distance": "route_var_distance_m",
      "RunningTime": "route_var_running_time_min", "Outbound": "is_outbound"})
  rv["is_outbound"] = rv["is_outbound"].astype(str).str.lower().isin(["true", "1"]).astype(int)
  routes = read("dim_routes.csv").rename(columns={"RouteId": "route_id", "RouteNo": "route_no"})

  net = (stops[["route_id", "route_var_id", "stop_id", "stop_order", "stop_type", "zone",
                "lat", "lng", "route_count"]]
         .merge(rv[["route_id", "route_var_id", "route_var_distance_m",
                    "route_var_running_time_min", "is_outbound"]],
                on=["route_id", "route_var_id"], how="left")
         .merge(routes[["route_id", "route_no"]], on="route_id", how="left"))
  net["route_no"] = net["route_no"].astype(str)
  return {k: g.reset_index(drop=True) for k, g in net.groupby(["route_id", "route_var_id"])}


# ---------------------------------------------------------------------------
# Lấy vị trí xe
# ---------------------------------------------------------------------------
def get_engine():
  from sqlalchemy import create_engine
  url = (f"postgresql+psycopg2://{config.POSTGRES_USER}:{config.POSTGRES_PASSWORD}"
         f"@{config.POSTGRES_HOST}:{config.POSTGRES_PORT}/{config.POSTGRES_DB}")
  return create_engine(url)


def live_buses_from_postgres(engine, max_age_minutes=10):
  """Vị trí mới nhất mỗi xe trong live_bus_status (bỏ xe đã mất tín hiệu quá lâu)."""
  q = """
    SELECT vehicle_id, trip_id, route_id, route_var_id, latitude, longitude,
           status, stop_id, passenger_load, timestamp
    FROM live_bus_status
    WHERE timestamp >= (SELECT MAX(timestamp) FROM live_bus_status) - INTERVAL '%d minutes'
  """ % int(max_age_minutes)
  return pd.read_sql(q, engine)


def live_buses_from_silver(snapshot_time=None):
  """Chế độ kiểm thử: dựng "live_bus_status" từ Silver fact_bus_gps tại 1 thời điểm.

  snapshot_time: chuỗi giờ Việt Nam, vd "2026-10-07 07:30". Mặc định 7:30 ngày cuối.
  Trả về (buses, now_local).
  """
  cols = ["vehicle_id", "trip_id", "route_id", "route_var_id", "latitude", "longitude",
          "status", "stop_id", "passenger_load", "timestamp", "date"]
  gps = fe.load_lake("silver", "fact_bus_gps", columns=cols)
  gps["date"] = gps["date"].astype(str)
  if snapshot_time is None:
    snapshot_time = f"{max(gps['date'].unique())} 07:30"
  now_local = pd.Timestamp(snapshot_time).tz_localize(VN_TZ)
  # pandas đọc timestamp Spark ở dạng UTC "naive" -> đổi sang UTC để so sánh
  now_utc = now_local.tz_convert("UTC").tz_localize(None)
  recent = gps[(gps["timestamp"] <= now_utc) & (gps["timestamp"] > now_utc - pd.Timedelta(minutes=2))]
  buses = (recent.sort_values("timestamp").groupby("vehicle_id").tail(1)
                 .drop(columns="date").reset_index(drop=True))
  buses["route_id"] = buses["route_id"].astype(int)
  return buses, now_local.to_pydatetime()


# ---------------------------------------------------------------------------
# Dự báo
# ---------------------------------------------------------------------------
def haversine_m(lat1, lon1, lat2, lon2):
  r = 6371000.0
  p1, p2 = np.radians(lat1), np.radians(lat2)
  dp, dl = p2 - p1, np.radians(np.asarray(lon2) - np.asarray(lon1))
  a = np.sin(dp / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
  return 2 * r * np.arcsin(np.sqrt(a))


def next_stop_index(bus, stops):
  """Chỉ số (trong bảng stops của lộ trình) của trạm xe SẮP tới."""
  if bus["status"] == "AT_STOP" and bus["stop_id"] > 0:
    hit = np.flatnonzero(stops["stop_id"].to_numpy() == bus["stop_id"])
    if len(hit):
      return int(hit[0]) + 1  # đang đứng ở trạm này -> trạm sau là trạm kế tiếp
  d = haversine_m(bus["latitude"], bus["longitude"], stops["lat"].to_numpy(), stops["lng"].to_numpy())
  i = int(np.argmin(d))
  if i + 1 < len(stops):
    # Nếu xe gần trạm i+1 hơn khoảng cách (i -> i+1) thì xe đã qua trạm i
    d_next = d[i + 1]
    d_seg = haversine_m(stops.at[i, "lat"], stops.at[i, "lng"], stops.at[i + 1, "lat"], stops.at[i + 1, "lng"])
    if d_next < d_seg:
      return i + 1
  return i


def time_context(now_local):
  hour = now_local.hour + now_local.minute / 60.0
  return {
      "hour": now_local.hour,
      "day_of_week": (now_local.weekday() + 1) % 7 + 1,  # quy ước Spark: 1 = Chủ nhật
      "is_rush_hour": int((7 <= hour < 8.5) or (16.5 <= hour < 18.5)),
  }


def build_bus_rows(buses, network, max_stops_ahead):
  """Mỗi dòng = (xe, trạm phía trước thứ k): thông tin đoạn từ trạm trước đó tới trạm này."""
  rows = []
  for bus in buses.to_dict("records"):
    stops = network.get((int(bus["route_id"]), int(bus["route_var_id"])))
    if stops is None or len(stops) < 2:
      continue
    j = next_stop_index(bus, stops)
    if j >= len(stops):
      continue  # xe đã tới trạm cuối
    for k, idx in enumerate(range(j, min(len(stops), j + max_stops_ahead)), start=1):
      to = stops.iloc[idx]
      frm = stops.iloc[idx - 1] if idx > 0 else to
      if k == 1:  # đoạn đầu: từ vị trí hiện tại của xe tới trạm kế tiếp
        dist = float(haversine_m(bus["latitude"], bus["longitude"], to["lat"], to["lng"]))
      else:
        dist = float(haversine_m(frm["lat"], frm["lng"], to["lat"], to["lng"]))
      rows.append({
          "vehicle_id": bus["vehicle_id"], "k": k, "bus_load": bus.get("passenger_load", 0),
          "route_id": int(bus["route_id"]), "route_var_id": int(bus["route_var_id"]),
          "route_no": to["route_no"], "stop_id": int(to["stop_id"]),
          "from_stop_id": int(frm["stop_id"]), "to_stop_id": int(to["stop_id"]),
          "distance_m": dist, "from_stop_order": int(frm["stop_order"]),
          "from_stop_type": frm["stop_type"], "stop_order": int(to["stop_order"]),
          "stop_type": to["stop_type"], "zone": to["zone"], "route_count": to["route_count"],
          "is_outbound": to["is_outbound"], "route_var_distance_m": to["route_var_distance_m"],
          "route_var_running_time_min": to["route_var_running_time_min"],
      })
  return pd.DataFrame(rows)


def predict_rows(rows, passenger, eta, now_local):
  """Gắn dự báo khách lên/xuống, thời gian chạy đoạn, dwell và ETA cộng dồn cho từng dòng."""
  ctx = time_context(now_local)
  for c, v in ctx.items():
    rows[c] = v
  rows = fe.extract_time_features(rows)

  # --- Mô hình 1: khách lên/xuống tại trạm ---
  rows = rows.merge(passenger["hist_lookup"], on=["route_id", "route_var_id", "stop_id"], how="left")
  if "avg_load_before" in passenger["features"]:
    rows["avg_load_before"] = rows["bus_load"]  # xấp xỉ: số khách trên xe hiện tại
  px, _ = fe.extract_spatial_features(rows[passenger["features"]], passenger["categories"])
  rows["predicted_boarding"] = passenger["models"]["boarding"].predict(px)
  rows["predicted_alighting"] = passenger["models"]["alighting"].predict(px)

  # --- Mô hình 2: thời gian chạy từng đoạn ---
  seg_key = ["route_id", "route_var_id", "from_stop_id", "to_stop_id"]
  rows = rows.merge(eta["hist_speed"], on=seg_key, how="left")
  rows = rows.merge(eta["hist_speed_rush"], on=seg_key + ["is_rush_hour"], how="left")
  sx, _ = fe.extract_spatial_features(rows[eta["features"]], eta["categories"])
  rows["pred_travel_s"] = np.clip(eta["segment_model"].predict(sx), 0, None)

  # --- Dwell ở trạm trung gian + ETA cộng dồn ---
  x = rows[["predicted_boarding", "predicted_alighting"]].to_numpy(float)
  rows["pred_dwell_s"] = np.clip(eta["dwell_model"].predict(x), 0, None)
  rows = rows.sort_values(["vehicle_id", "k"])
  g = rows.groupby("vehicle_id")
  # ETA tới trạm k = tổng travel(1..k) + tổng dwell tại các trạm 1..k-1
  rows["eta_s"] = g["pred_travel_s"].cumsum() + g["pred_dwell_s"].cumsum() - rows["pred_dwell_s"]
  return rows


def to_stop_predictions(rows, now_local):
  """Mỗi (trạm, tuyến): giữ xe có ETA nhỏ nhất -> đúng định dạng bảng stop_predictions."""
  best = rows.sort_values("eta_s").drop_duplicates(["stop_id", "route_id"])
  out = best[["stop_id", "route_id", "route_no", "eta_s",
              "predicted_boarding", "predicted_alighting"]].rename(columns={"eta_s": "next_bus_eta_seconds"})
  out["next_bus_eta_seconds"] = out["next_bus_eta_seconds"].round(1)
  out["predicted_boarding"] = out["predicted_boarding"].round(2)
  out["predicted_alighting"] = out["predicted_alighting"].round(2)
  out["predicted_at"] = now_local.replace(tzinfo=None)  # cột TIMESTAMP (giờ Việt Nam)
  return out.sort_values(["route_id", "stop_id"]).reset_index(drop=True)


def save_predictions(df, engine, keep_hours=1):
  """Ghi vào stop_predictions và xóa bản dự báo cũ hơn keep_hours để bảng không phình to."""
  from sqlalchemy import text
  df.to_sql("stop_predictions", engine, if_exists="append", index=False, method="multi", chunksize=5000)
  with engine.begin() as conn:
    conn.execute(text("DELETE FROM stop_predictions WHERE predicted_at < :t"),
                 {"t": df["predicted_at"].iloc[0] - pd.Timedelta(hours=keep_hours)})


def predict_and_save(engine=None, passenger=None, eta=None, network=None, live_source="postgres",
                     snapshot_time=None, max_stops_ahead=30, dry_run=False):
  """1 chu kỳ: lấy vị trí xe -> dự báo -> ghi stop_predictions (hoặc CSV nếu dry_run)."""
  t0 = time.time()
  if live_source == "silver":
    buses, now_local = live_buses_from_silver(snapshot_time)
  else:
    buses, now_local = live_buses_from_postgres(engine), datetime.now(VN_TZ)
  if buses.empty:
    print("[!] Không có xe nào đang chạy -> bỏ qua chu kỳ này")
    return None

  rows = build_bus_rows(buses, network, max_stops_ahead)
  rows = predict_rows(rows, passenger, eta, now_local)
  preds = to_stop_predictions(rows, now_local)

  if dry_run:
    os.makedirs(os.path.dirname(DRY_RUN_CSV), exist_ok=True)
    preds.to_csv(DRY_RUN_CSV, index=False, encoding="utf-8-sig")
    where = DRY_RUN_CSV
  else:
    save_predictions(preds, engine)
    where = "PostgreSQL stop_predictions"
  print(f"[✓] {now_local:%Y-%m-%d %H:%M} | {len(buses):,} xe | {len(preds):,} trạm có dự báo "
        f"| ghi vào {where} | {time.time() - t0:.1f}s")
  return preds


def main():
  ap = argparse.ArgumentParser(description="Smart Bus - AI inference service")
  ap.add_argument("--once", action="store_true", help="chạy 1 chu kỳ rồi thoát")
  ap.add_argument("--interval", type=int, default=30, help="số giây giữa 2 chu kỳ")
  ap.add_argument("--live-source", choices=["postgres", "silver"], default="postgres")
  ap.add_argument("--snapshot-time", default=None, help='với --live-source silver, vd "2026-10-07 07:30"')
  ap.add_argument("--max-stops-ahead", type=int, default=30)
  ap.add_argument("--dry-run", action="store_true", help="ghi CSV thay vì PostgreSQL")
  args = ap.parse_args()

  passenger, eta = load_models()
  network = load_route_network()
  engine = None if (args.dry_run and args.live_source == "silver") else get_engine()
  print(f"[*] Inference service: {len(network)} lộ trình, nguồn vị trí xe = {args.live_source}")
  while True:
    predict_and_save(engine, passenger, eta, network, args.live_source, args.snapshot_time,
                     args.max_stops_ahead, args.dry_run)
    if args.once:
      break
    time.sleep(args.interval)


if __name__ == "__main__":
  main()
