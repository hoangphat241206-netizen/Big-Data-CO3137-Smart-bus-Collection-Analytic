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
  stops = stops.drop_duplicates(["route_id", "route_var_id", "stop_order"])
  paths = read("dim_paths.csv").rename(columns={
      "RouteId": "route_id", "RouteVarId": "route_var_id", "PointOrder": "point_order",
      "Lat": "lat", "Lng": "lng"})
  stops = add_stop_geo_order(stops, paths)
  path_arrays = build_path_arrays(paths)

  rv = read("dim_route_vars.csv").rename(columns={
      "RouteId": "route_id", "RouteVarId": "route_var_id", "Distance": "route_var_distance_m",
      "RunningTime": "route_var_running_time_min", "Outbound": "is_outbound"})
  rv["is_outbound"] = rv["is_outbound"].astype(str).str.lower().isin(["true", "1"]).astype(int)
  routes = read("dim_routes.csv").rename(columns={"RouteId": "route_id", "RouteNo": "route_no"})

  net = (stops[["route_id", "route_var_id", "stop_id", "stop_order", "stop_geo_order", "path_pos",
                "stop_type", "zone",
                "lat", "lng", "route_count"]]
         .merge(rv[["route_id", "route_var_id", "route_var_distance_m",
                    "route_var_running_time_min", "is_outbound"]],
                on=["route_id", "route_var_id"], how="left")
         .merge(routes[["route_id", "route_no"]], on="route_id", how="left"))
  net["route_no"] = net["route_no"].astype(str)
  network = {}
  for k, g in net.groupby(["route_id", "route_var_id"]):
    g = g.sort_values("stop_geo_order").reset_index(drop=True)
    g.attrs["path"] = path_arrays.get(k)  # (lat, lng, quãng đường cộng dồn) của lộ trình
    network[k] = g
  return network


def build_path_arrays(paths):
  """Mỗi lộ trình: mảng lat, lng và quãng đường cộng dồn (m) dọc theo các điểm dim_paths."""
  out = {}
  for k, g in paths.sort_values("point_order").groupby(["route_id", "route_var_id"]):
    lat, lng = g["lat"].to_numpy(float), g["lng"].to_numpy(float)
    step = haversine_m(lat[:-1], lng[:-1], lat[1:], lng[1:]) if len(g) > 1 else np.array([])
    out[k] = (lat, lng, np.concatenate([[0.0], np.cumsum(step)]))
  return out


def add_stop_geo_order(stops, paths, radius_m=30.0):
  """Sắp trạm theo vị trí THẬT trên lộ trình (giống add_stop_geo_order bên Spark của Nhật).

  Nhãn StopOrder của nguồn có trạm lệch thứ tự và 29 trạm lặp trong cùng lượt, nên:
  gán mỗi trạm vào điểm lộ trình (dim_paths) đầu tiên nằm trong bán kính 30m (không có thì
  lấy điểm gần nhất), sắp xếp theo vị trí đó; trạm lặp chỉ giữ lần được đi qua trước.
  """
  out = []
  path_groups = {k: g.sort_values("point_order") for k, g in paths.groupby(["route_id", "route_var_id"])}
  for key, g in stops.groupby(["route_id", "route_var_id"]):
    pg = path_groups.get(key)
    g = g.copy()
    if pg is None or pg.empty:
      g["_pos"] = g["stop_order"].astype(float)
    else:
      d = haversine_m(g["lat"].to_numpy()[:, None], g["lng"].to_numpy()[:, None],
                      pg["lat"].to_numpy()[None, :], pg["lng"].to_numpy()[None, :])
      inside = d <= radius_m
      first_inside = np.where(inside.any(axis=1), inside.argmax(axis=1), d.argmin(axis=1))
      g["_pos"] = first_inside
    g = (g.sort_values(["_pos", "stop_order"]).drop_duplicates("stop_id")
          .reset_index(drop=True))
    g["stop_geo_order"] = np.arange(len(g))
    out.append(g.rename(columns={"_pos": "path_pos"}))
  return pd.concat(out, ignore_index=True)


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
  # Lọc trước partition theo ngày để tránh nạp toàn bộ Silver (~10GB) vào RAM
  filters = [("date", "==", snapshot_time.split()[0])] if snapshot_time else None
  gps = fe.load_lake_filtered("silver", "fact_bus_gps", columns=cols, filters=filters)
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


def locate_bus(bus, stops):
  """Xác định trạm SẮP tới của xe và phần quãng đường còn lại của đoạn đang chạy.

  Chiếu vị trí xe lên lộ trình (điểm dim_paths gần nhất), so với vị trí các trạm trên lộ trình
  (path_pos). Trả về (chỉ số trạm kế tiếp, tỉ lệ còn lại của đoạn trạm trước -> trạm kế tiếp).
  """
  if bus["status"] == "AT_STOP" and bus["stop_id"] > 0:
    hit = np.flatnonzero(stops["stop_id"].to_numpy() == bus["stop_id"])
    if len(hit):
      return int(hit[0]) + 1, 1.0  # đang đứng ở trạm -> trạm sau, còn nguyên đoạn
  path = stops.attrs.get("path")
  pos = stops["path_pos"].to_numpy()
  if path is None:
    d = haversine_m(bus["latitude"], bus["longitude"], stops["lat"].to_numpy(), stops["lng"].to_numpy())
    return int(np.argmin(d)), 1.0
  lat, lng, cum = path
  bus_pos = int(np.argmin(haversine_m(bus["latitude"], bus["longitude"], lat, lng)))
  j = int(np.searchsorted(pos, bus_pos, side="right"))  # trạm đầu tiên nằm SAU vị trí xe
  if j == 0 or j >= len(stops):
    return j, 1.0
  seg_len = cum[int(pos[j])] - cum[int(pos[j - 1])]
  remain = cum[int(pos[j])] - cum[bus_pos]
  frac = float(np.clip(remain / seg_len, 0.0, 1.0)) if seg_len > 0 else 1.0
  return j, frac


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
    j, frac = locate_bus(bus, stops)
    if j >= len(stops):
      continue  # xe đã tới trạm cuối
    for k, idx in enumerate(range(j, min(len(stops), j + max_stops_ahead)), start=1):
      to = stops.iloc[idx]
      frm = stops.iloc[idx - 1] if idx > 0 else to
      if idx == 0:  # xe chưa tới trạm đầu tuyến
        dist = float(haversine_m(bus["latitude"], bus["longitude"], to["lat"], to["lng"]))
      else:
        # Luôn dùng khoảng cách CẢ đoạn trạm -> trạm (giống dữ liệu train), rồi nhân với
        # phần còn lại `frac` ở đoạn đầu. Đưa thẳng khoảng cách "xe -> trạm" vào mô hình
        # sẽ tạo tổ hợp đặc trưng chưa từng thấy khi train (đoạn dài nhưng khoảng cách ngắn).
        dist = float(haversine_m(frm["lat"], frm["lng"], to["lat"], to["lng"]))
      # Quãng đường THẬT dọc lộ trình giữa 2 trạm (dùng cho đoạn chưa có trong dữ liệu train)
      path = stops.attrs.get("path")
      path_dist = (float(path[2][int(to["path_pos"])] - path[2][int(frm["path_pos"])])
                   if path is not None and idx > 0 else dist)
      rows.append({
          "vehicle_id": bus["vehicle_id"], "k": k, "bus_load": bus.get("passenger_load", 0),
          "frac": frac if k == 1 else 1.0, "path_dist_m": max(path_dist, dist),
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


def predict_passengers(rows, passenger, max_load=80):
  """Dự báo khách lên/xuống tại từng trạm phía trước.

  Nếu mô hình dùng avg_load_before (số khách trên xe trước khi tới trạm) thì dự báo TUẦN TỰ
  theo k: trạm 1 dùng số khách hiện tại của xe; trạm k+1 dùng
  load_k + lên_k - xuống_k (giá trị dự báo), giống cách simulator cập nhật tải.
  """
  feats, cats, models = passenger["features"], passenger["categories"], passenger["models"]
  rows = rows.sort_values(["vehicle_id", "k"]).reset_index(drop=True)
  if "avg_load_before" not in feats:
    px, _ = fe.extract_spatial_features(rows[feats], cats)
    rows["predicted_boarding"] = models["boarding"].predict(px)
    rows["predicted_alighting"] = models["alighting"].predict(px)
    return rows

  rows["avg_load_before"] = np.nan
  rows["predicted_boarding"] = np.nan
  rows["predicted_alighting"] = np.nan
  load = rows.loc[rows["k"] == 1].set_index("vehicle_id")["bus_load"].astype(float)
  for k in range(1, int(rows["k"].max()) + 1):
    idx = rows.index[rows["k"] == k]
    cur = rows.loc[idx]
    rows.loc[idx, "avg_load_before"] = cur["vehicle_id"].map(load).to_numpy()
    px, _ = fe.extract_spatial_features(rows.loc[idx, feats], cats)
    b = models["boarding"].predict(px)
    a = np.minimum(models["alighting"].predict(px), rows.loc[idx, "avg_load_before"].to_numpy())
    rows.loc[idx, "predicted_boarding"] = b
    rows.loc[idx, "predicted_alighting"] = a
    new_load = np.clip(rows.loc[idx, "avg_load_before"].to_numpy() + b - a, 0, max_load)
    load = pd.Series(new_load, index=cur["vehicle_id"].to_numpy())
  return rows


def predict_rows(rows, passenger, eta, now_local):
  """Gắn dự báo khách lên/xuống, thời gian chạy đoạn, dwell và ETA cộng dồn cho từng dòng."""
  ctx = time_context(now_local)
  for c, v in ctx.items():
    rows[c] = v
  rows = fe.extract_time_features(rows)

  # --- Mô hình 1: khách lên/xuống tại trạm ---
  rows = rows.merge(passenger["hist_lookup"], on=["route_id", "route_var_id", "stop_id"], how="left")
  rows = predict_passengers(rows, passenger)

  # --- Mô hình 2: thời gian chạy từng đoạn ---
  seg_key = ["route_id", "route_var_id", "from_stop_id", "to_stop_id"]
  rows = rows.merge(eta["hist_speed"], on=seg_key, how="left")
  rows = rows.merge(eta["hist_speed_rush"], on=seg_key + ["is_rush_hour"], how="left")
  sx, _ = fe.extract_spatial_features(rows[eta["features"]], eta["categories"])
  pred = np.clip(eta["segment_model"].predict(sx), 0, None)
  # Đoạn chưa từng xuất hiện khi train (không có hist_speed_seg), vd tuyến liên tỉnh chỉ có
  # 2 trạm cách nhau ~70km: mô hình cây không ngoại suy được -> dùng quãng đường dọc lộ trình
  # chia vận tốc trung vị theo giờ cao điểm.
  unseen = rows["hist_speed_seg"].isna().to_numpy()
  if unseen.any():
    v = rows["is_rush_hour"].map(eta.get("fallback_speed_ms", {})).fillna(eta["default_speed_ms"])
    pred = np.where(unseen, rows["path_dist_m"] / v, pred)
  rows["pred_travel_s"] = pred * rows["frac"]
  rows["used_fallback"] = unseen.astype(int)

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
