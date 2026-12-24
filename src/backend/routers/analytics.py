"""API Router: Phân tích lưu lượng, Heatmap, ML Insights và Benchmark Spark.

Dành cho: Minh (Software Engineer)
Phục vụ Trang 2 (Analytics & Heatmap), Trang 3 (ML Insights) và Trang 4 (Pipeline Monitor).
"""

import collections
import csv
import json
import os
from pathlib import Path
from typing import Any, Dict, List
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import FileResponse
from sqlalchemy import text
from sqlalchemy.orm import Session
from src.backend.database import get_db

router = APIRouter(prefix="/api", tags=["Analytics, ML & Benchmarks"])

REPO_ROOT = Path(__file__).resolve().parents[3]
RESULTS_DIR = REPO_ROOT / "results"
FIGURES_DIR = RESULTS_DIR / "figures"
GOLD_PASSENGER_DIR = REPO_ROOT / "data" / "lake" / "gold" / "features" / "gold_stop_passenger_features"
_GOLD_CACHE: Dict[str, Any] = {}


def _is_rush_hour(hour: int) -> tuple[bool, float]:
  """Khớp quy ước giờ cao điểm simulator & Gold: 7:00-8:30 và 16:30-18:30."""
  if hour in (7, 17):
    return True, 1.0
  if hour in (8, 16, 18):
    return True, 0.5
  return False, 0.0


def _estimate_stop_boarding(route_count: int, stop_type: str | None) -> tuple[float, float]:
  """Ước lượng lượng khách lên/ngày và hệ số trạm trung chuyển (tránh lặp giữa heatmap & top_stops)."""
  hub_bonus = 1.65 if (stop_type or "") in ("Bến xe", "Nhà chờ", "Ga Metro Số 1") else 1.0
  est_boarding = round(route_count * (10.0 if hub_bonus > 1 else 4.2) * 14.0, 1)
  return est_boarding, hub_bonus


def _gold_stop_daily_map() -> Dict[int, tuple[float, float]]:
  """Tính tổng khách lên/xuống TB mỗi ngày theo stop_id từ Gold Feature Store (có cache)."""
  if "stop_daily" in _GOLD_CACHE:
    return _GOLD_CACHE["stop_daily"]
  gold_df = _try_load_gold_passenger_df(
      columns=["stop_id", "date", "sum_boarding", "sum_alighting"]
  )
  if gold_df is None or gold_df.empty:
    _GOLD_CACHE["stop_daily"] = {}
    return {}
  try:
    daily = (
        gold_df.groupby(["stop_id", "date"], as_index=False)
        .agg(b=("sum_boarding", "sum"), a=("sum_alighting", "sum"))
        .groupby("stop_id", as_index=False)
        .agg(b=("b", "mean"), a=("a", "mean"))
    )
    res = {
        int(r["stop_id"]): (round(float(r["b"]), 1), round(float(r["a"]), 1))
        for _, r in daily.iterrows()
    }
    _GOLD_CACHE["stop_daily"] = res
    return res
  except Exception:
    return {}


def _read_json(path: Path) -> Dict[str, Any]:
  if not path.exists():
    return {}
  with path.open("r", encoding="utf-8") as f:
    return json.load(f)


def _try_load_gold_passenger_df(columns: List[str] | None = None):
  """Đọc bảng Gold passenger nếu có sẵn trong data/lake/gold/features/."""
  if not GOLD_PASSENGER_DIR.exists():
    return None
  try:
    import pandas as pd

    return pd.read_parquet(GOLD_PASSENGER_DIR, columns=columns)
  except Exception:
    return None


@router.get("/analytics/overview", summary="KPI tổng quan hệ thống và mạng lưới xe buýt")
def get_analytics_overview(db: Session = Depends(get_db)):
  """Tổng hợp KPI live từ live_bus_status và quy mô danh mục từ dim_*."""
  master = db.execute(text("""
      SELECT
          (SELECT COUNT(*) FROM dim_routes) AS total_routes,
          (SELECT COUNT(*) FROM dim_route_vars) AS total_route_vars,
          (SELECT COUNT(DISTINCT stop_id) FROM dim_stops) AS total_unique_stops;
  """)).fetchone()

  live = db.execute(text("""
      SELECT
          COUNT(*) AS live_buses,
          COUNT(*) FILTER (WHERE status = 'MOVING') AS moving_buses,
          COUNT(*) FILTER (WHERE status = 'CONGESTED') AS congested_buses,
          COUNT(*) FILTER (WHERE status = 'AT_STOP') AS at_stop_buses,
          COALESCE(AVG(speed_kmh), 0.0) AS avg_speed_kmh,
          COALESCE(AVG(passenger_load), 0.0) AS avg_passenger_load,
          COALESCE(SUM(passenger_load), 0) AS total_passengers_onboard,
          MAX(timestamp) AS last_updated
      FROM live_bus_status;
  """)).fetchone()

  return {
      "total_routes": int(master[0] or 0),
      "total_route_vars": int(master[1] or 0),
      "total_unique_stops": int(master[2] or 0),
      "live_buses": int(live[0] or 0),
      "moving_buses": int(live[1] or 0),
      "congested_buses": int(live[2] or 0),
      "at_stop_buses": int(live[3] or 0),
      "avg_speed_kmh": round(float(live[4] or 0.0), 2),
      "avg_passenger_load": round(float(live[5] or 0.0), 1),
      "total_passengers_onboard": int(live[6] or 0),
      "last_updated": live[7],
      "data_source": "postgresql",
  }


@router.get(
    "/analytics/passengers-by-hour",
    summary="Phân bố lượng khách lên/xuống theo khung giờ 0h-23h",
)
def get_passengers_by_hour(db: Session = Depends(get_db)):
  """Ưu tiên đọc từ Gold Feature Store; nếu chưa sinh local thì tính theo phân bố simulator & cấu trúc trạm thật."""
  if "hourly_points" in _GOLD_CACHE:
    return {"source": "gold_stop_passenger_features", "points": _GOLD_CACHE["hourly_points"]}

  gold_df = _try_load_gold_passenger_df(
      columns=["hour", "sum_boarding", "sum_alighting", "avg_passenger_load", "rush_share", "n_visits"]
  )
  if gold_df is not None and not gold_df.empty:
    grouped = (
        gold_df.groupby("hour", as_index=False)
        .agg(
            boarding=("sum_boarding", "mean"),
            alighting=("sum_alighting", "mean"),
            avg_load=("avg_passenger_load", "mean"),
            rush_share=("rush_share", "mean"),
            visits=("n_visits", "sum"),
        )
        .sort_values("hour")
    )
    by_hour = {int(r["hour"]): r for _, r in grouped.iterrows()}
    points = []
    for h in range(24):
      is_rush, default_share = _is_rush_hour(h)
      row = by_hour.get(h)
      b = round(float(row["boarding"]) * max(1, float(row["visits"]) / 24.0), 1) if row is not None else 0.0
      a = round(float(row["alighting"]) * max(1, float(row["visits"]) / 24.0), 1) if row is not None else 0.0
      load = round(float(row["avg_load"]), 1) if row is not None else 0.0
      share = round(float(row["rush_share"]), 2) if row is not None else default_share
      points.append({
          "hour": h,
          "label": f"{h:02d}:00",
          "boarding": b,
          "alighting": a,
          "total_passengers": round(b + a, 1),
          "avg_load": load,
          "is_rush_hour": bool(share >= 0.5 or is_rush),
          "rush_share": share,
      })
    _GOLD_CACHE["hourly_points"] = points
    return {"source": "gold_stop_passenger_features", "points": points}

  # Tính theo thống kê trạm thật trong PostgreSQL kết hợp đúng luật sinh của bus_gps_simulator.py
  stop_stats = db.execute(text("""
      SELECT
          COUNT(*) AS total_rows,
          COUNT(*) FILTER (WHERE stop_type IN ('Bến xe', 'Nhà chờ')) AS hub_rows,
          (SELECT COUNT(*) FROM dim_route_vars) AS total_vars
      FROM dim_stops;
  """)).fetchone()
  """
  [CODE CŨ]
  total_rows = int(stop_stats[0] or 14060)
  hub_rows = int(stop_stats[1] or 4069)
  """
  total_rows = int(stop_stats[0] or 14168)
  hub_rows = int(stop_stats[1] or 4069)
  total_vars = int(stop_stats[2] or 340)
  normal_rows = max(0, total_rows - hub_rows)

  # Khung giờ hoạt động simulator: 05:00 - 22:00 (đỉnh 07:00-08:30 và 16:30-18:30)
  trip_weights = {
      5: 0.45, 6: 0.78, 7: 1.0, 8: 0.96, 9: 0.74, 10: 0.66, 11: 0.70,
      12: 0.64, 13: 0.68, 14: 0.72, 15: 0.80, 16: 0.94, 17: 1.0, 18: 0.92,
      19: 0.68, 20: 0.52, 21: 0.30, 22: 0.14,
  }
  points = []
  for h in range(24):
    is_rush, rush_share = _is_rush_hour(h)
    w = trip_weights.get(h, 0.0)
    if w == 0.0:
      points.append({
          "hour": h,
          "label": f"{h:02d}:00",
          "boarding": 0.0,
          "alighting": 0.0,
          "total_passengers": 0.0,
          "avg_load": 0.0,
          "is_rush_hour": False,
          "rush_share": 0.0,
      })
      continue

    # Luật simulator: giờ cao điểm hoặc Bến xe/Nhà chờ -> avg 10 khách/ghé; ngược lại -> avg 2 khách/ghé
    avg_boarding_rush = 10.0
    avg_boarding_off = (hub_rows * 10.0 + normal_rows * 2.0) / max(1, total_rows)
    avg_b_visit = rush_share * avg_boarding_rush + (1.0 - rush_share) * avg_boarding_off
    """
    [CODE CŨ]
    # Quy đổi theo mật độ lượt ghé mỗi giờ (ước tính 338 biến thể x tần suất giờ)
    visits_per_hour = 338 * 18.0 * w
    """
    # Quy đổi theo mật độ lượt ghé mỗi giờ dựa trên số biến thể thực tế
    visits_per_hour = total_vars * 18.0 * w
    boarding = round(visits_per_hour * avg_b_visit, 1)
    alighting = round(boarding * (0.91 if h < 12 else 0.96), 1)
    avg_load = round(min(74.0, (38.0 if is_rush else 21.0) * (0.75 + 0.35 * w)), 1)
    points.append({
        "hour": h,
        "label": f"{h:02d}:00",
        "boarding": boarding,
        "alighting": alighting,
        "total_passengers": round(boarding + alighting, 1),
        "avg_load": avg_load,
        "is_rush_hour": is_rush,
        "rush_share": rush_share,
    })

  return {"source": "dim_stops_simulator_profile", "points": points}


@router.get(
    "/analytics/heatmap",
    summary="Dữ liệu Heatmap mật độ trạm đông khách theo tọa độ",
)
def get_stop_heatmap(
    limit: int = Query(default=600, ge=50, le=3000),
    db: Session = Depends(get_db),
):
  """Trả về danh sách điểm trạm kèm trọng số mật độ (từ route_count + loại trạm Bến xe/Nhà chờ)."""
  query = text("""
      SELECT
          stop_id,
          MAX(name) AS name,
          MAX(zone) AS zone,
          MAX(stop_type) AS stop_type,
          AVG(lat) AS lat,
          AVG(lng) AS lng,
          COUNT(DISTINCT route_id) AS route_count,
          MAX(COALESCE(routes, '')) AS routes
      FROM dim_stops
      WHERE lat BETWEEN 10.3 AND 11.2
        AND lng BETWEEN 106.3 AND 107.1
      GROUP BY stop_id
      ORDER BY COUNT(DISTINCT route_id) DESC, stop_id ASC
      LIMIT :limit;
  """)
  rows = db.execute(query, {"limit": limit}).fetchall()
  gold_map = _gold_stop_daily_map()
  max_gold_b = max((v[0] for v in gold_map.values()), default=0.0)
  points = []
  for r in rows:
    sid = int(r[0])
    stop_type = r[3] or "Trụ dừng"
    route_count = int(r[6] or 1)
    if sid in gold_map and max_gold_b > 0:
      est_boarding, est_alighting = gold_map[sid]
      weight = round(min(1.0, est_boarding / max_gold_b), 3)
    else:
      est_boarding, hub_bonus = _estimate_stop_boarding(route_count, stop_type)
      est_alighting = round(est_boarding * 0.93, 1)
      weight = round(min(1.0, (route_count * hub_bonus) / 28.0), 3)
    points.append({
        "stop_id": sid,
        "name": r[1] or f"Trạm {r[0]}",
        "zone": r[2] or "Khác",
        "stop_type": stop_type,
        "lat": float(r[4]),
        "lng": float(r[5]),
        "route_count": route_count,
        "routes": r[7],
        "weight": weight,
        "estimated_boarding": est_boarding,
        "estimated_alighting": est_alighting,
    })
  return {
      "source": "gold_stop_passenger_features" if gold_map else "dim_stops_estimator",
      "count": len(points),
      "points": points,
  }


@router.get(
    "/analytics/top-entities",
    summary="Top trạm đông nhất, Top tuyến lớn nhất, phân bố quận & điểm nghẽn kẹt xe",
)
def get_top_entities(db: Session = Depends(get_db)):
  """Tổng hợp Top trạm, Top tuyến, phân bố theo Quận/Huyện và điểm nghẽn từ Postgres."""
  top_stops_rows = db.execute(text("""
      SELECT
          stop_id,
          MAX(name) AS name,
          MAX(zone) AS zone,
          MAX(stop_type) AS stop_type,
          COUNT(DISTINCT route_id) AS route_count,
          MAX(routes) AS routes,
          AVG(lat) AS lat,
          AVG(lng) AS lng
      FROM dim_stops
      GROUP BY stop_id
      ORDER BY COUNT(DISTINCT route_id) DESC, stop_id ASC
      LIMIT 12;
  """)).fetchall()

  top_routes_rows = db.execute(text("""
      SELECT
          r.route_id,
          r.route_no,
          r.route_name,
          COUNT(DISTINCT s.stop_id) AS stop_count,
          COALESCE(MAX(v.distance), 0) AS distance_m,
          COALESCE(MAX(v.running_time), 0) AS running_time_min,
          COALESCE(b.congested_count, 0) AS congested_buses,
          COALESCE(b.avg_speed, 0) AS avg_speed_kmh,
          COALESCE(b.avg_load, 0) AS avg_load
      FROM dim_routes r
      LEFT JOIN dim_stops s ON s.route_id = r.route_id
      LEFT JOIN dim_route_vars v ON v.route_id = r.route_id
      LEFT JOIN (
          SELECT
              route_id,
              COUNT(*) FILTER (WHERE status = 'CONGESTED') AS congested_count,
              AVG(speed_kmh) AS avg_speed,
              AVG(passenger_load) AS avg_load
          FROM live_bus_status
          GROUP BY route_id
      ) b ON b.route_id = r.route_id
      GROUP BY r.route_id, r.route_no, r.route_name, b.congested_count, b.avg_speed, b.avg_load
      ORDER BY COUNT(DISTINCT s.stop_id) DESC
      LIMIT 12;
  """)).fetchall()

  zone_rows = db.execute(text("""
      SELECT
          COALESCE(NULLIF(TRIM(zone), ''), 'Khác') AS zone,
          COUNT(DISTINCT stop_id) AS unique_stops,
          COUNT(*) AS route_stop_links,
          COUNT(*) FILTER (WHERE stop_type IN ('Bến xe', 'Nhà chờ')) AS hub_stops
      FROM dim_stops
      GROUP BY COALESCE(NULLIF(TRIM(zone), ''), 'Khác')
      ORDER BY COUNT(*) DESC
      LIMIT 12;
  """)).fetchall()

  congested_rows = db.execute(text("""
      SELECT
          vehicle_id,
          route_id,
          route_no,
          latitude,
          longitude,
          speed_kmh,
          passenger_load,
          timestamp
      FROM live_bus_status
      WHERE status = 'CONGESTED'
      ORDER BY speed_kmh ASC
      LIMIT 20;
  """)).fetchall()

  gold_map = _gold_stop_daily_map()
  return {
      "source": "gold_stop_passenger_features" if gold_map else "dim_stops_estimator",
      "top_stops": [
          {
              "stop_id": int(r[0]),
              "name": r[1],
              "zone": r[2],
              "stop_type": r[3],
              "route_count": int(r[4]),
              "routes": r[5],
              "lat": float(r[6]),
              "lng": float(r[7]),
              "estimated_boarding": (
                  gold_map[int(r[0])][0]
                  if int(r[0]) in gold_map
                  else _estimate_stop_boarding(int(r[4] or 1), r[3])[0]
              ),
          }
          for r in top_stops_rows
      ],
      "top_routes": [
          {
              "route_id": int(r[0]),
              "route_no": str(r[1]),
              "route_name": r[2],
              "stop_count": int(r[3]),
              "distance_km": round(float(r[4] or 0) / 1000.0, 1),
              "running_time_min": float(r[5] or 0),
              "congested_buses": int(r[6] or 0),
              "avg_speed_kmh": round(float(r[7] or 0), 1),
              "avg_load": round(float(r[8] or 0), 1),
          }
          for r in top_routes_rows
      ],
      "zones": [
          {
              "zone": r[0],
              "unique_stops": int(r[1]),
              "route_stop_links": int(r[2]),
              "hub_stops": int(r[3]),
          }
          for r in zone_rows
      ],
      "congestion_hotspots": [
          {
              "vehicle_id": r[0],
              "route_id": int(r[1]) if r[1] is not None else None,
              "route_no": str(r[2]) if r[2] is not None else None,
              "latitude": float(r[3]),
              "longitude": float(r[4]),
              "speed_kmh": round(float(r[5] or 0), 2),
              "passenger_load": int(r[6] or 0),
              "timestamp": r[7],
          }
          for r in congested_rows
      ],
  }


@router.get("/ml/metrics", summary="Kết quả đánh giá 2 mô hình AI & kiểm thử đầu-cuối")
def get_ml_metrics():
  """Đọc trực tiếp từ results/ml_passenger_metrics.json, ml_eta_metrics.json và ml_inference_eval.json."""
  return {
      "passenger": _read_json(RESULTS_DIR / "ml_passenger_metrics.json"),
      "eta": _read_json(RESULTS_DIR / "ml_eta_metrics.json"),
      "inference_eval": _read_json(RESULTS_DIR / "ml_inference_eval.json"),
  }


@router.get("/benchmark/spark", summary="Số liệu benchmark hiệu năng Spark Batch & Streaming")
def get_spark_benchmark():
  """Đọc trực tiếp từ results/batch_benchmark.csv, stream_phases.csv, stream_metrics.jsonl và system_info.json."""
  system_info = _read_json(RESULTS_DIR / "system_info.json")

  batch_rows: List[Dict[str, Any]] = []
  batch_csv = RESULTS_DIR / "batch_benchmark.csv"
  if batch_csv.exists():
    with batch_csv.open("r", encoding="utf-8-sig", newline="") as f:
      for row in csv.DictReader(f):
        batch_rows.append({
            "experiment": row["experiment"],
            "dataset": row["dataset"],
            "input_mb": float(row["input_mb"]),
            "param": row["param"],
            "value": row["value"],
            "repeat": int(row["repeat"]),
            "etl_seconds": float(row["etl_seconds"]),
            "rows_out": int(float(row["rows_out"])),
            "visits_seconds": float(row["visits_seconds"]),
            "gold_passenger_seconds": float(row["gold_passenger_seconds"]),
            "gold_segment_seconds": float(row["gold_segment_seconds"]),
            "feature_store_seconds": float(row["feature_store_seconds"]),
            "total_seconds": float(row["total_seconds"]),
            "silver_mb": float(row["silver_mb"]),
        })

  stream_phases: List[Dict[str, Any]] = []
  phases_csv = RESULTS_DIR / "stream_phases.csv"
  if phases_csv.exists():
    with phases_csv.open("r", encoding="utf-8-sig", newline="") as f:
      for row in csv.DictReader(f):
        stream_phases.append({
            "rate_target": int(float(row["rate_target"])),
            "start_epoch": float(row["start_epoch"]),
            "end_epoch": float(row["end_epoch"]),
            "sent": int(float(row["sent"])),
            "rate_actual": float(row["rate_actual"]),
        })

  stream_metrics: List[Dict[str, Any]] = []
  metrics_jsonl = RESULTS_DIR / "stream_metrics.jsonl"
  if metrics_jsonl.exists():
    with metrics_jsonl.open("r", encoding="utf-8") as f:
      for line in f:
        line = line.strip()
        if line:
          stream_metrics.append(json.loads(line))

  figures = []
  if FIGURES_DIR.exists():
    figures = sorted(
        p.name for p in FIGURES_DIR.iterdir() if p.is_file() and p.suffix.lower() == ".png"
    )

  # Tổng hợp theo experiment để frontend vẽ biểu đồ nhanh
  grouped: Dict[tuple, List[Dict[str, Any]]] = collections.defaultdict(list)
  for r in batch_rows:
    grouped[(r["experiment"], r["dataset"], r["value"])].append(r)

  batch_summary = []
  for (exp, ds, val), items in grouped.items():
    avg_etl = sum(x["etl_seconds"] for x in items) / len(items)
    avg_fs = sum(x["feature_store_seconds"] for x in items) / len(items)
    avg_total = sum(x["total_seconds"] for x in items) / len(items)
    input_mb = items[0]["input_mb"]
    rows_out = items[0]["rows_out"]
    batch_summary.append({
        "experiment": exp,
        "dataset": ds,
        "value": val,
        "runs": len(items),
        "input_mb": round(input_mb, 2),
        "rows_out": rows_out,
        "etl_seconds": round(avg_etl, 2),
        "feature_store_seconds": round(avg_fs, 2),
        "total_seconds": round(avg_total, 2),
        "silver_mb": round(sum(x["silver_mb"] for x in items) / len(items), 2),
        "throughput_mb_s": round(input_mb / avg_etl, 2) if avg_etl > 0 else 0.0,
        "throughput_rows_s": int(rows_out / avg_etl) if avg_etl > 0 else 0,
    })

  return {
      "system_info": system_info,
      "batch_summary": batch_summary,
      "stream_phases": stream_phases,
      "stream_metrics": stream_metrics,
      "figures": [f"/api/benchmark/figures/{name}" for name in figures],
  }


@router.get("/benchmark/figures/{filename}", summary="Lấy ảnh biểu đồ PNG từ results/figures/")
def get_benchmark_figure(filename: str):
  """Trả về file ảnh biểu đồ benchmark an toàn (chống path traversal)."""
  safe_name = os.path.basename(filename)
  target = (FIGURES_DIR / safe_name).resolve()
  if not target.exists() or target.parent != FIGURES_DIR.resolve():
    raise HTTPException(status_code=404, detail="Không tìm thấy biểu đồ")
  return FileResponse(target, media_type="image/png")
