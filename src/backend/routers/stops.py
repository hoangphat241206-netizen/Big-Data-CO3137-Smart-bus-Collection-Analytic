"""API Router: Trạm dừng, vị trí xe trực tiếp & Dự báo AI (dim_stops, live_bus_status, stop_predictions).

Dành cho: Minh (Software Engineer)
"""

from typing import List, Optional
from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.orm import Session
from src.backend.database import get_db
from src.backend.schemas import (
    LiveBusStatusResponse,
    StopBase,
    StopPredictionResponse,
)

router = APIRouter(prefix="/api", tags=["Stops & Predictions"])


@router.get(
    "/stops",
    response_model=List[StopBase],
    summary="Lấy danh sách trạm dừng theo tuyến hoặc toàn thành phố",
)
def get_stops(
    route_id: Optional[int] = Query(
        default=None, description="Lọc trạm theo tuyến cụ thể"
    ),
    var_id: Optional[int] = Query(
        default=None,
        description="Mã biến thể (route_var_id). Nếu có route_id nhưng bỏ trống var_id sẽ tự lấy biến thể đầu tiên.",
    ),
    zone: Optional[str] = Query(default=None, description="Lọc theo Quận/Huyện"),
    stop_type: Optional[str] = Query(
        default=None, description="Lọc theo loại trạm (Bến xe, Nhà chờ, Trụ dừng...)"
    ),
    active_only: bool = Query(
        default=False, description="Chỉ lấy trạm đang khai thác"
    ),
    limit: int = Query(
        default=1500, ge=1, le=6000, description="Giới hạn số trạm khi truy vấn toàn thành phố"
    ),
    db: Session = Depends(get_db),
):
  """Truy vấn bảng dim_stops theo tuyến (đủ thông tin địa chỉ, loại trạm, hỗ trợ khuyết tật) hoặc danh sách trạm duy nhất."""
  if route_id is not None:
    resolved_var_id = var_id
    if resolved_var_id is None:
      first_var = db.execute(
          text("""
              SELECT route_var_id
              FROM dim_route_vars
              WHERE route_id = :route_id
              ORDER BY outbound DESC NULLS LAST, route_var_id ASC
              LIMIT 1;
          """),
          {"route_id": route_id},
      ).fetchone()
      resolved_var_id = int(first_var[0]) if first_var else 1

    query = text("""
        SELECT
            stop_id, code, name, stop_type, zone, ward, address_no, street,
            support_disability, status, lat, lng, routes,
            route_id, route_no, route_var_id, stop_order
        FROM dim_stops
        WHERE route_id = :route_id AND route_var_id = :var_id
        ORDER BY stop_order ASC;
    """)
    result = db.execute(
        query, {"route_id": route_id, "var_id": resolved_var_id}
    ).fetchall()
  else:
    conditions = []
    params = {"limit": limit}
    if zone and zone.strip():
      conditions.append("zone = :zone")
      params["zone"] = zone.strip()
    if stop_type and stop_type.strip():
      conditions.append("stop_type = :stop_type")
      params["stop_type"] = stop_type.strip()
    if active_only:
      conditions.append("status = 'Đang khai thác'")

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    query = text(f"""
        SELECT DISTINCT ON (stop_id)
            stop_id, code, name, stop_type, zone, ward, address_no, street,
            support_disability, status, lat, lng, routes,
            route_id, route_no, route_var_id, stop_order
        FROM dim_stops
        {where_clause}
        ORDER BY stop_id ASC, stop_order ASC
        LIMIT :limit;
    """)
    result = db.execute(query, params).fetchall()

  return [
      {
          "stop_id": int(r[0]),
          "code": r[1],
          "name": r[2],
          "stop_type": r[3],
          "zone": r[4],
          "ward": r[5],
          "address_no": r[6],
          "street": r[7],
          "support_disability": r[8],
          "status": r[9],
          "lat": float(r[10]),
          "lng": float(r[11]),
          "routes": r[12],
          "route_id": int(r[13]) if r[13] is not None else None,
          "route_no": str(r[14]) if r[14] is not None else None,
          "route_var_id": int(r[15]) if r[15] is not None else None,
          "stop_order": int(r[16]) if r[16] is not None else None,
      }
      for r in result
  ]


@router.get(
    "/stops/{stop_id}/predictions",
    response_model=StopPredictionResponse,
    summary="Lấy kết quả dự báo ETA & lượng khách tại trạm (hỗ trợ đa tuyến)",
)
def get_stop_predictions(
    stop_id: int,
    route_id: Optional[int] = Query(
        default=None, description="Lọc thêm theo route_id cụ thể nếu cần"
    ),
    db: Session = Depends(get_db),
):
  """Truy vấn bảng stop_predictions trả về dự báo mới nhất cho tất cả các tuyến đi qua trạm."""
  params = {"stop_id": stop_id}
  route_filter = ""
  if route_id is not None:
    route_filter = "AND route_id = :route_id"
    params["route_id"] = route_id

  query = text(f"""
      WITH latest_per_route AS (
          SELECT DISTINCT ON (COALESCE(route_id, -1), COALESCE(route_no, ''))
              stop_id,
              route_id,
              route_no,
              next_bus_eta_seconds,
              predicted_boarding,
              predicted_alighting,
              predicted_at
          FROM stop_predictions
          WHERE stop_id = :stop_id
            {route_filter}
          ORDER BY COALESCE(route_id, -1), COALESCE(route_no, ''), predicted_at DESC
      )
      SELECT
          stop_id,
          route_id,
          route_no,
          next_bus_eta_seconds,
          predicted_boarding,
          predicted_alighting,
          predicted_at
      FROM latest_per_route
      ORDER BY next_bus_eta_seconds ASC NULLS LAST;
  """)
  rows = db.execute(query, params).fetchall()
  if not rows:
    return {
        "stop_id": stop_id,
        "predictions": [],
        "message": "Chưa có dự báo cho trạm này",
    }

  items = [
      {
          "stop_id": int(r[0]),
          "route_id": int(r[1]) if r[1] is not None else None,
          "route_no": str(r[2]) if r[2] is not None else None,
          "next_bus_eta_seconds": float(r[3]) if r[3] is not None else None,
          "predicted_boarding": float(r[4]) if r[4] is not None else None,
          "predicted_alighting": float(r[5]) if r[5] is not None else None,
          "predicted_at": r[6],
      }
      for r in rows
  ]
  nearest = items[0]
  return {
      **nearest,
      "predictions": items,
  }


@router.get(
    "/buses/live",
    response_model=List[LiveBusStatusResponse],
    summary="Lấy vị trí xe trực tiếp để vẽ icon xe buýt trên bản đồ",
)
def get_live_buses(
    route_id: Optional[int] = Query(default=None, description="Lọc theo route_id"),
    var_id: Optional[int] = Query(default=None, description="Lọc theo route_var_id"),
    status: Optional[str] = Query(
        default=None, description="Lọc trạng thái: MOVING, CONGESTED, AT_STOP"
    ),
    db: Session = Depends(get_db),
):
  """Truy vấn bảng live_bus_status trả về vị trí GPS mới nhất các xe buýt đang hoạt động."""
  conditions = []
  params = {}

  if route_id is not None:
    conditions.append("route_id = :route_id")
    params["route_id"] = route_id
  if var_id is not None:
    conditions.append("route_var_id = :var_id")
    params["var_id"] = var_id
  if status and status.strip():
    conditions.append("status = :status")
    params["status"] = status.strip().upper()

  where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
  query = text(f"""
      SELECT
          vehicle_id,
          trip_id,
          route_id,
          route_no,
          route_var_id,
          latitude,
          longitude,
          speed_kmh,
          heading,
          status,
          stop_id,
          passengers_boarding,
          passengers_alighting,
          passenger_load,
          timestamp,
          updated_at
      FROM live_bus_status
      {where_clause}
      ORDER BY route_id ASC NULLS LAST, vehicle_id ASC;
  """)
  result = db.execute(query, params).fetchall()
  return [
      {
          "vehicle_id": str(r[0]),
          "trip_id": r[1],
          "route_id": int(r[2]) if r[2] is not None else None,
          "route_no": str(r[3]) if r[3] is not None else None,
          "route_var_id": int(r[4]) if r[4] is not None else None,
          "latitude": float(r[5]),
          "longitude": float(r[6]),
          "speed_kmh": float(r[7] or 0.0),
          "heading": float(r[8] or 0.0),
          "status": str(r[9] or "MOVING"),
          "stop_id": int(r[10]) if r[10] is not None else -1,
          "passengers_boarding": int(r[11] or 0),
          "passengers_alighting": int(r[12] or 0),
          "passenger_load": int(r[13] or 0),
          "timestamp": r[14],
          "updated_at": r[15],
      }
      for r in result
  ]
