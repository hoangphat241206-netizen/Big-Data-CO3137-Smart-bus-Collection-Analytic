"""API Router: Tuyến xe buýt, biến thể lượt đi/về và lộ trình tọa độ (dim_routes, dim_route_vars, dim_paths).

Dành cho: Minh (Software Engineer)
"""

from typing import List, Optional
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.orm import Session
from src.backend.database import get_db
from src.backend.schemas import PathPointResponse, RouteBase, RouteVarResponse

router = APIRouter(prefix="/api/routes", tags=["Routes"])


@router.get(
    "",
    response_model=List[RouteBase],
    # [CODE CŨ] summary="Lấy danh sách tất cả 181 tuyến xe buýt TP.HCM",
    summary="Lấy danh sách tất cả các tuyến xe buýt TP.HCM",
)
def get_routes(
    search: Optional[str] = Query(
        default=None,
        description="Từ khóa lọc theo số tuyến (route_no) hoặc tên tuyến (route_name)",
    ),
    db: Session = Depends(get_db),
):
  """Truy vấn toàn bộ bảng dim_routes kèm số lượng biến thể và số xe đang hoạt động."""
  base_sql = """
      SELECT
          r.route_id,
          r.route_no,
          r.route_name,
          COALESCE(v.variant_count, 0) AS variant_count,
          COALESCE(b.active_buses, 0) AS active_buses
      FROM dim_routes r
      LEFT JOIN (
          SELECT route_id, COUNT(*) AS variant_count
          FROM dim_route_vars
          GROUP BY route_id
      ) v ON v.route_id = r.route_id
      LEFT JOIN (
          SELECT route_id, COUNT(*) AS active_buses
          FROM live_bus_status
          GROUP BY route_id
      ) b ON b.route_id = r.route_id
  """
  params = {}
  if search and search.strip():
    base_sql += """
        WHERE LOWER(r.route_no) LIKE LOWER(:kw)
           OR LOWER(COALESCE(r.route_name, '')) LIKE LOWER(:kw)
    """
    params["kw"] = f"%{search.strip()}%"

  base_sql += """
      ORDER BY
          CASE WHEN r.route_no ~ '^[0-9]+$' THEN LPAD(r.route_no, 6, '0') ELSE r.route_no END,
          r.route_id;
  """
  result = db.execute(text(base_sql), params).fetchall()
  return [
      {
          "route_id": r[0],
          "route_no": str(r[1]),
          "route_name": r[2],
          "variant_count": int(r[3]),
          "active_buses": int(r[4]),
      }
      for r in result
  ]


@router.get(
    "/{route_id}/vars",
    response_model=List[RouteVarResponse],
    summary="Lấy danh sách biến thể lượt đi / lượt về của một tuyến",
)
def get_route_vars(route_id: int, db: Session = Depends(get_db)):
  """Truy vấn bảng dim_route_vars cho tuyến route_id (tránh hard-code var_id=1 vì 47 tuyến không có var_id=1)."""
  query = text("""
      SELECT
          route_id,
          route_var_id,
          route_var_name,
          route_var_short_name,
          route_no,
          start_stop,
          end_stop,
          distance,
          outbound,
          running_time
      FROM dim_route_vars
      WHERE route_id = :route_id
      ORDER BY outbound DESC NULLS LAST, route_var_id ASC;
  """)
  result = db.execute(query, {"route_id": route_id}).fetchall()
  if not result:
    raise HTTPException(
        status_code=404,
        detail=f"Không tìm thấy biến thể cho tuyến route_id={route_id}",
    )
  return [
      {
          "route_id": r[0],
          "route_var_id": r[1],
          "route_var_name": r[2],
          "route_var_short_name": r[3],
          "route_no": str(r[4]) if r[4] is not None else None,
          "start_stop": r[5],
          "end_stop": r[6],
          "distance": float(r[7]) if r[7] is not None else None,
          "outbound": bool(r[8]) if r[8] is not None else None,
          "running_time": float(r[9]) if r[9] is not None else None,
      }
      for r in result
  ]


@router.get(
    "/{route_id}/paths",
    response_model=List[PathPointResponse],
    summary="Lấy danh sách điểm tọa độ vẽ đường polyline",
)
def get_route_paths(
    route_id: int,
    var_id: Optional[int] = Query(
        default=None,
        description="Mã biến thể (route_var_id). Bỏ trống sẽ tự chọn biến thể đầu tiên của tuyến.",
    ),
    db: Session = Depends(get_db),
):
  """Truy vấn bảng dim_paths trả về chuỗi tọa độ [lat, lng] vẽ lên bản đồ Leaflet/MapLibre."""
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
    if first_var:
      resolved_var_id = int(first_var[0])
    else:
      resolved_var_id = 1

  query = text("""
      SELECT lat, lng, point_order
      FROM dim_paths
      WHERE route_id = :route_id AND route_var_id = :var_id
      ORDER BY point_order ASC;
  """)
  result = db.execute(
      query, {"route_id": route_id, "var_id": resolved_var_id}
  ).fetchall()
  return [
      {"lat": float(r[0]), "lng": float(r[1]), "point_order": int(r[2])}
      for r in result
  ]
