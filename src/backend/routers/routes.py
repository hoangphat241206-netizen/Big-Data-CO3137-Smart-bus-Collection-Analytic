"""API Router: Tuyến xe buýt và lộ trình tọa độ (dim_routes & dim_paths).

Dành cho: Minh (Software Engineer)
"""

from typing import List
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from sqlalchemy import text
from src.backend.database import get_db

router = APIRouter(prefix="/api/routes", tags=["Routes"])


@router.get("", summary="Lấy danh sách tất cả các tuyến xe buýt")
def get_routes(db: Session = Depends(get_db)):
  """Truy vấn bảng dim_routes trả về danh sách 181 tuyến."""
  # TODO [Minh]: Truy vấn SELECT route_id, route_no, route_name FROM dim_routes ORDER BY route_no
  query = text("SELECT route_id, route_no, route_name FROM dim_routes ORDER BY route_id LIMIT 50;")
  result = db.execute(query).fetchall()
  return [{"route_id": r[0], "route_no": r[1], "route_name": r[2]} for r in result]


@router.get("/{route_id}/paths", summary="Lấy danh sách điểm tọa độ vẽ đường polyline")
def get_route_paths(route_id: int, var_id: int = 1, db: Session = Depends(get_db)):
  """Truy vấn bảng dim_paths trả về chuỗi tọa độ [lat, lng] vẽ lên bản đồ Leaflet/Mapbox."""
  # TODO [Minh]: Truy vấn SELECT lat, lng FROM dim_paths WHERE route_id=:r AND route_var_id=:v ORDER BY point_order
  query = text(
      "SELECT lat, lng FROM dim_paths WHERE route_id = :route_id AND route_var_id = :var_id ORDER BY point_order;"
  )
  result = db.execute(query, {"route_id": route_id, "var_id": var_id}).fetchall()
  return [{"lat": r[0], "lng": r[1]} for r in result]
