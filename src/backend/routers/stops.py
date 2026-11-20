"""API Router: Trạm dừng, vị trí xe trực tiếp & Dự báo AI (dim_stops, live_bus_status, stop_predictions).

Dành cho: Minh (Software Engineer)
"""

from typing import List
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session
from sqlalchemy import text
from src.backend.database import get_db

router = APIRouter(prefix="/api", tags=["Stops & Predictions"])


@router.get("/stops", summary="Lấy danh sách trạm dừng theo tuyến")
def get_stops(route_id: int, var_id: int = 1, db: Session = Depends(get_db)):
  """Truy vấn bảng dim_stops lấy danh sách trạm của tuyến theo thứ tự stop_order."""
  # TODO [Minh]: SELECT stop_id, name, stop_type, zone, lat, lng, stop_order FROM dim_stops WHERE route_id=:r AND route_var_id=:v ORDER BY stop_order
  query = text("""
      SELECT stop_id, name, stop_type, zone, lat, lng, stop_order 
      FROM dim_stops 
      WHERE route_id = :route_id AND route_var_id = :var_id 
      ORDER BY stop_order;
  """)
  result = db.execute(query, {"route_id": route_id, "var_id": var_id}).fetchall()
  return [
      {
          "stop_id": r[0],
          "name": r[1],
          "stop_type": r[2],
          "zone": r[3],
          "lat": r[4],
          "lng": r[5],
          "stop_order": r[6],
      }
      for r in result
  ]


@router.get("/stops/{stop_id}/predictions", summary="Lấy kết quả dự báo ETA & lượng khách tại trạm")
def get_stop_predictions(stop_id: int, db: Session = Depends(get_db)):
  """Truy vấn bảng stop_predictions trả về ETA và dự báo boarding/alighting."""
  # TODO [Minh]: SELECT * FROM stop_predictions WHERE stop_id = :stop_id ORDER BY predicted_at DESC LIMIT 1
  query = text("""
      SELECT stop_id, route_no, next_bus_eta_seconds, predicted_boarding, predicted_alighting, predicted_at
      FROM stop_predictions
      WHERE stop_id = :stop_id
      ORDER BY predicted_at DESC
      LIMIT 1;
  """)
  r = db.execute(query, {"stop_id": stop_id}).fetchone()
  if not r:
    return {"message": "Chưa có dự báo cho trạm này", "stop_id": stop_id}
  return {
      "stop_id": r[0],
      "route_no": r[1],
      "next_bus_eta_seconds": r[2],
      "predicted_boarding": r[3],
      "predicted_alighting": r[4],
      "predicted_at": r[5],
  }


@router.get("/buses/live", summary="Lấy vị trí xe trực tiếp để vẽ icon xe buýt trên bản đồ")
def get_live_buses(route_id: int = None, db: Session = Depends(get_db)):
  """Truy vấn bảng live_bus_status trả về vị trí GPS các xe buýt đang hoạt động."""
  # TODO [Minh]: SELECT vehicle_id, route_no, latitude, longitude, speed_kmh, heading, status, passenger_load FROM live_bus_status
  query_str = "SELECT vehicle_id, route_id, route_no, latitude, longitude, speed_kmh, heading, status, passenger_load, timestamp FROM live_bus_status"
  if route_id is not None:
    query_str += f" WHERE route_id = {route_id}"
  result = db.execute(text(query_str)).fetchall()
  return [
      {
          "vehicle_id": r[0],
          "route_id": r[1],
          "route_no": r[2],
          "latitude": r[3],
          "longitude": r[4],
          "speed_kmh": r[5],
          "heading": r[6],
          "status": r[7],
          "passenger_load": r[8],
          "timestamp": r[9],
      }
      for r in result
  ]
