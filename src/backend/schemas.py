"""Pydantic schemas: Định nghĩa cấu trúc dữ liệu Request/Response cho REST API.

Dành cho: Minh (Software Engineer)
"""

from datetime import datetime
from typing import Optional, List
from pydantic import BaseModel


class RouteBase(BaseModel):
  route_id: int
  route_no: str
  route_name: Optional[str] = None

  class Config:
    from_attributes = True


class StopBase(BaseModel):
  stop_id: int
  name: Optional[str] = None
  stop_type: Optional[str] = None
  zone: Optional[str] = None
  lat: float
  lng: float
  route_id: int
  route_var_id: int
  stop_order: int

  class Config:
    from_attributes = True


class LiveBusStatusResponse(BaseModel):
  vehicle_id: str
  trip_id: Optional[str] = None
  route_id: Optional[int] = None
  route_no: Optional[str] = None
  latitude: float
  longitude: float
  speed_kmh: float
  heading: float
  status: str
  stop_id: int
  passenger_load: int
  timestamp: datetime

  class Config:
    from_attributes = True


class StopPredictionResponse(BaseModel):
  stop_id: int
  route_no: Optional[str] = None
  next_bus_eta_seconds: Optional[float] = None
  predicted_boarding: Optional[float] = None
  predicted_alighting: Optional[float] = None
  predicted_at: Optional[datetime] = None

  class Config:
    from_attributes = True
