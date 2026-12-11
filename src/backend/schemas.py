"""Pydantic schemas: Định nghĩa cấu trúc dữ liệu Request/Response cho REST API.

Dành cho: Minh (Software Engineer)
"""

from datetime import datetime
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, ConfigDict


class RouteBase(BaseModel):
  model_config = ConfigDict(from_attributes=True)

  route_id: int
  route_no: str
  route_name: Optional[str] = None
  variant_count: Optional[int] = None
  active_buses: Optional[int] = 0


class RouteVarResponse(BaseModel):
  model_config = ConfigDict(from_attributes=True)

  route_id: int
  route_var_id: int
  route_var_name: Optional[str] = None
  route_var_short_name: Optional[str] = None
  route_no: Optional[str] = None
  start_stop: Optional[str] = None
  end_stop: Optional[str] = None
  distance: Optional[float] = None
  outbound: Optional[bool] = None
  running_time: Optional[float] = None


class PathPointResponse(BaseModel):
  lat: float
  lng: float
  point_order: Optional[int] = None


class StopBase(BaseModel):
  model_config = ConfigDict(from_attributes=True)

  stop_id: int
  code: Optional[str] = None
  name: Optional[str] = None
  stop_type: Optional[str] = None
  zone: Optional[str] = None
  ward: Optional[str] = None
  address_no: Optional[str] = None
  street: Optional[str] = None
  support_disability: Optional[str] = None
  status: Optional[str] = None
  lat: float
  lng: float
  routes: Optional[str] = None
  route_id: Optional[int] = None
  route_no: Optional[str] = None
  route_var_id: Optional[int] = None
  stop_order: Optional[int] = None


class LiveBusStatusResponse(BaseModel):
  model_config = ConfigDict(from_attributes=True)

  vehicle_id: str
  trip_id: Optional[str] = None
  route_id: Optional[int] = None
  route_no: Optional[str] = None
  route_var_id: Optional[int] = None
  latitude: float
  longitude: float
  speed_kmh: float
  heading: float
  status: str
  stop_id: int = -1
  passengers_boarding: int = 0
  passengers_alighting: int = 0
  passenger_load: int = 0
  timestamp: datetime
  updated_at: Optional[datetime] = None


class StopPredictionItem(BaseModel):
  model_config = ConfigDict(from_attributes=True)

  stop_id: int
  route_id: Optional[int] = None
  route_no: Optional[str] = None
  next_bus_eta_seconds: Optional[float] = None
  predicted_boarding: Optional[float] = None
  predicted_alighting: Optional[float] = None
  predicted_at: Optional[datetime] = None


class StopPredictionResponse(BaseModel):
  """Trả về cả bản ghi gần nhất (tương thích ngược) lẫn danh sách đầy đủ theo từng tuyến."""

  model_config = ConfigDict(from_attributes=True)

  stop_id: int
  route_id: Optional[int] = None
  route_no: Optional[str] = None
  next_bus_eta_seconds: Optional[float] = None
  predicted_boarding: Optional[float] = None
  predicted_alighting: Optional[float] = None
  predicted_at: Optional[datetime] = None
  predictions: List[StopPredictionItem] = []
  message: Optional[str] = None


class AnalyticsOverviewResponse(BaseModel):
  total_routes: int
  total_route_vars: int
  total_unique_stops: int
  live_buses: int
  moving_buses: int
  congested_buses: int
  at_stop_buses: int
  avg_speed_kmh: float
  avg_passenger_load: float
  total_passengers_onboard: int
  last_updated: Optional[datetime] = None
  data_source: str = "postgresql"


class HourlyPassengerPoint(BaseModel):
  hour: int
  label: str
  boarding: float
  alighting: float
  total_passengers: float
  avg_load: float
  is_rush_hour: bool
  rush_share: float


class HeatmapPoint(BaseModel):
  stop_id: int
  name: str
  zone: Optional[str] = None
  stop_type: Optional[str] = None
  lat: float
  lng: float
  route_count: int
  weight: float
  estimated_boarding: float
  estimated_alighting: float


class GenericMetricsResponse(BaseModel):
  data: Dict[str, Any]
