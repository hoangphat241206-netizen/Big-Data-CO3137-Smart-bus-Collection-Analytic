export type NavPage = 'map' | 'analytics' | 'ml' | 'pipeline';

export type BusStatus = 'MOVING' | 'CONGESTED' | 'AT_STOP';

export interface RouteVar {
  route_id: number;
  route_var_id: number;
  route_var_name: string;
  route_var_short_name: string;
  route_no: string;
  start_stop: string;
  end_stop: string;
  distance: number;
  outbound: boolean;
  running_time: number;
}

export interface RouteSummary {
  route_id: number;
  route_no: string;
  route_name: string;
  variant_count: number;
  stop_count?: number;
  active_buses?: number;
  vars?: RouteVar[];
}

export interface StopInfo {
  stop_id: number;
  code: string;
  name: string;
  stop_type: string;
  zone: string;
  ward: string;
  address_no: string;
  street: string;
  support_disability: string;
  status: string;
  lat: number;
  lng: number;
  routes: string;
  route_id?: number;
  route_no?: string;
  route_var_id?: number;
  stop_order?: number;
  route_count?: number;
}

export interface RouteDetailData {
  route_id: number;
  route_no: string;
  route_name: string;
  vars: RouteVar[];
  paths: Record<string, [number, number][]>;
  stops: Record<string, StopInfo[]>;
}

export interface LiveBus {
  vehicle_id: string;
  trip_id?: string | null;
  route_id: number;
  route_no: string;
  route_var_id?: number | null;
  latitude: number;
  longitude: number;
  speed_kmh: number;
  heading: number;
  status: BusStatus;
  stop_id: number;
  passengers_boarding?: number;
  passengers_alighting?: number;
  passenger_load: number;
  timestamp: string;
  updated_at?: string | null;
}

export interface StopPredictionItem {
  stop_id: number;
  route_id?: number | null;
  route_no?: string | null;
  next_bus_eta_seconds?: number | null;
  predicted_boarding?: number | null;
  predicted_alighting?: number | null;
  predicted_at?: string | null;
}

export interface StopPredictionBundle {
  stop_id: number;
  predictions: StopPredictionItem[];
  message?: string;
}

export interface HourlyPassengerPoint {
  hour: number;
  label: string;
  boarding: number;
  alighting: number;
  total_passengers: number;
  avg_load: number;
  is_rush_hour: boolean;
  rush_share: number;
}

export interface HeatmapPoint {
  stop_id: number;
  name: string;
  zone: string;
  stop_type: string;
  lat: number;
  lng: number;
  route_count: number;
  routes: string;
  weight: number;
  estimated_boarding: number;
  estimated_alighting: number;
}

export interface TopRouteStat {
  route_id: number;
  route_no: string;
  route_name: string;
  stop_count: number;
  distance_km: number;
  running_time_min: number;
  is_urban?: boolean;
  congested_buses?: number;
  avg_speed_kmh?: number;
  avg_load?: number;
}

export interface ZoneStat {
  zone: string;
  unique_stops: number;
  route_stop_links: number;
  hub_stops: number;
}

export interface AnalyticsBundle {
  master_counts: {
    total_routes: number;
    total_route_vars: number;
    total_stop_rows: number;
    total_unique_stops: number;
    total_path_points: number;
  };
  hourly_passengers: HourlyPassengerPoint[];
  heatmap_points: HeatmapPoint[];
  top_stops: HeatmapPoint[];
  top_routes: TopRouteStat[];
  zones: ZoneStat[];
  stop_types: { stop_type: string; count: number }[];
  data_source?: string;
}

export interface RegressionMetric {
  MAE: number;
  RMSE: number;
  R2: number;
  WAPE: number;
}

export interface HorizonError {
  MAE_s: number;
  median_abs_err_s?: number;
  mean_actual_s: number;
  n_trips?: number;
  n?: number;
}

export interface MLMetricsBundle {
  passenger: {
    boarding: {
      baseline: RegressionMetric;
      lightgbm: RegressionMetric;
      feature_importance: Record<string, number>;
    };
    alighting: {
      baseline: RegressionMetric;
      lightgbm: RegressionMetric;
      feature_importance: Record<string, number>;
    };
  };
  eta: {
    segment_baseline: RegressionMetric;
    segment_lightgbm: RegressionMetric;
    segment_feature_importance: Record<string, number>;
    dwell_linear: RegressionMetric;
    eta_dwell_from_actual_passengers: Record<string, HorizonError>;
    eta_dwell_from_predicted_passengers: Record<string, HorizonError>;
  };
  inference_eval: {
    n_pairs: number;
    missing_actual: number;
    already_passed: number;
    all: Record<string, HorizonError>;
    urban_le_40km: Record<string, HorizonError>;
    long_gt_40km: Record<string, HorizonError>;
  };
}

export interface BatchBenchmarkRow {
  experiment: string;
  dataset: string;
  param: string;
  value: string;
  runs: number;
  input_mb: number;
  rows_out: number;
  etl_seconds: number;
  etl_sd?: number;
  feature_store_seconds: number;
  fs_sd?: number;
  total_seconds: number;
  total_sd?: number;
  silver_mb: number;
  throughput_mb_s: number;
  throughput_rows_s: number;
}

export interface StreamPhaseRow {
  rate_target: number;
  start_epoch: number;
  end_epoch: number;
  sent: number;
  rate_actual: number;
}

export interface StreamMetricRow {
  ts_epoch: number;
  batch_id: number;
  rows: number;
  process_seconds: number;
  avg_wait_s: number;
  max_wait_s: number;
}

export interface SparkBenchmarkBundle {
  system_info: {
    cpu_count: number;
    ram_gb: number;
    python: string;
    spark_driver_memory: string;
  };
  batch_summary: BatchBenchmarkRow[];
  stream_phases: StreamPhaseRow[];
  stream_metrics: StreamMetricRow[];
  figures: string[];
}
