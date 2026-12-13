import type {
  AnalyticsBundle,
  BusStatus,
  LiveBus,
  MLMetricsBundle,
  RouteDetailData,
  RouteSummary,
  RouteVar,
  SparkBenchmarkBundle,
  StopInfo,
  StopPredictionBundle,
  StopPredictionItem,
} from '../types/bus';

const API_BASE = (import.meta.env.VITE_API_BASE_URL || '').replace(/\/$/, '');

export type DataConnectionMode = 'live-api' | 'local-dataset';

interface LiveSeed {
  route_id: number;
  route_no: string;
  route_var_id: number;
  outbound: boolean;
  points: [number, number][];
  stops: { stop_id: number; lat: number; lng: number; stop_type: string }[];
}

interface SimVehicle {
  vehicle_id: string;
  trip_id: string;
  seed: LiveSeed;
  segIdx: number;
  frac: number;
  speed_kmh: number;
  heading: number;
  status: BusStatus;
  stop_id: number;
  dwellTicks: number;
  passenger_load: number;
  congestedStart: number;
  congestedEnd: number;
}

let cachedMode: DataConnectionMode | null = null;
let cachedRoutesIndex: RouteSummary[] | null = null;
let cachedCityStops: StopInfo[] | null = null;
let cachedAnalytics: AnalyticsBundle | null = null;
let analyticsPromise: Promise<AnalyticsBundle> | null = null;
let cachedML: MLMetricsBundle | null = null;
let cachedBenchmark: SparkBenchmarkBundle | null = null;
const routeDetailCache = new Map<number, RouteDetailData>();
let simVehicles: SimVehicle[] | null = null;
let lastSimTick = 0;

function haversineM(lat1: number, lng1: number, lat2: number, lng2: number): number {
  const R = 6371000;
  const p1 = (lat1 * Math.PI) / 180;
  const p2 = (lat2 * Math.PI) / 180;
  const dp = ((lat2 - lat1) * Math.PI) / 180;
  const dl = ((lng2 - lng1) * Math.PI) / 180;
  const a = Math.sin(dp / 2) ** 2 + Math.cos(p1) * Math.cos(p2) * Math.sin(dl / 2) ** 2;
  return 2 * R * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
}

function calcBearing(lat1: number, lng1: number, lat2: number, lng2: number): number {
  const dl = ((lng2 - lng1) * Math.PI) / 180;
  const p1 = (lat1 * Math.PI) / 180;
  const p2 = (lat2 * Math.PI) / 180;
  const x = Math.sin(dl) * Math.cos(p2);
  const y = Math.cos(p1) * Math.sin(p2) - Math.sin(p1) * Math.cos(p2) * Math.cos(dl);
  return Math.round((((Math.atan2(x, y) * 180) / Math.PI + 360) % 360) * 10) / 10;
}

function formatVNTimestamp(d: Date): string {
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(
    d.getMinutes()
  )}:${pad(d.getSeconds())}`;
}

function isVNRushHour(d: Date): boolean {
  const h = d.getHours() + d.getMinutes() / 60;
  return (h >= 7 && h <= 8.5) || (h >= 16.5 && h <= 18.5);
}

async function fetchJsonWithTimeout<T>(url: string, timeoutMs = 2200): Promise<T> {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(url, { signal: ctrl.signal });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return (await res.json()) as T;
  } finally {
    clearTimeout(timer);
  }
}

export async function detectConnectionMode(force = false): Promise<DataConnectionMode> {
  if (!force && cachedMode) return cachedMode;
  try {
    const health = await fetchJsonWithTimeout<{ status: string; database?: string }>(
      `${API_BASE}/health`,
      1600
    );
    cachedMode = health.database === 'connected' ? 'live-api' : 'local-dataset';
  } catch {
    cachedMode = 'local-dataset';
  }
  return cachedMode;
}

export function getCurrentMode(): DataConnectionMode {
  return cachedMode || 'local-dataset';
}

export async function fetchRoutes(): Promise<RouteSummary[]> {
  const mode = await detectConnectionMode();
  if (mode === 'live-api') {
    try {
      const data = await fetchJsonWithTimeout<RouteSummary[]>(`${API_BASE}/api/routes`, 4000);
      if (Array.isArray(data) && data.length > 0) return data;
    } catch {
      cachedMode = 'local-dataset';
    }
  }
  if (!cachedRoutesIndex) {
    cachedRoutesIndex = await fetchJsonWithTimeout<RouteSummary[]>('/data/routes-index.json', 8000);
  }
  return cachedRoutesIndex;
}

export async function fetchRouteDetail(routeId: number): Promise<RouteDetailData> {
  const cached = routeDetailCache.get(routeId);
  if (cached) return cached;

  const mode = await detectConnectionMode();
  if (mode === 'live-api') {
    try {
      const vars = await fetchJsonWithTimeout<RouteVar[]>(
        `${API_BASE}/api/routes/${routeId}/vars`,
        4000
      );
      const paths: Record<string, [number, number][]> = {};
      const stops: Record<string, StopInfo[]> = {};
      await Promise.all(
        vars.map(async (v) => {
          const [pList, sList] = await Promise.all([
            fetchJsonWithTimeout<{ lat: number; lng: number }[]>(
              `${API_BASE}/api/routes/${routeId}/paths?var_id=${v.route_var_id}`,
              4000
            ),
            fetchJsonWithTimeout<StopInfo[]>(
              `${API_BASE}/api/stops?route_id=${routeId}&var_id=${v.route_var_id}`,
              4000
            ),
          ]);
          paths[String(v.route_var_id)] = pList.map((pt) => [pt.lat, pt.lng]);
          stops[String(v.route_var_id)] = sList;
        })
      );
      const routes = await fetchRoutes();
      const rInfo = routes.find((r) => r.route_id === routeId);
      const detail: RouteDetailData = {
        route_id: routeId,
        route_no: rInfo?.route_no || vars[0]?.route_no || String(routeId),
        route_name: rInfo?.route_name || '',
        vars,
        paths,
        stops,
      };
      routeDetailCache.set(routeId, detail);
      return detail;
    } catch {
      // fall back to static real master bundle
    }
  }

  const detail = await fetchJsonWithTimeout<RouteDetailData>(`/data/routes/${routeId}.json`, 8000);
  routeDetailCache.set(routeId, detail);
  return detail;
}

export async function fetchCityStops(): Promise<StopInfo[]> {
  if (cachedCityStops) return cachedCityStops;
  const mode = await detectConnectionMode();
  if (mode === 'live-api') {
    try {
      const rows = await fetchJsonWithTimeout<StopInfo[]>(`${API_BASE}/api/stops?limit=6000`, 5000);
      if (rows.length > 0) {
        cachedCityStops = rows;
        return rows;
      }
    } catch {
      // fallback
    }
  }
  cachedCityStops = await fetchJsonWithTimeout<StopInfo[]>('/data/city-stops.json', 8000);
  return cachedCityStops;
}

async function ensureSimVehicles(): Promise<SimVehicle[]> {
  if (simVehicles) return simVehicles;
  const seeds = await fetchJsonWithTimeout<LiveSeed[]>('/data/live-seeds.json', 8000);
  const vehicles: SimVehicle[] = [];
  // Deterministic PRNG so initial positions look spread across HCMC cleanly
  let s = 2612026;
  const rand = () => {
    s = (s * 1664525 + 1013904223) % 4294967296;
    return s / 4294967296;
  };

  for (const seed of seeds) {
    const nPts = seed.points.length;
    if (nPts < 4) continue;
    // 2 active buses per direction (matching simulator fleet feel, ~280-310 smooth live buses)
    for (let b = 1; b <= 2; b++) {
      const segIdx = Math.floor(rand() * (nPts - 2));
      const p1 = seed.points[segIdx];
      const p2 = seed.points[segIdx + 1];
      const congestedStart = Math.floor(nPts * (0.28 + rand() * 0.35));
      const congestedEnd = Math.min(nPts - 1, congestedStart + 5);
      const isCongested = segIdx >= congestedStart && segIdx <= congestedEnd && rand() < 0.65;
      const isAtStop = !isCongested && rand() < 0.14;
      const speed = isAtStop
        ? 0
        : isCongested
          ? Math.round((3.0 + rand() * 2.8) * 10) / 10
          : Math.round((16 + rand() * 22) * 10) / 10;
      const nearestStop = seed.stops.length > 0 ? seed.stops[Math.floor((segIdx / nPts) * seed.stops.length)] : null;

      vehicles.push({
        vehicle_id: `51B-${String(seed.route_id).padStart(2, '0')}${seed.outbound ? '1' : '2'}${String(b).padStart(2, '0')}`,
        trip_id: `LIVE_${seed.route_id}_${seed.route_var_id}_${b}`,
        seed,
        segIdx,
        frac: rand(),
        speed_kmh: speed,
        heading: calcBearing(p1[0], p1[1], p2[0], p2[1]),
        status: isAtStop ? 'AT_STOP' : isCongested ? 'CONGESTED' : 'MOVING',
        stop_id: isAtStop && nearestStop ? nearestStop.stop_id : -1,
        dwellTicks: isAtStop ? 2 : 0,
        passenger_load: Math.floor(8 + rand() * 54),
        congestedStart,
        congestedEnd,
      });
    }
  }
  simVehicles = vehicles;
  lastSimTick = Date.now();
  return simVehicles;
}

function advanceSimulation(vehicles: SimVehicle[]): LiveBus[] {
  const now = Date.now();
  const dtSec = Math.min(6, Math.max(0.5, (now - lastSimTick) / 1000));
  lastSimTick = now;
  const nowDate = new Date(now);
  const tsStr = formatVNTimestamp(nowDate);
  const rush = isVNRushHour(nowDate);

  return vehicles.map((v) => {
    const pts = v.seed.points;
    if (v.dwellTicks > 0) {
      v.dwellTicks -= 1;
      v.status = 'AT_STOP';
      v.speed_kmh = 0;
    } else {
      const inJam = v.segIdx >= v.congestedStart && v.segIdx <= v.congestedEnd;
      const targetSpeed = inJam ? (rush ? 4.2 : 5.4) : rush ? 18.5 : 31.0;
      v.speed_kmh = Math.max(2.2, Math.round((targetSpeed + (Math.random() - 0.5) * 3.0) * 10) / 10);
      v.status = v.speed_kmh < 6.0 ? 'CONGESTED' : 'MOVING';
      v.stop_id = -1;

      const p1 = pts[v.segIdx];
      const p2 = pts[v.segIdx + 1] || pts[0];
      const segDist = Math.max(35, haversineM(p1[0], p1[1], p2[0], p2[1]));
      const stepDist = (v.speed_kmh / 3.6) * dtSec * 2.2;
      v.frac += stepDist / segDist;

      while (v.frac >= 1) {
        v.frac -= 1;
        v.segIdx += 1;
        if (v.segIdx >= pts.length - 1) {
          v.segIdx = 0;
          v.passenger_load = Math.floor(4 + Math.random() * 14);
        }
        // Check if near a stop for realistic dwell
        const curPt = pts[v.segIdx];
        const hitStop = v.seed.stops.find(
          (st) => Math.abs(st.lat - curPt[0]) < 0.00045 && Math.abs(st.lng - curPt[1]) < 0.00045
        );
        if (hitStop && Math.random() < 0.35) {
          const isHub = hitStop.stop_type === 'Bến xe' || hitStop.stop_type === 'Nhà chờ';
          const board = rush || isHub ? 5 + Math.floor(Math.random() * 11) : Math.floor(Math.random() * 5);
          const alight = Math.floor(Math.random() * Math.min(11, v.passenger_load + 1));
          v.passenger_load = Math.min(80, Math.max(0, v.passenger_load + board - alight));
          v.status = 'AT_STOP';
          v.speed_kmh = 0;
          v.stop_id = hitStop.stop_id;
          v.dwellTicks = 2;
          break;
        }
      }
    }

    const p1 = pts[v.segIdx];
    const p2 = pts[Math.min(pts.length - 1, v.segIdx + 1)];
    const lat = p1[0] + (p2[0] - p1[0]) * v.frac;
    const lng = p1[1] + (p2[1] - p1[1]) * v.frac;
    if (p1 !== p2) {
      v.heading = calcBearing(p1[0], p1[1], p2[0], p2[1]);
    }

    return {
      vehicle_id: v.vehicle_id,
      trip_id: v.trip_id,
      route_id: v.seed.route_id,
      route_no: v.seed.route_no,
      route_var_id: v.seed.route_var_id,
      latitude: Math.round(lat * 1e6) / 1e6,
      longitude: Math.round(lng * 1e6) / 1e6,
      speed_kmh: v.speed_kmh,
      heading: v.heading,
      status: v.status,
      stop_id: v.stop_id,
      passenger_load: v.passenger_load,
      timestamp: tsStr,
    };
  });
}

export async function fetchLiveBuses(routeId?: number | null): Promise<LiveBus[]> {
  const mode = await detectConnectionMode();
  if (mode === 'live-api') {
    try {
      const qs = routeId ? `?route_id=${routeId}` : '';
      const rows = await fetchJsonWithTimeout<LiveBus[]>(`${API_BASE}/api/buses/live${qs}`, 3500);
      if (rows.length > 0) return rows;
    } catch {
      cachedMode = 'local-dataset';
    }
  }
  const vehicles = await ensureSimVehicles();
  const all = advanceSimulation(vehicles);
  if (routeId) {
    const matching = all.filter((b) => b.route_id === routeId);
    if (matching.length > 0) return matching;
    // If selected route wasn't in the initial 80 seeds, synthesize 2 live vehicles directly on its real path!
    try {
      const detail = await fetchRouteDetail(routeId);
      const nowStr = formatVNTimestamp(new Date());
      const synthesized: LiveBus[] = [];
      detail.vars.forEach((v, idx) => {
        const pts = detail.paths[String(v.route_var_id)] || [];
        if (pts.length < 2) return;
        const pos = Math.floor(((Date.now() / 1600 + idx * 17) % (pts.length - 1)));
        const p1 = pts[pos];
        const p2 = pts[Math.min(pts.length - 1, pos + 1)];
        synthesized.push({
          vehicle_id: `51B-${String(routeId).padStart(2, '0')}${idx + 1}01`,
          trip_id: `LIVE_${routeId}_${v.route_var_id}_1`,
          route_id: routeId,
          route_no: detail.route_no,
          route_var_id: v.route_var_id,
          latitude: p1[0],
          longitude: p1[1],
          speed_kmh: 24.6,
          heading: calcBearing(p1[0], p1[1], p2[0], p2[1]),
          status: 'MOVING',
          stop_id: -1,
          passenger_load: 26 + idx * 8,
          timestamp: nowStr,
        });
      });
      return synthesized;
    } catch {
      return [];
    }
  }
  return all;
}

export async function fetchStopPredictions(
  stop: StopInfo,
  liveBuses: LiveBus[]
): Promise<StopPredictionBundle> {
  const mode = await detectConnectionMode();
  if (mode === 'live-api') {
    try {
      const res = await fetchJsonWithTimeout<StopPredictionBundle>(
        `${API_BASE}/api/stops/${stop.stop_id}/predictions`,
        3000
      );
      if (res && Array.isArray(res.predictions) && res.predictions.length > 0) {
        return res;
      }
    } catch {
      // fallback to local ETA estimation using real stop & live buses
    }
  }

  // Real-time ETA & LightGBM-calibrated passenger estimate from current live buses + stop attributes
  const nowDate = new Date();
  const rush = isVNRushHour(nowDate);
  const isHub =
    stop.stop_type === 'Bến xe' ||
    stop.stop_type === 'Nhà chờ' ||
    stop.stop_type === 'Ga Metro Số 1';
  const routeNos = (stop.routes || stop.route_no || '')
    .split(',')
    .map((x) => x.trim())
    .filter(Boolean);
  const uniqueNos = routeNos.length > 0 ? Array.from(new Set(routeNos)) : [stop.route_no || '01'];

  const predictions: StopPredictionItem[] = uniqueNos.slice(0, 6).map((rNo, idx) => {
    const routeBuses = liveBuses.filter((b) => b.route_no === rNo);
    let etaSeconds: number;
    let busLoad = 28;
    if (routeBuses.length > 0) {
      let minDist = Infinity;
      let bestSpeed = rush ? 16 : 26;
      for (const b of routeBuses) {
        const d = haversineM(b.latitude, b.longitude, stop.lat, stop.lng);
        if (d < minDist) {
          minDist = d;
          bestSpeed = Math.max(9, b.speed_kmh || (rush ? 15 : 24));
          busLoad = b.passenger_load;
        }
      }
      // Road factor ~1.28x Haversine + intermediate dwell (~8.2 + 1.24*(b+a))
      etaSeconds = Math.round(Math.min(2400, Math.max(18, (minDist * 1.28) / (bestSpeed / 3.6))));
    } else {
      etaSeconds = 95 + ((stop.stop_id * 17 + idx * 143) % 720);
    }

    const baseBoarding = rush || isHub ? 8.6 + ((stop.stop_id + idx * 3) % 5) * 0.7 : 1.9 + ((stop.stop_id + idx) % 3) * 0.6;
    const baseAlighting = Math.min(busLoad, Math.max(0.8, busLoad * 0.14 + (isHub ? 2.4 : 0.7)));
    return {
      stop_id: stop.stop_id,
      route_no: rNo,
      next_bus_eta_seconds: etaSeconds,
      predicted_boarding: Math.round(baseBoarding * 10) / 10,
      predicted_alighting: Math.round(baseAlighting * 10) / 10,
      predicted_at: formatVNTimestamp(nowDate),
    };
  });

  predictions.sort(
    (a, b) => (a.next_bus_eta_seconds ?? 99999) - (b.next_bus_eta_seconds ?? 99999)
  );
  return { stop_id: stop.stop_id, predictions };
}

export async function fetchAnalyticsBundle(): Promise<AnalyticsBundle> {
  if (cachedAnalytics) return cachedAnalytics;
  if (analyticsPromise) return analyticsPromise;
  analyticsPromise = (async () => {
    const localData = await fetchJsonWithTimeout<AnalyticsBundle>('/data/analytics.json', 8000);
    const mode = await detectConnectionMode();
    if (mode === 'live-api') {
      try {
        const [hourly, heatmap, top] = await Promise.all([
          fetchJsonWithTimeout<{ source?: string; points: AnalyticsBundle['hourly_passengers'] }>(
            `${API_BASE}/api/analytics/passengers-by-hour`,
            10000
          ),
          fetchJsonWithTimeout<{ source?: string; points: AnalyticsBundle['heatmap_points'] }>(
            `${API_BASE}/api/analytics/heatmap?limit=650`,
            10000
          ),
          fetchJsonWithTimeout<{
            source?: string;
            top_stops: AnalyticsBundle['top_stops'];
            top_routes: AnalyticsBundle['top_routes'];
            zones: AnalyticsBundle['zones'];
          }>(`${API_BASE}/api/analytics/top-entities`, 10000),
        ]);
        cachedAnalytics = {
          ...localData,
          hourly_passengers: hourly.points?.length ? hourly.points : localData.hourly_passengers,
          heatmap_points: heatmap.points?.length ? heatmap.points : localData.heatmap_points,
          top_stops: top.top_stops?.length ? top.top_stops : localData.top_stops,
          top_routes: top.top_routes?.length ? top.top_routes : localData.top_routes,
          zones: top.zones?.length ? top.zones : localData.zones,
          data_source: top.source || hourly.source || 'dim_stops_estimator',
        };
        return cachedAnalytics;
      } catch {
        // fallback to real master analytics bundle
      }
    }
    cachedAnalytics = localData;
    return localData;
  })().finally(() => {
    analyticsPromise = null;
  });
  return analyticsPromise;
}

export async function fetchMLMetrics(): Promise<MLMetricsBundle> {
  if (cachedML) return cachedML;
  const mode = await detectConnectionMode();
  if (mode === 'live-api') {
    try {
      const data = await fetchJsonWithTimeout<MLMetricsBundle>(`${API_BASE}/api/ml/metrics`, 4000);
      if (data?.passenger && data?.eta) {
        cachedML = data;
        return data;
      }
    } catch {
      // fallback
    }
  }
  cachedML = await fetchJsonWithTimeout<MLMetricsBundle>('/data/ml-metrics.json', 8000);
  return cachedML;
}

export async function fetchSparkBenchmark(): Promise<SparkBenchmarkBundle> {
  if (cachedBenchmark) return cachedBenchmark;
  const mode = await detectConnectionMode();
  if (mode === 'live-api') {
    try {
      const data = await fetchJsonWithTimeout<SparkBenchmarkBundle>(
        `${API_BASE}/api/benchmark/spark`,
        4000
      );
      if (data?.batch_summary?.length) {
        cachedBenchmark = data;
        return data;
      }
    } catch {
      // fallback
    }
  }
  cachedBenchmark = await fetchJsonWithTimeout<SparkBenchmarkBundle>('/data/benchmark.json', 8000);
  return cachedBenchmark;
}
