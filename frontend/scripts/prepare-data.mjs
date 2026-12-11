import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const FRONTEND_DIR = path.resolve(__dirname, '..');
const REPO_ROOT = path.resolve(FRONTEND_DIR, '..');
const MASTER_DIR = path.join(REPO_ROOT, 'data', 'master');
const RESULTS_DIR = path.join(REPO_ROOT, 'results');
const OUT_DATA_DIR = path.join(FRONTEND_DIR, 'public', 'data');
const OUT_ROUTE_DIR = path.join(OUT_DATA_DIR, 'routes');
const OUT_FIG_DIR = path.join(FRONTEND_DIR, 'public', 'figures');

function parseCSV(filePath) {
  const raw = fs.readFileSync(filePath, 'utf8').replace(/^\uFEFF/, '');
  const rows = [];
  let row = [];
  let field = '';
  let inQuotes = false;

  for (let i = 0; i < raw.length; i++) {
    const c = raw[i];
    if (inQuotes) {
      if (c === '"') {
        if (raw[i + 1] === '"') {
          field += '"';
          i++;
        } else {
          inQuotes = false;
        }
      } else {
        field += c;
      }
    } else {
      if (c === '"') {
        inQuotes = true;
      } else if (c === ',') {
        row.push(field);
        field = '';
      } else if (c === '\r') {
        // ignore CR
      } else if (c === '\n') {
        row.push(field);
        if (row.length > 1 || row[0] !== '') rows.push(row);
        row = [];
        field = '';
      } else {
        field += c;
      }
    }
  }
  if (field.length > 0 || row.length > 0) {
    row.push(field);
    if (row.length > 1 || row[0] !== '') rows.push(row);
  }
  const headers = rows[0] || [];
  return rows.slice(1).map((cols) => {
    const obj = {};
    for (let j = 0; j < headers.length; j++) {
      obj[headers[j]] = cols[j] ?? '';
    }
    return obj;
  });
}

function routeNoSortKey(routeNo) {
  const str = String(routeNo || '').trim();
  const match = str.match(/^(\d+)(.*)$/);
  if (match) {
    return match[1].padStart(6, '0') + match[2];
  }
  return '999999' + str;
}

function round5(n) {
  return Math.round(Number(n) * 1e5) / 1e5;
}

function ensureDir(dir) {
  fs.mkdirSync(dir, { recursive: true });
}

function main() {
  if (!fs.existsSync(MASTER_DIR)) {
    console.warn('[prepare-data] data/master not found, skipping generation.');
    return;
  }

  ensureDir(OUT_DATA_DIR);
  ensureDir(OUT_ROUTE_DIR);
  ensureDir(OUT_FIG_DIR);

  const dimRoutes = parseCSV(path.join(MASTER_DIR, 'dim_routes.csv'));
  const dimRouteVars = parseCSV(path.join(MASTER_DIR, 'dim_route_vars.csv'));
  const dimStops = parseCSV(path.join(MASTER_DIR, 'dim_stops.csv'));
  const dimPaths = parseCSV(path.join(MASTER_DIR, 'dim_paths.csv'));

  // Group route_vars by route_id
  const varsByRoute = new Map();
  for (const r of dimRouteVars) {
    const rid = Number(r.RouteId);
    const v = {
      route_id: rid,
      route_var_id: Number(r.RouteVarId),
      route_var_name: r.RouteVarName || '',
      route_var_short_name: r.RouteVarShortName || '',
      route_no: String(r.RouteNo || ''),
      start_stop: r.StartStop || '',
      end_stop: r.EndStop || '',
      distance: Number(r.Distance || 0),
      outbound: String(r.Outbound).toLowerCase() === 'true',
      running_time: Number(r.RunningTime || 0),
    };
    if (!varsByRoute.has(rid)) varsByRoute.set(rid, []);
    varsByRoute.get(rid).push(v);
  }
  for (const list of varsByRoute.values()) {
    list.sort((a, b) => Number(b.outbound) - Number(a.outbound) || a.route_var_id - b.route_var_id);
  }

  // Group stops by route_id -> route_var_id, and build unique city stops
  const stopsByRouteVar = new Map();
  const uniqueStopsMap = new Map();
  const stopRoutesCount = new Map();
  const routeStopSets = new Map();
  const zoneStats = new Map();
  const stopTypeCounts = new Map();

  for (const s of dimStops) {
    const rid = Number(s.RouteId);
    const vid = Number(s.RouteVarId);
    const sid = Number(s.StopId);
    const lat = round5(s.Lat);
    const lng = round5(s.Lng);
    const stopObj = {
      stop_id: sid,
      code: s.Code || '',
      name: s.Name || '',
      stop_type: s.StopType || 'Trụ dừng',
      zone: s.Zone || 'Khác',
      ward: s.Ward || '',
      address_no: s.AddressNo || '',
      street: s.Street || '',
      support_disability: s.SupportDisability || '',
      status: s.Status || 'Đang khai thác',
      lat,
      lng,
      routes: s.Routes || '',
      route_id: rid,
      route_no: String(s.RouteNo || ''),
      route_var_id: vid,
      stop_order: Number(s.StopOrder || 0),
    };

    if (!stopsByRouteVar.has(rid)) stopsByRouteVar.set(rid, new Map());
    const vMap = stopsByRouteVar.get(rid);
    if (!vMap.has(vid)) vMap.set(vid, []);
    vMap.get(vid).push(stopObj);

    if (!routeStopSets.has(rid)) routeStopSets.set(rid, new Set());
    routeStopSets.get(rid).add(sid);

    if (!stopRoutesCount.has(sid)) stopRoutesCount.set(sid, new Set());
    stopRoutesCount.get(sid).add(rid);

    if (!uniqueStopsMap.has(sid)) {
      uniqueStopsMap.set(sid, {
        stop_id: sid,
        code: stopObj.code,
        name: stopObj.name,
        stop_type: stopObj.stop_type,
        zone: stopObj.zone,
        ward: stopObj.ward,
        address_no: stopObj.address_no,
        street: stopObj.street,
        support_disability: stopObj.support_disability,
        status: stopObj.status,
        lat,
        lng,
        routes: stopObj.routes,
      });
    }

    const zName = (s.Zone || 'Khác').trim() || 'Khác';
    if (!zoneStats.has(zName)) {
      zoneStats.set(zName, { zone: zName, uniqueSet: new Set(), route_stop_links: 0, hub_stops: 0 });
    }
    const zEntry = zoneStats.get(zName);
    zEntry.uniqueSet.add(sid);
    zEntry.route_stop_links += 1;
    if (stopObj.stop_type === 'Bến xe' || stopObj.stop_type === 'Nhà chờ') {
      zEntry.hub_stops += 1;
    }

    stopTypeCounts.set(stopObj.stop_type, (stopTypeCounts.get(stopObj.stop_type) || 0) + 1);
  }

  for (const vMap of stopsByRouteVar.values()) {
    for (const list of vMap.values()) {
      list.sort((a, b) => a.stop_order - b.stop_order);
    }
  }

  // Group paths by route_id -> route_var_id
  const pathsByRouteVar = new Map();
  for (const p of dimPaths) {
    const rid = Number(p.RouteId);
    const vid = Number(p.RouteVarId);
    if (!pathsByRouteVar.has(rid)) pathsByRouteVar.set(rid, new Map());
    const vMap = pathsByRouteVar.get(rid);
    if (!vMap.has(vid)) vMap.set(vid, []);
    vMap.get(vid).push([Number(p.PointOrder), round5(p.Lat), round5(p.Lng)]);
  }
  for (const vMap of pathsByRouteVar.values()) {
    for (const [vid, pts] of vMap.entries()) {
      pts.sort((a, b) => a[0] - b[0]);
      vMap.set(
        vid,
        pts.map((x) => [x[1], x[2]])
      );
    }
  }

  // Build routes-index.json and individual route-detail files
  const routesIndex = dimRoutes
    .map((r) => {
      const rid = Number(r.RouteId);
      const vars = varsByRoute.get(rid) || [];
      return {
        route_id: rid,
        route_no: String(r.RouteNo || ''),
        route_name: r.RouteName || '',
        variant_count: vars.length,
        stop_count: routeStopSets.get(rid)?.size || 0,
        vars,
      };
    })
    .sort((a, b) => routeNoSortKey(a.route_no).localeCompare(routeNoSortKey(b.route_no)) || a.route_id - b.route_id);

  fs.writeFileSync(path.join(OUT_DATA_DIR, 'routes-index.json'), JSON.stringify(routesIndex));

  // Per-route details (paths & stops)
  for (const route of routesIndex) {
    const rid = route.route_id;
    const pMap = pathsByRouteVar.get(rid) || new Map();
    const sMap = stopsByRouteVar.get(rid) || new Map();
    const detail = {
      route_id: rid,
      route_no: route.route_no,
      route_name: route.route_name,
      vars: route.vars,
      paths: Object.fromEntries(pMap.entries()),
      stops: Object.fromEntries(sMap.entries()),
    };
    fs.writeFileSync(path.join(OUT_ROUTE_DIR, `${rid}.json`), JSON.stringify(detail));
  }

  // City-wide unique stops (with route_count)
  const cityStops = Array.from(uniqueStopsMap.values()).map((s) => ({
    ...s,
    route_count: stopRoutesCount.get(s.stop_id)?.size || 1,
  }));
  fs.writeFileSync(path.join(OUT_DATA_DIR, 'city-stops.json'), JSON.stringify(cityStops));

  // Live bus seeds for seamless fallback mode (sampled real paths from 75 major urban routes, 2 variants each)
  const urbanRoutes = routesIndex
    .filter((r) => {
      const firstVar = r.vars[0];
      return firstVar && firstVar.distance > 2500 && firstVar.distance <= 40000;
    })
    .slice(0, 80);

  const liveSeeds = [];
  for (const r of urbanRoutes) {
    for (const v of r.vars) {
      const fullPts = pathsByRouteVar.get(r.route_id)?.get(v.route_var_id) || [];
      if (fullPts.length < 8) continue;
      // Downsample path to max ~45 anchor points for smooth lightweight client simulation
      const step = Math.max(1, Math.floor(fullPts.length / 45));
      const sampled = [];
      for (let i = 0; i < fullPts.length; i += step) {
        sampled.push(fullPts[i]);
      }
      if (sampled[sampled.length - 1] !== fullPts[fullPts.length - 1]) {
        sampled.push(fullPts[fullPts.length - 1]);
      }
      const vStops = (stopsByRouteVar.get(r.route_id)?.get(v.route_var_id) || []).map((st) => ({
        stop_id: st.stop_id,
        lat: st.lat,
        lng: st.lng,
        stop_type: st.stop_type,
      }));
      liveSeeds.push({
        route_id: r.route_id,
        route_no: r.route_no,
        route_var_id: v.route_var_id,
        outbound: v.outbound,
        points: sampled,
        stops: vStops,
      });
    }
  }
  fs.writeFileSync(path.join(OUT_DATA_DIR, 'live-seeds.json'), JSON.stringify(liveSeeds));

  // Analytics bundle (hourly profile + heatmap + top stops + top routes + zones + stop types)
  const totalRows = dimStops.length;
  const hubRows = dimStops.filter((s) => s.StopType === 'Bến xe' || s.StopType === 'Nhà chờ').length;
  const normalRows = Math.max(0, totalRows - hubRows);
  const tripWeights = {
    5: 0.45, 6: 0.78, 7: 1.0, 8: 0.96, 9: 0.74, 10: 0.66, 11: 0.7,
    12: 0.64, 13: 0.68, 14: 0.72, 15: 0.8, 16: 0.94, 17: 1.0, 18: 0.92,
    19: 0.68, 20: 0.52, 21: 0.3, 22: 0.14,
  };
  const hourlyPassengers = Array.from({ length: 24 }, (_, h) => {
    const rushShare = h === 7 || h === 17 ? 1.0 : h === 8 || h === 16 || h === 18 ? 0.5 : 0.0;
    const isRush = rushShare >= 0.5;
    const w = tripWeights[h] || 0;
    if (w === 0) {
      return { hour: h, label: `${String(h).padStart(2, '0')}:00`, boarding: 0, alighting: 0, total_passengers: 0, avg_load: 0, is_rush_hour: false, rush_share: 0 };
    }
    const avgBoardingOff = (hubRows * 10.0 + normalRows * 2.0) / Math.max(1, totalRows);
    const avgBVisit = rushShare * 10.0 + (1 - rushShare) * avgBoardingOff;
    const visitsPerHour = dimRouteVars.length * 18.0 * w;
    const boarding = Math.round(visitsPerHour * avgBVisit);
    const alighting = Math.round(boarding * (h < 12 ? 0.91 : 0.96));
    const avgLoad = Math.round(Math.min(74, (isRush ? 38 : 21) * (0.75 + 0.35 * w)) * 10) / 10;
    return {
      hour: h,
      label: `${String(h).padStart(2, '0')}:00`,
      boarding,
      alighting,
      total_passengers: boarding + alighting,
      avg_load: avgLoad,
      is_rush_hour: isRush,
      rush_share: rushShare,
    };
  });

  const heatmapPoints = cityStops
    .filter((s) => s.lat >= 10.3 && s.lat <= 11.2 && s.lng >= 106.3 && s.lng <= 107.1)
    .map((s) => {
      const hubBonus = s.stop_type === 'Bến xe' || s.stop_type === 'Nhà chờ' || s.stop_type === 'Ga Metro Số 1' ? 1.65 : 1.0;
      const estimated_boarding = Math.round(s.route_count * (hubBonus > 1 ? 10.0 : 4.2) * 14);
      const estimated_alighting = Math.round(estimated_boarding * 0.93);
      return {
        stop_id: s.stop_id,
        name: s.name,
        zone: s.zone,
        stop_type: s.stop_type,
        lat: s.lat,
        lng: s.lng,
        route_count: s.route_count,
        routes: s.routes,
        weight: Math.min(1, Math.round(((s.route_count * hubBonus) / 28) * 1000) / 1000),
        estimated_boarding,
        estimated_alighting,
      };
    })
    .sort((a, b) => b.estimated_boarding - a.estimated_boarding || b.route_count - a.route_count);

  const topStops = heatmapPoints.slice(0, 15);
  const topRoutes = routesIndex
    .map((r) => {
      const maxDist = Math.max(0, ...r.vars.map((v) => v.distance || 0));
      const maxTime = Math.max(0, ...r.vars.map((v) => v.running_time || 0));
      return {
        route_id: r.route_id,
        route_no: r.route_no,
        route_name: r.route_name,
        stop_count: r.stop_count,
        distance_km: Math.round((maxDist / 1000) * 10) / 10,
        running_time_min: maxTime,
        is_urban: maxDist <= 40000,
      };
    })
    .sort((a, b) => b.stop_count - a.stop_count)
    .slice(0, 15);

  const zones = Array.from(zoneStats.values())
    .map((z) => ({
      zone: z.zone,
      unique_stops: z.uniqueSet.size,
      route_stop_links: z.route_stop_links,
      hub_stops: z.hub_stops,
    }))
    .sort((a, b) => b.route_stop_links - a.route_stop_links)
    .slice(0, 14);

  const stopTypes = Array.from(stopTypeCounts.entries())
    .map(([stop_type, count]) => ({ stop_type, count }))
    .sort((a, b) => b.count - a.count);

  fs.writeFileSync(
    path.join(OUT_DATA_DIR, 'analytics.json'),
    JSON.stringify({
      master_counts: {
        total_routes: dimRoutes.length,
        total_route_vars: dimRouteVars.length,
        total_stop_rows: dimStops.length,
        total_unique_stops: cityStops.length,
        total_path_points: dimPaths.length,
      },
      hourly_passengers: hourlyPassengers,
      heatmap_points: heatmapPoints.slice(0, 650),
      top_stops: topStops,
      top_routes: topRoutes,
      zones,
      stop_types: stopTypes,
    })
  );

  // ML metrics from results/ml_*.json
  const readJsonSafe = (f) => (fs.existsSync(f) ? JSON.parse(fs.readFileSync(f, 'utf8')) : {});
  const mlMetrics = {
    passenger: readJsonSafe(path.join(RESULTS_DIR, 'ml_passenger_metrics.json')),
    eta: readJsonSafe(path.join(RESULTS_DIR, 'ml_eta_metrics.json')),
    inference_eval: readJsonSafe(path.join(RESULTS_DIR, 'ml_inference_eval.json')),
  };
  fs.writeFileSync(path.join(OUT_DATA_DIR, 'ml-metrics.json'), JSON.stringify(mlMetrics));

  // Spark benchmark data from results/
  const systemInfo = readJsonSafe(path.join(RESULTS_DIR, 'system_info.json'));
  const batchCsvPath = path.join(RESULTS_DIR, 'batch_benchmark.csv');
  const batchRaw = fs.existsSync(batchCsvPath)
    ? parseCSV(batchCsvPath).map((r) => ({
        experiment: r.experiment,
        dataset: r.dataset,
        input_mb: Number(r.input_mb),
        param: r.param,
        value: r.value,
        repeat: Number(r.repeat),
        etl_seconds: Number(r.etl_seconds),
        rows_out: Number(r.rows_out),
        visits_seconds: Number(r.visits_seconds),
        gold_passenger_seconds: Number(r.gold_passenger_seconds),
        gold_segment_seconds: Number(r.gold_segment_seconds),
        feature_store_seconds: Number(r.feature_store_seconds),
        total_seconds: Number(r.total_seconds),
        silver_mb: Number(r.silver_mb),
      }))
    : [];

  const groupedBatch = new Map();
  for (const row of batchRaw) {
    const key = `${row.experiment}|${row.dataset}|${row.value}`;
    if (!groupedBatch.has(key)) groupedBatch.set(key, []);
    groupedBatch.get(key).push(row);
  }
  const batchSummary = Array.from(groupedBatch.values()).map((items) => {
    const n = items.length;
    const mean = (fn) => items.reduce((acc, x) => acc + fn(x), 0) / n;
    const std = (fn, avg) =>
      n > 1 ? Math.sqrt(items.reduce((acc, x) => acc + (fn(x) - avg) ** 2, 0) / (n - 1)) : 0;
    const avgEtl = mean((x) => x.etl_seconds);
    const avgFs = mean((x) => x.feature_store_seconds);
    const avgTotal = mean((x) => x.total_seconds);
    const avgSilver = mean((x) => x.silver_mb);
    const inputMb = items[0].input_mb;
    const rowsOut = items[0].rows_out;
    return {
      experiment: items[0].experiment,
      dataset: items[0].dataset,
      param: items[0].param,
      value: items[0].value,
      runs: n,
      input_mb: Math.round(inputMb * 100) / 100,
      rows_out: rowsOut,
      etl_seconds: Math.round(avgEtl * 100) / 100,
      etl_sd: Math.round(std((x) => x.etl_seconds, avgEtl) * 100) / 100,
      feature_store_seconds: Math.round(avgFs * 100) / 100,
      fs_sd: Math.round(std((x) => x.feature_store_seconds, avgFs) * 100) / 100,
      total_seconds: Math.round(avgTotal * 100) / 100,
      total_sd: Math.round(std((x) => x.total_seconds, avgTotal) * 100) / 100,
      silver_mb: Math.round(avgSilver * 100) / 100,
      throughput_mb_s: avgEtl > 0 ? Math.round((inputMb / avgEtl) * 100) / 100 : 0,
      throughput_rows_s: avgEtl > 0 ? Math.round(rowsOut / avgEtl) : 0,
    };
  });

  const streamPhasesPath = path.join(RESULTS_DIR, 'stream_phases.csv');
  const streamPhases = fs.existsSync(streamPhasesPath)
    ? parseCSV(streamPhasesPath).map((r) => ({
        rate_target: Number(r.rate_target),
        start_epoch: Number(r.start_epoch),
        end_epoch: Number(r.end_epoch),
        sent: Number(r.sent),
        rate_actual: Number(r.rate_actual),
      }))
    : [];

  const streamMetricsPath = path.join(RESULTS_DIR, 'stream_metrics.jsonl');
  const streamMetrics = fs.existsSync(streamMetricsPath)
    ? fs
        .readFileSync(streamMetricsPath, 'utf8')
        .split('\n')
        .map((l) => l.trim())
        .filter(Boolean)
        .map((l) => JSON.parse(l))
    : [];

  // Copy real PNG figures into frontend/public/figures/
  const srcFigDir = path.join(RESULTS_DIR, 'figures');
  const figures = [];
  if (fs.existsSync(srcFigDir)) {
    for (const file of fs.readdirSync(srcFigDir).sort()) {
      if (file.toLowerCase().endsWith('.png')) {
        fs.copyFileSync(path.join(srcFigDir, file), path.join(OUT_FIG_DIR, file));
        figures.push(`/figures/${file}`);
      }
    }
  }

  fs.writeFileSync(
    path.join(OUT_DATA_DIR, 'benchmark.json'),
    JSON.stringify({
      system_info: systemInfo,
      batch_summary: batchSummary,
      stream_phases: streamPhases,
      stream_metrics: streamMetrics,
      figures,
    })
  );

  console.log(
    `[prepare-data] Ready: ${routesIndex.length} routes, ${dimRouteVars.length} vars, ` +
      `${cityStops.length} unique stops, ${liveSeeds.length} live seeds, ${figures.length} figures.`
  );
}

main();
