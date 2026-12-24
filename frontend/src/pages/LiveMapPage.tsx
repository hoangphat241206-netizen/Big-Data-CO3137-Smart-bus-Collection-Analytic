import React, { useEffect, useMemo, useState } from 'react';
import {
  AlertTriangle,
  Bus,
  Clock,
  Flame,
  Gauge,
  Layers,
  MapPin,
  Navigation,
  Route as RouteIcon,
  Search,
  Users,
} from 'lucide-react';
import type {
  BusStatus,
  HeatmapPoint,
  LiveBus,
  RouteDetailData,
  RouteSummary,
  StopInfo,
  StopPredictionBundle,
} from '../types/bus';
import { fetchRouteDetail, fetchStopPredictions } from '../services/api';
import { BentoCardHeader } from '../components/BentoCardHeader';
import { MiniCapsuleBars, MiniDonutRing } from '../components/MiniCharts';
import { LiveMapCanvas } from '../components/LiveMapCanvas';
import { DetailDrawer } from '../components/DetailDrawer';

interface LiveMapPageProps {
  routes: RouteSummary[];
  cityStops: StopInfo[];
  heatmapPoints: HeatmapPoint[];
  liveBuses: LiveBus[];
  globalSearch: string;
  initialStatusFilter?: BusStatus | 'ALL';
  onGoToAnalytics: () => void;
}

export const LiveMapPage: React.FC<LiveMapPageProps> = ({
  routes,
  cityStops,
  heatmapPoints,
  liveBuses,
  globalSearch,
  initialStatusFilter = 'ALL',
  onGoToAnalytics,
}) => {
  const [routeSearch, setRouteSearch] = useState('');
  const [selectedRouteId, setSelectedRouteId] = useState<number | null>(1); // Default Route 01
  const [routeDetail, setRouteDetail] = useState<RouteDetailData | null>(null);
  const [activeVarId, setActiveVarId] = useState<number | null>(null);
  const [statusFilter, setStatusFilter] = useState<BusStatus | 'ALL'>(initialStatusFilter);
  const [showStops, setShowStops] = useState(true);
  const [showHeatmap, setShowHeatmap] = useState(false);

  const [selectedStop, setSelectedStop] = useState<StopInfo | null>(null);
  const [stopPredictions, setStopPredictions] = useState<StopPredictionBundle | null>(null);
  const [predictionsLoading, setPredictionsLoading] = useState(false);
  const [predictionsFetchedAt, setPredictionsFetchedAt] = useState(Date.now());
  const [selectedBusId, setSelectedBusId] = useState<string | null>(null);
  const [focusTarget, setFocusTarget] = useState<{
    lat: number;
    lng: number;
    zoom?: number;
    ts: number;
  } | null>(null);

  useEffect(() => {
    setStatusFilter(initialStatusFilter);
    // Khi nhảy từ nút cảnh báo kẹt xe toàn mạng, bỏ lọc tuyến mặc định để thấy toàn bộ xe kẹt
    if (initialStatusFilter === 'CONGESTED') {
      setSelectedRouteId(null);
    }
  }, [initialStatusFilter]);

  // Sync global topbar search into route search
  useEffect(() => {
    if (globalSearch.trim()) {
      setRouteSearch(globalSearch);
    }
  }, [globalSearch]);

  // Load route detail whenever selectedRouteId changes
  useEffect(() => {
    if (selectedRouteId === null) {
      setRouteDetail(null);
      setActiveVarId(null);
      return;
    }
    let cancelled = false;
    fetchRouteDetail(selectedRouteId)
      .then((detail) => {
        if (cancelled) return;
        setRouteDetail(detail);
        const defaultVar = detail.vars.find((v) => v.outbound) || detail.vars[0];
        setActiveVarId(defaultVar ? defaultVar.route_var_id : null);
      })
      .catch(() => {
        if (!cancelled) setRouteDetail(null);
      });
    return () => {
      cancelled = true;
    };
  }, [selectedRouteId]);

  // Fetch + poll stop predictions every 15s while a stop drawer is open
  useEffect(() => {
    if (!selectedStop) {
      setStopPredictions(null);
      return;
    }
    let cancelled = false;
    const loadPreds = async () => {
      setPredictionsLoading(true);
      try {
        const res = await fetchStopPredictions(selectedStop, liveBuses);
        if (!cancelled) {
          setStopPredictions(res);
          setPredictionsFetchedAt(Date.now());
        }
      } finally {
        if (!cancelled) setPredictionsLoading(false);
      }
    };
    loadPreds();
    const timer = setInterval(loadPreds, 15000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [selectedStop]); // intentionally keyed on selectedStop; 15s timer refreshes cleanly

  // Count live buses per route for sidebar badges
  const busCountByRoute = useMemo(() => {
    const map = new Map<number, number>();
    for (const b of liveBuses) {
      map.set(b.route_id, (map.get(b.route_id) || 0) + 1);
    }
    return map;
  }, [liveBuses]);

  const filteredRoutes = useMemo(() => {
    const kw = (routeSearch || globalSearch).trim().toLowerCase();
    if (!kw) return routes;
    return routes.filter(
      (r) =>
        r.route_no.toLowerCase().includes(kw) ||
        (r.route_name || '').toLowerCase().includes(kw)
    );
  }, [routes, routeSearch, globalSearch]);

  // Filtered live buses for the map
  const mapBuses = useMemo(() => {
    return liveBuses.filter((b) => {
      if (selectedRouteId !== null && b.route_id !== selectedRouteId) return false;
      if (statusFilter !== 'ALL' && b.status !== statusFilter) return false;
      return true;
    });
  }, [liveBuses, selectedRouteId, statusFilter]);

  // KPIs across whole network (or active filter)
  const kpis = useMemo(() => {
    const src = liveBuses;
    const moving = src.filter((b) => b.status === 'MOVING').length;
    const congested = src.filter((b) => b.status === 'CONGESTED').length;
    const atStop = src.filter((b) => b.status === 'AT_STOP').length;
    const avgSpeed =
      src.length > 0 ? src.reduce((acc, b) => acc + b.speed_kmh, 0) / src.length : 0;
    const totalPax = src.reduce((acc, b) => acc + b.passenger_load, 0);
    const avgLoad = src.length > 0 ? totalPax / src.length : 0;
    return {
      total: src.length,
      moving,
      congested,
      atStop,
      avgSpeed,
      totalPax,
      avgLoad,
    };
  }, [liveBuses]);

  const activeVar = useMemo(() => {
    if (!routeDetail || activeVarId === null) return null;
    return routeDetail.vars.find((v) => v.route_var_id === activeVarId) || routeDetail.vars[0] || null;
  }, [routeDetail, activeVarId]);

  const activeRouteStops = useMemo(() => {
    if (!routeDetail || !activeVar) return [];
    return routeDetail.stops[String(activeVar.route_var_id)] || [];
  }, [routeDetail, activeVar]);

  const selectedBus = useMemo(
    () => liveBuses.find((b) => b.vehicle_id === selectedBusId) || null,
    [liveBuses, selectedBusId]
  );

  const handleJumpToRouteNo = (routeNo: string) => {
    const match = routes.find((r) => r.route_no.toLowerCase() === routeNo.toLowerCase());
    if (match) {
      setSelectedRouteId(match.route_id);
      setSelectedBusId(null);
    }
  };

  return (
    <div className="space-y-4">
      {/* Row 1: Top 3 Airy KPI Bento Cards echoing GLOBALRIDE header row */}
      <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
        {/* Card 1: Active Fleet */}
        <div className="bento-card p-5">
          <div className="flex items-center gap-2.5 text-[14px] font-medium text-[#334155]">
            <span className="flex h-8 w-8 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Bus className="h-4 w-4" />
            </span>
            Xe đang hoạt động
          </div>
          <div className="mt-3 flex items-end justify-between gap-3">
            <div>
              <div className="flex items-baseline gap-2.5">
                <span className="font-mono-num text-[32px] font-bold tracking-[-0.03em] text-[#0F172A]">
                  {kpis.total}
                </span>
                <span className="rounded-full bg-[#EEF9DC] px-2.5 py-0.5 text-[11.5px] font-semibold text-[#386B08]">
                  {routes.length} tuyến
                </span>
              </div>
              <div className="mt-1.5 flex items-center gap-2 text-[12px] text-[#64748B]">
                <span>Chạy: <strong className="font-mono-num text-[#386B08]">{kpis.moving}</strong></span>
                <span>•</span>
                <span>Dừng: <strong className="font-mono-num text-[#925300]">{kpis.atStop}</strong></span>
                <span>•</span>
                <span>Kẹt: <strong className="font-mono-num text-[#B91C1C]">{kpis.congested}</strong></span>
              </div>
            </div>
            <MiniCapsuleBars
              values={[
                { label: 'Chạy', value: kpis.moving, accent: 'lime' },
                { label: 'Trạm', value: Math.max(12, kpis.atStop * 3), accent: 'blue' },
                { label: 'Kẹt', value: Math.max(10, kpis.congested * 3), accent: 'coral' },
                { label: 'Tổng', value: kpis.total, accent: 'blue' },
              ]}
            />
          </div>
        </div>

        {/* Card 2: Average Network Speed */}
        <div className="bento-card p-5">
          <div className="flex items-center gap-2.5 text-[14px] font-medium text-[#334155]">
            <span className="flex h-8 w-8 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Gauge className="h-4 w-4" />
            </span>
            Vận tốc TB toàn mạng
          </div>
          <div className="mt-3 flex items-end justify-between gap-3">
            <div>
              <div className="flex items-baseline gap-1.5">
                <span className="font-mono-num text-[32px] font-bold tracking-[-0.03em] text-[#0F172A]">
                  {kpis.avgSpeed.toFixed(1)}
                </span>
                <span className="text-[14px] font-medium text-[#64748B]">km/h</span>
              </div>
              <div className="mt-1.5 text-[12px] text-[#64748B]">
                Ngưỡng kẹt xe: <strong className="font-mono-num text-[#0F172A]">&lt; 6.0 km/h</strong>
              </div>
            </div>
            <MiniCapsuleBars
              values={[
                { label: '7h', value: 16, accent: 'coral' },
                { label: '10h', value: 33, accent: 'blue' },
                { label: '14h', value: 31, accent: 'blue' },
                { label: '17h', value: 15, accent: 'coral' },
                { label: 'Nay', value: Math.round(kpis.avgSpeed), accent: 'lime' },
              ]}
            />
          </div>
        </div>

        {/* Card 3: Passenger Load & Occupancy */}
        <div className="bento-card p-5">
          <div className="flex items-center justify-between gap-2">
            <div className="flex items-center gap-2.5 text-[14px] font-medium text-[#334155]">
              <span className="flex h-8 w-8 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
                <Users className="h-4 w-4" />
              </span>
              Hành khách trên mạng
            </div>
            <span className="font-mono-num rounded-full bg-[#EAF1FE] px-2.5 py-0.5 text-[11px] font-semibold text-[#2B6FF4]">
              {Math.round((kpis.avgLoad / 80) * 100)}% tải
            </span>
          </div>
          <div className="mt-3 flex items-center justify-between gap-3">
            <div>
              <div className="flex items-baseline gap-1.5">
                <span className="font-mono-num text-[32px] font-bold tracking-[-0.03em] text-[#0F172A]">
                  {kpis.totalPax.toLocaleString('vi-VN')}
                </span>
                <span className="text-[13px] font-medium text-[#64748B]">khách</span>
              </div>
              <div className="mt-1.5 flex items-center gap-3 text-[12px] text-[#64748B]">
                <span className="inline-flex items-center gap-1">
                  <span className="h-2 w-2 rounded-full bg-[#85D324]" />
                  TB {kpis.avgLoad.toFixed(1)}/80
                </span>
                <span className="inline-flex items-center gap-1">
                  <span className="h-2 w-2 rounded-full bg-[#2B6FF4]" />
                  {cityStops.length.toLocaleString('vi-VN')} trạm
                </span>
              </div>
            </div>
            <MiniDonutRing
              segments={[
                { value: kpis.moving, color: '#85D324' },
                { value: kpis.atStop, color: '#2B6FF4' },
                { value: kpis.congested, color: '#EF4444' },
              ]}
            />
          </div>
        </div>
      </div>

      {/* Row 2: Main GIS Bento Grid (Left Route Explorer & Timeline + Right Interactive Map) */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        {/* Left Sidebar Card: Route List + Selected Route Variants & Stop Timeline */}
        <section
          aria-label="Tra cứu tuyến và bộ lọc bản đồ"
          className="bento-card flex flex-col p-4 xl:col-span-4 xl:h-[630px]"
        >
          <BentoCardHeader
            icon={<RouteIcon className="h-4 w-4" />}
            title={routes.length > 0 ? `Mạng lưới ${routes.length} tuyến` : 'Mạng lưới tuyến'}
            subtitle={
              selectedRouteId === null
                ? 'Đang xem toàn thành phố TP.HCM'
                : `Đang chọn Tuyến ${routeDetail?.route_no || selectedRouteId}`
            }
            rightSlot={
              <button
                type="button"
                onClick={() => {
                  setSelectedRouteId(null);
                  setSelectedStop(null);
                  setSelectedBusId(null);
                }}
                className={`ui-btn rounded-full px-3 py-1 text-[12px] font-semibold ${
                  selectedRouteId === null
                    ? 'bg-[#2B6FF4] text-white'
                    : 'bg-[#F1F5FC] text-[#2B6FF4] hover:bg-[#E2ECFD]'
                }`}
              >
                Toàn TP.HCM
              </button>
            }
          />

          {/* Local Route Search */}
          <div className="relative mt-3.5">
            <Search className="pointer-events-none absolute left-3.5 top-1/2 h-4 w-4 -translate-y-1/2 text-[#94A3B8]" />
            <input
              type="text"
              value={routeSearch}
              onChange={(e) => setRouteSearch(e.target.value)}
              placeholder="Lọc số tuyến (01, 53, 150) hoặc tên..."
              aria-label={`Lọc danh sách ${routes.length || ''} tuyến xe buýt`.replace('  ', ' ')}
              className="h-10 w-full rounded-xl border border-slate-200/80 bg-[#F8FAFD] pl-10 pr-3 text-[13.5px] text-[#0F172A] placeholder:text-[#94A3B8] focus:border-[#2B6FF4] focus:bg-white focus:outline-none"
            />
          </div>

          {/* Quick Filters: Status + Stops Layer + Heatmap */}
          <div className="mt-3 space-y-2 border-b border-slate-100 pb-3">
            <div className="flex flex-wrap gap-1.5">
              {(
                [
                  { id: 'ALL', label: 'Tất cả' },
                  { id: 'MOVING', label: 'Đang chạy' },
                  { id: 'CONGESTED', label: 'Kẹt xe' },
                  { id: 'AT_STOP', label: 'Tại trạm' },
                ] as const
              ).map((f) => {
                const active = statusFilter === f.id;
                return (
                  <button
                    key={f.id}
                    type="button"
                    onClick={() => setStatusFilter(f.id)}
                    className={`ui-btn rounded-full px-3 py-1 text-[12px] font-semibold ${
                      active
                        ? f.id === 'CONGESTED'
                          ? 'bg-[#EF4444] text-white'
                          : f.id === 'MOVING'
                            ? 'bg-[#7AC71A] text-white'
                            : f.id === 'AT_STOP'
                              ? 'bg-[#F59E0B] text-white'
                              : 'bg-[#2B6FF4] text-white'
                        : 'bg-[#F4F7FC] text-[#475569] hover:bg-[#E7EFFB]'
                    }`}
                  >
                    {f.label}
                  </button>
                );
              })}
            </div>

            <div className="flex items-center gap-2">
              <button
                type="button"
                onClick={() => setShowStops((v) => !v)}
                className={`ui-btn flex flex-1 items-center justify-center gap-1.5 rounded-xl border py-1.5 text-[12px] font-semibold ${
                  showStops
                    ? 'border-[#2B6FF4]/30 bg-[#EAF1FE] text-[#2B6FF4]'
                    : 'border-slate-200 bg-white text-[#64748B]'
                }`}
              >
                <Layers className="h-3.5 w-3.5" />
                {showStops ? 'Đang hiện trạm' : 'Đang ẩn trạm'}
              </button>
              <button
                type="button"
                onClick={() => setShowHeatmap((v) => !v)}
                className={`ui-btn flex flex-1 items-center justify-center gap-1.5 rounded-xl border py-1.5 text-[12px] font-semibold ${
                  showHeatmap
                    ? 'border-[#EF4444]/30 bg-[#FDECEC] text-[#B91C1C]'
                    : 'border-slate-200 bg-white text-[#64748B]'
                }`}
              >
                <Flame className="h-3.5 w-3.5" />
                {showHeatmap ? 'Heatmap: Bật' : 'Heatmap: Tắt'}
              </button>
            </div>
          </div>

          {/* Selected Route Variant Detail OR 181 Routes Directory */}
          {selectedRouteId !== null && routeDetail ? (
            <div className="mt-3 flex min-h-0 flex-1 flex-col overflow-hidden">
              {/* Header & Back to 181 list */}
              <div className="flex items-center justify-between gap-2">
                <div className="flex items-center gap-2 min-w-0">
                  <span className="font-mono-num shrink-0 rounded-lg bg-[#2B6FF4] px-2.5 py-1 text-[13px] font-bold text-white">
                    {routeDetail.route_no}
                  </span>
                  <span className="truncate text-[13.5px] font-semibold text-[#0F172A]">
                    {routeDetail.route_name}
                  </span>
                </div>
                <button
                  type="button"
                  onClick={() => setSelectedRouteId(null)}
                  className="shrink-0 text-[12px] font-semibold text-[#2B6FF4] hover:underline"
                >
                  Đổi tuyến
                </button>
              </div>

              {/* Outbound / Inbound Variant Switcher (handles all 86 real RouteVarIds!) */}
              <div className="mt-2.5 grid grid-cols-2 gap-1.5">
                {routeDetail.vars.map((v) => {
                  const isAct = v.route_var_id === activeVar?.route_var_id;
                  return (
                    <button
                      key={v.route_var_id}
                      type="button"
                      onClick={() => {
                        setActiveVarId(v.route_var_id);
                        setSelectedStop(null);
                      }}
                      className={`ui-btn rounded-xl border px-2.5 py-2 text-left text-[12px] ${
                        isAct
                          ? 'border-[#2B6FF4] bg-[#EAF1FE] text-[#0F172A]'
                          : 'border-slate-200/80 bg-[#F8FAFD] text-[#64748B] hover:border-slate-300'
                      }`}
                    >
                      <div className="flex items-center justify-between gap-1">
                        <span className="font-semibold">
                          {v.outbound ? 'Lượt đi' : 'Lượt về'}
                        </span>
                        <span
                          className="h-2.5 w-2.5 rounded-full"
                          style={{ backgroundColor: v.outbound ? '#2B6FF4' : '#0F172A' }}
                        />
                      </div>
                      <div className="mt-0.5 truncate text-[11px] text-[#64748B]">
                        {v.route_var_short_name || v.end_stop}
                      </div>
                    </button>
                  );
                })}
              </div>

              {/* Variant Summary Pills (distance km, running_time min, active buses) */}
              {activeVar && (
                <div className="mt-2.5 grid grid-cols-3 gap-2 rounded-2xl bg-[#F4F7FC] p-2.5 text-center">
                  <div>
                    <div className="text-[10.5px] text-[#64748B]">Cự ly</div>
                    <div className="font-mono-num text-[14px] font-bold text-[#0F172A]">
                      {(activeVar.distance / 1000).toFixed(1)} km
                    </div>
                  </div>
                  <div className="border-x border-slate-200/70">
                    <div className="text-[10.5px] text-[#64748B]">Kế hoạch</div>
                    <div className="font-mono-num text-[14px] font-bold text-[#0F172A]">
                      {Math.round(activeVar.running_time)} phút
                    </div>
                  </div>
                  <div>
                    <div className="text-[10.5px] text-[#64748B]">Xe live</div>
                    <div className="font-mono-num text-[14px] font-bold text-[#2B6FF4]">
                      {mapBuses.length} xe
                    </div>
                  </div>
                </div>
              )}

              {/* Stop Timeline (echoing Current trip vertical stepper in GLOBALRIDE!) */}
              <div className="mt-3 flex items-center justify-between text-[12px] font-semibold text-[#64748B]">
                <span>Danh sách trạm dừng ({activeRouteStops.length})</span>
                <span className="text-[11px] font-normal">Bấm trạm để xem ETA</span>
              </div>
              <div className="mt-2 flex-1 overflow-y-auto soft-scroll pr-1">
                <ol className="relative ml-2.5 border-l-2 border-[#DCE7FA] space-y-1">
                  {activeRouteStops.map((st, idx) => {
                    const isFirst = idx === 0;
                    const isLast = idx === activeRouteStops.length - 1;
                    const isSel = selectedStop?.stop_id === st.stop_id;
                    return (
                      <li key={`${st.stop_id}_${idx}`} className="relative pl-4">
                        <span
                          className={`absolute -left-[7px] top-3 h-3 w-3 rounded-full border-2 border-white ${
                            isSel
                              ? 'bg-[#2B6FF4] ring-4 ring-[#2B6FF4]/20'
                              : isFirst
                                ? 'bg-[#2B6FF4]'
                                : isLast
                                  ? 'bg-[#85D324]'
                                  : 'bg-[#94A3B8]'
                          }`}
                        />
                        <button
                          type="button"
                          onClick={() => {
                            setSelectedStop(st);
                            setSelectedBusId(null);
                            setFocusTarget({ lat: st.lat, lng: st.lng, zoom: 16, ts: Date.now() });
                          }}
                          className={`w-full rounded-xl px-2.5 py-2 text-left transition-colors ${
                            isSel
                              ? 'bg-[#EAF1FE] text-[#0F172A]'
                              : 'hover:bg-[#F4F7FC] text-[#334155]'
                          }`}
                        >
                          <div className="flex items-center justify-between gap-2">
                            <span className="truncate text-[13px] font-medium text-[#0F172A]">
                              {st.name}
                            </span>
                            <span className="font-mono-num shrink-0 text-[10.5px] text-[#94A3B8]">
                              #{idx + 1}
                            </span>
                          </div>
                          <div className="mt-0.5 flex items-center justify-between text-[11px] text-[#64748B]">
                            <span className="truncate">{st.stop_type} • {st.zone}</span>
                          </div>
                        </button>
                      </li>
                    );
                  })}
                </ol>
              </div>
            </div>
          ) : (
            /* 181 Routes Directory List */
            <div className="mt-3 flex min-h-0 flex-1 flex-col overflow-hidden">
              <div className="mb-2 flex items-center justify-between text-[12px] text-[#64748B]">
                <span>Hiển thị {filteredRoutes.length} / {routes.length} tuyến</span>
                <span>Bấm chọn tuyến</span>
              </div>
              <div className="flex-1 space-y-1.5 overflow-y-auto soft-scroll pr-1">
                {filteredRoutes.map((r) => {
                  const liveCnt = busCountByRoute.get(r.route_id) || r.active_buses || 0;
                  return (
                    <button
                      key={r.route_id}
                      type="button"
                      onClick={() => {
                        setSelectedRouteId(r.route_id);
                        setSelectedStop(null);
                        setSelectedBusId(null);
                      }}
                      className="ui-btn flex w-full items-center justify-between gap-2.5 rounded-2xl border border-slate-100 bg-[#F8FAFD] px-3 py-2.5 text-left hover:border-[#2B6FF4]/35 hover:bg-[#EAF1FE]/50"
                    >
                      <div className="flex items-center gap-2.5 min-w-0">
                        <span className="font-mono-num flex h-8 min-w-[42px] shrink-0 items-center justify-center rounded-xl bg-white px-2 text-[12.5px] font-bold text-[#2B6FF4] shadow-xs border border-slate-200/70">
                          {r.route_no}
                        </span>
                        <div className="min-w-0">
                          <div className="truncate text-[13px] font-semibold text-[#0F172A]">
                            {r.route_name}
                          </div>
                          <div className="text-[11px] text-[#64748B]">
                            {r.variant_count} chiều {r.stop_count ? `• ${r.stop_count} trạm` : ''}
                          </div>
                        </div>
                      </div>
                      {liveCnt > 0 && (
                        <span className="font-mono-num shrink-0 rounded-full bg-[#EEF9DC] px-2 py-0.5 text-[11px] font-semibold text-[#386B08]">
                          {liveCnt} xe
                        </span>
                      )}
                    </button>
                  );
                })}
              </div>
            </div>
          )}
        </section>

        {/* Right Main Map Card */}
        <section
          aria-label="Bản đồ số GIS thời gian thực"
          className="bento-card flex flex-col p-4 xl:col-span-8 h-[540px] xl:h-[630px]"
        >
          <BentoCardHeader
            icon={<Navigation className="h-4 w-4" />}
            title={
              routeDetail
                ? `Bản đồ tuyến ${routeDetail.route_no} — ${routeDetail.route_name}`
                : 'Bản đồ giám sát toàn TP.HCM'
            }
            subtitle={
              activeVar
                ? `${activeVar.outbound ? 'Lượt đi' : 'Lượt về'}: ${activeVar.start_stop} → ${activeVar.end_stop}`
                : `Đang theo dõi ${mapBuses.length} xe trực tiếp • ${cityStops.length.toLocaleString('vi-VN')} trạm`
            }
            actionLabel="Mở trang phân tích lưu lượng"
            onAction={onGoToAnalytics}
          />

          <div className="relative mt-3 flex-1 min-h-0">
            <LiveMapCanvas
              routeDetail={routeDetail}
              activeVarId={activeVar?.route_var_id ?? null}
              showStops={showStops}
              showHeatmap={showHeatmap}
              cityStops={cityStops}
              heatmapPoints={heatmapPoints}
              liveBuses={mapBuses}
              selectedStop={selectedStop}
              selectedBusId={selectedBusId}
              focusTarget={focusTarget}
              onSelectStop={(st) => {
                setSelectedStop(st);
                setSelectedBusId(null);
              }}
              onSelectBus={(bus) => {
                setSelectedBusId(bus.vehicle_id);
                setSelectedStop(null);
              }}
            />

            <DetailDrawer
              selectedStop={selectedStop}
              stopPredictions={stopPredictions}
              predictionsLoading={predictionsLoading}
              predictionsFetchedAt={predictionsFetchedAt}
              selectedBus={selectedBus}
              onClose={() => {
                setSelectedStop(null);
                setSelectedBusId(null);
              }}
              onJumpToRouteNo={handleJumpToRouteNo}
            />
          </div>

          {/* Crisp Legend Strip */}
          <div className="mt-3 flex flex-wrap items-center justify-between gap-2 text-[12px] text-[#64748B]">
            <div className="flex flex-wrap items-center gap-3.5">
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-2.5 rounded-full bg-[#65B815]" />
                Đang chạy (MOVING)
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-2.5 rounded-full bg-[#F59E0B]" />
                Tại trạm (AT_STOP)
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-2.5 rounded-full bg-[#EF4444]" />
                Kẹt xe (CONGESTED)
              </span>
              {routeDetail && (
                <>
                  <span className="inline-flex items-center gap-1.5">
                    <span className="h-1 w-4 rounded-full bg-[#2B6FF4]" />
                    Lượt đi
                  </span>
                  <span className="inline-flex items-center gap-1.5">
                    <span className="h-1 w-4 rounded-full bg-[#0F172A]" />
                    Lượt về
                  </span>
                </>
              )}
            </div>
            <div className="flex items-center gap-1.5 font-mono-num text-[11.5px] text-[#475569]">
              {statusFilter === 'CONGESTED' && (
                <span className="inline-flex items-center gap-1 text-[#B91C1C]">
                  <AlertTriangle className="h-3.5 w-3.5" />
                  Đang lọc xe kẹt
                </span>
              )}
              <Clock className="h-3.5 w-3.5 text-[#2B6FF4]" />
              <span>Hiển thị {mapBuses.length} xe</span>
            </div>
          </div>
        </section>
      </div>
    </div>
  );
};
