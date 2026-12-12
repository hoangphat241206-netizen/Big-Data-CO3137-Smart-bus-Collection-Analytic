import React, { useMemo, useState } from 'react';
import {
  AlertTriangle,
  BarChart3,
  Clock,
  Flame,
  MapPin,
  Route as RouteIcon,
  TrendingUp,
  Users,
} from 'lucide-react';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  ComposedChart,
  Line,
  ReferenceArea,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import type { AnalyticsBundle, LiveBus } from '../types/bus';
import { BentoCardHeader } from '../components/BentoCardHeader';
import { HeatmapCanvas } from '../components/HeatmapCanvas';

interface AnalyticsPageProps {
  analytics: AnalyticsBundle | null;
  liveBuses: LiveBus[];
  onJumpToMapRoute?: (routeId: number) => void;
}

export const AnalyticsPage: React.FC<AnalyticsPageProps> = ({
  analytics,
  liveBuses,
}) => {
  const [heatMetric, setHeatMetric] = useState<'boarding' | 'route_count'>('boarding');
  const [selectedZone, setSelectedZone] = useState<string>('ALL');
  const [rushView, setRushView] = useState<'all' | 'compare'>('all');

  const zoneOptions = useMemo(() => {
    if (!analytics) return [];
    const unique = Array.from(new Set(analytics.heatmap_points.map((p) => p.zone).filter(Boolean)));
    return unique.sort((a, b) => a.localeCompare(b, 'vi'));
  }, [analytics]);

  // Compare rush vs off-peak averages directly from hourly_passengers
  const rushComparison = useMemo(() => {
    if (!analytics) return { rushAvg: 0, offAvg: 0, ratio: 0, peakHour: '07:00', peakVal: 0 };
    const active = analytics.hourly_passengers.filter((h) => h.total_passengers > 0);
    const rush = active.filter((h) => h.is_rush_hour);
    const off = active.filter((h) => !h.is_rush_hour);
    const rushAvg = rush.length
      ? Math.round(rush.reduce((a, b) => a + b.total_passengers, 0) / rush.length)
      : 0;
    const offAvg = off.length
      ? Math.round(off.reduce((a, b) => a + b.total_passengers, 0) / off.length)
      : 0;
    const peak = active.reduce(
      (best, cur) => (cur.total_passengers > best.total_passengers ? cur : best),
      active[0] || { label: '07:00', total_passengers: 0 }
    );
    return {
      rushAvg,
      offAvg,
      ratio: offAvg > 0 ? Math.round((rushAvg / offAvg) * 10) / 10 : 0,
      peakHour: peak.label,
      peakVal: peak.total_passengers,
    };
  }, [analytics]);

  const allCongestedBuses = useMemo(
    () => liveBuses.filter((b) => b.status === 'CONGESTED').sort((a, b) => a.speed_kmh - b.speed_kmh),
    [liveBuses]
  );

  const congestedHotspots = useMemo(() => allCongestedBuses.slice(0, 8), [allCongestedBuses]);

  if (!analytics) {
    return (
      <div className="bento-card p-8 text-center text-[14px] text-[#64748B]">
        Đang tải dữ liệu phân tích lưu lượng & heatmap...
      </div>
    );
  }

  return (
    <div className="space-y-4">
      {/* Row 1: Summary Bento KPIs */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Clock className="h-3.5 w-3.5" />
            </span>
            Đỉnh giờ cao điểm
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {rushComparison.peakHour}
            </span>
            <span className="rounded-full bg-[#EEF9DC] px-2 py-0.5 text-[11px] font-semibold text-[#386B08]">
              ×{rushComparison.ratio} giờ thường
            </span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            Khung cao điểm: 07:00–08:30 &amp; 16:30–18:30
          </p>
        </div>

        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Users className="h-3.5 w-3.5" />
            </span>
            Lượt khách TB giờ cao điểm
          </div>
          <div className="mt-2.5 flex items-baseline gap-1.5">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {rushComparison.rushAvg.toLocaleString('vi-VN')}
            </span>
            <span className="text-[12px] text-[#64748B]">lượt/giờ</span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            Giờ thấp điểm TB: <strong className="font-mono-num text-[#0F172A]">{rushComparison.offAvg.toLocaleString('vi-VN')}</strong>
          </p>
        </div>

        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <MapPin className="h-3.5 w-3.5" />
            </span>
            Quy mô mạng lưới trạm
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {analytics.master_counts.total_unique_stops.toLocaleString('vi-VN')}
            </span>
            <span className="rounded-full bg-[#EAF1FE] px-2 py-0.5 text-[11px] font-semibold text-[#2B6FF4]">
              {analytics.master_counts.total_stop_rows.toLocaleString('vi-VN')} lượt nối
            </span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            {analytics.master_counts.total_routes} tuyến • {analytics.master_counts.total_route_vars} biến thể đi/về
          </p>
        </div>

        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#FDECEC] text-[#EF4444]">
              <AlertTriangle className="h-3.5 w-3.5" />
            </span>
            Điểm nghẽn kẹt xe live
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {allCongestedBuses.length}
            </span>
            <span className="rounded-full bg-[#FDECEC] px-2 py-0.5 text-[11px] font-semibold text-[#B91C1C]">
              &lt; 6 km/h
            </span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            Phát hiện trực tiếp từ luồng GPS Spark
          </p>
        </div>
      </div>

      {/* Row 2: Hourly Passenger Chart (0h-23h) + Stop Density Heatmap */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        {/* Hourly Passenger Flow with Rush Hour Bands */}
        <section className="bento-card p-5 xl:col-span-7">
          <BentoCardHeader
            icon={<BarChart3 className="h-4 w-4" />}
            title="Lưu lượng khách theo khung giờ (0h – 23h)"
            subtitle="Nổi bật 2 khung giờ cao điểm sáng (07:00–08:30) và chiều (16:30–18:30)"
            rightSlot={
              <div className="flex rounded-full bg-[#F4F7FC] p-1">
                <button
                  type="button"
                  onClick={() => setRushView('all')}
                  className={`rounded-full px-3 py-1 text-[11.5px] font-semibold ${
                    rushView === 'all' ? 'bg-[#2B6FF4] text-white' : 'text-[#64748B]'
                  }`}
                >
                  Lên / Xuống
                </button>
                <button
                  type="button"
                  onClick={() => setRushView('compare')}
                  className={`rounded-full px-3 py-1 text-[11.5px] font-semibold ${
                    rushView === 'compare' ? 'bg-[#2B6FF4] text-white' : 'text-[#64748B]'
                  }`}
                >
                  Cao điểm vs Thường
                </button>
              </div>
            }
          />

          <div className="mt-4 h-[330px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <ComposedChart
                data={analytics.hourly_passengers}
                margin={{ top: 14, right: 12, left: -12, bottom: 0 }}
              >
                <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="#E8EEF6" />
                <XAxis
                  dataKey="label"
                  tick={{ fontSize: 11, fill: '#64748B' }}
                  interval={1}
                  axisLine={false}
                  tickLine={false}
                />
                <YAxis
                  yAxisId="left"
                  tick={{ fontSize: 11, fill: '#64748B' }}
                  axisLine={false}
                  tickLine={false}
                  tickFormatter={(v) => (v >= 1000 ? `${Math.round(v / 1000)}k` : String(v))}
                />
                <YAxis
                  yAxisId="right"
                  orientation="right"
                  domain={[0, 80]}
                  tick={{ fontSize: 11, fill: '#94A3B8' }}
                  axisLine={false}
                  tickLine={false}
                  unit=" kh"
                />
                <ReferenceArea
                  yAxisId="left"
                  x1="07:00"
                  x2="08:00"
                  fill="#EF4444"
                  fillOpacity={0.09}
                />
                <ReferenceArea
                  yAxisId="left"
                  x1="16:00"
                  x2="18:00"
                  fill="#EF4444"
                  fillOpacity={0.09}
                />
                <Tooltip
                  contentStyle={{
                    borderRadius: 14,
                    border: '1px solid rgba(15,23,42,0.08)',
                    boxShadow: '0 10px 25px -8px rgba(15,35,75,0.16)',
                    fontSize: 12,
                  }}
                />
                {rushView === 'all' && (
                  <Bar
                    yAxisId="left"
                    dataKey="boarding"
                    name="Khách lên (boarding)"
                    fill="#2B6FF4"
                    radius={[5, 5, 0, 0]}
                    maxBarSize={14}
                    isAnimationActive={false}
                  />
                )}
                {rushView === 'all' && (
                  <Bar
                    yAxisId="left"
                    dataKey="alighting"
                    name="Khách xuống (alighting)"
                    fill="#85D324"
                    radius={[5, 5, 0, 0]}
                    maxBarSize={14}
                    isAnimationActive={false}
                  />
                )}
                {rushView === 'compare' && (
                  <Bar
                    yAxisId="left"
                    dataKey="total_passengers"
                    name="Tổng lượt khách"
                    radius={[6, 6, 0, 0]}
                    maxBarSize={20}
                    isAnimationActive={false}
                  >
                    {analytics.hourly_passengers.map((entry) => (
                      <Cell
                        key={entry.hour}
                        fill={entry.is_rush_hour ? '#EF4444' : '#2B6FF4'}
                      />
                    ))}
                  </Bar>
                )}
                <Line
                  yAxisId="right"
                  type="monotone"
                  dataKey="avg_load"
                  name="Tải TB trên xe"
                  stroke="#0F172A"
                  strokeWidth={2}
                  dot={false}
                  isAnimationActive={false}
                />
              </ComposedChart>
            </ResponsiveContainer>
          </div>

          <div className="mt-3 flex flex-wrap items-center justify-between gap-2 text-[12px] text-[#64748B]">
            <div className="flex flex-wrap items-center gap-4">
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-2.5 rounded-sm bg-[#2B6FF4]" />
                Khách lên
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-2.5 rounded-sm bg-[#85D324]" />
                Khách xuống
              </span>
              <span className="inline-flex items-center gap-1.5">
                <span className="h-2.5 w-4 rounded-sm bg-[#EF4444]/20 border border-[#EF4444]/40" />
                Vùng giờ cao điểm
              </span>
            </div>
            <span className="font-mono-num text-[11px] text-[#94A3B8]">
              Nguồn: gold_stop_passenger_features
            </span>
          </div>
        </section>

        {/* Stop Density Heatmap */}
        <section className="bento-card flex flex-col p-5 xl:col-span-5">
          <BentoCardHeader
            icon={<Flame className="h-4 w-4" />}
            title="Heatmap mật độ trạm đông khách"
            subtitle="Tọa độ dim_stops kết hợp trọng số khách & số tuyến"
          />

          <div className="mt-3 flex flex-wrap items-center gap-2">
            <select
              value={selectedZone}
              onChange={(e) => setSelectedZone(e.target.value)}
              aria-label="Lọc khu vực quận huyện trên Heatmap"
              className="h-9 flex-1 min-w-[150px] rounded-xl border border-slate-200 bg-[#F8FAFD] px-3 text-[12.5px] font-medium text-[#0F172A] focus:border-[#2B6FF4] focus:outline-none"
            >
              <option value="ALL">Tất cả Quận / Huyện ({analytics.heatmap_points.length} trạm)</option>
              {zoneOptions.map((z) => (
                <option key={z} value={z}>
                  {z}
                </option>
              ))}
            </select>

            <div className="flex rounded-xl bg-[#F4F7FC] p-1">
              <button
                type="button"
                onClick={() => setHeatMetric('boarding')}
                className={`rounded-lg px-2.5 py-1 text-[11.5px] font-semibold ${
                  heatMetric === 'boarding' ? 'bg-[#2B6FF4] text-white' : 'text-[#64748B]'
                }`}
              >
                Lượng khách
              </button>
              <button
                type="button"
                onClick={() => setHeatMetric('route_count')}
                className={`rounded-lg px-2.5 py-1 text-[11.5px] font-semibold ${
                  heatMetric === 'route_count' ? 'bg-[#2B6FF4] text-white' : 'text-[#64748B]'
                }`}
              >
                Số tuyến
              </button>
            </div>
          </div>

          <div className="mt-3 h-[310px] w-full flex-1">
            <HeatmapCanvas
              points={analytics.heatmap_points}
              metric={heatMetric}
              selectedZone={selectedZone}
            />
          </div>
        </section>
      </div>

      {/* Row 3: Zone Breakdown Chart + Top Stops & Top Routes + Live Congestion Hotspots */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        {/* Zone Distribution */}
        <section className="bento-card p-5 xl:col-span-5">
          <BentoCardHeader
            icon={<TrendingUp className="h-4 w-4" />}
            title="Phân bố trạm theo Quận / Huyện"
            subtitle="Số điểm dừng duy nhất & số trạm Bến xe / Nhà chờ"
          />
          <div className="mt-4 h-[310px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={analytics.zones.slice(0, 10)}
                layout="vertical"
                margin={{ top: 4, right: 16, left: 16, bottom: 0 }}
              >
                <CartesianGrid strokeDasharray="3 3" horizontal={false} stroke="#E8EEF6" />
                <XAxis type="number" tick={{ fontSize: 11, fill: '#64748B' }} axisLine={false} tickLine={false} />
                <YAxis
                  type="category"
                  dataKey="zone"
                  width={118}
                  tick={{ fontSize: 11.5, fill: '#334155' }}
                  axisLine={false}
                  tickLine={false}
                />
                <Tooltip
                  contentStyle={{
                    borderRadius: 14,
                    border: '1px solid rgba(15,23,42,0.08)',
                    fontSize: 12,
                  }}
                />
                <Bar
                  dataKey="unique_stops"
                  name="Trạm duy nhất"
                  fill="#2B6FF4"
                  radius={[0, 6, 6, 0]}
                  barSize={12}
                  isAnimationActive={false}
                />
                <Bar
                  dataKey="hub_stops"
                  name="Bến xe / Nhà chờ"
                  fill="#85D324"
                  radius={[0, 6, 6, 0]}
                  barSize={12}
                  isAnimationActive={false}
                />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </section>

        {/* Top Stops Table (styled like GLOBALRIDE Schedule of trips clean row list) */}
        <section className="bento-card p-5 xl:col-span-7">
          <BentoCardHeader
            icon={<MapPin className="h-4 w-4" />}
            title="Top trạm trung chuyển đông khách nhất"
            subtitle={
              analytics.data_source === 'gold_stop_passenger_features'
                ? 'Nguồn: Gold Feature Store (dữ liệu tổng hợp Spark)'
                : 'Nguồn: Ước lượng theo số tuyến & loại trạm (dim_stops)'
            }
          />
          <div className="mt-3 overflow-x-auto">
            <table className="w-full text-left text-[13px]">
              <thead>
                <tr className="border-b border-slate-100 text-[11.5px] font-semibold text-[#64748B]">
                  <th className="py-2.5 pr-3">Trạm dừng</th>
                  <th className="py-2.5 px-2">Quận / Huyện</th>
                  <th className="py-2.5 px-2">Loại trạm</th>
                  <th className="py-2.5 px-2 text-right">Số tuyến</th>
                  <th className="py-2.5 pl-2 text-right">Khách lên/ngày</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {analytics.top_stops.slice(0, 8).map((st) => (
                  <tr key={st.stop_id} className="hover:bg-[#F8FAFD]">
                    <td className="py-2.5 pr-3 font-semibold text-[#0F172A]">
                      <div className="max-w-[220px] truncate">{st.name}</div>
                    </td>
                    <td className="py-2.5 px-2 text-[#475569]">{st.zone}</td>
                    <td className="py-2.5 px-2">
                      <span
                        className={`inline-flex rounded-full px-2.5 py-0.5 text-[11px] font-semibold ${
                          st.stop_type === 'Bến xe'
                            ? 'bg-[#EAF1FE] text-[#2B6FF4]'
                            : st.stop_type === 'Nhà chờ'
                              ? 'bg-[#EEF9DC] text-[#386B08]'
                              : 'bg-slate-100 text-[#475569]'
                        }`}
                      >
                        {st.stop_type}
                      </span>
                    </td>
                    <td className="font-mono-num py-2.5 px-2 text-right font-semibold text-[#2B6FF4]">
                      {st.route_count}
                    </td>
                    <td className="font-mono-num py-2.5 pl-2 text-right font-semibold text-[#0F172A]">
                      {/* {(st.estimated_boarding).toLocaleString('vi-VN')} */}
                      {(st.estimated_boarding ?? 0).toLocaleString('vi-VN')}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>

      {/* Row 4: Top Routes & Live Congestion Hotspots */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <section className="bento-card p-5 xl:col-span-7">
          <BentoCardHeader
            icon={<RouteIcon className="h-4 w-4" />}
            title="Top tuyến có độ phủ trạm lớn nhất"
            subtitle="Phân biệt tuyến nội thành (≤ 40 km) và liên tỉnh (> 40 km)"
          />
          <div className="mt-3 overflow-x-auto">
            <table className="w-full text-left text-[13px]">
              <thead>
                <tr className="border-b border-slate-100 text-[11.5px] font-semibold text-[#64748B]">
                  <th className="py-2.5 pr-2">Tuyến</th>
                  <th className="py-2.5 px-2">Tên lộ trình</th>
                  <th className="py-2.5 px-2 text-right">Trạm</th>
                  <th className="py-2.5 px-2 text-right">Cự ly</th>
                  <th className="py-2.5 pl-2 text-right">Nhóm</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {analytics.top_routes.slice(0, 8).map((r) => (
                  <tr key={r.route_id} className="hover:bg-[#F8FAFD]">
                    <td className="py-2.5 pr-2">
                      <span className="font-mono-num rounded-lg bg-[#EAF1FE] px-2 py-0.5 text-[12px] font-bold text-[#2B6FF4]">
                        {r.route_no}
                      </span>
                    </td>
                    <td className="py-2.5 px-2 font-medium text-[#0F172A]">
                      <div className="max-w-[260px] truncate">{r.route_name}</div>
                    </td>
                    <td className="font-mono-num py-2.5 px-2 text-right font-semibold text-[#0F172A]">
                      {r.stop_count}
                    </td>
                    <td className="font-mono-num py-2.5 px-2 text-right text-[#475569]">
                      {r.distance_km} km
                    </td>
                    <td className="py-2.5 pl-2 text-right">
                      <span
                        className={`rounded-full px-2.5 py-0.5 text-[11px] font-semibold ${
                          r.distance_km <= 40
                            ? 'bg-[#EEF9DC] text-[#386B08]'
                            : 'bg-[#FEF4E0] text-[#925300]'
                        }`}
                      >
                        {r.distance_km <= 40 ? 'Nội thành' : 'Liên tỉnh'}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        <section className="bento-card p-5 xl:col-span-5">
          <BentoCardHeader
            icon={<AlertTriangle className="h-4 w-4" />}
            title="Điểm nghẽn kẹt xe trực tiếp (CONGESTED)"
            subtitle="Các xe có vận tốc < 6 km/h theo luồng GPS thời gian thực"
          />
          <div className="mt-3 space-y-2">
            {congestedHotspots.length === 0 ? (
              <div className="rounded-2xl bg-[#EEF9DC]/60 p-4 text-center text-[13px] font-medium text-[#386B08]">
                Mạng lưới hiện thông thoáng, chưa ghi nhận điểm kẹt xe &lt; 6 km/h.
              </div>
            ) : (
              congestedHotspots.map((b) => (
                <div
                  key={b.vehicle_id}
                  className="flex items-center justify-between gap-3 rounded-2xl border border-slate-100 bg-[#F8FAFD] px-3.5 py-2.5"
                >
                  <div className="flex items-center gap-2.5 min-w-0">
                    <span className="font-mono-num rounded-lg bg-[#2B6FF4] px-2 py-1 text-[11.5px] font-bold text-white">
                      {b.route_no}
                    </span>
                    <div className="min-w-0">
                      <div className="font-mono-num text-[13px] font-semibold text-[#0F172A]">
                        {b.vehicle_id}
                      </div>
                      <div className="font-mono-num text-[11px] text-[#64748B]">
                        {b.latitude.toFixed(4)}, {b.longitude.toFixed(4)}
                      </div>
                    </div>
                  </div>
                  <div className="flex items-center gap-2 shrink-0">
                    <span className="font-mono-num text-[12px] text-[#475569]">
                      {b.passenger_load}/80 kh
                    </span>
                    <span className="font-mono-num rounded-full bg-[#FDECEC] px-2.5 py-0.5 text-[11.5px] font-bold text-[#B91C1C]">
                      {b.speed_kmh.toFixed(1)} km/h
                    </span>
                  </div>
                </div>
              ))
            )}
          </div>
        </section>
      </div>
    </div>
  );
};
