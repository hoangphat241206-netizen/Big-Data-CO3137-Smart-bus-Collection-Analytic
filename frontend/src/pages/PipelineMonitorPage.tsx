import React, { useMemo, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  Bus,
  Cpu,
  Database,
  Gauge,
  Image as ImageIcon,
  Layers,
  Server,
  X,
  Zap,
} from 'lucide-react';
import {
  Bar,
  BarChart,
  CartesianGrid,
  ComposedChart,
  Legend,
  Line,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import type { LiveBus, SparkBenchmarkBundle } from '../types/bus';
import type { DataConnectionMode } from '../services/api';
import { BentoCardHeader } from '../components/BentoCardHeader';

interface PipelineMonitorPageProps {
  benchmark: SparkBenchmarkBundle | null;
  liveBuses: LiveBus[];
  connectionMode?: DataConnectionMode;
}

const FIGURE_TITLES: Record<string, string> = {
  'batch_scale.png': 'Mở rộng Batch (S→XL)',
  'batch_shuffle.png': 'Phân vùng Shuffle',
  'batch_broadcast.png': 'Broadcast Join',
  'batch_cache.png': 'Caching tầng Silver',
  'batch_compression.png': 'Codec nén Parquet',
  'stream.png': 'Spark Streaming',
};

export const PipelineMonitorPage: React.FC<PipelineMonitorPageProps> = ({
  benchmark,
  liveBuses,
  connectionMode = 'local-dataset',
}) => {
  const [tuningTab, setTuningTab] = useState<'shuffle' | 'broadcast' | 'cache' | 'compression'>(
    'shuffle'
  );
  const [lightboxSrc, setLightboxSrc] = useState<{ src: string; title: string } | null>(null);

  const liveKpis = useMemo(() => {
    const total = liveBuses.length;
    const congested = liveBuses.filter((b) => b.status === 'CONGESTED').length;
    const avgSpeed =
      total > 0 ? liveBuses.reduce((acc, b) => acc + b.speed_kmh, 0) / total : 0;
    return { total, congested, avgSpeed };
  }, [liveBuses]);

  const scaleRows = useMemo(() => {
    if (!benchmark) return [];
    return benchmark.batch_summary
      .filter((r) => r.experiment === 'scale')
      .sort((a, b) => a.input_mb - b.input_mb);
  }, [benchmark]);

  const tuningRows = useMemo(() => {
    if (!benchmark) return [];
    const rows = benchmark.batch_summary.filter((r) => r.experiment === tuningTab);
    if (tuningTab === 'shuffle') {
      return [...rows].sort((a, b) => Number(a.value) - Number(b.value));
    }
    return rows;
  }, [benchmark, tuningTab]);

  // Aggregate stream_metrics per phase (matching make_report.py logic)
  const streamPhaseSummary = useMemo(() => {
    if (!benchmark) return [];
    const phases = [...benchmark.stream_phases].sort((a, b) => a.start_epoch - b.start_epoch);
    const metrics = benchmark.stream_metrics;
    return phases.map((p, idx) => {
      const nextStart = idx + 1 < phases.length ? phases[idx + 1].start_epoch : p.end_epoch + 300;
      // Exclude outlier pause batch (>120s wait caused by machine pause documented in docs/sparkdistributing.md)
      const batches = metrics.filter(
        (m) => m.ts_epoch >= p.start_epoch && m.ts_epoch < nextStart && m.avg_wait_s < 120
      );
      const n = batches.length || 1;
      const avgProc = batches.reduce((acc, b) => acc + b.process_seconds, 0) / n;
      const avgWait = batches.reduce((acc, b) => acc + b.avg_wait_s, 0) / n;
      const maxWait = Math.max(0, ...batches.map((b) => b.max_wait_s));
      const rows = batches.reduce((acc, b) => acc + b.rows, 0);
      return {
        label: `${p.rate_target.toLocaleString('vi-VN')}`,
        rate_target: p.rate_target,
        rate_actual: Math.round(p.rate_actual),
        batches: batches.length,
        rows,
        process_s: Number(avgProc.toFixed(2)),
        avg_wait_s: Number(avgWait.toFixed(2)),
        max_wait_s: Number(maxWait.toFixed(1)),
        end_to_end_s: Number((avgProc + avgWait).toFixed(2)),
      };
    });
  }, [benchmark]);

  if (!benchmark) {
    return (
      <div className="bento-card p-8 text-center text-[14px] text-[#64748B]">
        Đang tải dữ liệu giám sát Spark & Benchmark...
      </div>
    );
  }

  const xlRow = scaleRows.find((r) => r.dataset === 'XL') || scaleRows[scaleRows.length - 1];

  return (
    <div className="space-y-4">
      {/* Row 1: Live System + Hardware Cluster KPIs */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Bus className="h-3.5 w-3.5" />
            </span>
            Xe live toàn mạng
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {liveKpis.total}
            </span>
            <span
              className={`rounded-full px-2 py-0.5 text-[11px] font-semibold ${
                connectionMode === 'live-api'
                  ? 'bg-[#EEF9DC] text-[#386B08]'
                  : 'bg-[#FEF4E0] text-[#925300]'
              }`}
            >
              {connectionMode === 'live-api' ? 'Streaming Active' : 'Browser Sim'}
            </span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            {connectionMode === 'live-api'
              ? 'UPSERT chu kỳ 5s qua Spark Structured Streaming'
              : 'Dữ liệu giả lập cục bộ (chưa kết nối Kafka/Spark)'}
          </p>
        </div>

        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Gauge className="h-3.5 w-3.5" />
            </span>
            Vận tốc TB &amp; Cảnh báo
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {liveKpis.avgSpeed.toFixed(1)}
            </span>
            <span className="text-[13px] text-[#64748B]">km/h</span>
            <span className="ml-auto inline-flex items-center gap-1 rounded-full bg-[#FDECEC] px-2.5 py-0.5 text-[11px] font-semibold text-[#B91C1C]">
              <AlertTriangle className="h-3 w-3" />
              {liveKpis.congested} kẹt xe
            </span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            Phát hiện geofencing bán kính 30m (Haversine)
          </p>
        </div>

        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Database className="h-3.5 w-3.5" />
            </span>
            Thông lượng Batch XL
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {xlRow ? `${(xlRow.rows_out / 1e6).toFixed(1)}M` : '58.2M'}
            </span>
            <span className="rounded-full bg-[#EAF1FE] px-2 py-0.5 text-[11px] font-semibold text-[#2B6FF4]">
              {xlRow ? `${xlRow.throughput_mb_s} MB/s` : '61 MB/s'}
            </span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            {xlRow ? `${(xlRow.input_mb / 1024).toFixed(2)} GB CSV xử lý trong ${xlRow.total_seconds.toFixed(0)}s` : '6.12 GB CSV'}
          </p>
        </div>

        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Server className="h-3.5 w-3.5" />
            </span>
            Cấu hình nút đo Spark
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {benchmark.system_info.cpu_count}
            </span>
            <span className="text-[13px] text-[#64748B]">luồng CPU</span>
            <span className="font-mono-num ml-auto rounded-full bg-[#F4F7FC] px-2.5 py-0.5 text-[11px] font-semibold text-[#334155]">
              {benchmark.system_info.ram_gb} GB RAM
            </span>
          </div>
          <p className="mt-1 font-mono-num text-[11.5px] text-[#64748B]">
            Driver {benchmark.system_info.spark_driver_memory} • Python {benchmark.system_info.python}
          </p>
        </div>
      </div>

      {/* Row 2: Batch Scalability (S/M/L/XL) + Streaming Load Test (100 -> 10,000 msg/s) */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        {/* Batch Scaling */}
        <section className="bento-card p-5 xl:col-span-6">
          <BentoCardHeader
            icon={<Layers className="h-4 w-4" />}
            title="Khả năng mở rộng Spark Batch (S → XL)"
            subtitle="Từ 121 MB (1,15 triệu dòng) tới 6,12 GB (58,19 triệu dòng) — mở rộng dưới tuyến tính"
          />

          <div className="mt-4 h-[250px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <ComposedChart data={scaleRows} margin={{ top: 10, right: 12, left: -8, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="#E8EEF6" />
                <XAxis
                  dataKey="dataset"
                  tick={{ fontSize: 12, fill: '#334155' }}
                  axisLine={false}
                  tickLine={false}
                />
                <YAxis
                  yAxisId="left"
                  unit="s"
                  tick={{ fontSize: 11, fill: '#64748B' }}
                  axisLine={false}
                  tickLine={false}
                />
                <YAxis
                  yAxisId="right"
                  orientation="right"
                  unit=" MB/s"
                  tick={{ fontSize: 11, fill: '#94A3B8' }}
                  axisLine={false}
                  tickLine={false}
                />
                <Tooltip
                  contentStyle={{ borderRadius: 14, border: '1px solid rgba(15,23,42,0.08)', fontSize: 12 }}
                />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <Bar
                  yAxisId="left"
                  dataKey="etl_seconds"
                  name="Batch ETL (s)"
                  fill="#2B6FF4"
                  radius={[6, 6, 0, 0]}
                  barSize={24}
                  isAnimationActive={false}
                />
                <Bar
                  yAxisId="left"
                  dataKey="feature_store_seconds"
                  name="Feature Store (s)"
                  fill="#85D324"
                  radius={[6, 6, 0, 0]}
                  barSize={24}
                  isAnimationActive={false}
                />
                <Line
                  yAxisId="right"
                  type="monotone"
                  dataKey="throughput_mb_s"
                  name="Thông lượng (MB/s)"
                  stroke="#0F172A"
                  strokeWidth={2.5}
                  dot={{ r: 4, fill: '#0F172A', stroke: '#fff', strokeWidth: 2 }}
                  isAnimationActive={false}
                />
              </ComposedChart>
            </ResponsiveContainer>
          </div>

          <div className="mt-3 overflow-x-auto">
            <table className="w-full text-left text-[12px]">
              <thead>
                <tr className="border-b border-slate-100 text-[11px] font-semibold text-[#64748B]">
                  <th className="py-2">Tập</th>
                  <th className="py-2 text-right">CSV (MB)</th>
                  <th className="py-2 text-right">Số dòng</th>
                  <th className="py-2 text-right">ETL</th>
                  <th className="py-2 text-right">Feature Store</th>
                  <th className="py-2 text-right">Silver Parquet</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 font-mono-num">
                {scaleRows.map((r) => (
                  <tr key={r.dataset} className="hover:bg-[#F8FAFD]">
                    <td className="py-2 font-sans font-bold text-[#2B6FF4]">{r.dataset}</td>
                    <td className="py-2 text-right text-[#334155]">{r.input_mb.toLocaleString('vi-VN')}</td>
                    <td className="py-2 text-right text-[#0F172A]">{r.rows_out.toLocaleString('vi-VN')}</td>
                    <td className="py-2 text-right text-[#2B6FF4]">{r.etl_seconds}s</td>
                    <td className="py-2 text-right text-[#386B08]">{r.feature_store_seconds}s</td>
                    <td className="py-2 text-right text-[#64748B]">{r.silver_mb} MB</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        {/* Streaming Throughput & Latency */}
        <section className="bento-card p-5 xl:col-span-6">
          <BentoCardHeader
            icon={<Zap className="h-4 w-4" />}
            title="Hiệu năng Spark Structured Streaming"
            subtitle="Chịu tải từ 100 đến ~10.000 tin/giây (1.107.860 tin không mất dữ liệu)"
          />

          <div className="mt-4 h-[250px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <ComposedChart data={streamPhaseSummary} margin={{ top: 10, right: 12, left: -8, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="#E8EEF6" />
                <XAxis dataKey="label" tick={{ fontSize: 11.5, fill: '#334155' }} axisLine={false} tickLine={false} />
                <YAxis unit="s" domain={[0, 7]} tick={{ fontSize: 11, fill: '#64748B' }} axisLine={false} tickLine={false} />
                <Tooltip
                  formatter={(v: number) => [`${v}s`, '']}
                  contentStyle={{ borderRadius: 14, border: '1px solid rgba(15,23,42,0.08)', fontSize: 12 }}
                />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <Bar
                  dataKey="process_s"
                  name="Xử lý mỗi batch (s)"
                  fill="#2B6FF4"
                  radius={[6, 6, 0, 0]}
                  barSize={22}
                  isAnimationActive={false}
                />
                <Bar
                  dataKey="avg_wait_s"
                  name="Độ trễ chờ TB (s)"
                  fill="#85D324"
                  radius={[6, 6, 0, 0]}
                  barSize={22}
                  isAnimationActive={false}
                />
                <Line
                  type="monotone"
                  dataKey="end_to_end_s"
                  name="Đầu-cuối ước lượng (s)"
                  stroke="#EF4444"
                  strokeWidth={2.5}
                  dot={{ r: 4, fill: '#EF4444', stroke: '#fff', strokeWidth: 2 }}
                  isAnimationActive={false}
                />
              </ComposedChart>
            </ResponsiveContainer>
          </div>

          <div className="mt-3 overflow-x-auto">
            <table className="w-full text-left text-[12px]">
              <thead>
                <tr className="border-b border-slate-100 text-[11px] font-semibold text-[#64748B]">
                  <th className="py-2">Tải đích (tin/s)</th>
                  <th className="py-2 text-right">Tải thực</th>
                  <th className="py-2 text-right">Tin xử lý</th>
                  <th className="py-2 text-right">Batch (s)</th>
                  <th className="py-2 text-right">Chờ TB</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 font-mono-num">
                {streamPhaseSummary.map((p) => (
                  <tr key={p.rate_target} className="hover:bg-[#F8FAFD]">
                    <td className="py-2 font-semibold text-[#0F172A]">{p.rate_target.toLocaleString('vi-VN')}</td>
                    <td className="py-2 text-right text-[#2B6FF4]">{p.rate_actual.toLocaleString('vi-VN')}</td>
                    <td className="py-2 text-right text-[#475569]">{p.rows.toLocaleString('vi-VN')}</td>
                    <td className="py-2 text-right font-semibold text-[#386B08]">{p.process_s}s</td>
                    <td className="py-2 text-right text-[#64748B]">{p.avg_wait_s}s</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>

      {/* Row 3: Spark Configuration Tuning + Real Figures Gallery from results/figures/ */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <section className="bento-card p-5 xl:col-span-5">
          <BentoCardHeader
            icon={<Cpu className="h-4 w-4" />}
            title="Tinh chỉnh cấu hình Spark (tập M · 583 MB)"
            subtitle="So sánh trung bình từ batch_benchmark.csv"
          />

          <div className="mt-3 flex flex-wrap gap-1.5">
            {(
              [
                { id: 'shuffle', label: 'Shuffle' },
                { id: 'broadcast', label: 'Broadcast' },
                { id: 'cache', label: 'Cache' },
                { id: 'compression', label: 'Nén Parquet' },
              ] as const
            ).map((tab) => (
              <button
                key={tab.id}
                type="button"
                onClick={() => setTuningTab(tab.id)}
                className={`ui-btn rounded-full px-3 py-1 text-[12px] font-semibold ${
                  tuningTab === tab.id
                    ? 'bg-[#2B6FF4] text-white'
                    : 'bg-[#F4F7FC] text-[#475569] hover:bg-[#E7EFFB]'
                }`}
              >
                {tab.label}
              </button>
            ))}
          </div>

          <div className="mt-4 h-[230px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={tuningRows} margin={{ top: 10, right: 10, left: -12, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="#E8EEF6" />
                <XAxis dataKey="value" tick={{ fontSize: 12, fill: '#334155' }} axisLine={false} tickLine={false} />
                <YAxis unit="s" tick={{ fontSize: 11, fill: '#64748B' }} axisLine={false} tickLine={false} />
                <Tooltip
                  contentStyle={{ borderRadius: 14, border: '1px solid rgba(15,23,42,0.08)', fontSize: 12 }}
                />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <Bar dataKey="etl_seconds" name="ETL (s)" fill="#2B6FF4" radius={[6, 6, 0, 0]} barSize={22} isAnimationActive={false} />
                <Bar dataKey="feature_store_seconds" name="Feature Store (s)" fill="#85D324" radius={[6, 6, 0, 0]} barSize={22} isAnimationActive={false} />
              </BarChart>
            </ResponsiveContainer>
          </div>

          <div className="mt-2 rounded-2xl bg-[#F4F7FC] p-3 text-[12px] leading-relaxed text-[#475569]">
            {tuningTab === 'compression'
              ? 'Gzip nén Silver còn 100.2 MB (nhỏ hơn 5.8× so với CSV gốc), Snappy cân bằng tốt (125.2 MB, 4.7×) với tốc độ nhanh nhất.'
              : tuningTab === 'cache'
                ? 'Tắt Cache nhanh hơn ~2.6s vì bảng Silver 125 MB chỉ đọc lại 2 lần, tránh chi phí serialize vào bộ nhớ.'
                : 'Cấu hình mặc định (shuffle=64, broadcast=on, cache=off, Snappy) đạt ổn định tối ưu trên môi trường 1 máy.'}
          </div>
        </section>

        {/* Official Matplotlib Benchmark Figures Gallery from results/figures/ */}
        <section className="bento-card p-5 xl:col-span-7">
          <BentoCardHeader
            icon={<ImageIcon className="h-4 w-4" />}
            title="Biểu đồ kết quả gốc từ results/figures/"
            subtitle="Nhấn vào từng biểu đồ để phóng to phục vụ trình chiếu báo cáo"
          />

          <div className="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-3">
            {benchmark.figures.map((figUrl) => {
              const name = figUrl.split('/').pop() || figUrl;
              const title = FIGURE_TITLES[name] || name;
              return (
                <button
                  key={figUrl}
                  type="button"
                  onClick={() => setLightboxSrc({ src: figUrl, title })}
                  className="bento-card-interactive group flex flex-col overflow-hidden text-left"
                >
                  <div className="flex items-center justify-between border-b border-slate-100 px-3 py-2">
                    <span className="truncate text-[12px] font-semibold text-[#0F172A]">
                      {title}
                    </span>
                    <Activity className="h-3.5 w-3.5 shrink-0 text-[#2B6FF4]" />
                  </div>
                  <div className="overflow-hidden bg-white p-2">
                    <img
                      src={figUrl}
                      alt={title}
                      loading="lazy"
                      className="aspect-[16/10] w-full object-contain transition-transform duration-300 group-hover:scale-[1.03]"
                    />
                  </div>
                </button>
              );
            })}
          </div>
        </section>
      </div>

      {/* Clean Lightbox Modal for Enlarged Benchmark PNG */}
      {lightboxSrc && (
        <div
          className="fixed inset-0 z-[1300] flex items-center justify-center bg-slate-900/55 p-4"
          onClick={() => setLightboxSrc(null)}
        >
          <div
            className="w-full max-w-[820px] rounded-[24px] bg-white p-5 shadow-2xl"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="mb-3 flex items-center justify-between">
              <h3 className="text-[16px] font-semibold text-[#0F172A]">{lightboxSrc.title}</h3>
              <button
                type="button"
                onClick={() => setLightboxSrc(null)}
                aria-label="Đóng xem ảnh phóng to"
                className="flex h-8 w-8 items-center justify-center rounded-full bg-[#F4F7FC] text-[#64748B] hover:bg-slate-200"
              >
                <X className="h-4 w-4" />
              </button>
            </div>
            <img
              src={lightboxSrc.src}
              alt={lightboxSrc.title}
              className="max-h-[75vh] w-full rounded-xl object-contain"
            />
          </div>
        </div>
      )}
    </div>
  );
};
