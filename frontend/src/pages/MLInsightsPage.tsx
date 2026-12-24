import React, { useMemo, useState } from 'react';
import {
  Award,
  BarChart2,
  Cpu,
  GitCompare,
  Layers,
  Timer,
} from 'lucide-react';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Legend,
  Line,
  LineChart,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import type { MLMetricsBundle } from '../types/bus';
import { BentoCardHeader } from '../components/BentoCardHeader';

interface MLInsightsPageProps {
  metrics: MLMetricsBundle | null;
}

const HORIZONS = ['1', '3', '5', '10', '20', '30'] as const;

const FEATURE_LABELS: Record<string, string> = {
  stop_type: 'Loại trạm (stop_type)',
  is_rush_hour: 'Giờ cao điểm (is_rush_hour)',
  hist_boarding_stop: 'Lịch sử khách lên trạm',
  hist_alighting_stop: 'Lịch sử khách xuống trạm',
  avg_load_before: 'Khách trên xe trước khi đến',
  hour_cos: 'Chu kỳ giờ (cos)',
  hour_sin: 'Chu kỳ giờ (sin)',
  stop_order: 'Thứ tự trạm',
  route_count: 'Số tuyến qua trạm',
  zone: 'Quận / Huyện (zone)',
  distance_m: 'Khoảng cách 2 trạm (m)',
  hist_speed_seg_rush: 'Tốc độ lịch sử (giờ cao điểm)',
  hist_speed_seg: 'Tốc độ lịch sử đoạn',
  route_var_distance_m: 'Tổng cự ly tuyến (m)',
  from_stop_order: 'Thứ tự trạm xuất phát',
  route_var_running_time_min: 'Thời gian chạy kế hoạch',
  is_outbound: 'Chiều lượt đi/về',
  from_stop_type: 'Loại trạm xuất phát',
  day_of_week: 'Thứ trong tuần',
  is_weekend: 'Cuối tuần',
};

export const MLInsightsPage: React.FC<MLInsightsPageProps> = ({ metrics }) => {
  const [importanceTab, setImportanceTab] = useState<'boarding' | 'alighting' | 'segment'>(
    'segment'
  );
  const [evalMetricMode, setEvalMetricMode] = useState<'mae' | 'median'>('mae');

  const compareChartData = useMemo(() => {
    if (!metrics) return [];
    const { passenger, eta } = metrics;
    return [
      {
        task: 'Khách lên (MAE)',
        baseline: Number(passenger.boarding.baseline.MAE.toFixed(2)),
        lightgbm: Number(passenger.boarding.lightgbm.MAE.toFixed(2)),
      },
      {
        task: 'Khách xuống (MAE)',
        baseline: Number(passenger.alighting.baseline.MAE.toFixed(2)),
        lightgbm: Number(passenger.alighting.lightgbm.MAE.toFixed(2)),
      },
      {
        task: 'Thời gian đoạn (s)',
        baseline: Number(eta.segment_baseline.MAE.toFixed(2)),
        lightgbm: Number(eta.segment_lightgbm.MAE.toFixed(2)),
      },
    ];
  }, [metrics]);

  const r2CompareData = useMemo(() => {
    if (!metrics) return [];
    const { passenger, eta } = metrics;
    return [
      {
        task: 'Khách lên',
        baseline: Number((passenger.boarding.baseline.R2 * 100).toFixed(1)),
        lightgbm: Number((passenger.boarding.lightgbm.R2 * 100).toFixed(1)),
      },
      {
        task: 'Khách xuống',
        baseline: Number((passenger.alighting.baseline.R2 * 100).toFixed(1)),
        lightgbm: Number((passenger.alighting.lightgbm.R2 * 100).toFixed(1)),
      },
      {
        task: 'Chạy đoạn',
        baseline: Number((eta.segment_baseline.R2 * 100).toFixed(1)),
        lightgbm: Number((eta.segment_lightgbm.R2 * 100).toFixed(1)),
      },
      {
        task: 'Dwell time',
        baseline: 0,
        lightgbm: Number((eta.dwell_linear.R2 * 100).toFixed(1)),
      },
    ];
  }, [metrics]);

  const featureImportanceData = useMemo(() => {
    if (!metrics) return [];
    const raw =
      importanceTab === 'boarding'
        ? metrics.passenger.boarding.feature_importance
        : importanceTab === 'alighting'
          ? metrics.passenger.alighting.feature_importance
          : metrics.eta.segment_feature_importance;
    return Object.entries(raw)
      .map(([key, val]) => ({
        key,
        name: FEATURE_LABELS[key] || key,
        pct: Math.round(val * 1000) / 10,
      }))
      .sort((a, b) => b.pct - a.pct)
      .slice(0, 8);
  }, [metrics, importanceTab]);

  // End-to-end ETA error separating Urban (<= 40 km) vs Intercity (> 40 km)
  const inferenceHorizonData = useMemo(() => {
    if (!metrics) return [];
    const inf = metrics.inference_eval;
    return HORIZONS.map((k) => {
      const urban = inf.urban_le_40km[k];
      const inter = inf.long_gt_40km[k];
      const tripPred = metrics.eta.eta_dwell_from_predicted_passengers[k];
      return {
        horizon: `${k} trạm`,
        urbanVal: urban
          ? Number(
              (evalMetricMode === 'mae' ? urban.MAE_s : urban.median_abs_err_s ?? urban.MAE_s).toFixed(
                1
              )
            )
          : 0,
        interVal: inter
          ? Number(
              (evalMetricMode === 'mae' ? inter.MAE_s : inter.median_abs_err_s ?? inter.MAE_s).toFixed(
                1
              )
            )
          : 0,
        tripCumMae: tripPred ? Number(tripPred.MAE_s.toFixed(1)) : 0,
        urbanActualMin: urban ? Number((urban.mean_actual_s / 60).toFixed(1)) : 0,
        interActualMin: inter ? Number((inter.mean_actual_s / 60).toFixed(1)) : 0,
      };
    });
  }, [metrics, evalMetricMode]);

  if (!metrics) {
    return (
      <div className="bento-card p-8 text-center text-[14px] text-[#64748B]">
        Đang tải kết quả đánh giá mô hình LightGBM...
      </div>
    );
  }

  const { passenger, eta, inference_eval } = metrics;

  return (
    <div className="space-y-4">
      {/* Row 1: Core AI Accuracy KPI Cards */}
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Timer className="h-3.5 w-3.5" />
            </span>
            Thời gian chạy đoạn (LGBM)
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {eta.segment_lightgbm.MAE.toFixed(1)}s
            </span>
            <span className="rounded-full bg-[#EEF9DC] px-2 py-0.5 text-[11px] font-semibold text-[#386B08]">
              R² {(eta.segment_lightgbm.R2 * 100).toFixed(1)}%
            </span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            Giảm ~50% MAE so với Baseline ({eta.segment_baseline.MAE.toFixed(1)}s)
          </p>
        </div>

        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Award className="h-3.5 w-3.5" />
            </span>
            ETA nội thành ≤ 40 km
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {inference_eval.urban_le_40km['10']?.MAE_s.toFixed(1)}s
            </span>
            <span className="rounded-full bg-[#EEF9DC] px-2 py-0.5 text-[11px] font-semibold text-[#386B08]">
              Đạt &lt; 120s
            </span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            MAE ở 10 trạm phía trước (20 trạm chỉ {inference_eval.urban_le_40km['20']?.MAE_s.toFixed(1)}s)
          </p>
        </div>

        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Cpu className="h-3.5 w-3.5" />
            </span>
            Dự báo khách xuống (LGBM)
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {passenger.alighting.lightgbm.MAE.toFixed(2)}
            </span>
            <span className="rounded-full bg-[#EAF1FE] px-2 py-0.5 text-[11px] font-semibold text-[#2B6FF4]">
              R² {passenger.alighting.lightgbm.R2.toFixed(3)}
            </span>
          </div>
          <p className="mt-1 text-[12px] text-[#64748B]">
            Vượt Baseline (R² {passenger.alighting.baseline.R2.toFixed(3)}) nhờ avg_load_before
          </p>
        </div>

        <div className="bento-card p-5">
          <div className="flex items-center gap-2 text-[13px] font-medium text-[#64748B]">
            <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
              <Layers className="h-3.5 w-3.5" />
            </span>
            Hồi quy Dwell Time
          </div>
          <div className="mt-2.5 flex items-baseline gap-2">
            <span className="font-mono-num text-[28px] font-bold tracking-[-0.03em] text-[#0F172A]">
              {eta.dwell_linear.MAE.toFixed(2)}s
            </span>
            <span className="rounded-full bg-[#EEF9DC] px-2 py-0.5 text-[11px] font-semibold text-[#386B08]">
              R² {(eta.dwell_linear.R2 * 100).toFixed(1)}%
            </span>
          </div>
          <p className="mt-1 font-mono-num text-[11.5px] text-[#64748B]">
            dwell = 8.2 + 1.24×lên + 1.24×xuống
          </p>
        </div>
      </div>

      {/* Row 2: LightGBM vs Baseline + Feature Importance */}
      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <section className="bento-card p-5 xl:col-span-6">
          <BentoCardHeader
            icon={<GitCompare className="h-4 w-4" />}
            title="So sánh LightGBM vs Baseline"
            subtitle="Hệ số xác định R² (%) và sai số MAE trên tập test tách theo ngày"
          />

          <div className="mt-4 h-[250px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={r2CompareData} margin={{ top: 10, right: 12, left: -12, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="#E8EEF6" />
                <XAxis dataKey="task" tick={{ fontSize: 12, fill: '#334155' }} axisLine={false} tickLine={false} />
                <YAxis domain={[0, 100]} unit="%" tick={{ fontSize: 11, fill: '#64748B' }} axisLine={false} tickLine={false} />
                <Tooltip
                  formatter={(v: number) => [`${v}%`, '']}
                  contentStyle={{ borderRadius: 14, border: '1px solid rgba(15,23,42,0.08)', fontSize: 12 }}
                />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <Bar dataKey="baseline" name="Baseline" fill="#CBD5E1" radius={[7, 7, 0, 0]} barSize={26} isAnimationActive={false} />
                <Bar dataKey="lightgbm" name="LightGBM / Linear" fill="#2B6FF4" radius={[7, 7, 0, 0]} barSize={26} isAnimationActive={false} />
              </BarChart>
            </ResponsiveContainer>
          </div>

          {/* Compact Exact Numbers Table */}
          <div className="mt-3 overflow-x-auto">
            <table className="w-full text-left text-[12.5px]">
              <thead>
                <tr className="border-b border-slate-100 text-[11px] font-semibold text-[#64748B]">
                  <th className="py-2">Bài toán</th>
                  <th className="py-2 text-right">Baseline MAE</th>
                  <th className="py-2 text-right">LightGBM MAE</th>
                  <th className="py-2 text-right">WAPE</th>
                  <th className="py-2 text-right">R²</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 font-mono-num">
                <tr>
                  <td className="py-2 font-sans font-medium text-[#0F172A]">Khách lên (khách/ghé)</td>
                  <td className="py-2 text-right text-[#64748B]">{passenger.boarding.baseline.MAE.toFixed(2)}</td>
                  <td className="py-2 text-right font-semibold text-[#2B6FF4]">{passenger.boarding.lightgbm.MAE.toFixed(2)}</td>
                  <td className="py-2 text-right text-[#475569]">{(passenger.boarding.lightgbm.WAPE * 100).toFixed(1)}%</td>
                  <td className="py-2 text-right font-semibold text-[#386B08]">{passenger.boarding.lightgbm.R2.toFixed(3)}</td>
                </tr>
                <tr>
                  <td className="py-2 font-sans font-medium text-[#0F172A]">Khách xuống (khách/ghé)</td>
                  <td className="py-2 text-right text-[#64748B]">{passenger.alighting.baseline.MAE.toFixed(2)}</td>
                  <td className="py-2 text-right font-semibold text-[#2B6FF4]">{passenger.alighting.lightgbm.MAE.toFixed(2)}</td>
                  <td className="py-2 text-right text-[#475569]">{(passenger.alighting.lightgbm.WAPE * 100).toFixed(1)}%</td>
                  <td className="py-2 text-right font-semibold text-[#386B08]">{passenger.alighting.lightgbm.R2.toFixed(3)}</td>
                </tr>
                <tr>
                  <td className="py-2 font-sans font-medium text-[#0F172A]">Thời gian 1 đoạn (giây)</td>
                  <td className="py-2 text-right text-[#64748B]">{eta.segment_baseline.MAE.toFixed(1)}s</td>
                  <td className="py-2 text-right font-semibold text-[#2B6FF4]">{eta.segment_lightgbm.MAE.toFixed(1)}s</td>
                  <td className="py-2 text-right text-[#475569]">{(eta.segment_lightgbm.WAPE * 100).toFixed(1)}%</td>
                  <td className="py-2 text-right font-semibold text-[#386B08]">{eta.segment_lightgbm.R2.toFixed(3)}</td>
                </tr>
              </tbody>
            </table>
          </div>
        </section>

        {/* Feature Importance Card */}
        <section className="bento-card p-5 xl:col-span-6">
          <BentoCardHeader
            icon={<BarChart2 className="h-4 w-4" />}
            title="Độ quan trọng đặc trưng (Gain)"
            subtitle="Đóng góp của từng đặc trưng trong mô hình LightGBM"
            rightSlot={
              <div className="flex rounded-full bg-[#F4F7FC] p-1">
                {(
                  [
                    { id: 'segment', label: 'ETA đoạn' },
                    { id: 'boarding', label: 'Khách lên' },
                    { id: 'alighting', label: 'Khách xuống' },
                  ] as const
                ).map((t) => (
                  <button
                    key={t.id}
                    type="button"
                    onClick={() => setImportanceTab(t.id)}
                    className={`rounded-full px-2.5 py-1 text-[11.5px] font-semibold ${
                      importanceTab === t.id ? 'bg-[#2B6FF4] text-white' : 'text-[#64748B]'
                    }`}
                  >
                    {t.label}
                  </button>
                ))}
              </div>
            }
          />

          <div className="mt-4 h-[335px] w-full">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart
                data={featureImportanceData}
                layout="vertical"
                margin={{ top: 4, right: 24, left: 10, bottom: 0 }}
              >
                <CartesianGrid strokeDasharray="3 3" horizontal={false} stroke="#E8EEF6" />
                <XAxis type="number" unit="%" tick={{ fontSize: 11, fill: '#64748B' }} axisLine={false} tickLine={false} />
                <YAxis
                  type="category"
                  dataKey="name"
                  width={175}
                  tick={{ fontSize: 11.5, fill: '#334155' }}
                  axisLine={false}
                  tickLine={false}
                />
                <Tooltip
                  formatter={(v: number) => [`${v}%`, 'Độ quan trọng']}
                  contentStyle={{ borderRadius: 14, border: '1px solid rgba(15,23,42,0.08)', fontSize: 12 }}
                />
                <Bar dataKey="pct" radius={[0, 8, 8, 0]} barSize={18} isAnimationActive={false}>
                  {featureImportanceData.map((entry, idx) => (
                    <Cell
                      key={entry.key}
                      fill={idx === 0 ? '#2B6FF4' : idx === 1 ? '#85D324' : '#93B4FA'}
                    />
                  ))}
                </Bar>
              </BarChart>
            </ResponsiveContainer>
          </div>
        </section>
      </div>

      {/* Row 3: Cumulative ETA Error by Stops Ahead (Urban <= 40km vs Intercity > 40km) */}
      <section className="bento-card p-5">
        <BentoCardHeader
          icon={<Timer className="h-4 w-4" />}
          title="Sai số ETA cộng dồn theo số trạm phía trước (1 → 30 trạm)"
          subtitle={`Kiểm thử đầu-cuối trên ${inference_eval.n_pairs.toLocaleString('vi-VN')} cặp (xe, trạm) — tách biệt Nội thành ≤ 40 km và Liên tỉnh > 40 km`}
          rightSlot={
            <div className="flex rounded-full bg-[#F4F7FC] p-1">
              <button
                type="button"
                onClick={() => setEvalMetricMode('mae')}
                className={`rounded-full px-3 py-1 text-[11.5px] font-semibold ${
                  evalMetricMode === 'mae' ? 'bg-[#2B6FF4] text-white' : 'text-[#64748B]'
                }`}
              >
                MAE (giây)
              </button>
              <button
                type="button"
                onClick={() => setEvalMetricMode('median')}
                className={`rounded-full px-3 py-1 text-[11.5px] font-semibold ${
                  evalMetricMode === 'median' ? 'bg-[#2B6FF4] text-white' : 'text-[#64748B]'
                }`}
              >
                Trung vị sai số (giây)
              </button>
            </div>
          }
        />

        <div className="mt-4 grid grid-cols-1 gap-5 xl:grid-cols-12">
          <div className="h-[310px] xl:col-span-7">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={inferenceHorizonData} margin={{ top: 14, right: 18, left: -4, bottom: 0 }}>
                <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="#E8EEF6" />
                <XAxis dataKey="horizon" tick={{ fontSize: 12, fill: '#334155' }} axisLine={false} tickLine={false} />
                <YAxis unit="s" tick={{ fontSize: 11, fill: '#64748B' }} axisLine={false} tickLine={false} />
                <Tooltip
                  formatter={(v: number) => [`${v}s`, '']}
                  contentStyle={{ borderRadius: 14, border: '1px solid rgba(15,23,42,0.08)', fontSize: 12 }}
                />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <ReferenceLine
                  y={120}
                  stroke="#EF4444"
                  strokeDasharray="5 5"
                  label={{ value: 'Mục tiêu 120s', position: 'insideTopRight', fill: '#B91C1C', fontSize: 11 }}
                />
                <Line
                  type="monotone"
                  dataKey="urbanVal"
                  name={`Nội thành ≤ 40 km (${evalMetricMode === 'mae' ? 'MAE' : 'Trung vị'})`}
                  stroke="#85D324"
                  strokeWidth={3}
                  dot={{ r: 4.5, fill: '#85D324', stroke: '#fff', strokeWidth: 2 }}
                  isAnimationActive={false}
                />
                <Line
                  type="monotone"
                  dataKey="tripCumMae"
                  name="ETA cộng dồn từ đầu chuyến (toàn tập)"
                  stroke="#2B6FF4"
                  strokeWidth={2.5}
                  dot={{ r: 4, fill: '#2B6FF4', stroke: '#fff', strokeWidth: 2 }}
                  isAnimationActive={false}
                />
                <Line
                  type="monotone"
                  dataKey="interVal"
                  name={`Liên tỉnh > 40 km (${evalMetricMode === 'mae' ? 'MAE' : 'Trung vị'})`}
                  stroke="#F59E0B"
                  strokeWidth={2.5}
                  strokeDasharray="6 4"
                  dot={{ r: 4, fill: '#F59E0B', stroke: '#fff', strokeWidth: 2 }}
                  isAnimationActive={false}
                />
              </LineChart>
            </ResponsiveContainer>
          </div>

          <div className="xl:col-span-5 overflow-x-auto">
            <table className="w-full text-left text-[12.5px]">
              <thead>
                <tr className="border-b border-slate-100 text-[11px] font-semibold text-[#64748B]">
                  <th className="py-2">Trạm tới</th>
                  <th className="py-2 text-right">Nội thành MAE</th>
                  <th className="py-2 text-right">Liên tỉnh MAE</th>
                  <th className="py-2 text-right">Liên tỉnh TV</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100 font-mono-num">
                {HORIZONS.map((k) => {
                  const u = inference_eval.urban_le_40km[k];
                  const l = inference_eval.long_gt_40km[k];
                  return (
                    <tr key={k} className="hover:bg-[#F8FAFD]">
                      <td className="py-2.5 font-sans font-semibold text-[#0F172A]">+{k} trạm</td>
                      <td className="py-2.5 text-right font-semibold text-[#386B08]">
                        {u ? `${u.MAE_s.toFixed(1)}s` : '--'}
                      </td>
                      <td className="py-2.5 text-right text-[#925300]">
                        {l ? `${l.MAE_s.toFixed(0)}s` : '--'}
                      </td>
                      <td className="py-2.5 text-right text-[#2B6FF4]">
                        {l?.median_abs_err_s ? `${l.median_abs_err_s.toFixed(1)}s` : '--'}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
            <div className="mt-3 rounded-2xl bg-[#F4F7FC] p-3 text-[12px] leading-relaxed text-[#475569]">
              Tuyến nội thành đạt{' '}
              <strong className="text-[#0F172A]">
                MAE {inference_eval.urban_le_40km['1']?.MAE_s.toFixed(0) ?? '--'}–{inference_eval.urban_le_40km['20']?.MAE_s.toFixed(0) ?? '--'}s
              </strong>{' '}
              (dưới chuẩn 120s tới 20 trạm, trung vị{' '}
              {inference_eval.urban_le_40km['1']?.median_abs_err_s?.toFixed(0) ?? '--'}–{inference_eval.urban_le_40km['30']?.median_abs_err_s?.toFixed(0) ?? '--'}s tới 30 trạm).
              Các tuyến liên tỉnh dài &gt; 40 km ít dữ liệu nên MAE cao nhưng trung vị vẫn chỉ{' '}
              {inference_eval.long_gt_40km['1']?.median_abs_err_s?.toFixed(0) ?? '--'}–{inference_eval.long_gt_40km['30']?.median_abs_err_s?.toFixed(0) ?? '--'}s.
            </div>
          </div>
        </div>
      </section>
    </div>
  );
};
