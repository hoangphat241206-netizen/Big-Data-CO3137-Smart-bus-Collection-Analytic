import React, { useEffect, useState } from 'react';
import {
  Accessibility,
  Bus,
  Clock,
  Compass,
  Gauge,
  MapPin,
  Users,
  X,
} from 'lucide-react';
import type { LiveBus, StopInfo, StopPredictionBundle } from '../types/bus';

interface DetailDrawerProps {
  selectedStop: StopInfo | null;
  stopPredictions: StopPredictionBundle | null;
  predictionsLoading: boolean;
  predictionsFetchedAt: number;
  selectedBus: LiveBus | null;
  onClose: () => void;
  onJumpToRouteNo: (routeNo: string) => void;
}

function formatCountdown(seconds: number): string {
  const s = Math.max(0, Math.round(seconds));
  if (s <= 15) return 'Đang tới';
  const m = Math.floor(s / 60);
  const rem = s % 60;
  if (m >= 60) {
    const h = Math.floor(m / 60);
    return `${h}g ${m % 60}p`;
  }
  return `${m}p ${String(rem).padStart(2, '0')}s`;
}

function statusPill(status: LiveBus['status']) {
  if (status === 'CONGESTED') {
    return {
      label: 'Kẹt xe (CONGESTED)',
      cls: 'bg-[#FDECEC] text-[#B91C1C]',
    };
  }
  if (status === 'AT_STOP') {
    return {
      label: 'Đang đón trả khách (AT_STOP)',
      cls: 'bg-[#FEF4E0] text-[#925300]',
    };
  }
  return {
    label: 'Đang di chuyển (MOVING)',
    cls: 'bg-[#EEF9DC] text-[#386B08]',
  };
}

export const DetailDrawer: React.FC<DetailDrawerProps> = ({
  selectedStop,
  stopPredictions,
  predictionsLoading,
  predictionsFetchedAt,
  selectedBus,
  onClose,
  onJumpToRouteNo,
}) => {
  const [elapsedSec, setElapsedSec] = useState(0);

  // Smooth 1-second ETA countdown tick on client
  useEffect(() => {
    setElapsedSec(0);
    if (!selectedStop) return;
    const id = setInterval(() => {
      setElapsedSec(Math.floor((Date.now() - predictionsFetchedAt) / 1000));
    }, 1000);
    return () => clearInterval(id);
  }, [selectedStop, predictionsFetchedAt]);

  if (!selectedStop && !selectedBus) return null;

  return (
    <div
      role="region"
      aria-label={selectedStop ? 'Chi tiết trạm dừng' : 'Chi tiết xe buýt trực tiếp'}
      className="absolute inset-x-3 bottom-3 z-[500] max-h-[55vh] w-auto overflow-y-auto soft-scroll rounded-[20px] border border-slate-200/80 bg-white/98 p-4 shadow-[0_18px_40px_-14px_rgba(15,35,75,0.22)] md:inset-auto md:right-4 md:top-4 md:w-[348px] md:max-h-[calc(100%-5.5rem)]"
    >
      {selectedStop && (
        <div className="space-y-3.5">
          {/* Header */}
          <div className="flex items-start justify-between gap-2">
            <div className="flex items-start gap-2.5 min-w-0">
              <span className="mt-0.5 flex h-9 w-9 shrink-0 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
                <MapPin className="h-4 w-4" />
              </span>
              <div className="min-w-0">
                <div className="flex flex-wrap items-center gap-1.5">
                  <span className="font-mono-num rounded-md bg-[#F1F5FC] px-1.5 py-0.5 text-[11px] font-semibold text-[#2B6FF4]">
                    {selectedStop.code || `ID ${selectedStop.stop_id}`}
                  </span>
                  <span className="rounded-md bg-[#EEF9DC] px-1.5 py-0.5 text-[11px] font-semibold text-[#386B08]">
                    {selectedStop.stop_type}
                  </span>
                </div>
                <h3 className="mt-1 text-[15px] font-semibold leading-snug text-[#0F172A]">
                  {selectedStop.name}
                </h3>
              </div>
            </div>
            <button
              type="button"
              onClick={onClose}
              aria-label="Đóng chi tiết trạm"
              className="flex h-7 w-7 shrink-0 items-center justify-center rounded-full bg-[#F4F7FC] text-[#64748B] hover:bg-slate-200/70 hover:text-[#0F172A]"
            >
              <X className="h-4 w-4" />
            </button>
          </div>

          {/* Address & Metadata */}
          <div className="rounded-2xl bg-[#F4F7FC] p-3 text-[12.5px] text-[#334155] space-y-1.5">
            <div>
              <span className="text-[#64748B]">Địa chỉ: </span>
              {[selectedStop.address_no, selectedStop.street, selectedStop.ward, selectedStop.zone]
                .filter(Boolean)
                .join(', ') || selectedStop.zone}
            </div>
            <div className="flex flex-wrap items-center gap-2 pt-0.5">
              <span
                className={`inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 text-[11px] font-semibold ${
                  selectedStop.status === 'Đang khai thác'
                    ? 'bg-[#EEF9DC] text-[#386B08]'
                    : 'bg-[#FEF4E0] text-[#925300]'
                }`}
              >
                {selectedStop.status || 'Đang khai thác'}
              </span>
              {selectedStop.support_disability === 'Có' && (
                <span className="inline-flex items-center gap-1 rounded-full bg-[#EAF1FE] px-2.5 py-0.5 text-[11px] font-semibold text-[#2B6FF4]">
                  <Accessibility className="h-3 w-3" />
                  Hỗ trợ khuyết tật
                </span>
              )}
            </div>
          </div>

          {/* Routes Passing Through */}
          <div>
            <div className="mb-1.5 text-[12px] font-semibold text-[#64748B]">
              Các tuyến đi qua trạm
            </div>
            <div className="flex flex-wrap gap-1.5">
              {(selectedStop.routes || selectedStop.route_no || '')
                .split(',')
                .map((r) => r.trim())
                .filter(Boolean)
                .map((rNo) => (
                  <button
                    key={rNo}
                    type="button"
                    onClick={() => onJumpToRouteNo(rNo)}
                    className="ui-btn font-mono-num rounded-full border border-[#2B6FF4]/20 bg-[#EAF1FE] px-2.5 py-0.5 text-[12px] font-semibold text-[#2B6FF4] hover:bg-[#2B6FF4] hover:text-white"
                  >
                    Tuyến {rNo}
                  </button>
                ))}
            </div>
          </div>

          {/* Live AI ETA & Passenger Predictions */}
          <div>
            <div className="mb-2 flex items-center justify-between">
              <span className="flex items-center gap-1.5 text-[12.5px] font-semibold text-[#0F172A]">
                <Clock className="h-3.5 w-3.5 text-[#2B6FF4]" />
                Dự báo ETA & Hành khách (LightGBM)
              </span>
              {stopPredictions?.predictions?.[0]?.predicted_at && (
                <span className="font-mono-num text-[10.5px] text-[#94A3B8]">
                  {String(stopPredictions.predictions[0].predicted_at).slice(11, 19)}
                </span>
              )}
            </div>

            {predictionsLoading && !stopPredictions ? (
              <div className="rounded-2xl bg-[#F4F7FC] p-3 text-center text-[12.5px] text-[#64748B]">
                Đang truy vấn dự báo AI...
              </div>
            ) : stopPredictions && stopPredictions.predictions.length > 0 ? (
              <div className="space-y-2">
                {stopPredictions.predictions.map((pred, idx) => {
                  const baseEta = pred.next_bus_eta_seconds ?? 0;
                  const liveEta = Math.max(0, baseEta - elapsedSec);
                  return (
                    <div
                      key={`${pred.route_no}_${idx}`}
                      className="flex items-center justify-between gap-2 rounded-2xl border border-slate-100 bg-[#F8FAFD] px-3 py-2.5"
                    >
                      <div className="min-w-0">
                        <div className="flex items-center gap-2">
                          <span className="font-mono-num rounded-lg bg-[#2B6FF4] px-2 py-0.5 text-[12px] font-semibold text-white">
                            {pred.route_no || '--'}
                          </span>
                          <span className="font-mono-num text-[14px] font-semibold text-[#0F172A]">
                            {formatCountdown(liveEta)}
                          </span>
                        </div>
                        <div className="mt-1 flex items-center gap-3 text-[11.5px] text-[#64748B]">
                          <span>
                            Lên:{' '}
                            <strong className="font-mono-num text-[#386B08]">
                              +{pred.predicted_boarding?.toFixed(1) ?? '0.0'}
                            </strong>
                          </span>
                          <span>
                            Xuống:{' '}
                            <strong className="font-mono-num text-[#2B6FF4]">
                              -{pred.predicted_alighting?.toFixed(1) ?? '0.0'}
                            </strong>
                          </span>
                        </div>
                      </div>
                      <span
                        className={`rounded-full px-2 py-0.5 text-[11px] font-semibold ${
                          liveEta <= 120
                            ? 'bg-[#EEF9DC] text-[#386B08]'
                            : liveEta <= 420
                              ? 'bg-[#EAF1FE] text-[#2B6FF4]'
                              : 'bg-[#FEF4E0] text-[#925300]'
                        }`}
                      >
                        {liveEta <= 120 ? 'Rất gần' : liveEta <= 420 ? 'Sắp tới' : 'Đang chạy'}
                      </span>
                    </div>
                  );
                })}
              </div>
            ) : (
              <div className="rounded-2xl bg-[#F4F7FC] p-3 text-[12.5px] text-[#64748B]">
                Chưa có bản ghi dự báo trong bảng <code className="font-mono-num">stop_predictions</code> cho trạm này.
              </div>
            )}
          </div>
        </div>
      )}

      {selectedBus && !selectedStop && (
        <div className="space-y-3.5">
          {/* Header */}
          <div className="flex items-start justify-between gap-2">
            <div className="flex items-center gap-2.5">
              <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
                <Bus className="h-4 w-4" />
              </span>
              <div>
                <div className="flex items-center gap-2">
                  <h3 className="font-mono-num text-[15px] font-bold text-[#0F172A]">
                    {selectedBus.vehicle_id}
                  </h3>
                  <span className="font-mono-num rounded-full bg-[#2B6FF4] px-2 py-0.5 text-[11px] font-semibold text-white">
                    Tuyến {selectedBus.route_no}
                  </span>
                </div>
                <p className="font-mono-num text-[11px] text-[#64748B]">
                  {selectedBus.trip_id || `RouteVar #${selectedBus.route_var_id ?? 1}`}
                </p>
              </div>
            </div>
            <button
              type="button"
              onClick={onClose}
              aria-label="Đóng chi tiết xe"
              className="flex h-7 w-7 shrink-0 items-center justify-center rounded-full bg-[#F4F7FC] text-[#64748B] hover:bg-slate-200/70"
            >
              <X className="h-4 w-4" />
            </button>
          </div>

          {/* Status Pill */}
          <div>
            <span
              className={`inline-flex items-center rounded-full px-3 py-1 text-[12px] font-semibold ${
                statusPill(selectedBus.status).cls
              }`}
            >
              {statusPill(selectedBus.status).label}
            </span>
          </div>

          {/* Telemetry Grid (echoing Current vehicle specs in GLOBALRIDE) */}
          <div className="grid grid-cols-2 gap-2.5">
            <div className="rounded-2xl bg-[#F4F7FC] p-3">
              <div className="flex items-center gap-1.5 text-[11.5px] text-[#64748B]">
                <Gauge className="h-3.5 w-3.5 text-[#2B6FF4]" />
                Vận tốc
              </div>
              <div className="font-mono-num mt-1 text-[18px] font-bold text-[#0F172A]">
                {selectedBus.speed_kmh.toFixed(1)}{' '}
                <span className="text-[12px] font-medium text-[#64748B]">km/h</span>
              </div>
            </div>
            <div className="rounded-2xl bg-[#F4F7FC] p-3">
              <div className="flex items-center gap-1.5 text-[11.5px] text-[#64748B]">
                <Compass className="h-3.5 w-3.5 text-[#2B6FF4]" />
                Góc hướng
              </div>
              <div className="font-mono-num mt-1 text-[18px] font-bold text-[#0F172A]">
                {selectedBus.heading.toFixed(0)}°
              </div>
            </div>
          </div>

          {/* Occupancy Progress Bar (passenger_load / 80) */}
          <div className="rounded-2xl border border-slate-100 bg-[#F8FAFD] p-3">
            <div className="flex items-center justify-between text-[12.5px]">
              <span className="flex items-center gap-1.5 font-medium text-[#334155]">
                <Users className="h-3.5 w-3.5 text-[#2B6FF4]" />
                Tải hành khách
              </span>
              <span className="font-mono-num font-bold text-[#0F172A]">
                {selectedBus.passenger_load} / 80{' '}
                <span className="text-[11.5px] font-medium text-[#64748B]">
                  ({Math.round((selectedBus.passenger_load / 80) * 100)}%)
                </span>
              </span>
            </div>
            <div className="mt-2 h-2.5 w-full overflow-hidden rounded-full bg-[#E5ECF7]">
              <div
                className="h-full rounded-full transition-all duration-300"
                style={{
                  width: `${Math.min(100, Math.round((selectedBus.passenger_load / 80) * 100))}%`,
                  backgroundColor:
                    selectedBus.passenger_load >= 64
                      ? '#EF4444'
                      : selectedBus.passenger_load >= 42
                        ? '#F59E0B'
                        : '#85D324',
                }}
              />
            </div>
          </div>

          {/* Timestamp & Action */}
          <div className="flex items-center justify-between pt-1 text-[11.5px] text-[#64748B]">
            <span>Cập nhật:</span>
            <span className="font-mono-num font-medium text-[#0F172A]">
              {String(selectedBus.timestamp).replace('T', ' ').slice(0, 19)}
            </span>
          </div>
          <button
            type="button"
            onClick={() => onJumpToRouteNo(selectedBus.route_no)}
            className="ui-btn w-full rounded-full bg-[#2B6FF4] py-2.5 text-[13px] font-semibold text-white hover:bg-[#1E5BE0]"
          >
            Xem lộ trình tuyến {selectedBus.route_no}
          </button>
        </div>
      )}
    </div>
  );
};
