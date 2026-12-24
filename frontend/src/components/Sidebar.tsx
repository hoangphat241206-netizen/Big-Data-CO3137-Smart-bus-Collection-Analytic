import React from 'react';
import {
  Activity,
  BarChart3,
  Cpu,
  Globe2,
  Map as MapIcon,
  Radio,
  X,
} from 'lucide-react';
import type { NavPage } from '../types/bus';
import type { DataConnectionMode } from '../services/api';

interface SidebarProps {
  activePage: NavPage;
  onSelectPage: (page: NavPage) => void;
  routeCount: number;
  liveCount: number;
  congestedCount: number;
  connectionMode: DataConnectionMode;
  mobileOpen: boolean;
  onCloseMobile: () => void;
}

const NAV_ITEMS: {
  id: NavPage;
  label: string;
  sub: string;
  icon: React.ComponentType<{ className?: string; strokeWidth?: number }>;
}[] = [
  { id: 'map', label: 'Bản đồ trực tiếp', sub: 'Live GIS & ETA', icon: MapIcon },
  { id: 'analytics', label: 'Lưu lượng & Heatmap', sub: 'Phân tích khung giờ', icon: BarChart3 },
  { id: 'ml', label: 'Mô hình AI & ETA', sub: 'LightGBM Insights', icon: Cpu },
  { id: 'pipeline', label: 'Giám sát Spark', sub: 'Batch & Streaming', icon: Activity },
];

export const Sidebar: React.FC<SidebarProps> = ({
  activePage,
  onSelectPage,
  routeCount,
  liveCount,
  congestedCount,
  connectionMode,
  mobileOpen,
  onCloseMobile,
}) => {
  const navContent = (
    <div className="flex h-full flex-col justify-between bg-white px-4 py-6">
      <div>
        {/* Brand Wordmark inspired by GLOBALRIDE */}
        <div className="mb-8 flex items-center justify-between px-2">
          <div className="flex items-center gap-2">
            <span className="flex h-8 w-8 items-center justify-center rounded-xl bg-[#EAF1FE] text-[#2B6FF4]">
              <Globe2 className="h-5 w-5" strokeWidth={2} />
            </span>
            <span className="text-[18px] font-bold tracking-[0.04em] text-[#0F172A]">
              SMART<span className="text-[#2B6FF4]">BUS</span>
            </span>
          </div>
          <button
            type="button"
            onClick={onCloseMobile}
            aria-label="Đóng menu điều hướng"
            className="flex h-8 w-8 items-center justify-center rounded-full text-[#64748B] hover:bg-[#F1F5FC] lg:hidden"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        {/* Navigation Links */}
        <nav aria-label="Điều hướng chính" className="space-y-1.5">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const active = activePage === item.id;
            return (
              <button
                key={item.id}
                type="button"
                aria-current={active ? 'page' : undefined}
                onClick={() => {
                  onSelectPage(item.id);
                  onCloseMobile();
                }}
                className={`ui-btn group flex w-full items-center justify-between rounded-2xl px-3.5 py-3 text-left text-[14px] font-medium ${
                  active
                    ? 'bg-[#2B6FF4] text-white shadow-[0_8px_18px_-6px_rgba(43,111,244,0.45)]'
                    : 'text-[#475569] hover:bg-[#F3F6FB] hover:text-[#0F172A]'
                }`}
              >
                <span className="flex items-center gap-3 min-w-0">
                  <Icon
                    className={`h-[18px] w-[18px] shrink-0 ${
                      active ? 'text-white' : 'text-[#64748B] group-hover:text-[#2B6FF4]'
                    }`}
                    strokeWidth={1.9}
                  />
                  <span className="truncate">{item.label}</span>
                </span>
                {item.id === 'map' && liveCount > 0 && (
                  <span
                    className={`font-mono-num ml-2 rounded-full px-2 py-0.5 text-[11px] font-semibold ${
                      active
                        ? 'bg-white/20 text-white'
                        : 'bg-[#EAF1FE] text-[#2B6FF4]'
                    }`}
                  >
                    {liveCount}
                  </span>
                )}
                {item.id === 'pipeline' && congestedCount > 0 && (
                  <span
                    className={`font-mono-num ml-2 rounded-full px-2 py-0.5 text-[11px] font-semibold ${
                      active
                        ? 'bg-[#85D324] text-[#0F172A]'
                        : 'bg-[#FDECEC] text-[#B91C1C]'
                    }`}
                  >
                    {congestedCount}
                  </span>
                )}
              </button>
            );
          })}
        </nav>
      </div>

      {/* Bottom Telemetry Summary */}
      <div className="space-y-3 border-t border-slate-100 pt-4">
        <div className="rounded-2xl bg-[#F4F7FC] p-3.5">
          <div className="flex items-center justify-between">
            <span className="flex items-center gap-2 text-[12px] font-semibold text-[#0F172A]">
              <Radio className="h-3.5 w-3.5 text-[#2B6FF4]" />
              Nguồn dữ liệu
            </span>
            <span
              className={`rounded-full px-2 py-0.5 text-[11px] font-semibold ${
                connectionMode === 'live-api'
                  ? 'bg-[#EEF9DC] text-[#386B08]'
                  : 'bg-[#EAF1FE] text-[#2B6FF4]'
              }`}
            >
              {connectionMode === 'live-api' ? 'FastAPI' : 'Local Data'}
            </span>
          </div>
          <p className="mt-1.5 text-[12px] leading-relaxed text-[#64748B]">
            {connectionMode === 'live-api'
              ? 'Đang kết nối PostgreSQL, Kafka Streaming & LightGBM API.'
              : routeCount > 0
                ? `Dữ liệu chuẩn ${routeCount} tuyến TP.HCM & mô phỏng trực tiếp theo dim_paths.`
                : 'Dữ liệu chuẩn mạng lưới xe buýt TP.HCM & mô phỏng trực tiếp theo dim_paths.'}
          </p>
        </div>

        <div className="px-2 text-[11px] text-[#94A3B8]">
          Smart Bus Analytics • TP.HCM
        </div>
      </div>
    </div>
  );

  return (
    <>
      {/* Desktop Rail */}
      <aside className="hidden sticky top-0 h-screen w-[240px] shrink-0 border-r border-slate-200/70 bg-white lg:block">
        {navContent}
      </aside>

      {/* Mobile Overlay Drawer */}
      {mobileOpen && (
        <div className="fixed inset-0 z-[1200] flex lg:hidden">
          <div
            className="fixed inset-0 bg-slate-900/35"
            onClick={onCloseMobile}
            aria-hidden="true"
          />
          <aside className="relative z-10 w-[264px] max-w-[82vw] shadow-2xl">
            {navContent}
          </aside>
        </div>
      )}
    </>
  );
};
