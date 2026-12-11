import React from 'react';
import {
  Bell,
  Menu,
  Pause,
  Play,
  RefreshCw,
  Search,
  X,
} from 'lucide-react';
import type { NavPage } from '../types/bus';
import type { DataConnectionMode } from '../services/api';

interface TopBarProps {
  activePage: NavPage;
  globalSearch: string;
  onGlobalSearchChange: (val: string) => void;
  isLivePaused: boolean;
  onToggleLivePaused: () => void;
  connectionMode: DataConnectionMode;
  onReconnect: () => void;
  congestedCount: number;
  lastSyncTime: string;
  onOpenMobileMenu: () => void;
  onJumpToCongested: () => void;
}

const PAGE_TITLES: Record<NavPage, string> = {
  map: 'Bản đồ Giám sát Trực tiếp',
  analytics: 'Phân tích Lưu lượng & Heatmap',
  ml: 'Chi tiết AI & Đánh giá Mô hình',
  pipeline: 'Trạng thái Hệ thống & Benchmark Spark',
};

export const TopBar: React.FC<TopBarProps> = ({
  activePage,
  globalSearch,
  onGlobalSearchChange,
  isLivePaused,
  onToggleLivePaused,
  connectionMode,
  onReconnect,
  congestedCount,
  lastSyncTime,
  onOpenMobileMenu,
  onJumpToCongested,
}) => {
  return (
    <header className="flex flex-wrap items-center justify-between gap-3 px-4 py-3.5 sm:px-6">
      <div className="flex flex-1 items-center gap-3 min-w-[240px]">
        <button
          type="button"
          onClick={onOpenMobileMenu}
          aria-label="Mở menu điều hướng"
          className="ui-btn flex h-10 w-10 shrink-0 items-center justify-center rounded-full bg-white text-[#334155] shadow-sm border border-slate-200/70 lg:hidden"
        >
          <Menu className="h-5 w-5" />
        </button>

        {/* Pill Search Input matching reference dashboard */}
        <div className="relative w-full max-w-[420px]">
          <Search
            className="pointer-events-none absolute left-4 top-1/2 h-4 w-4 -translate-y-1/2 text-[#64748B]"
            strokeWidth={2}
          />
          <input
            type="text"
            value={globalSearch}
            onChange={(e) => onGlobalSearchChange(e.target.value)}
            placeholder="Tìm nhanh số tuyến (01, 53, 150) hoặc tên tuyến..."
            aria-label="Tìm nhanh tuyến xe buýt"
            className="h-11 w-full rounded-full border border-slate-200/70 bg-white pl-11 pr-10 text-[14px] text-[#0F172A] shadow-[0_3px_14px_-6px_rgba(15,35,75,0.08)] placeholder:text-[#94A3B8] focus:border-[#2B6FF4] focus:outline-none"
          />
          {globalSearch && (
            <button
              type="button"
              onClick={() => onGlobalSearchChange('')}
              aria-label="Xóa từ khóa tìm kiếm"
              className="absolute right-3 top-1/2 flex h-6 w-6 -translate-y-1/2 items-center justify-center rounded-full text-[#94A3B8] hover:bg-slate-100 hover:text-[#334155]"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          )}
        </div>

        <span className="hidden xl:inline-flex items-center rounded-full bg-white/75 px-3.5 py-1.5 text-[13px] font-medium text-[#475569] border border-slate-200/60">
          {PAGE_TITLES[activePage]}
        </span>
      </div>

      {/* Right Control Pills */}
      <div className="flex items-center gap-2.5">
        {/* Live Polling Control with Pause Button (taste-skill motion rule) */}
        <button
          type="button"
          onClick={onToggleLivePaused}
          title={isLivePaused ? 'Tiếp tục cập nhật trực tiếp' : 'Tạm dừng cập nhật trực tiếp'}
          className="ui-btn flex h-10 items-center gap-2 rounded-full border border-slate-200/70 bg-white px-3.5 text-[13px] font-medium text-[#0F172A] shadow-sm hover:border-[#2B6FF4]/40"
        >
          <span className="relative flex h-2.5 w-2.5 items-center justify-center">
            {!isLivePaused && (
              <span className="live-pulse-ring absolute inline-flex h-full w-full rounded-full bg-[#85D324]" />
            )}
            <span
              className={`relative inline-flex h-2 w-2 rounded-full ${
                isLivePaused ? 'bg-[#94A3B8]' : 'bg-[#7AC71A]'
              }`}
            />
          </span>
          <span className="hidden sm:inline">
            {isLivePaused ? 'Tạm dừng' : 'Live 2.5s'}
          </span>
          {isLivePaused ? (
            <Play className="h-3.5 w-3.5 text-[#2B6FF4]" />
          ) : (
            <Pause className="h-3.5 w-3.5 text-[#64748B]" />
          )}
        </button>

        {/* Congested Alert Bell matching reference notification pill */}
        <button
          type="button"
          onClick={onJumpToCongested}
          aria-label={`Xem ${congestedCount} cảnh báo kẹt xe`}
          title={`${congestedCount} xe đang kẹt xe (< 6 km/h)`}
          className="ui-btn relative flex h-10 w-10 items-center justify-center rounded-full border border-slate-200/70 bg-white text-[#334155] shadow-sm hover:text-[#2B6FF4]"
        >
          <Bell className="h-[18px] w-[18px]" strokeWidth={1.9} />
          {congestedCount > 0 && (
            <span className="font-mono-num absolute -right-0.5 -top-0.5 flex h-5 min-w-[20px] items-center justify-center rounded-full bg-[#EF4444] px-1 text-[10px] font-semibold text-white">
              {congestedCount > 99 ? '99+' : congestedCount}
            </span>
          )}
        </button>

        {/* Operator / Sync Status Pill matching reference profile pill */}
        <button
          type="button"
          onClick={onReconnect}
          title="Kiểm tra lại kết nối FastAPI Backend"
          className="ui-btn flex h-10 items-center gap-2.5 rounded-full border border-slate-200/70 bg-white pl-1.5 pr-3.5 shadow-sm hover:border-[#2B6FF4]/40"
        >
          <span className="flex h-7 w-7 items-center justify-center rounded-full bg-[#2B6FF4] text-[11px] font-bold text-white">
            HCM
          </span>
          <div className="hidden text-left sm:block">
            <div className="text-[12px] font-semibold leading-tight text-[#0F172A]">
              {connectionMode === 'live-api' ? 'FastAPI Live' : 'Dataset TP.HCM'}
            </div>
            <div className="font-mono-num text-[10px] leading-tight text-[#64748B]">
              {lastSyncTime || 'Đang đồng bộ...'}
            </div>
          </div>
          <RefreshCw className="h-3.5 w-3.5 text-[#64748B]" />
        </button>
      </div>
    </header>
  );
};
