import React from 'react';
import { ArrowUpRight } from 'lucide-react';

interface BentoCardHeaderProps {
  icon: React.ReactNode;
  title: string;
  subtitle?: string;
  actionLabel?: string;
  onAction?: () => void;
  rightSlot?: React.ReactNode;
}

export const BentoCardHeader: React.FC<BentoCardHeaderProps> = ({
  icon,
  title,
  subtitle,
  actionLabel,
  onAction,
  rightSlot,
}) => {
  return (
    <div className="flex items-start justify-between gap-3">
      <div className="flex items-center gap-2.5 min-w-0">
        <span className="flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-[#EAF1FE] text-[#2B6FF4]">
          {icon}
        </span>
        <div className="min-w-0">
          <h2 className="truncate text-[15px] font-semibold tracking-[-0.02em] text-[#0F172A]">
            {title}
          </h2>
          {subtitle && (
            <p className="truncate text-[12px] text-[#64748B]">{subtitle}</p>
          )}
        </div>
      </div>

      <div className="flex items-center gap-2 shrink-0">
        {rightSlot}
        {onAction && (
          <button
            type="button"
            onClick={onAction}
            aria-label={actionLabel || title}
            title={actionLabel || title}
            className="ui-btn flex h-8 w-8 items-center justify-center rounded-full bg-[#F1F5FC] text-[#2B6FF4] hover:bg-[#E2ECFD]"
          >
            <ArrowUpRight className="h-4 w-4" strokeWidth={2} />
          </button>
        )}
      </div>
    </div>
  );
};
