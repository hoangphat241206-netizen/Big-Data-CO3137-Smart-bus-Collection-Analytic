import React from 'react';

/** Mini vertical capsule bars echoing the "Total trips" KPI card in reference image */
export const MiniCapsuleBars: React.FC<{
  values: { label: string; value: number; accent?: 'blue' | 'lime' | 'coral' }[];
}> = ({ values }) => {
  const max = Math.max(1, ...values.map((v) => v.value));
  return (
    <div className="flex items-end gap-2.5 h-[54px]" aria-hidden="true">
      {values.map((item) => {
        const pct = Math.max(18, Math.round((item.value / max) * 100));
        const fill =
          item.accent === 'lime'
            ? '#85D324'
            : item.accent === 'coral'
              ? '#EF4444'
              : '#2B6FF4';
        return (
          <div key={item.label} className="flex flex-col items-center gap-1">
            <div className="relative flex h-[38px] w-[7px] items-end rounded-full bg-[#E9EEF7] overflow-hidden">
              <span
                className="w-full rounded-full"
                style={{ height: `${pct}%`, backgroundColor: fill }}
              />
            </div>
            <span className="text-[10px] font-medium text-[#94A3B8]">{item.label}</span>
          </div>
        );
      })}
    </div>
  );
};

/** Segmented SVG Donut Ring echoing the "Driving hours" KPI card in reference image */
export const MiniDonutRing: React.FC<{
  segments: { value: number; color: string }[];
  size?: number;
}> = ({ segments, size = 56 }) => {
  const total = Math.max(
    1,
    segments.reduce((acc, s) => acc + s.value, 0)
  );
  const stroke = 9;
  const radius = (size - stroke) / 2;
  const circ = 2 * Math.PI * radius;
  let offset = 0;

  return (
    <svg width={size} height={size} viewBox={`0 0 ${size} ${size}`} aria-hidden="true">
      <circle
        cx={size / 2}
        cy={size / 2}
        r={radius}
        fill="none"
        stroke="#EAF0F8"
        strokeWidth={stroke}
      />
      {segments.map((seg, i) => {
        const frac = seg.value / total;
        const dash = Math.max(0, frac * circ - 4);
        const curOffset = offset;
        offset += frac * circ;
        if (seg.value <= 0) return null;
        return (
          <circle
            key={i}
            cx={size / 2}
            cy={size / 2}
            r={radius}
            fill="none"
            stroke={seg.color}
            strokeWidth={stroke}
            strokeLinecap="round"
            strokeDasharray={`${dash} ${circ - dash}`}
            strokeDashoffset={-curOffset}
            transform={`rotate(-90 ${size / 2} ${size / 2})`}
          />
        );
      })}
    </svg>
  );
};
