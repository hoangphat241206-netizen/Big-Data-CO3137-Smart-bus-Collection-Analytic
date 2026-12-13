import React, { useEffect, useRef } from 'react';
import L from 'leaflet';
import type { HeatmapPoint } from '../types/bus';

interface HeatmapCanvasProps {
  points: HeatmapPoint[];
  metric: 'boarding' | 'route_count';
  selectedZone: string;
}

export const HeatmapCanvas: React.FC<HeatmapCanvasProps> = ({
  points,
  metric,
  selectedZone,
}) => {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const mapRef = useRef<L.Map | null>(null);
  const layerRef = useRef<L.LayerGroup | null>(null);

  useEffect(() => {
    if (!containerRef.current || mapRef.current) return;

    const map = L.map(containerRef.current, {
      center: [10.7769, 106.7009],
      zoom: 12,
      zoomControl: true,
      // Dùng SVG renderer mặc định để tránh race condition _ctx.clearRect của L.Canvas khi StrictMode/chuyển tab
      preferCanvas: false,
    });

    L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
      maxZoom: 18,
      attribution: '&copy; OpenStreetMap contributors',
    }).addTo(map);

    layerRef.current = L.layerGroup().addTo(map);
    mapRef.current = map;

    const ro = new ResizeObserver(() => {
      if (mapRef.current) mapRef.current.invalidateSize({ animate: false });
    });
    ro.observe(containerRef.current);

    return () => {
      ro.disconnect();
      map.stop();
      layerRef.current?.clearLayers();
      layerRef.current = null;
      map.remove();
      mapRef.current = null;
    };
  }, []);

  useEffect(() => {
    const map = mapRef.current;
    const layer = layerRef.current;
    if (!map || !layer) return;

    layer.clearLayers();
    const filtered =
      selectedZone === 'ALL'
        ? points
        : points.filter((p) => p.zone === selectedZone);

    if (filtered.length === 0) return;

    const maxVal = Math.max(
      1,
      ...filtered.map((p) => (metric === 'boarding' ? p.estimated_boarding : p.route_count))
    );

    const boundsPts: [number, number][] = [];
    for (const pt of filtered) {
      const val = metric === 'boarding' ? pt.estimated_boarding : pt.route_count;
      const ratio = Math.min(1, val / maxVal);
      const color =
        ratio >= 0.7 ? '#EF4444' : ratio >= 0.45 ? '#F59E0B' : ratio >= 0.25 ? '#85D324' : '#2B6FF4';

      boundsPts.push([pt.lat, pt.lng]);

      // Outer heat halo (dùng renderer preferCanvas mặc định của map để tránh lệch lifecycle)
      L.circleMarker([pt.lat, pt.lng], {
        radius: 8 + ratio * 22,
        fillColor: color,
        fillOpacity: 0.14 + ratio * 0.2,
        stroke: false,
        interactive: false,
      }).addTo(layer);

      // Interactive core dot
      L.circleMarker([pt.lat, pt.lng], {
        radius: 3.5 + ratio * 7.5,
        fillColor: color,
        color: '#FFFFFF',
        weight: ratio >= 0.55 ? 1.5 : 0,
        fillOpacity: 0.55 + ratio * 0.35,
      })
        .bindTooltip(
          `<div style="font-family:Manrope,sans-serif;font-size:12px;">
             <strong>${pt.name}</strong><br/>
             <span>${pt.stop_type} • ${pt.zone}</span><br/>
             <span>${pt.route_count} tuyến • ~${pt.estimated_boarding.toLocaleString('vi-VN')} khách lên/ngày</span>
           </div>`,
          { direction: 'top', offset: [0, -6] }
        )
        .addTo(layer);
    }

    if (selectedZone !== 'ALL' && boundsPts.length > 0) {
      map.fitBounds(L.latLngBounds(boundsPts), { padding: [36, 36], maxZoom: 14, animate: false });
    } else {
      map.setView([10.7769, 106.7009], 12, { animate: false });
    }
  }, [points, metric, selectedZone]);

  return (
    <div className="relative h-full w-full overflow-hidden rounded-[18px] bg-[#E9EEF6]">
      <div ref={containerRef} className="h-full w-full" />
      {/* Intensity Scale Pill */}
      <div className="absolute bottom-3 left-3 z-[450] flex items-center gap-2 rounded-full border border-slate-200/80 bg-white/95 px-3 py-1.5 text-[11px] font-medium text-[#334155] shadow-sm">
        <span>Thấp</span>
        <span
          className="h-2 w-24 rounded-full"
          style={{
            background: 'linear-gradient(90deg, #2B6FF4 0%, #85D324 38%, #F59E0B 72%, #EF4444 100%)',
          }}
        />
        <span>Rất đông</span>
      </div>
    </div>
  );
};
