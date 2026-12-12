import React, { useEffect, useRef } from 'react';
import L from 'leaflet';
import { LocateFixed, Minus, Plus } from 'lucide-react';
import type {
  HeatmapPoint,
  LiveBus,
  RouteDetailData,
  StopInfo,
} from '../types/bus';

interface LiveMapCanvasProps {
  routeDetail: RouteDetailData | null;
  activeVarId: number | null;
  showStops: boolean;
  showHeatmap: boolean;
  cityStops: StopInfo[];
  heatmapPoints: HeatmapPoint[];
  liveBuses: LiveBus[];
  selectedStop: StopInfo | null;
  selectedBusId: string | null;
  focusTarget: { lat: number; lng: number; zoom?: number; ts: number } | null;
  onSelectStop: (stop: StopInfo) => void;
  onSelectBus: (bus: LiveBus) => void;
}

const HCMC_CENTER: [number, number] = [10.7769, 106.7009];
const HCMC_ZOOM = 13;

function busColor(status: LiveBus['status']): { bg: string; border: string } {
  if (status === 'CONGESTED') return { bg: '#EF4444', border: '#991B1B' };
  if (status === 'AT_STOP') return { bg: '#F59E0B', border: '#92400E' };
  return { bg: '#65B815', border: '#2F6105' };
}

function stopStyle(stopType: string, isSelected: boolean) {
  if (isSelected) {
    return { radius: 8, fillColor: '#2B6FF4', color: '#FFFFFF', weight: 3, fillOpacity: 1 };
  }
  if (stopType === 'Bến xe' || stopType === 'Ga Metro Số 1') {
    return { radius: 6.5, fillColor: '#0F172A', color: '#FFFFFF', weight: 2, fillOpacity: 0.95 };
  }
  if (stopType === 'Nhà chờ') {
    return { radius: 5.5, fillColor: '#2B6FF4', color: '#FFFFFF', weight: 2, fillOpacity: 0.92 };
  }
  return { radius: 4.5, fillColor: '#64748B', color: '#FFFFFF', weight: 1.5, fillOpacity: 0.88 };
}

function makeBusDivIcon(bus: LiveBus, isSelected: boolean): L.DivIcon {
  const { bg, border } = busColor(bus.status);
  const ring = isSelected ? '0 0 0 4px rgba(43,111,244,0.38)' : '0 3px 10px rgba(15,23,42,0.22)';
  const scale = isSelected ? 'scale(1.16)' : 'scale(1)';
  const html = `
    <div style="position:relative;display:flex;align-items:center;justify-content:center;width:36px;height:36px;transform:${scale};transition:transform 150ms ease;">
      <div style="width:24px;height:24px;border-radius:999px;background:${bg};border:2px solid #FFFFFF;box-shadow:${ring};display:flex;align-items:center;justify-content:center;transform:rotate(${bus.heading}deg);">
        <svg width="11" height="11" viewBox="0 0 12 12" fill="none">
          <path d="M6 1L10 10L6 8L2 10L6 1Z" fill="#FFFFFF"/>
        </svg>
      </div>
      <span style="position:absolute;top:-7px;right:-9px;background:#0F172A;color:#FFFFFF;border:1.5px solid #FFFFFF;border-radius:999px;padding:0 5px;font-family:'JetBrains Mono',monospace;font-size:10px;font-weight:600;line-height:15px;box-shadow:0 2px 5px rgba(15,23,42,0.2);">${bus.route_no}</span>
    </div>
  `;
  return L.divIcon({
    html,
    className: 'smartbus-live-icon',
    iconSize: [36, 36],
    iconAnchor: [18, 18],
  });
}

export const LiveMapCanvas: React.FC<LiveMapCanvasProps> = ({
  routeDetail,
  activeVarId,
  showStops,
  showHeatmap,
  cityStops,
  heatmapPoints,
  liveBuses,
  selectedStop,
  selectedBusId,
  focusTarget,
  onSelectStop,
  onSelectBus,
}) => {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const mapRef = useRef<L.Map | null>(null);
  const canvasRendererRef = useRef<L.Canvas | null>(null);
  const pathLayerRef = useRef<L.LayerGroup | null>(null);
  const heatmapLayerRef = useRef<L.LayerGroup | null>(null);
  const stopsLayerRef = useRef<L.LayerGroup | null>(null);
  const busLayerRef = useRef<L.LayerGroup | null>(null);
  const busMarkersRef = useRef<Map<string, L.Marker>>(new Map());
  const lastFittedRouteKeyRef = useRef<string>('');

  // Keep latest callbacks in refs so Leaflet event handlers never go stale
  const onSelectStopRef = useRef(onSelectStop);
  const onSelectBusRef = useRef(onSelectBus);
  onSelectStopRef.current = onSelectStop;
  onSelectBusRef.current = onSelectBus;

  // Initialize Leaflet map once
  useEffect(() => {
    if (!containerRef.current || mapRef.current) return;

    const canvasRenderer = L.canvas({ padding: 0.5 });
    canvasRendererRef.current = canvasRenderer;

    const map = L.map(containerRef.current, {
      center: HCMC_CENTER,
      zoom: HCMC_ZOOM,
      zoomControl: false,
      preferCanvas: true,
    });

    L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
      maxZoom: 19,
      attribution: '&copy; OpenStreetMap contributors',
    }).addTo(map);

    heatmapLayerRef.current = L.layerGroup().addTo(map);
    pathLayerRef.current = L.layerGroup().addTo(map);
    stopsLayerRef.current = L.layerGroup().addTo(map);
    busLayerRef.current = L.layerGroup().addTo(map);

    mapRef.current = map;

    const ro = new ResizeObserver(() => {
      map.invalidateSize({ animate: false });
    });
    ro.observe(containerRef.current);

    return () => {
      ro.disconnect();
      map.stop();
      heatmapLayerRef.current?.clearLayers();
      pathLayerRef.current?.clearLayers();
      stopsLayerRef.current?.clearLayers();
      busLayerRef.current?.clearLayers();
      map.remove();
      mapRef.current = null;
      canvasRendererRef.current = null;
      busMarkersRef.current.clear();
    };
  }, []);

  // Draw route polylines (both outbound & inbound with distinct colors matching GLOBALRIDE Map card)
  useEffect(() => {
    const map = mapRef.current;
    const layer = pathLayerRef.current;
    if (!map || !layer) return;

    layer.clearLayers();
    if (!routeDetail) {
      lastFittedRouteKeyRef.current = '';
      return;
    }

    let activeBounds: L.LatLngBounds | null = null;
    // Draw non-active variant first, active variant on top
    const orderedVars = [...routeDetail.vars].sort(
      (a, b) => Number(a.route_var_id === activeVarId) - Number(b.route_var_id === activeVarId)
    );

    for (const v of orderedVars) {
      const pts = routeDetail.paths[String(v.route_var_id)] || [];
      if (pts.length < 2) continue;
      const isActive = v.route_var_id === activeVarId;
      const color = v.outbound ? '#2B6FF4' : '#0F172A';

      const line = L.polyline(pts, {
        color,
        weight: isActive ? 5 : 3,
        opacity: isActive ? 0.92 : 0.28,
        dashArray: isActive ? undefined : '6 6',
        lineCap: 'round',
        lineJoin: 'round',
      }).addTo(layer);

      if (isActive) {
        activeBounds = line.getBounds();
        // Start & end terminal badges (echoing BER / POZ markers in reference Map card)
        const startPt = pts[0];
        const endPt = pts[pts.length - 1];
        L.circleMarker(startPt, {
          radius: 7,
          fillColor: '#2B6FF4',
          color: '#FFFFFF',
          weight: 2.5,
          fillOpacity: 1,
        })
          .bindTooltip(`Xuất bến: ${v.start_stop}`, { direction: 'top', offset: [0, -8] })
          .addTo(layer);

        L.circleMarker(endPt, {
          radius: 7,
          fillColor: '#85D324',
          color: '#FFFFFF',
          weight: 2.5,
          fillOpacity: 1,
        })
          .bindTooltip(`Điểm cuối: ${v.end_stop}`, { direction: 'top', offset: [0, -8] })
          .addTo(layer);
      }
    }

    const fitKey = `${routeDetail.route_id}_${activeVarId}`;
    if (activeBounds && activeBounds.isValid() && lastFittedRouteKeyRef.current !== fitKey) {
      lastFittedRouteKeyRef.current = fitKey;
      map.fitBounds(activeBounds, { padding: [46, 46], maxZoom: 15 });
    }
  }, [routeDetail, activeVarId]);

  // Draw Heatmap overlay when enabled
  useEffect(() => {
    const layer = heatmapLayerRef.current;
    const renderer = canvasRendererRef.current;
    if (!layer || !renderer) return;
    layer.clearLayers();
    if (!showHeatmap || heatmapPoints.length === 0) return;

    for (const pt of heatmapPoints) {
      const w = pt.weight;
      const color =
        w >= 0.65 ? '#EF4444' : w >= 0.42 ? '#F59E0B' : w >= 0.25 ? '#85D324' : '#2B6FF4';
      // Outer soft glow
      L.circleMarker([pt.lat, pt.lng], {
        renderer,
        radius: 10 + w * 24,
        fillColor: color,
        fillOpacity: 0.14 + w * 0.18,
        stroke: false,
        interactive: false,
      }).addTo(layer);
      // Core intensity
      L.circleMarker([pt.lat, pt.lng], {
        renderer,
        radius: 4 + w * 9,
        fillColor: color,
        fillOpacity: 0.28 + w * 0.28,
        stroke: false,
        interactive: false,
      }).addTo(layer);
    }
  }, [showHeatmap, heatmapPoints]);

  // Draw Stops (selected route stops OR zoom-aware clustered city stops)
  useEffect(() => {
    const map = mapRef.current;
    const layer = stopsLayerRef.current;
    const renderer = canvasRendererRef.current;
    if (!map || !layer || !renderer) return;

    const renderStops = () => {
      layer.clearLayers();
      if (!showStops) return;

      if (routeDetail && activeVarId !== null) {
        const routeStops = routeDetail.stops[String(activeVarId)] || [];
        for (const st of routeStops) {
          const isSel = selectedStop?.stop_id === st.stop_id;
          const marker = L.circleMarker([st.lat, st.lng], {
            renderer,
            ...stopStyle(st.stop_type, isSel),
          });
          marker.bindTooltip(`${st.stop_order !== undefined ? `#${st.stop_order + 1} · ` : ''}${st.name}`, {
            direction: 'top',
            offset: [0, -6],
          });
          marker.on('click', () => onSelectStopRef.current(st));
          marker.addTo(layer);
        }
        return;
      }

      // City-wide view: lightweight spatial grid clustering at zoom < 15, individual stops at zoom >= 15
      const zoom = map.getZoom();
      const bounds = map.getBounds().pad(0.15);
      const visible = cityStops.filter((s) => bounds.contains([s.lat, s.lng]));

      if (zoom >= 15) {
        for (const st of visible.slice(0, 600)) {
          const isSel = selectedStop?.stop_id === st.stop_id;
          const marker = L.circleMarker([st.lat, st.lng], {
            renderer,
            ...stopStyle(st.stop_type, isSel),
          });
          marker.bindTooltip(`${st.name} (${st.stop_type})`, { direction: 'top', offset: [0, -6] });
          marker.on('click', () => onSelectStopRef.current(st));
          marker.addTo(layer);
        }
      } else {
        const cellDeg = zoom <= 11 ? 0.04 : zoom === 12 ? 0.022 : zoom === 13 ? 0.012 : 0.006;
        const cells = new Map<string, { latSum: number; lngSum: number; items: StopInfo[] }>();
        for (const st of visible) {
          const cx = Math.floor(st.lat / cellDeg);
          const cy = Math.floor(st.lng / cellDeg);
          const key = `${cx}_${cy}`;
          let cell = cells.get(key);
          if (!cell) {
            cell = { latSum: 0, lngSum: 0, items: [] };
            cells.set(key, cell);
          }
          cell.latSum += st.lat;
          cell.lngSum += st.lng;
          cell.items.push(st);
        }

        for (const cell of cells.values()) {
          const n = cell.items.length;
          const lat = cell.latSum / n;
          const lng = cell.lngSum / n;
          if (n === 1) {
            const st = cell.items[0];
            const m = L.circleMarker([st.lat, st.lng], {
              renderer,
              ...stopStyle(st.stop_type, selectedStop?.stop_id === st.stop_id),
            });
            m.bindTooltip(st.name, { direction: 'top', offset: [0, -6] });
            m.on('click', () => onSelectStopRef.current(st));
            m.addTo(layer);
          } else {
            const size = n >= 80 ? 38 : n >= 25 ? 32 : 26;
            const icon = L.divIcon({
              html: `<div style="width:${size}px;height:${size}px;border-radius:999px;background:rgba(43,111,244,0.88);color:#fff;border:2.5px solid #fff;box-shadow:0 4px 12px rgba(43,111,244,0.32);display:flex;align-items:center;justify-content:center;font-family:'JetBrains Mono',monospace;font-size:11px;font-weight:600;">${n}</div>`,
              className: 'smartbus-cluster-icon',
              iconSize: [size, size],
              iconAnchor: [size / 2, size / 2],
            });
            const m = L.marker([lat, lng], { icon });
            m.on('click', () => map.setView([lat, lng], Math.min(16, zoom + 2), { animate: true }));
            m.addTo(layer);
          }
        }
      }
    };

    renderStops();
    map.on('moveend zoomend', renderStops);
    return () => {
      map.off('moveend zoomend', renderStops);
    };
  }, [routeDetail, activeVarId, showStops, cityStops, selectedStop]);

  // Smoothly diff & update Live Bus markers in place (zero flicker on 2.5s poll)
  useEffect(() => {
    const layer = busLayerRef.current;
    if (!layer) return;

    const currentIds = new Set<string>();
    for (const bus of liveBuses) {
      currentIds.add(bus.vehicle_id);
      const isSelected = selectedBusId === bus.vehicle_id;
      const existing = busMarkersRef.current.get(bus.vehicle_id);
      const icon = makeBusDivIcon(bus, isSelected);
      if (existing) {
        existing.setLatLng([bus.latitude, bus.longitude]);
        existing.setIcon(icon);
        existing.setZIndexOffset(isSelected ? 600 : bus.status === 'CONGESTED' ? 350 : 200);
        existing.off('click');
        existing.on('click', () => onSelectBusRef.current(bus));
      } else {
        const marker = L.marker([bus.latitude, bus.longitude], {
          icon,
          zIndexOffset: isSelected ? 600 : 200,
        });
        marker.on('click', () => onSelectBusRef.current(bus));
        marker.addTo(layer);
        busMarkersRef.current.set(bus.vehicle_id, marker);
      }
    }

    for (const [vid, marker] of busMarkersRef.current.entries()) {
      if (!currentIds.has(vid)) {
        layer.removeLayer(marker);
        busMarkersRef.current.delete(vid);
      }
    }
  }, [liveBuses, selectedBusId]);

  // Pan to focus target when user clicks a stop in the timeline or searches
  useEffect(() => {
    const map = mapRef.current;
    if (!map || !focusTarget) return;
    map.setView([focusTarget.lat, focusTarget.lng], focusTarget.zoom ?? 15, { animate: true });
  }, [focusTarget]);

  const handleZoomIn = () => mapRef.current?.zoomIn();
  const handleZoomOut = () => mapRef.current?.zoomOut();
  const handleResetView = () => {
    const map = mapRef.current;
    if (!map) return;
    if (routeDetail && activeVarId !== null) {
      const pts = routeDetail.paths[String(activeVarId)] || [];
      if (pts.length >= 2) {
        map.fitBounds(L.latLngBounds(pts), { padding: [46, 46], maxZoom: 15 });
        return;
      }
    }
    map.setView(HCMC_CENTER, HCMC_ZOOM, { animate: true });
  };

  return (
    <div className="relative h-full w-full overflow-hidden rounded-[18px] bg-[#E9EEF6]">
      <div ref={containerRef} className="h-full w-full" />

      {/* Floating Map Controls (matching GLOBALRIDE white rounded + / - pills) */}
      <div className="absolute bottom-4 right-4 z-[450] flex flex-col gap-2">
        <button
          type="button"
          onClick={handleResetView}
          aria-label="Căn giữa lộ trình"
          title="Căn giữa lộ trình / TP.HCM"
          className="ui-btn flex h-9 w-9 items-center justify-center rounded-xl border border-slate-200/80 bg-white/95 text-[#2B6FF4] shadow-md hover:bg-white"
        >
          <LocateFixed className="h-4 w-4" />
        </button>
        <div className="flex flex-col overflow-hidden rounded-xl border border-slate-200/80 bg-white/95 shadow-md">
          <button
            type="button"
            onClick={handleZoomIn}
            aria-label="Phóng to bản đồ"
            className="flex h-9 w-9 items-center justify-center border-b border-slate-100 text-[#0F172A] hover:bg-[#F1F5FC]"
          >
            <Plus className="h-4 w-4" />
          </button>
          <button
            type="button"
            onClick={handleZoomOut}
            aria-label="Thu nhỏ bản đồ"
            className="flex h-9 w-9 items-center justify-center text-[#0F172A] hover:bg-[#F1F5FC]"
          >
            <Minus className="h-4 w-4" />
          </button>
        </div>
      </div>
    </div>
  );
};
