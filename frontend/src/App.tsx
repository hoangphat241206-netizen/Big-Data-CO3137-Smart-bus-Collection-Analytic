import React, { useCallback, useEffect, useState } from 'react';
import type {
  AnalyticsBundle,
  BusStatus,
  LiveBus,
  MLMetricsBundle,
  NavPage,
  RouteSummary,
  SparkBenchmarkBundle,
  StopInfo,
} from './types/bus';
import {
  type DataConnectionMode,
  detectConnectionMode,
  fetchAnalyticsBundle,
  fetchCityStops,
  fetchLiveBuses,
  fetchMLMetrics,
  fetchRoutes,
  fetchSparkBenchmark,
} from './services/api';
import { Sidebar } from './components/Sidebar';
import { TopBar } from './components/TopBar';
import { ErrorBoundary } from './components/ErrorBoundary';
import { LiveMapPage } from './pages/LiveMapPage';
import { AnalyticsPage } from './pages/AnalyticsPage';
import { MLInsightsPage } from './pages/MLInsightsPage';
import { PipelineMonitorPage } from './pages/PipelineMonitorPage';

export const App: React.FC = () => {
  const [activePage, setActivePage] = useState<NavPage>('map');
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [globalSearch, setGlobalSearch] = useState('');
  const [isLivePaused, setIsLivePaused] = useState(false);
  const [connectionMode, setConnectionMode] = useState<DataConnectionMode>('local-dataset');
  const [lastSyncTime, setLastSyncTime] = useState('');
  const [mapStatusIntent, setMapStatusIntent] = useState<BusStatus | 'ALL'>('ALL');

  const [routes, setRoutes] = useState<RouteSummary[]>([]);
  const [cityStops, setCityStops] = useState<StopInfo[]>([]);
  const [liveBuses, setLiveBuses] = useState<LiveBus[]>([]);
  const [analytics, setAnalytics] = useState<AnalyticsBundle | null>(null);
  const [mlMetrics, setMlMetrics] = useState<MLMetricsBundle | null>(null);
  const [benchmark, setBenchmark] = useState<SparkBenchmarkBundle | null>(null);

  const loadMasterData = useCallback(async (forceReconnect = false) => {
    const mode = await detectConnectionMode(forceReconnect);
    setConnectionMode(mode);

    const [rRes, sRes, anRes, mlRes, benchRes] = await Promise.allSettled([
      fetchRoutes(),
      fetchCityStops(),
      fetchAnalyticsBundle(),
      fetchMLMetrics(),
      fetchSparkBenchmark(),
    ]);
    if (rRes.status === 'fulfilled') setRoutes(rRes.value);
    if (sRes.status === 'fulfilled') setCityStops(sRes.value);
    if (anRes.status === 'fulfilled') setAnalytics(anRes.value);
    if (mlRes.status === 'fulfilled') setMlMetrics(mlRes.value);
    if (benchRes.status === 'fulfilled') setBenchmark(benchRes.value);
  }, []);

  useEffect(() => {
    loadMasterData(false);
  }, [loadMasterData]);

  // Real-time live bus polling (every 2.5 seconds unless paused)
  const pollBuses = useCallback(async () => {
    try {
      const buses = await fetchLiveBuses();
      setLiveBuses(buses);
      const now = new Date();
      setLastSyncTime(
        `${String(now.getHours()).padStart(2, '0')}:${String(now.getMinutes()).padStart(
          2,
          '0'
        )}:${String(now.getSeconds()).padStart(2, '0')}`
      );
    } catch {
      // keep previous snapshot seamlessly
    }
  }, []);

  useEffect(() => {
    pollBuses();
    if (isLivePaused) return;
    const id = setInterval(pollBuses, 2500);
    return () => clearInterval(id);
  }, [isLivePaused, pollBuses]);

  const congestedCount = liveBuses.filter((b) => b.status === 'CONGESTED').length;

  const handleGlobalSearchChange = (val: string) => {
    setGlobalSearch(val);
    if (val.trim() && activePage !== 'map') {
      setActivePage('map');
    }
  };

  const handleJumpToCongested = () => {
    setMapStatusIntent('CONGESTED');
    setActivePage('map');
  };

  return (
    <div className="flex min-h-screen w-full bg-[#EDF2F8] text-[#0F172A]">
      <Sidebar
        activePage={activePage}
        onSelectPage={(p) => {
          setActivePage(p);
          if (p !== 'map') setMapStatusIntent('ALL');
        }}
        routeCount={routes.length}
        liveCount={liveBuses.length}
        congestedCount={congestedCount}
        connectionMode={connectionMode}
        mobileOpen={mobileMenuOpen}
        onCloseMobile={() => setMobileMenuOpen(false)}
      />

      <div className="flex min-w-0 flex-1 flex-col">
        <TopBar
          activePage={activePage}
          globalSearch={globalSearch}
          onGlobalSearchChange={handleGlobalSearchChange}
          isLivePaused={isLivePaused}
          onToggleLivePaused={() => setIsLivePaused((v) => !v)}
          connectionMode={connectionMode}
          onReconnect={() => {
            loadMasterData(true).then(() => pollBuses());
          }}
          congestedCount={congestedCount}
          lastSyncTime={lastSyncTime}
          onOpenMobileMenu={() => setMobileMenuOpen(true)}
          onJumpToCongested={handleJumpToCongested}
        />

        <main className="flex-1 px-4 pb-6 pt-1 sm:px-6">
          <ErrorBoundary key={activePage}>
            {activePage === 'map' && (
              <LiveMapPage
                routes={routes}
                cityStops={cityStops}
                heatmapPoints={analytics?.heatmap_points || []}
                liveBuses={liveBuses}
                globalSearch={globalSearch}
                initialStatusFilter={mapStatusIntent}
                onGoToAnalytics={() => setActivePage('analytics')}
              />
            )}

            {activePage === 'analytics' && (
              <AnalyticsPage analytics={analytics} liveBuses={liveBuses} />
            )}

            {activePage === 'ml' && <MLInsightsPage metrics={mlMetrics} />}

            {activePage === 'pipeline' && (
              <PipelineMonitorPage
                benchmark={benchmark}
                liveBuses={liveBuses}
                connectionMode={connectionMode}
              />
            )}
          </ErrorBoundary>
        </main>
      </div>
    </div>
  );
};

export default App;
