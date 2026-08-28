import { useEffect, useState } from 'react';
import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { api, Overview, RevenueResponse } from '../api/client';
import { EmptyState, ErrorState, LoadingState, Panel, StatCard } from '../components/ui';

export default function OverviewPage() {
  const [overview, setOverview] = useState<Overview | null>(null);
  const [revenue, setRevenue] = useState<RevenueResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const load = async (signal?: AbortSignal, shouldUpdate = () => true) => {
    try {
      setError(null);
      const [o, r] = await Promise.all([api.overview(signal), api.revenue(signal)]);
      if (!shouldUpdate()) return;
      setOverview(o);
      setRevenue(r);
    } catch (e) {
      if (e instanceof DOMException && e.name === 'AbortError') return;
      if (!shouldUpdate()) return;
      setError(e instanceof Error ? e.message : 'Failed to load');
    } finally {
      if (shouldUpdate()) setLoading(false);
    }
  };

  useEffect(() => {
    let mounted = true;
    const controllers = new Set<AbortController>();
    const poll = () => {
      const controller = new AbortController();
      controllers.add(controller);
      load(controller.signal, () => mounted).finally(() => controllers.delete(controller));
    };
    poll();
    const id = window.setInterval(poll, 10000);
    return () => {
      mounted = false;
      window.clearInterval(id);
      controllers.forEach((controller) => controller.abort());
    };
  }, []);

  if (loading) return <LoadingState />;
  if (error) return <ErrorState message={error} />;
  if (!overview || overview.total_events === 0) {
    return (
      <EmptyState
        message="No streaming data yet."
        hint="Run docker compose up -d zookeeper kafka kafka-init kafka-ui postgres elasticsearch, start python streaming/kafka_processor.py, then generate events."
      />
    );
  }

  const chartData = revenue?.data.map((d) => ({
    time: new Date(d.window_start).toLocaleTimeString(),
    revenue: d.revenue,
    orders: d.orders,
  })) ?? [];

  return (
    <div className="page">
      <div className="stats-grid">
        <StatCard title="Total Events" value={overview.total_events.toLocaleString()} />
        <StatCard title="Events/sec" value={overview.events_per_second} />
        <StatCard title="Revenue" value={`$${overview.total_revenue.toLocaleString(undefined, { minimumFractionDigits: 2 })}`} variant="success" />
        <StatCard title="Orders" value={overview.total_orders.toLocaleString()} />
        <StatCard title="Active Users" value={overview.active_users.toLocaleString()} />
        <StatCard title="Failed Payments" value={overview.failed_payments} variant="warning" />
        <StatCard title="Fraud Alerts" value={overview.fraud_alerts} variant="danger" />
      </div>
      <Panel title="Revenue & Orders Trend">
        {chartData.length > 0 ? (
          <ResponsiveContainer width="100%" height={300}>
            <AreaChart data={chartData}>
              <CartesianGrid strokeDasharray="3 3" stroke="#334155" />
              <XAxis dataKey="time" stroke="#94a3b8" />
              <YAxis stroke="#94a3b8" />
              <Tooltip contentStyle={{ background: '#1e293b', border: '1px solid #334155' }} />
              <Area type="monotone" dataKey="revenue" stroke="#22c55e" fill="#22c55e33" name="Revenue" />
              <Area type="monotone" dataKey="orders" stroke="#3b82f6" fill="#3b82f633" name="Orders" />
            </AreaChart>
          </ResponsiveContainer>
        ) : (
          <EmptyState message="No revenue data in selected window." />
        )}
      </Panel>
    </div>
  );
}
