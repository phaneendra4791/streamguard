import { useEffect, useState } from 'react';
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { api, RevenueResponse } from '../api/client';
import { EmptyState, ErrorState, LoadingState, Panel, StatCard } from '../components/ui';

export default function RevenuePage() {
  const [data, setData] = useState<RevenueResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    api.revenue()
      .then(setData)
      .catch((e) => setError(e.message))
      .finally(() => setLoading(false));
  }, []);

  if (loading) return <LoadingState />;
  if (error) return <ErrorState message={error} />;
  if (!data || data.data.length === 0) {
    return <EmptyState message="No revenue data." hint="Generate events to populate metrics." />;
  }

  const chartData = data.data.map((d) => ({
    time: new Date(d.window_start).toLocaleTimeString(),
    revenue: d.revenue,
    aov: d.average_order_value,
  }));

  return (
    <div className="page">
      <div className="stats-grid">
        <StatCard title="Total Revenue" value={`$${data.total_revenue.toFixed(2)}`} variant="success" />
        <StatCard title="Total Orders" value={data.total_orders} />
        <StatCard title="Average Order Value" value={`$${data.average_order_value.toFixed(2)}`} />
      </div>
      <Panel title="Revenue by Minute">
        <ResponsiveContainer width="100%" height={320}>
          <BarChart data={chartData}>
            <CartesianGrid strokeDasharray="3 3" stroke="#334155" />
            <XAxis dataKey="time" stroke="#94a3b8" />
            <YAxis stroke="#94a3b8" />
            <Tooltip contentStyle={{ background: '#1e293b', border: '1px solid #334155' }} />
            <Bar dataKey="revenue" fill="#22c55e" name="Revenue ($)" />
          </BarChart>
        </ResponsiveContainer>
      </Panel>
    </div>
  );
}
