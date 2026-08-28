import { useEffect, useState } from 'react';
import { Line, LineChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { api, StreamMetrics, StreamStatus } from '../api/client';
import { EmptyState, ErrorState, LoadingState, Panel, StatCard, StatusBadge } from '../components/ui';

export default function StreamPage() {
  const [status, setStatus] = useState<StreamStatus | null>(null);
  const [metrics, setMetrics] = useState<StreamMetrics | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const load = async () => {
    try {
      const [s, m] = await Promise.all([api.streamStatus(), api.streamMetrics()]);
      setStatus(s);
      setMetrics(m);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Failed to load');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    load();
    const id = setInterval(load, 8000);
    return () => clearInterval(id);
  }, []);

  if (loading) return <LoadingState />;
  if (error) return <ErrorState message={error} />;

  const chartData = metrics?.metrics.map((m) => ({
    time: new Date(m.window_start).toLocaleTimeString(),
    events: m.events_count,
    throughput: m.events_count,
  })).reverse() ?? [];

  return (
    <div className="page">
      <div className="stats-grid">
        <StatCard title="Events Processed" value={status?.events_processed ?? 0} />
        <StatCard title="Events/min" value={metrics?.latest_events_per_minute ?? 0} />
        <StatCard title="Processing Errors" value={status?.processing_errors ?? 0} variant={status?.processing_errors ? 'danger' : 'default'} />
      </div>
      <Panel title="Infrastructure Status">
        <div className="status-grid">
          <div>Kafka <StatusBadge status={status?.kafka ?? 'unknown'} /></div>
          <div>PostgreSQL <StatusBadge status={status?.postgres ?? 'unknown'} /></div>
          <div>Elasticsearch <StatusBadge status={status?.elasticsearch ?? 'unknown'} /></div>
          <div>Spark <StatusBadge status={status?.spark ?? 'unknown'} /></div>
        </div>
        {status?.last_processed_event && (
          <p className="meta">Last processed: {new Date(status.last_processed_event).toLocaleString()}</p>
        )}
      </Panel>
      <Panel title="Event Throughput">
        {chartData.length > 0 ? (
          <ResponsiveContainer width="100%" height={280}>
            <LineChart data={chartData}>
              <CartesianGrid strokeDasharray="3 3" stroke="#334155" />
              <XAxis dataKey="time" stroke="#94a3b8" />
              <YAxis stroke="#94a3b8" />
              <Tooltip contentStyle={{ background: '#1e293b', border: '1px solid #334155' }} />
              <Line type="monotone" dataKey="throughput" stroke="#3b82f6" name="Events/min" />
            </LineChart>
          </ResponsiveContainer>
        ) : (
          <EmptyState message="No stream metrics yet." hint="Start the Kafka processor or Spark streaming job." />
        )}
      </Panel>
    </div>
  );
}
