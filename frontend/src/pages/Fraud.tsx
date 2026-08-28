import { useEffect, useState } from 'react';
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { api, FraudAlert, FraudSummary } from '../api/client';
import { EmptyState, ErrorState, LoadingState, Panel, StatCard } from '../components/ui';

export default function FraudPage() {
  const [summary, setSummary] = useState<FraudSummary | null>(null);
  const [alerts, setAlerts] = useState<FraudAlert[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    Promise.all([api.fraudSummary(), api.fraudAlerts()])
      .then(([s, a]) => {
        setSummary(s);
        setAlerts(a.alerts);
      })
      .catch((e) => setError(e.message))
      .finally(() => setLoading(false));
  }, []);

  if (loading) return <LoadingState />;
  if (error) return <ErrorState message={error} />;
  if (!summary || summary.total_alerts === 0) {
    return (
      <EmptyState
        message="No fraud alerts detected."
        hint='Run: python generator/generate_events.py --scenario high_value_anomaly --events 10 --stdout | ... or use --fraud-rate 0.1'
      />
    );
  }

  const distData = Object.entries(summary.risk_distribution).map(([k, v]) => ({
    level: k.toUpperCase(),
    count: v,
  }));

  return (
    <div className="page">
      <div className="stats-grid">
        <StatCard title="Total Alerts" value={summary.total_alerts} variant="danger" />
        <StatCard title="Critical" value={summary.critical} variant="danger" />
        <StatCard title="High Risk" value={summary.high_risk} variant="warning" />
        <StatCard title="Avg Risk Score" value={summary.average_risk_score} />
      </div>
      <div className="two-col">
        <Panel title="Risk Distribution">
          <ResponsiveContainer width="100%" height={240}>
            <BarChart data={distData}>
              <CartesianGrid strokeDasharray="3 3" stroke="#334155" />
              <XAxis dataKey="level" stroke="#94a3b8" />
              <YAxis stroke="#94a3b8" />
              <Tooltip contentStyle={{ background: '#1e293b', border: '1px solid #334155' }} />
              <Bar dataKey="count" fill="#ef4444" />
            </BarChart>
          </ResponsiveContainer>
        </Panel>
        <Panel title="Recent Alerts">
          <div className="alert-list">
            {alerts.map((a) => (
              <div key={a.alert_id} className={`alert-item alert-item--${a.risk_level.toLowerCase()}`}>
                <div className="alert-item__header">
                  <span className="alert-item__score">{a.risk_score}</span>
                  <span className="alert-item__level">{a.risk_level}</span>
                  <span className="alert-item__user">{a.user_id}</span>
                </div>
                <ul className="alert-item__reasons">
                  {a.reasons.map((r, i) => (
                    <li key={i}>{r}</li>
                  ))}
                </ul>
              </div>
            ))}
          </div>
        </Panel>
      </div>
    </div>
  );
}
