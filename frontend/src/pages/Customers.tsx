import { useEffect, useState } from 'react';
import { EmptyState, ErrorState, LoadingState, StatCard } from '../components/ui';

export default function CustomersPage() {
  const [data, setData] = useState<{ active_users: number; new_users: number; total_users: number; conversion_rate: number } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    import('../api/client').then(({ api }) =>
      api.customers()
        .then(setData)
        .catch((e) => setError(e.message))
        .finally(() => setLoading(false))
    );
  }, []);

  if (loading) return <LoadingState />;
  if (error) return <ErrorState message={error} />;

  return (
    <div className="page">
      <div className="stats-grid">
        <StatCard title="Active Users" value={data?.active_users ?? 0} />
        <StatCard title="New Users" value={data?.new_users ?? 0} />
        <StatCard title="Total Users" value={data?.total_users ?? 0} />
        <StatCard title="Conversion Rate" value={`${data?.conversion_rate ?? 0}%`} />
      </div>
      {(data?.total_users ?? 0) === 0 && (
        <EmptyState message="No customer data yet." hint="Run the event generator to create user activity." />
      )}
    </div>
  );
}
