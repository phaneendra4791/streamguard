import { ReactNode } from 'react';

interface Props {
  title: string;
  value: string | number;
  subtitle?: string;
  variant?: 'default' | 'danger' | 'success' | 'warning';
}

export function StatCard({ title, value, subtitle, variant = 'default' }: Props) {
  return (
    <div className={`stat-card stat-card--${variant}`}>
      <div className="stat-card__title">{title}</div>
      <div className="stat-card__value">{value}</div>
      {subtitle && <div className="stat-card__subtitle">{subtitle}</div>}
    </div>
  );
}

interface PanelProps {
  title: string;
  children: ReactNode;
  action?: ReactNode;
}

export function Panel({ title, children, action }: PanelProps) {
  return (
    <section className="panel">
      <header className="panel__header">
        <h2>{title}</h2>
        {action}
      </header>
      <div className="panel__body">{children}</div>
    </section>
  );
}

export function LoadingState() {
  return <div className="state state--loading">Loading data...</div>;
}

export function ErrorState({ message }: { message: string }) {
  return <div className="state state--error">{message}</div>;
}

export function EmptyState({ message, hint }: { message: string; hint?: string }) {
  return (
    <div className="state state--empty">
      <p>{message}</p>
      {hint && <p className="state__hint">{hint}</p>}
    </div>
  );
}

export function StatusBadge({ status }: { status: string }) {
  const cls = status === 'healthy' || status === 'green' || status === 'running' ? 'ok' : status === 'unknown' ? 'warn' : 'err';
  return <span className={`badge badge--${cls}`}>{status}</span>;
}
