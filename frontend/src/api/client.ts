const API_BASE = import.meta.env.VITE_API_BASE_URL || 'http://localhost:41827';

export interface Overview {
  total_events: number;
  events_per_second: number;
  total_revenue: number;
  total_orders: number;
  active_users: number;
  failed_payments: number;
  fraud_alerts: number;
}

export interface RevenuePoint {
  window_start: string;
  revenue: number;
  orders: number;
  average_order_value: number;
}

export interface RevenueResponse {
  data: RevenuePoint[];
  total_revenue: number;
  total_orders: number;
  average_order_value: number;
}

export interface FraudAlert {
  alert_id: string;
  event_id: string;
  user_id: string;
  transaction_id: string | null;
  risk_score: number;
  risk_level: string;
  reasons: string[];
  event_type: string;
  amount: number | null;
  timestamp: string;
  fraud_scenario: string | null;
  created_at: string;
}

export interface FraudSummary {
  total_alerts: number;
  high_risk: number;
  critical: number;
  medium: number;
  low: number;
  average_risk_score: number;
  risk_distribution: Record<string, number>;
}

export interface StreamStatus {
  kafka: string;
  spark: string;
  postgres: string;
  elasticsearch: string;
  last_processed_event: string | null;
  events_processed: number;
  processing_errors: number;
}

export interface StreamMetrics {
  metrics: Array<{
    window_start: string;
    window_end: string;
    events_count: number;
    orders_count: number;
    revenue_total: number;
    failed_payments: number;
    active_users: number;
  }>;
  latest_events_per_minute: number;
  latest_orders_per_minute: number;
  latest_revenue_per_minute: number;
}

export interface ProductMetric {
  product_id: string;
  name: string;
  category: string;
  views: number;
  orders: number;
  revenue: number;
  conversion_rate: number;
}

export interface ProductsResponse {
  top_products: ProductMetric[];
  total_views: number;
  total_orders: number;
}

export interface CustomerMetric {
  active_users: number;
  new_users: number;
  total_users: number;
  conversion_rate: number;
  average_orders_per_user: number;
}

export interface RegionMetric {
  country: string;
  events: number;
  orders: number;
  revenue: number;
}

export interface FraudAlertPage {
  alerts: FraudAlert[];
  meta: {
    page: number;
    page_size: number;
    total: number;
    total_pages: number;
  };
}

async function fetchApi<T>(path: string, signal?: AbortSignal): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, { signal });
  if (!res.ok) throw new Error(`API error: ${res.status}`);
  return res.json();
}

export const api = {
  overview: (signal?: AbortSignal) => fetchApi<Overview>('/api/v1/analytics/overview', signal),
  revenue: (signal?: AbortSignal) => fetchApi<RevenueResponse>('/api/v1/analytics/revenue', signal),
  products: (signal?: AbortSignal) => fetchApi<ProductsResponse>('/api/v1/analytics/products', signal),
  customers: (signal?: AbortSignal) => fetchApi<CustomerMetric>('/api/v1/analytics/customers', signal),
  regions: (signal?: AbortSignal) => fetchApi<RegionMetric[]>('/api/v1/analytics/regions', signal),
  fraudAlerts: (page = 1, signal?: AbortSignal) => fetchApi<FraudAlertPage>(`/api/v1/fraud/alerts?page=${page}&page_size=10`, signal),
  fraudSummary: (signal?: AbortSignal) => fetchApi<FraudSummary>('/api/v1/fraud/summary', signal),
  streamStatus: (signal?: AbortSignal) => fetchApi<StreamStatus>('/api/v1/stream/status', signal),
  streamMetrics: (signal?: AbortSignal) => fetchApi<StreamMetrics>('/api/v1/stream/metrics', signal),
  health: (signal?: AbortSignal) => fetchApi<{ status: string; postgres: string; kafka: string; elasticsearch: string; timestamp: string }>('/health', signal),
};
