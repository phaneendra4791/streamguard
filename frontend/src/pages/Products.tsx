import { useEffect, useState } from 'react';
import { EmptyState, ErrorState, LoadingState, Panel } from '../components/ui';

interface Product {
  product_id: string;
  name: string;
  category: string;
  views: number;
  orders: number;
  revenue: number;
  conversion_rate: number;
}

export default function ProductsPage() {
  const [products, setProducts] = useState<Product[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    import('../api/client').then(({ api }) =>
      api.products()
        .then((d) => setProducts(d.top_products as Product[]))
        .catch((e) => setError(e.message))
        .finally(() => setLoading(false))
    );
  }, []);

  if (loading) return <LoadingState />;
  if (error) return <ErrorState message={error} />;
  if (products.length === 0) {
    return <EmptyState message="No product analytics yet." hint="Product metrics populate from the streaming pipeline." />;
  }

  return (
    <div className="page">
      <Panel title="Top Products">
        <table className="data-table">
          <thead>
            <tr>
              <th>Product</th>
              <th>Category</th>
              <th>Views</th>
              <th>Orders</th>
              <th>Revenue</th>
              <th>Conversion</th>
            </tr>
          </thead>
          <tbody>
            {products.map((p) => (
              <tr key={p.product_id}>
                <td>{p.name}</td>
                <td>{p.category}</td>
                <td>{p.views}</td>
                <td>{p.orders}</td>
                <td>${p.revenue.toFixed(2)}</td>
                <td>{p.conversion_rate}%</td>
              </tr>
            ))}
          </tbody>
        </table>
      </Panel>
    </div>
  );
}
