import { NavLink, Route, Routes } from 'react-router-dom';
import OverviewPage from './pages/Overview';
import RevenuePage from './pages/Revenue';
import ProductsPage from './pages/Products';
import CustomersPage from './pages/Customers';
import FraudPage from './pages/Fraud';
import StreamPage from './pages/Stream';

const nav = [
  { to: '/', label: 'Overview' },
  { to: '/revenue', label: 'Revenue' },
  { to: '/products', label: 'Products' },
  { to: '/customers', label: 'Customers' },
  { to: '/fraud', label: 'Fraud' },
  { to: '/stream', label: 'Stream' },
];

export default function App() {
  return (
    <div className="app">
      <aside className="sidebar">
        <div className="sidebar__brand">
          <span className="sidebar__logo">SG</span>
          <div>
            <strong>StreamGuard</strong>
            <small>E-Commerce Intelligence</small>
          </div>
        </div>
        <nav className="sidebar__nav">
          {nav.map((item) => (
            <NavLink key={item.to} to={item.to} end={item.to === '/'} className={({ isActive }) => `nav-link${isActive ? ' nav-link--active' : ''}`}>
              {item.label}
            </NavLink>
          ))}
        </nav>
      </aside>
      <main className="main">
        <header className="topbar">
          <h1>Real-Time Dashboard</h1>
        </header>
        <Routes>
          <Route path="/" element={<OverviewPage />} />
          <Route path="/revenue" element={<RevenuePage />} />
          <Route path="/products" element={<ProductsPage />} />
          <Route path="/customers" element={<CustomersPage />} />
          <Route path="/fraud" element={<FraudPage />} />
          <Route path="/stream" element={<StreamPage />} />
        </Routes>
      </main>
    </div>
  );
}
