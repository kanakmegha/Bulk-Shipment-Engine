import { useState, type ReactNode } from "react";

export type NavRoute = "jobs" | "upload";

interface DashboardLayoutProps {
  activeNav: NavRoute;
  onNavigate: (path: string) => void;
  children: ReactNode;
}

export function DashboardLayout({
  activeNav,
  onNavigate,
  children,
}: DashboardLayoutProps) {
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);

  const handleNavClick = (path: string) => {
    setMobileMenuOpen(false);
    onNavigate(path);
  };

  return (
    <div className="app-shell">
      <header className="mobile-header">
        <button
          type="button"
          className="menu-toggle"
          aria-label="Toggle navigation"
          aria-expanded={mobileMenuOpen}
          onClick={() => setMobileMenuOpen((prev) => !prev)}
        >
          ☰
        </button>
        <span className="brand-title">Bulk Shipment Engine</span>
      </header>

      <aside className={`sidebar ${mobileMenuOpen ? "sidebar-open" : ""}`}>
        <div className="sidebar-brand">
          <div className="brand-mark" aria-hidden="true">
            BS
          </div>
          <div>
            <div className="brand-title">Bulk Shipment Engine</div>
            <div className="brand-subtitle">Operations Console</div>
          </div>
        </div>

        <nav className="sidebar-nav" aria-label="Main navigation">
          <button
            type="button"
            className={`nav-item ${activeNav === "jobs" ? "nav-item-active" : ""}`}
            onClick={() => handleNavClick("/")}
          >
            Jobs
          </button>
          <button
            type="button"
            className={`nav-item ${activeNav === "upload" ? "nav-item-active" : ""}`}
            onClick={() => handleNavClick("/upload")}
          >
            Upload CSV
          </button>
        </nav>
      </aside>

      {mobileMenuOpen && (
        <div
          className="sidebar-backdrop"
          onClick={() => setMobileMenuOpen(false)}
          aria-hidden="true"
        />
      )}

      <main className="main-content">{children}</main>
    </div>
  );
}
