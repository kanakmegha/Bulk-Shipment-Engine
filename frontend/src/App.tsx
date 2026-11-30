import { useCallback, useEffect, useState } from "react";

type ServiceState = "checking" | "online" | "offline";

interface HealthStatus {
  backend: ServiceState;
  database: ServiceState;
  parcelo: ServiceState;
  lastChecked: string | null;
}

const API_BASE_URL = (import.meta.env.VITE_API_BASE_URL as string | undefined) || "http://localhost:8080";

async function probeEndpoint(path: string): Promise<ServiceState> {
  try {
    const response = await fetch(`${API_BASE_URL.replace(/\/$/, "")}${path}`);
    return response.ok ? "online" : "offline";
  } catch {
    return "offline";
  }
}

export default function App() {
  const [status, setStatus] = useState<HealthStatus>({
    backend: "checking",
    database: "checking",
    parcelo: "checking",
    lastChecked: null,
  });

  const checkServices = useCallback(async () => {
    setStatus((prev) => ({
      ...prev,
      backend: "checking",
      database: "checking",
      parcelo: "checking",
    }));

    const [backend, database, parcelo] = await Promise.all([
      probeEndpoint("/health"),
      probeEndpoint("/health/db"),
      probeEndpoint("/health/parcelo"),
    ]);

    setStatus({
      backend,
      database,
      parcelo,
      lastChecked: new Date().toLocaleTimeString(),
    });
  }, []);

  useEffect(() => {
    void checkServices();
  }, [checkServices]);

  const rows: { label: string; endpoint: string; state: ServiceState }[] = [
    { label: "Backend API", endpoint: "GET /health", state: status.backend },
    { label: "PostgreSQL Database", endpoint: "GET /health/db", state: status.database },
    { label: "Parcelo Mock Service", endpoint: "GET /health/parcelo", state: status.parcelo },
  ];

  return (
    <main className="container">
      <header className="header">
        <h1>Bulk Shipment Enrichment Engine</h1>
        <p className="subtitle">Phase 1 — Project Foundation &amp; Service Connectivity</p>
      </header>

      <section className="card" aria-label="Service status">
        <div className="card-header">
          <h2>System Status</h2>
          <button type="button" className="refresh-btn" onClick={() => void checkServices()}>
            Refresh
          </button>
        </div>

        <ul className="status-list">
          {rows.map((row) => (
            <li key={row.label} className="status-item">
              <div>
                <div className="service-name">{row.label}</div>
                <div className="service-endpoint">{row.endpoint}</div>
              </div>
              <span className={`badge badge-${row.state}`}>
                {row.state === "checking"
                  ? "Checking..."
                  : row.state === "online"
                    ? "Connected"
                    : "Unavailable"}
              </span>
            </li>
          ))}
        </ul>

        {status.lastChecked && (
          <p className="timestamp">Last checked at {status.lastChecked}</p>
        )}
      </section>
    </main>
  );
}
