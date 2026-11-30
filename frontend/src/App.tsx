import { useCallback, useEffect, useState } from "react";
import {
  DashboardLayout,
  type NavRoute,
} from "./components/layout/DashboardLayout";
import { JobsPage } from "./pages/JobsPage";
import { UploadPage } from "./pages/UploadPage";
import { JobDetailsPage } from "./pages/JobDetailsPage";

type ParsedRoute =
  | { page: "jobs" }
  | { page: "upload" }
  | { page: "job-details"; jobId: string };

function parsePath(pathname: string): ParsedRoute {
  const cleaned = pathname.replace(/\/+$/, "") || "/";
  if (cleaned === "/upload") {
    return { page: "upload" };
  }
  const jobMatch = cleaned.match(/^\/jobs\/([^/]+)$/);
  if (jobMatch) {
    return { page: "job-details", jobId: decodeURIComponent(jobMatch[1]) };
  }
  return { page: "jobs" };
}

export default function App() {
  const [pathname, setPathname] = useState<string>(
    () => window.location.pathname
  );
  const [refreshSignal, setRefreshSignal] = useState(0);

  useEffect(() => {
    const onPopState = () => setPathname(window.location.pathname);
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  const navigate = useCallback((nextPath: string) => {
    if (nextPath !== window.location.pathname) {
      window.history.pushState({}, "", nextPath);
    }
    setPathname(nextPath);
  }, []);

  const route = parsePath(pathname);
  const activeNav: NavRoute = route.page === "upload" ? "upload" : "jobs";

  return (
    <DashboardLayout activeNav={activeNav} onNavigate={navigate}>
      {route.page === "jobs" && (
        <JobsPage onNavigate={navigate} refreshSignal={refreshSignal} />
      )}
      {route.page === "upload" && (
        <UploadPage
          onNavigate={navigate}
          onJobCreated={() => setRefreshSignal((n) => n + 1)}
        />
      )}
      {route.page === "job-details" && (
        <JobDetailsPage jobId={route.jobId} onNavigate={navigate} />
      )}
    </DashboardLayout>
  );
}
