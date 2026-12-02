import { useCallback, useEffect, useState } from "react";
import { listJobs } from "../services/jobs";
import {
  loadJobsListSnapshot,
  reconcileCachedJobsWithList,
  saveJobsListSnapshot,
} from "../services/jobCache";
import type { JobResponse } from "../types/job";
import {
  JobStateBadge,
  formatTimestamp,
  shortenId,
} from "../components/common/StatusBadge";

interface JobsPageProps {
  onNavigate: (path: string) => void;
  refreshSignal: number;
}

export function JobsPage({ onNavigate, refreshSignal }: JobsPageProps) {
  const initialListSnapshot = loadJobsListSnapshot();
  const [jobs, setJobs] = useState<JobResponse[]>(
    () => initialListSnapshot?.jobs ?? []
  );
  const [hasCachedList, setHasCachedList] = useState<boolean>(
    () => initialListSnapshot !== null
  );
  const [lastUpdatedAt, setLastUpdatedAt] = useState<string | null>(
    () => initialListSnapshot?.updatedAt ?? null
  );
  const [loading, setLoading] = useState(initialListSnapshot === null);
  const [error, setError] = useState<string | null>(null);

  const loadJobs = useCallback(async () => {
    setLoading(true);
    try {
      const data = await listJobs(50, 0);
      const nowIso = new Date().toISOString();
      // Backend response is the source of truth: replace list and prune deleted job snapshots.
      setJobs(data);
      setHasCachedList(true);
      setLastUpdatedAt(nowIso);
      setError(null);
      saveJobsListSnapshot(data, nowIso);
      reconcileCachedJobsWithList(data);
    } catch (err) {
      // Preserve cached jobs when backend is unavailable; never treat connection errors as deletions.
      setError(
        err instanceof Error ? err.message : "Failed to load jobs."
      );
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadJobs();
  }, [loadJobs, refreshSignal]);

  const totalJobs = jobs.length;
  const totalInputRows = jobs.reduce((sum, j) => sum + j.total_rows, 0);
  const totalUniqueShipments = jobs.reduce(
    (sum, j) => sum + j.unique_shipments,
    0
  );
  const totalFailedRows = jobs.reduce((sum, j) => sum + j.failed_rows, 0);

  return (
    <div className="page">
      <div className="page-header">
        <div>
          <h1>Jobs</h1>
          <p className="page-subtitle">
            Uploaded CSV ingestion jobs and validation summaries.
          </p>
        </div>
        <div className="header-actions">
          <button
            type="button"
            className="btn btn-secondary"
            onClick={() => void loadJobs()}
            disabled={loading}
          >
            {loading ? "Refreshing..." : "Refresh"}
          </button>
          <button
            type="button"
            className="btn btn-primary"
            onClick={() => onNavigate("/upload")}
          >
            Upload CSV
          </button>
        </div>
      </div>

      <section className="metrics-grid metrics-grid-4" aria-label="Jobs summary">
        <div className="metric-card">
          <div className="metric-label">Total Jobs</div>
          <div className="metric-value">{totalJobs.toLocaleString()}</div>
        </div>
        <div className="metric-card">
          <div className="metric-label">Total Input Rows</div>
          <div className="metric-value">{totalInputRows.toLocaleString()}</div>
        </div>
        <div className="metric-card">
          <div className="metric-label">Total Unique Shipments</div>
          <div className="metric-value">
            {totalUniqueShipments.toLocaleString()}
          </div>
        </div>
        <div className="metric-card">
          <div className="metric-label">Failed Rows</div>
          <div className="metric-value metric-value-danger">
            {totalFailedRows.toLocaleString()}
          </div>
        </div>
      </section>

      <section className="panel">
        <div className="panel-header">
          <h2>Recent Jobs</h2>
        </div>

        {error && (
          hasCachedList ? (
            <div className="alert alert-warning" role="status">
              <span>
                <strong>Backend unavailable — showing previously saved data.</strong>
                {lastUpdatedAt && (
                  <> Last successful update: {formatTimestamp(lastUpdatedAt)}.</>
                )}
              </span>
              <button
                type="button"
                className="btn btn-secondary btn-sm"
                onClick={() => void loadJobs()}
              >
                Retry connection
              </button>
            </div>
          ) : (
            <div className="alert alert-error" role="alert">
              <span>{error}</span>
              <button
                type="button"
                className="btn btn-secondary btn-sm"
                onClick={() => void loadJobs()}
              >
                Retry
              </button>
            </div>
          )
        )}

        {loading && jobs.length === 0 ? (
          <div className="state-box">Loading jobs...</div>
        ) : !error && jobs.length === 0 ? (
          <div className="state-box">
            <p className="state-title">No jobs uploaded yet</p>
            <p className="state-desc">
              Upload a CSV file containing shipment tracking numbers to create
              your first job.
            </p>
            <button
              type="button"
              className="btn btn-primary"
              onClick={() => onNavigate("/upload")}
            >
              Upload CSV
            </button>
          </div>
        ) : (
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Filename</th>
                  <th>Job ID</th>
                  <th className="num">Total Rows</th>
                  <th className="num">Unique Shipments</th>
                  <th className="num">Processed</th>
                  <th className="num">Successful</th>
                  <th className="num">Not Found</th>
                  <th className="num">Failed</th>
                  <th>State</th>
                  <th>Created</th>
                  <th className="actions-col">Action</th>
                </tr>
              </thead>
              <tbody>
                {jobs.map((job) => (
                  <tr
                    key={job.id}
                    className="clickable-row"
                    onClick={() => onNavigate(`/jobs/${job.id}`)}
                  >
                    <td className="font-medium">{job.filename}</td>
                    <td>
                      <code className="mono-id" title={job.id}>
                        {shortenId(job.id)}
                      </code>
                    </td>
                    <td className="num">{job.total_rows.toLocaleString()}</td>
                    <td className="num">
                      {job.unique_shipments.toLocaleString()}
                    </td>
                    <td className="num">
                      {job.processed_rows.toLocaleString()}
                    </td>
                    <td className="num">
                      {job.successful_rows.toLocaleString()}
                    </td>
                    <td className="num">
                      {job.not_found_rows.toLocaleString()}
                    </td>
                    <td className="num">{job.failed_rows.toLocaleString()}</td>
                    <td>
                      <JobStateBadge state={job.state} />
                    </td>
                    <td className="nowrap">{formatTimestamp(job.created_at)}</td>
                    <td
                      className="actions-col"
                      onClick={(e) => e.stopPropagation()}
                    >
                      <button
                        type="button"
                        className="btn btn-link"
                        onClick={() => onNavigate(`/jobs/${job.id}`)}
                      >
                        View details
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}
