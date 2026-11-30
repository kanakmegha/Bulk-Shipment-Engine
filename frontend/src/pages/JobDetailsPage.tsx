import { useCallback, useEffect, useState } from "react";
import { getJob, getJobRows } from "../services/jobs";
import type {
  JobResponse,
  JobRowsPageResponse,
  ParseStatus,
} from "../types/job";
import {
  EnrichmentStatusBadge,
  JobStateBadge,
  ValidationStatusBadge,
  formatErrorReason,
  formatTimestamp,
} from "../components/common/StatusBadge";

interface JobDetailsPageProps {
  jobId: string;
  onNavigate: (path: string) => void;
}

type ValidationFilter = "all" | ParseStatus;

const PAGE_SIZE = 25;

export function JobDetailsPage({ jobId, onNavigate }: JobDetailsPageProps) {
  const [job, setJob] = useState<JobResponse | null>(null);
  const [rowsPage, setRowsPage] = useState<JobRowsPageResponse | null>(null);
  const [filter, setFilter] = useState<ValidationFilter>("all");
  const [offset, setOffset] = useState(0);
  const [loadingJob, setLoadingJob] = useState(true);
  const [loadingRows, setLoadingRows] = useState(true);
  const [jobError, setJobError] = useState<string | null>(null);
  const [rowsError, setRowsError] = useState<string | null>(null);

  const loadJob = useCallback(async () => {
    setLoadingJob(true);
    setJobError(null);
    try {
      const data = await getJob(jobId);
      setJob(data);
    } catch (err) {
      setJobError(err instanceof Error ? err.message : "Failed to load job.");
    } finally {
      setLoadingJob(false);
    }
  }, [jobId]);

  const loadRows = useCallback(async () => {
    setLoadingRows(true);
    setRowsError(null);
    try {
      const data = await getJobRows(jobId, {
        limit: PAGE_SIZE,
        offset,
        parseStatus: filter === "all" ? null : filter,
      });
      setRowsPage(data);
    } catch (err) {
      setRowsError(
        err instanceof Error ? err.message : "Failed to load job rows."
      );
    } finally {
      setLoadingRows(false);
    }
  }, [jobId, offset, filter]);

  useEffect(() => {
    void loadJob();
  }, [loadJob]);

  useEffect(() => {
    void loadRows();
  }, [loadRows]);

  const handleFilterChange = (next: ValidationFilter) => {
    setFilter(next);
    setOffset(0);
  };

  const handleRefresh = () => {
    void loadJob();
    void loadRows();
  };

  const totalRowsInFilter = rowsPage?.total ?? 0;
  const startItem = totalRowsInFilter === 0 ? 0 : offset + 1;
  const endItem = Math.min(offset + PAGE_SIZE, totalRowsInFilter);
  const hasPrev = offset > 0;
  const hasNext = offset + PAGE_SIZE < totalRowsInFilter;

  return (
    <div className="page">
      <div className="page-header">
        <div>
          <button
            type="button"
            className="btn btn-link back-link"
            onClick={() => onNavigate("/")}
          >
            ← Back to Jobs
          </button>
          <div className="title-row">
            <h1>{job ? job.filename : "Job Details"}</h1>
            {job && <JobStateBadge state={job.state} />}
          </div>
          <p className="page-subtitle">
            Job ID: <code className="mono-id">{jobId}</code>
            {job && <> · Created {formatTimestamp(job.created_at)}</>}
          </p>
        </div>
        <button
          type="button"
          className="btn btn-secondary"
          onClick={handleRefresh}
          disabled={loadingJob || loadingRows}
        >
          Refresh
        </button>
      </div>

      {jobError && (
        <div className="alert alert-error" role="alert">
          <span>{jobError}</span>
          <button
            type="button"
            className="btn btn-secondary btn-sm"
            onClick={() => void loadJob()}
          >
            Retry
          </button>
        </div>
      )}

      {job && (
        <section className="metrics-grid metrics-grid-6" aria-label="Job counters">
          <div className="metric-card">
            <div className="metric-label">Total Rows</div>
            <div className="metric-value">{job.total_rows.toLocaleString()}</div>
          </div>
          <div className="metric-card">
            <div className="metric-label">Unique Shipments</div>
            <div className="metric-value">
              {job.unique_shipments.toLocaleString()}
            </div>
          </div>
          <div className="metric-card">
            <div className="metric-label">Processed Rows</div>
            <div className="metric-value">
              {job.processed_rows.toLocaleString()}
            </div>
          </div>
          <div className="metric-card">
            <div className="metric-label">Successful</div>
            <div className="metric-value">
              {job.successful_rows.toLocaleString()}
            </div>
          </div>
          <div className="metric-card">
            <div className="metric-label">Not Found</div>
            <div className="metric-value">
              {job.not_found_rows.toLocaleString()}
            </div>
          </div>
          <div className="metric-card">
            <div className="metric-label">Failed Rows</div>
            <div className="metric-value metric-value-danger">
              {job.failed_rows.toLocaleString()}
            </div>
          </div>
        </section>
      )}

      <div className="info-banner" role="note">
        <p>
          <strong>CSV Validation vs. Shipment Enrichment:</strong> Validation
          checks whether the tracking number is correctly formatted and whether
          it is duplicated in this CSV. Shipment enrichment happens separately.
        </p>
        <p className="text-muted text-sm">
          Processed rows are rows that have reached a terminal state, including
          validation failures. They do not mean that Parcelo enrichment has
          occurred.
        </p>
      </div>

      <section className="panel">
        <div className="panel-header panel-header-wrap">
          <h2>Input Rows</h2>
          <div className="filter-group" role="group" aria-label="Filter by validation status">
            {(
              [
                { key: "all", label: "All" },
                { key: "valid", label: "Valid" },
                { key: "duplicate", label: "Duplicate" },
                { key: "invalid", label: "Invalid" },
              ] as const
            ).map((tab) => (
              <button
                key={tab.key}
                type="button"
                className={`filter-btn ${filter === tab.key ? "filter-btn-active" : ""}`}
                onClick={() => handleFilterChange(tab.key)}
              >
                {tab.label}
              </button>
            ))}
          </div>
        </div>

        {rowsError && (
          <div className="alert alert-error" role="alert">
            <span>{rowsError}</span>
            <button
              type="button"
              className="btn btn-secondary btn-sm"
              onClick={() => void loadRows()}
            >
              Retry
            </button>
          </div>
        )}

        {loadingRows && !rowsPage ? (
          <div className="state-box">Loading input rows...</div>
        ) : !rowsError && rowsPage && rowsPage.items.length === 0 ? (
          <div className="state-box">
            <p className="state-title">No matching rows</p>
            <p className="state-desc">
              No rows match the selected validation filter.
            </p>
          </div>
        ) : (
          <>
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th className="num">Row #</th>
                    <th>Tracking Number</th>
                    <th>Normalized Tracking Number</th>
                    <th>Order ID</th>
                    <th>Validation Status</th>
                    <th>Enrichment Status</th>
                    <th>Error / Reason</th>
                  </tr>
                </thead>
                <tbody>
                  {rowsPage?.items.map((row) => (
                    <tr key={row.id}>
                      <td className="num">{row.row_index}</td>
                      <td>
                        <code className="mono-cell">
                          {row.raw_tracking_number || "—"}
                        </code>
                      </td>
                      <td>
                        <code className="mono-cell">
                          {row.normalized_tracking_number ?? "—"}
                        </code>
                      </td>
                      <td>{row.order_id ?? "—"}</td>
                      <td>
                        <ValidationStatusBadge
                          status={row.parse_status}
                          title={
                            row.parse_status === "duplicate"
                              ? "Same normalized tracking number appeared earlier in this CSV."
                              : undefined
                          }
                        />
                      </td>
                      <td>
                        <EnrichmentStatusBadge status={row.processing_status} />
                      </td>
                      <td
                        className="reason-cell"
                        title={row.error ?? undefined}
                      >
                        {row.parse_status === "duplicate" ? (
                          <span className="text-muted text-sm">
                            Same normalized tracking number appeared earlier in
                            this CSV.
                          </span>
                        ) : (
                          formatErrorReason(row.error)
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>

            <div className="pagination-bar">
              <span className="text-muted text-sm">
                Showing {startItem}–{endItem} of{" "}
                {totalRowsInFilter.toLocaleString()} rows
              </span>
              <div className="header-actions">
                <button
                  type="button"
                  className="btn btn-secondary btn-sm"
                  disabled={!hasPrev || loadingRows}
                  onClick={() => setOffset(Math.max(0, offset - PAGE_SIZE))}
                >
                  Previous
                </button>
                <button
                  type="button"
                  className="btn btn-secondary btn-sm"
                  disabled={!hasNext || loadingRows}
                  onClick={() => setOffset(offset + PAGE_SIZE)}
                >
                  Next
                </button>
              </div>
            </div>
          </>
        )}
      </section>
    </div>
  );
}
