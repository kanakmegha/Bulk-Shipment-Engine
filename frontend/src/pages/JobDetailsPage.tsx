import { useCallback, useEffect, useState } from "react";
import { ApiError } from "../services/api";
import {
  getJob,
  getJobResultsDownloadUrl,
  getJobRows,
} from "../services/jobs";
import {
  loadJobSnapshot,
  removeJobSnapshot,
  saveJobDetailsSnapshot,
  saveJobRowsSnapshot,
} from "../services/jobCache";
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
import { EnrichmentProgressMonitor } from "../components/jobs/EnrichmentProgressMonitor";

interface JobDetailsPageProps {
  jobId: string;
  onNavigate: (path: string) => void;
}

type ValidationFilter = "all" | ParseStatus;

const PAGE_SIZE = 25;

export interface ResultsDownloadState {
  canDownload: boolean;
  isPartial: boolean;
  label: string;
  filenameSuffix: string;
  disabledReason: string | null;
}

export function getResultsDownloadState(
  job: Pick<JobResponse, "state" | "processed_rows" | "total_rows"> | null
): ResultsDownloadState {
  if (!job) {
    return {
      canDownload: false,
      isPartial: false,
      label: "Download Results CSV",
      filenameSuffix: "results.csv",
      disabledReason: "Job status is not loaded yet.",
    };
  }
  const state = String(job.state);
  if (state === "done") {
    return {
      canDownload: true,
      isPartial: false,
      label: "Download Results CSV",
      filenameSuffix: "results.csv",
      disabledReason: null,
    };
  }
  if (state === "failed" || state === "cancelled") {
    if (job.processed_rows > 0) {
      return {
        canDownload: true,
        isPartial: true,
        label: "Download Partial Results CSV",
        filenameSuffix: "partial-results.csv",
        disabledReason: null,
      };
    }
    return {
      canDownload: false,
      isPartial: true,
      label: "Download Partial Results CSV",
      filenameSuffix: "partial-results.csv",
      disabledReason: "No processed rows are available for partial download.",
    };
  }
  // queued, running, cancelling, or any other non-terminal state
  return {
    canDownload: false,
    isPartial: false,
    label: "Download Results CSV",
    filenameSuffix: "results.csv",
    disabledReason: "Download is available after processing completes.",
  };
}

export function JobDetailsPage({ jobId, onNavigate }: JobDetailsPageProps) {
  const initialSnapshot = loadJobSnapshot(jobId);
  const [job, setJob] = useState<JobResponse | null>(
    () => initialSnapshot?.job ?? null
  );
  const [rowsPage, setRowsPage] = useState<JobRowsPageResponse | null>(
    () => initialSnapshot?.rowsPage ?? null
  );
  const [jobLastUpdatedAt, setJobLastUpdatedAt] = useState<string | null>(
    () => initialSnapshot?.jobUpdatedAt ?? null
  );
  const [rowsLastUpdatedAt, setRowsLastUpdatedAt] = useState<string | null>(
    () => initialSnapshot?.rowsUpdatedAt ?? null
  );
  const [filter, setFilter] = useState<ValidationFilter>("all");
  const [offset, setOffset] = useState(0);
  const [loadingJob, setLoadingJob] = useState(!initialSnapshot?.job);
  const [loadingRows, setLoadingRows] = useState(!initialSnapshot?.rowsPage);
  const [jobError, setJobError] = useState<string | null>(null);
  const [rowsError, setRowsError] = useState<string | null>(null);
  const [jobNotFound, setJobNotFound] = useState(false);

  const handleJobNotFound = useCallback(() => {
    removeJobSnapshot(jobId);
    setJobNotFound(true);
    setJob(null);
    setRowsPage(null);
    setJobLastUpdatedAt(null);
    setRowsLastUpdatedAt(null);
    setJobError(null);
    setRowsError(null);
  }, [jobId]);

  // Reset and re-hydrate cleanly when navigating to a different jobId.
  useEffect(() => {
    const snap = loadJobSnapshot(jobId);
    setJob(snap?.job ?? null);
    setRowsPage(snap?.rowsPage ?? null);
    setJobLastUpdatedAt(snap?.jobUpdatedAt ?? null);
    setRowsLastUpdatedAt(snap?.rowsUpdatedAt ?? null);
    setJobError(null);
    setRowsError(null);
    setJobNotFound(false);
    setOffset(0);
    setFilter("all");
  }, [jobId]);

  const loadJob = useCallback(async () => {
    setLoadingJob(true);
    try {
      const data = await getJob(jobId);
      const nowIso = new Date().toISOString();
      setJob(data);
      setJobLastUpdatedAt(nowIso);
      setJobError(null);
      setJobNotFound(false);
      saveJobDetailsSnapshot(jobId, data, nowIso);
    } catch (err) {
      if (err instanceof ApiError && err.status === 404) {
        handleJobNotFound();
      } else {
        // Preserve last known job state; do not clear or zero out counters.
        setJobError(err instanceof Error ? err.message : "Failed to load job.");
      }
    } finally {
      setLoadingJob(false);
    }
  }, [jobId, handleJobNotFound]);

  const loadRows = useCallback(async () => {
    setLoadingRows(true);
    try {
      const data = await getJobRows(jobId, {
        limit: PAGE_SIZE,
        offset,
        parseStatus: filter === "all" ? null : filter,
      });
      const nowIso = new Date().toISOString();
      const filterKey = `${filter}:${offset}:${PAGE_SIZE}`;
      setRowsPage(data);
      setRowsLastUpdatedAt(nowIso);
      setRowsError(null);
      saveJobRowsSnapshot(jobId, data, filterKey, nowIso);
    } catch (err) {
      if (err instanceof ApiError && err.status === 404) {
        handleJobNotFound();
      } else {
        // Preserve previously loaded rows; do not replace with an empty array.
        setRowsError(
          err instanceof Error ? err.message : "Failed to load job rows."
        );
      }
    } finally {
      setLoadingRows(false);
    }
  }, [jobId, offset, filter, handleJobNotFound]);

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
        <div className="page-header-actions" style={{ display: "flex", gap: "0.5rem", alignItems: "center" }}>
          {(() => {
            const dl = getResultsDownloadState(jobNotFound ? null : job);
            if (!dl.canDownload) {
              return (
                <button
                  type="button"
                  className="btn btn-secondary"
                  disabled
                  title={dl.disabledReason ?? undefined}
                >
                  {dl.label}
                </button>
              );
            }
            return (
              <a
                href={getJobResultsDownloadUrl(jobId)}
                download={`job-${jobId}-${dl.filenameSuffix}`}
                className={dl.isPartial ? "btn btn-secondary" : "btn btn-primary"}
                title={
                  dl.isPartial
                    ? "Partial results only: not all input rows were processed."
                    : undefined
                }
              >
                {dl.label}
              </a>
            );
          })()}
          <button
            type="button"
            className="btn btn-secondary"
            onClick={handleRefresh}
            disabled={loadingJob || loadingRows}
          >
            Refresh
          </button>
        </div>
      </div>

      {jobNotFound ? (
        <div className="state-box" role="alert">
          <p className="state-title">Job no longer exists</p>
          <p className="state-desc">
            This job was deleted and its cached snapshot has been cleared.
          </p>
          <button
            type="button"
            className="btn btn-primary"
            onClick={() => onNavigate("/")}
          >
            Back to Jobs
          </button>
        </div>
      ) : (
        <>
          {jobError && (
            job ? (
              <div className="alert alert-warning" role="status">
                <span>
                  <strong>Backend unavailable — showing previously saved data.</strong>
                  {jobLastUpdatedAt && (
                    <> Last successful update: {formatTimestamp(jobLastUpdatedAt)}.</>
                  )}
                </span>
                <button
                  type="button"
                  className="btn btn-secondary btn-sm"
                  onClick={handleRefresh}
                >
                  Retry connection
                </button>
              </div>
            ) : (
              <div className="alert alert-error" role="alert">
                <span>{jobError}</span>
                <button
                  type="button"
                  className="btn btn-secondary btn-sm"
                  onClick={() => void loadJob()}
                >
                  Retry connection
                </button>
              </div>
            )
          )}

          <EnrichmentProgressMonitor
            jobId={jobId}
            onJobNotFound={handleJobNotFound}
            onProgressUpdate={(progress) => {
          const hadBackendError = Boolean(jobError || rowsError);
          setJob((prev) =>
            prev
              ? {
                  ...prev,
                  state: progress.status,
                  status: progress.status,
                  total_rows: progress.total_rows,
                  unique_shipments: progress.unique_shipments,
                  processed_rows: progress.processed_rows,
                  successful_rows: progress.successful_rows,
                  not_found_rows: progress.not_found_rows,
                  failed_rows: progress.failed_rows,
                }
              : prev
          );
          if (hadBackendError) {
            void loadJob();
            void loadRows();
          }
        }}
      />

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
          rowsPage ? (
            <div className="alert alert-warning" role="status">
              <span>
                <strong>Backend unavailable — showing previously saved data.</strong>
                {rowsLastUpdatedAt && (
                  <> Last successful update: {formatTimestamp(rowsLastUpdatedAt)}.</>
                )}
              </span>
              <button
                type="button"
                className="btn btn-secondary btn-sm"
                onClick={() => void loadRows()}
              >
                Retry connection
              </button>
            </div>
          ) : (
            <div className="alert alert-error" role="alert">
              <span>{rowsError}</span>
              <button
                type="button"
                className="btn btn-secondary btn-sm"
                onClick={() => void loadRows()}
              >
                Retry connection
              </button>
            </div>
          )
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
        </>
      )}
    </div>
  );
}
