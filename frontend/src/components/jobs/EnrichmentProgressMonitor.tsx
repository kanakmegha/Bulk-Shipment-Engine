import { useCallback, useEffect, useRef, useState } from "react";
import { ApiError } from "../../services/api";
import { getJobProgress } from "../../services/jobs";
import {
  loadJobSnapshot,
  removeJobSnapshot,
  saveJobProgressSnapshot,
} from "../../services/jobCache";
import type {
  JobProgressResponse,
  JobState,
  StageTaskCounts,
  TaskStatus,
  TaskType,
} from "../../types/job";
import {
  JobStateBadge,
  formatTimestamp,
} from "../common/StatusBadge";

const DEFAULT_POLL_INTERVAL_MS = 2500;
const MAX_BACKOFF_POLL_MS = 15000;
const TASKS_PAGE_SIZE = 20;

export type ConnectionState = "live" | "stale" | "error";

const TERMINAL_STATES = new Set<JobState>(["done", "failed", "cancelled"]);

export function isTerminalJobState(state: JobState): boolean {
  return TERMINAL_STATES.has(state);
}

export function computeProgressPercentage(
  processed: number,
  total: number
): number {
  if (total <= 0) return 0;
  return Math.min(100, Math.max(0, Math.round((processed / total) * 10000) / 100));
}

export function formatTaskTypeLabel(taskType: TaskType): string {
  switch (taskType) {
    case "lookup_batch":
      return "Shipment lookup";
    case "events_page":
      return "Tracking history";
    case "address_validate_batch":
      return "Address validation";
  }
}

export function TaskStatusBadge({ status }: { status: TaskStatus }) {
  const map: Record<TaskStatus, { label: string; className: string }> = {
    queued: { label: "Queued", className: "badge-neutral" },
    running: { label: "Running", className: "badge-info" },
    retry_wait: { label: "Retry Wait", className: "badge-warning" },
    completed: { label: "Completed", className: "badge-success" },
    failed: { label: "Failed", className: "badge-danger" },
  };
  const cfg = map[status];
  return <span className={`badge ${cfg.className}`}>{cfg.label}</span>;
}

function StageCard({
  title,
  stage,
}: {
  title: string;
  stage: StageTaskCounts;
}) {
  const pct = stage.total > 0 ? stage.progress_percentage : 0;
  const pctOf = (count: number) =>
    stage.total > 0 ? `${Math.round((count / stage.total) * 100)}%` : "0%";

  return (
    <div className="stage-card">
      <div className="stage-card-header">
        <h3 className="stage-title">{title}</h3>
        <span className="stage-pct">
          {pct.toFixed(1)}% ({stage.completed.toLocaleString()} /{" "}
          {stage.total.toLocaleString()} tasks)
        </span>
      </div>
      <div
        className="progress-track progress-track-sm"
        role="progressbar"
        aria-label={`${title} progress`}
        aria-valuenow={Math.round(pct)}
        aria-valuemin={0}
        aria-valuemax={100}
      >
        <div
          className="progress-fill progress-fill-stage"
          style={{ width: `${Math.min(100, Math.max(0, pct))}%` }}
        />
      </div>
      <div className="stage-counts-grid">
        <div className="stage-stat">
          <span className="stage-stat-label">Queued</span>
          <span className="stage-stat-val">
            {stage.queued.toLocaleString()}{" "}
            <small className="muted">({pctOf(stage.queued)})</small>
          </span>
        </div>
        <div className="stage-stat">
          <span className="stage-stat-label">Running</span>
          <span className="stage-stat-val text-info">
            {stage.running.toLocaleString()}{" "}
            <small className="muted">({pctOf(stage.running)})</small>
          </span>
        </div>
        <div className="stage-stat">
          <span className="stage-stat-label">Retry-wait</span>
          <span className="stage-stat-val text-warning">
            {stage.retry_wait.toLocaleString()}{" "}
            <small className="muted">({pctOf(stage.retry_wait)})</small>
          </span>
        </div>
        <div className="stage-stat">
          <span className="stage-stat-label">Completed</span>
          <span className="stage-stat-val text-success">
            {stage.completed.toLocaleString()}{" "}
            <small className="muted">({pctOf(stage.completed)})</small>
          </span>
        </div>
        <div className="stage-stat">
          <span className="stage-stat-label">Failed</span>
          <span className="stage-stat-val text-danger">
            {stage.failed.toLocaleString()}{" "}
            <small className="muted">({pctOf(stage.failed)})</small>
          </span>
        </div>
      </div>
    </div>
  );
}

export interface EnrichmentProgressMonitorProps {
  jobId: string;
  pollIntervalMs?: number;
  fetchProgress?: typeof getJobProgress;
  onProgressUpdate?: (progress: JobProgressResponse) => void;
  onJobNotFound?: () => void;
}

export function EnrichmentProgressMonitor({
  jobId,
  pollIntervalMs = DEFAULT_POLL_INTERVAL_MS,
  fetchProgress = getJobProgress,
  onProgressUpdate,
  onJobNotFound,
}: EnrichmentProgressMonitorProps) {
  const initialSnapshot = loadJobSnapshot(jobId);
  const [progress, setProgress] = useState<JobProgressResponse | null>(
    () => initialSnapshot?.progress ?? null
  );
  const [error, setError] = useState<string | null>(null);
  const [lastUpdatedAt, setLastUpdatedAt] = useState<string | null>(
    () => initialSnapshot?.progressUpdatedAt ?? null
  );
  const [connectionState, setConnectionState] = useState<ConnectionState>(() =>
    initialSnapshot?.progress ? "stale" : "live"
  );
  const [consecutiveFailures, setConsecutiveFailures] = useState(0);
  const [activityOpen, setActivityOpen] = useState(false);
  const [taskTypeFilter, setTaskTypeFilter] = useState<TaskType | "all">("all");
  const [taskStatusFilter, setTaskStatusFilter] = useState<TaskStatus | "all">(
    "all"
  );
  const [tasksOffset, setTasksOffset] = useState(0);

  const inFlightRef = useRef(false);
  const latestStatusRef = useRef<JobState | null>(
    initialSnapshot?.progress?.status ?? null
  );
  const hasDataRef = useRef<boolean>(initialSnapshot?.progress !== null && initialSnapshot?.progress !== undefined);
  const jobNotFoundRef = useRef<boolean>(false);
  const onProgressUpdateRef = useRef(onProgressUpdate);
  onProgressUpdateRef.current = onProgressUpdate;
  const onJobNotFoundRef = useRef(onJobNotFound);
  onJobNotFoundRef.current = onJobNotFound;

  // Re-hydrate cleanly if jobId changes (never mix snapshots across jobs).
  useEffect(() => {
    const snap = loadJobSnapshot(jobId);
    const cached = snap?.progress ?? null;
    setProgress(cached);
    setLastUpdatedAt(snap?.progressUpdatedAt ?? null);
    setConnectionState(cached ? "stale" : "live");
    setError(null);
    setConsecutiveFailures(0);
    latestStatusRef.current = cached?.status ?? null;
    hasDataRef.current = cached !== null;
    jobNotFoundRef.current = false;
  }, [jobId]);

  const loadProgress = useCallback(async () => {
    if (inFlightRef.current || jobNotFoundRef.current) return;
    inFlightRef.current = true;
    try {
      const data = await fetchProgress(jobId, {
        taskType: taskTypeFilter === "all" ? null : taskTypeFilter,
        taskStatus: taskStatusFilter === "all" ? null : taskStatusFilter,
        tasksLimit: TASKS_PAGE_SIZE,
        tasksOffset,
      });
      const nowIso = new Date().toISOString();
      latestStatusRef.current = data.status;
      hasDataRef.current = true;
      jobNotFoundRef.current = false;
      setProgress(data);
      setError(null);
      setLastUpdatedAt(nowIso);
      setConnectionState("live");
      setConsecutiveFailures(0);
      saveJobProgressSnapshot(jobId, data, nowIso);
      onProgressUpdateRef.current?.(data);
    } catch (err) {
      if (err instanceof ApiError && err.status === 404) {
        removeJobSnapshot(jobId);
        jobNotFoundRef.current = true;
        hasDataRef.current = false;
        latestStatusRef.current = null;
        setProgress(null);
        setLastUpdatedAt(null);
        setError("Job no longer exists");
        setConnectionState("error");
        setConsecutiveFailures(0);
        onJobNotFoundRef.current?.();
      } else {
        const message =
          err instanceof Error
            ? err.message
            : "Unable to reach the backend API. Ensure the backend service is running.";
        setError(message);
        setConsecutiveFailures((prev) => prev + 1);
        // Preserve last known progress in React state; never replace with empty/zero.
        setConnectionState(hasDataRef.current ? "stale" : "error");
      }
    } finally {
      inFlightRef.current = false;
    }
  }, [jobId, fetchProgress, taskTypeFilter, taskStatusFilter, tasksOffset]);

  // Initial load and filter/page changes.
  useEffect(() => {
    void loadProgress();
  }, [loadProgress]);

  // Automatic polling with exponential backoff on repeated failures; pauses when tab is hidden.
  useEffect(() => {
    if (jobNotFoundRef.current) {
      return;
    }
    if (
      connectionState === "live" &&
      latestStatusRef.current !== null &&
      isTerminalJobState(latestStatusRef.current)
    ) {
      return;
    }

    const delayMs =
      consecutiveFailures > 0
        ? Math.min(
            MAX_BACKOFF_POLL_MS,
            pollIntervalMs * Math.pow(2, Math.min(consecutiveFailures, 3))
          )
        : pollIntervalMs;

    const timer = window.setTimeout(() => {
      if (typeof document !== "undefined" && document.visibilityState === "hidden") {
        return;
      }
      void loadProgress();
    }, delayMs);

    const handleVisibilityChange = () => {
      if (
        document.visibilityState === "visible" &&
        (connectionState !== "live" ||
          latestStatusRef.current === null ||
          !isTerminalJobState(latestStatusRef.current))
      ) {
        void loadProgress();
      }
    };

    if (typeof document !== "undefined") {
      document.addEventListener("visibilitychange", handleVisibilityChange);
    }

    return () => {
      window.clearTimeout(timer);
      if (typeof document !== "undefined") {
        document.removeEventListener("visibilitychange", handleVisibilityChange);
      }
    };
  }, [loadProgress, pollIntervalMs, progress?.status, connectionState, consecutiveFailures, lastUpdatedAt]);

  const isStale = connectionState === "stale";
  const isInitialError = connectionState === "error" && progress === null;
  const isActive =
    progress === null || !isTerminalJobState(progress.status);
  const overallPct = progress
    ? computeProgressPercentage(progress.processed_rows, progress.total_rows)
    : 0;

  const tasksTotal = progress?.tasks_total ?? 0;
  const hasPrevTasks = tasksOffset > 0;
  const hasNextTasks = tasksOffset + TASKS_PAGE_SIZE < tasksTotal;

  return (
    <section
      className="progress-monitor"
      aria-label="Live Enrichment Progress Monitor"
    >
      <div className="monitor-header">
        <div className="monitor-title-group">
          <h2>Live Enrichment Progress</h2>
          {progress && <JobStateBadge state={progress.status} />}
          {isStale ? (
            <span className="live-pill live-pill-stale">
              Stale · Reconnecting
            </span>
          ) : isInitialError ? (
            <span className="live-pill live-pill-error">Offline</span>
          ) : (
            <span
              className={`live-pill ${isActive ? "live-pill-active" : "live-pill-done"}`}
            >
              {isActive ? "Live polling (2.5s)" : "Complete"}
            </span>
          )}
        </div>
        <div className="monitor-meta">
          {lastUpdatedAt && (
            <span className="muted">
              Last updated: {formatTimestamp(lastUpdatedAt)}
            </span>
          )}
          <button
            type="button"
            className="btn btn-secondary btn-sm"
            onClick={() => void loadProgress()}
          >
            {isStale || isInitialError ? "Retry connection" : "Refresh now"}
          </button>
        </div>
      </div>

      {isStale && (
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
            onClick={() => void loadProgress()}
          >
            Retry connection
          </button>
        </div>
      )}

      {isInitialError && error && (
        <div className="alert alert-error" role="alert">
          <span>{error}</span>
          <button
            type="button"
            className="btn btn-secondary btn-sm"
            onClick={() => void loadProgress()}
          >
            Retry connection
          </button>
        </div>
      )}

      {progress && (
        <>
          {/* 1. Overall Job Progress */}
          <div className="card overall-progress-card">
            <div className="overall-progress-top">
              <div>
                <div className="overall-progress-label">
                  Overall Input Row Progress
                </div>
                <div className="overall-progress-sub muted">
                  {progress.processed_rows.toLocaleString()} of{" "}
                  {progress.total_rows.toLocaleString()} terminal input rows
                  (includes duplicates &amp; invalid rows ·{" "}
                  {progress.unique_shipments.toLocaleString()} unique shipments)
                </div>
              </div>
              <div className="overall-progress-pct">
                {overallPct.toFixed(1)}%
              </div>
            </div>
            <div
              className="progress-track progress-track-lg"
              role="progressbar"
              aria-label="Overall job progress"
              aria-valuenow={Math.round(overallPct)}
              aria-valuemin={0}
              aria-valuemax={100}
            >
              <div
                className="progress-fill"
                style={{ width: `${overallPct}%` }}
              />
            </div>

            <div className="metrics-grid metrics-grid-6 overall-metrics">
              <div className="metric-card">
                <div className="metric-label">Total Input Rows</div>
                <div className="metric-value">
                  {progress.total_rows.toLocaleString()}
                </div>
              </div>
              <div className="metric-card">
                <div className="metric-label">Processed Rows</div>
                <div className="metric-value">
                  {progress.processed_rows.toLocaleString()}
                </div>
              </div>
              <div className="metric-card">
                <div className="metric-label">Successful</div>
                <div className="metric-value text-success">
                  {progress.successful_rows.toLocaleString()}
                </div>
              </div>
              <div className="metric-card">
                <div className="metric-label">Not Found</div>
                <div className="metric-value text-warning">
                  {progress.not_found_rows.toLocaleString()}
                </div>
              </div>
              <div className="metric-card">
                <div className="metric-label">Failed</div>
                <div className="metric-value text-danger">
                  {progress.failed_rows.toLocaleString()}
                </div>
              </div>
              <div className="metric-card">
                <div className="metric-label">Pending Rows</div>
                <div className="metric-value">
                  {progress.pending_rows.toLocaleString()}
                </div>
              </div>
            </div>
          </div>

          {/* 2. Pipeline Stage Progress (Task Counts) */}
          <div className="stages-grid" aria-label="Pipeline stage progress">
            <StageCard
              title="Shipment lookup"
              stage={progress.stages.lookup_batch}
            />
            <StageCard
              title="Tracking history"
              stage={progress.stages.events_page}
            />
            <StageCard
              title="Address validation"
              stage={progress.stages.address_validate_batch}
            />
          </div>

          {/* 3. Retry & Error Banner */}
          {(progress.retry_summary.retrying_tasks > 0 ||
            progress.retry_summary.failed_tasks > 0) && (
            <div className="alert alert-warning retry-banner" role="status">
              <div>
                <strong>
                  {progress.retry_summary.retrying_tasks > 0
                    ? `${progress.retry_summary.retrying_tasks.toLocaleString()} task(s) waiting to retry`
                    : ""}
                  {progress.retry_summary.retrying_tasks > 0 &&
                  progress.retry_summary.failed_tasks > 0
                    ? " · "
                    : ""}
                  {progress.retry_summary.failed_tasks > 0
                    ? `${progress.retry_summary.failed_tasks.toLocaleString()} task(s) permanently failed`
                    : ""}
                </strong>
                {progress.retry_summary.next_retry_at && (
                  <span className="muted">
                    {" "}
                    · Next retry:{" "}
                    {formatTimestamp(progress.retry_summary.next_retry_at)}
                  </span>
                )}
                {progress.retry_summary.recent_errors.length > 0 && (
                  <div className="retry-errors-list">
                    Latest error: {progress.retry_summary.recent_errors[0]}
                  </div>
                )}
              </div>
            </div>
          )}

          {/* 4. Collapsible Task Activity Table */}
          <div className="card task-activity-card">
            <div className="task-activity-header">
              <button
                type="button"
                className="btn btn-secondary btn-sm"
                aria-expanded={activityOpen}
                onClick={() => setActivityOpen((prev) => !prev)}
              >
                {activityOpen ? "Hide Task Activity" : "Show Task Activity"} (
                {tasksTotal.toLocaleString()})
              </button>
              {progress.last_activity_at && (
                <span className="muted">
                  Last task activity:{" "}
                  {formatTimestamp(progress.last_activity_at)}
                </span>
              )}
            </div>

            {activityOpen && (
              <div className="task-activity-body">
                <div className="task-filters">
                  <label className="filter-label">
                    Task Type:
                    <select
                      aria-label="Filter by task type"
                      value={taskTypeFilter}
                      onChange={(e) => {
                        setTaskTypeFilter(e.target.value as TaskType | "all");
                        setTasksOffset(0);
                      }}
                    >
                      <option value="all">All types</option>
                      <option value="lookup_batch">Shipment lookup</option>
                      <option value="events_page">Tracking history</option>
                      <option value="address_validate_batch">
                        Address validation
                      </option>
                    </select>
                  </label>
                  <label className="filter-label">
                    Status:
                    <select
                      aria-label="Filter by task status"
                      value={taskStatusFilter}
                      onChange={(e) => {
                        setTaskStatusFilter(
                          e.target.value as TaskStatus | "all"
                        );
                        setTasksOffset(0);
                      }}
                    >
                      <option value="all">All statuses</option>
                      <option value="queued">Queued</option>
                      <option value="running">Running</option>
                      <option value="retry_wait">Retry Wait</option>
                      <option value="completed">Completed</option>
                      <option value="failed">Failed</option>
                    </select>
                  </label>
                </div>

                {progress.recent_tasks.length === 0 ? (
                  <p className="muted empty-tasks">
                    No tasks match the selected filters.
                  </p>
                ) : (
                  <div className="table-wrap">
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>Task ID</th>
                          <th>Task Type</th>
                          <th>Status</th>
                          <th>Attempts</th>
                          <th>Last Error</th>
                          <th>Next Retry</th>
                          <th>Last Updated</th>
                        </tr>
                      </thead>
                      <tbody>
                        {progress.recent_tasks.map((task) => (
                          <tr key={task.id}>
                            <td>
                              <code className="mono-id">
                                {task.id.slice(0, 8)}
                              </code>
                            </td>
                            <td>{formatTaskTypeLabel(task.task_type)}</td>
                            <td>
                              <TaskStatusBadge status={task.status} />
                            </td>
                            <td>{task.attempt_count}</td>
                            <td className="error-cell">
                              {task.last_error || "—"}
                            </td>
                            <td>
                              {task.status === "retry_wait"
                                ? formatTimestamp(task.available_at)
                                : "—"}
                            </td>
                            <td>{formatTimestamp(task.updated_at)}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}

                {tasksTotal > TASKS_PAGE_SIZE && (
                  <div className="pagination">
                    <span className="muted">
                      Showing {tasksOffset + 1}–
                      {Math.min(tasksOffset + TASKS_PAGE_SIZE, tasksTotal)} of{" "}
                      {tasksTotal.toLocaleString()} tasks
                    </span>
                    <div className="pagination-actions">
                      <button
                        type="button"
                        className="btn btn-secondary btn-sm"
                        disabled={!hasPrevTasks}
                        onClick={() =>
                          setTasksOffset((prev) =>
                            Math.max(0, prev - TASKS_PAGE_SIZE)
                          )
                        }
                      >
                        Previous
                      </button>
                      <button
                        type="button"
                        className="btn btn-secondary btn-sm"
                        disabled={!hasNextTasks}
                        onClick={() =>
                          setTasksOffset((prev) => prev + TASKS_PAGE_SIZE)
                        }
                      >
                        Next
                      </button>
                    </div>
                  </div>
                )}
              </div>
            )}
          </div>
        </>
      )}
    </section>
  );
}
