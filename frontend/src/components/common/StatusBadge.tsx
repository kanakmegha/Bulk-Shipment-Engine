import type { JobState, ParseStatus, ProcessingStatus } from "../../types/job";

const VALIDATION_LABELS: Record<ParseStatus, string> = {
  valid: "Valid",
  duplicate: "Duplicate",
  invalid: "Invalid",
};

const ENRICHMENT_LABELS: Record<ProcessingStatus, string> = {
  pending: "Pending",
  processing: "Processing",
  ok: "Successful",
  not_found: "Not found",
  failed: "Failed",
};

const JOB_STATE_LABELS: Record<JobState, string> = {
  queued: "Queued",
  running: "Running",
  paused: "Paused",
  done: "Done",
  failed: "Failed",
  cancelled: "Cancelled",
};

export function ValidationStatusBadge({
  status,
  title,
}: {
  status: ParseStatus;
  title?: string;
}) {
  return (
    <span className={`badge badge-validation-${status}`} title={title}>
      {VALIDATION_LABELS[status]}
    </span>
  );
}

export function EnrichmentStatusBadge({
  status,
}: {
  status: ProcessingStatus;
}) {
  return (
    <span className={`badge badge-enrichment-${status}`}>
      {ENRICHMENT_LABELS[status]}
    </span>
  );
}

export function JobStateBadge({ state }: { state: JobState }) {
  return (
    <span className={`badge badge-job-${state}`}>
      {JOB_STATE_LABELS[state] ?? state}
    </span>
  );
}

export function formatErrorReason(error: string | null): string {
  if (!error) return "—";
  if (error === "invalid_format") return "Invalid tracking number format";
  if (error === "empty_tracking_number") return "Tracking number is empty";
  return error;
}

export function formatTimestamp(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toLocaleString(undefined, {
    year: "numeric",
    month: "short",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  });
}

export function shortenId(id: string): string {
  return id.length > 8 ? `${id.slice(0, 8)}…` : id;
}
