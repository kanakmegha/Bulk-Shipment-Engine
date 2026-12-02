export type ParseStatus = "valid" | "duplicate" | "invalid";

export type ProcessingStatus =
  | "pending"
  | "processing"
  | "ok"
  | "not_found"
  | "failed";

export type JobState =
  | "queued"
  | "running"
  | "paused"
  | "done"
  | "failed"
  | "cancelled";

export interface JobResponse {
  id: string;
  filename: string;
  state: JobState;
  status: JobState;
  total_rows: number;
  unique_shipments: number;
  processed_rows: number;
  successful_rows: number;
  not_found_rows: number;
  failed_rows: number;
  created_at: string;
  started_at: string | null;
  completed_at: string | null;
}

export interface JobRowResponse {
  id: string;
  row_index: number;
  raw_tracking_number: string;
  normalized_tracking_number: string | null;
  order_id: string | null;
  parse_status: ParseStatus;
  processing_status: ProcessingStatus;
  error: string | null;
  job_shipment_id: string | null;
}

export interface JobRowsPageResponse {
  job_id: string;
  total: number;
  limit: number;
  offset: number;
  items: JobRowResponse[];
}

export type TaskType =
  | "lookup_batch"
  | "events_page"
  | "address_validate_batch";

export type TaskStatus =
  | "queued"
  | "running"
  | "retry_wait"
  | "completed"
  | "failed";

export interface StageTaskCounts {
  queued: number;
  running: number;
  retry_wait: number;
  completed: number;
  failed: number;
  total: number;
  progress_percentage: number;
}

export interface PipelineStagesProgress {
  lookup_batch: StageTaskCounts;
  events_page: StageTaskCounts;
  address_validate_batch: StageTaskCounts;
}

export interface TaskActivityItem {
  id: string;
  task_type: TaskType;
  status: TaskStatus;
  attempt_count: number;
  last_error: string | null;
  available_at: string;
  updated_at: string;
}

export interface RetrySummary {
  retrying_tasks: number;
  failed_tasks: number;
  next_retry_at: string | null;
  recent_errors: string[];
}

export interface JobProgressResponse {
  job_id: string;
  status: JobState;
  state: JobState;
  total_rows: number;
  unique_shipments: number;
  processed_rows: number;
  successful_rows: number;
  not_found_rows: number;
  failed_rows: number;
  pending_rows: number;
  progress_percentage: number;
  stages: PipelineStagesProgress;
  retry_summary: RetrySummary;
  last_activity_at: string | null;
  tasks_total: number;
  tasks_limit: number;
  tasks_offset: number;
  recent_tasks: TaskActivityItem[];
}
