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
