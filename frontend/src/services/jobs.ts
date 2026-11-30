import { apiRequest } from "./api";
import type {
  JobResponse,
  JobRowsPageResponse,
  ParseStatus,
  ProcessingStatus,
} from "../types/job";

export interface GetJobRowsParams {
  limit?: number;
  offset?: number;
  parseStatus?: ParseStatus | null;
  processingStatus?: ProcessingStatus | null;
}

export async function listJobs(
  limit = 50,
  offset = 0
): Promise<JobResponse[]> {
  const params = new URLSearchParams({
    limit: String(limit),
    offset: String(offset),
  });
  return apiRequest<JobResponse[]>(`/jobs?${params.toString()}`);
}

export async function uploadJobCsv(file: File): Promise<JobResponse> {
  const formData = new FormData();
  formData.append("file", file);
  // Do not set Content-Type manually so the browser includes the multipart boundary.
  return apiRequest<JobResponse>("/jobs", {
    method: "POST",
    body: formData,
  });
}

export async function getJob(jobId: string): Promise<JobResponse> {
  return apiRequest<JobResponse>(`/jobs/${encodeURIComponent(jobId)}`);
}

export async function getJobRows(
  jobId: string,
  params: GetJobRowsParams = {}
): Promise<JobRowsPageResponse> {
  const search = new URLSearchParams();
  if (params.limit !== undefined) {
    search.set("limit", String(params.limit));
  }
  if (params.offset !== undefined) {
    search.set("offset", String(params.offset));
  }
  if (params.parseStatus) {
    search.set("parse_status", params.parseStatus);
  }
  if (params.processingStatus) {
    search.set("processing_status", params.processingStatus);
  }
  const query = search.toString();
  const suffix = query ? `?${query}` : "";
  return apiRequest<JobRowsPageResponse>(
    `/api/v1/jobs/${encodeURIComponent(jobId)}/rows${suffix}`
  );
}
