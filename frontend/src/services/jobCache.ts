import type {
  JobProgressResponse,
  JobResponse,
  JobRowsPageResponse,
} from "../types/job";

const STORAGE_PREFIX = "bse:job-snapshot:v1:";
const JOBS_LIST_KEY = "bse:jobs-list:v1";

export interface CachedJobSnapshot {
  jobId: string;
  job: JobResponse | null;
  jobUpdatedAt: string | null;
  rowsPage: JobRowsPageResponse | null;
  rowsFilterKey: string | null;
  rowsUpdatedAt: string | null;
  progress: JobProgressResponse | null;
  progressUpdatedAt: string | null;
}

export interface CachedJobsListSnapshot {
  jobs: JobResponse[];
  updatedAt: string;
}

export interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
  readonly length?: number;
  key?(index: number): string | null;
}

function getDefaultStorage(): StorageLike | null {
  try {
    if (typeof window !== "undefined" && window.localStorage) {
      return window.localStorage;
    }
  } catch {
    // Storage access may be blocked in restricted browser contexts.
  }
  return null;
}

export function cacheKeyForJob(jobId: string): string {
  return `${STORAGE_PREFIX}${jobId}`;
}

export function loadJobSnapshot(
  jobId: string,
  storage: StorageLike | null = getDefaultStorage()
): CachedJobSnapshot | null {
  if (!storage || !jobId) return null;
  try {
    const raw = storage.getItem(cacheKeyForJob(jobId));
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<CachedJobSnapshot>;
    if (!parsed || parsed.jobId !== jobId) return null;
    return {
      jobId,
      job: parsed.job ?? null,
      jobUpdatedAt: parsed.jobUpdatedAt ?? null,
      rowsPage: parsed.rowsPage ?? null,
      rowsFilterKey: parsed.rowsFilterKey ?? null,
      rowsUpdatedAt: parsed.rowsUpdatedAt ?? null,
      progress: parsed.progress ?? null,
      progressUpdatedAt: parsed.progressUpdatedAt ?? null,
    };
  } catch {
    return null;
  }
}

function writeSnapshot(
  snapshot: CachedJobSnapshot,
  storage: StorageLike | null = getDefaultStorage()
): void {
  if (!storage) return;
  try {
    storage.setItem(cacheKeyForJob(snapshot.jobId), JSON.stringify(snapshot));
  } catch {
    // Ignore quota or serialization errors without disrupting UI state.
  }
}

function getOrEmpty(
  jobId: string,
  storage: StorageLike | null
): CachedJobSnapshot {
  return (
    loadJobSnapshot(jobId, storage) ?? {
      jobId,
      job: null,
      jobUpdatedAt: null,
      rowsPage: null,
      rowsFilterKey: null,
      rowsUpdatedAt: null,
      progress: null,
      progressUpdatedAt: null,
    }
  );
}

export function saveJobDetailsSnapshot(
  jobId: string,
  job: JobResponse,
  nowIso: string = new Date().toISOString(),
  storage: StorageLike | null = getDefaultStorage()
): CachedJobSnapshot {
  const next: CachedJobSnapshot = {
    ...getOrEmpty(jobId, storage),
    job,
    jobUpdatedAt: nowIso,
  };
  writeSnapshot(next, storage);
  return next;
}

export function saveJobRowsSnapshot(
  jobId: string,
  rowsPage: JobRowsPageResponse,
  rowsFilterKey: string,
  nowIso: string = new Date().toISOString(),
  storage: StorageLike | null = getDefaultStorage()
): CachedJobSnapshot {
  const next: CachedJobSnapshot = {
    ...getOrEmpty(jobId, storage),
    rowsPage,
    rowsFilterKey,
    rowsUpdatedAt: nowIso,
  };
  writeSnapshot(next, storage);
  return next;
}

export function saveJobProgressSnapshot(
  jobId: string,
  progress: JobProgressResponse,
  nowIso: string = new Date().toISOString(),
  storage: StorageLike | null = getDefaultStorage()
): CachedJobSnapshot {
  const next: CachedJobSnapshot = {
    ...getOrEmpty(jobId, storage),
    progress,
    progressUpdatedAt: nowIso,
  };
  writeSnapshot(next, storage);
  return next;
}

export function removeJobSnapshot(
  jobId: string,
  storage: StorageLike | null = getDefaultStorage()
): void {
  if (!storage || !jobId) return;
  try {
    storage.removeItem(cacheKeyForJob(jobId));
  } catch {
    // Ignore storage removal errors without disrupting UI state.
  }
}

export function listCachedJobIds(
  storage: StorageLike | null = getDefaultStorage()
): string[] {
  if (!storage || typeof storage.length !== "number" || typeof storage.key !== "function") {
    return [];
  }
  const ids: string[] = [];
  try {
    for (let i = 0; i < storage.length; i += 1) {
      const k = storage.key(i);
      if (k && k.startsWith(STORAGE_PREFIX)) {
        const jobId = k.slice(STORAGE_PREFIX.length);
        if (jobId) ids.push(jobId);
      }
    }
  } catch {
    // Ignore storage iteration errors.
  }
  return ids;
}

export function reconcileCachedJobsWithList(
  authoritativeJobs: Pick<JobResponse, "id">[],
  storage: StorageLike | null = getDefaultStorage()
): string[] {
  if (!storage) return [];
  const activeIds = new Set(authoritativeJobs.map((j) => j.id));
  const cachedIds = listCachedJobIds(storage);
  const removed: string[] = [];
  for (const jobId of cachedIds) {
    if (!activeIds.has(jobId)) {
      removeJobSnapshot(jobId, storage);
      removed.push(jobId);
    }
  }
  return removed;
}

export function loadJobsListSnapshot(
  storage: StorageLike | null = getDefaultStorage()
): CachedJobsListSnapshot | null {
  if (!storage) return null;
  try {
    const raw = storage.getItem(JOBS_LIST_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<CachedJobsListSnapshot>;
    if (!parsed || !Array.isArray(parsed.jobs) || typeof parsed.updatedAt !== "string") {
      return null;
    }
    return {
      jobs: parsed.jobs,
      updatedAt: parsed.updatedAt,
    };
  } catch {
    return null;
  }
}

export function saveJobsListSnapshot(
  jobs: JobResponse[],
  nowIso: string = new Date().toISOString(),
  storage: StorageLike | null = getDefaultStorage()
): CachedJobsListSnapshot {
  const snapshot: CachedJobsListSnapshot = { jobs, updatedAt: nowIso };
  if (storage) {
    try {
      storage.setItem(JOBS_LIST_KEY, JSON.stringify(snapshot));
    } catch {
      // Ignore quota or serialization errors.
    }
  }
  return snapshot;
}
