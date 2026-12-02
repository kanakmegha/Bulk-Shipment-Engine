import test from "node:test";
import assert from "node:assert/strict";

const STORAGE_PREFIX = "bse:job-snapshot:v1:";
const JOBS_LIST_KEY = "bse:jobs-list:v1";

function createMemoryStorage() {
  const map = new Map();
  return {
    getItem: (k) => (map.has(k) ? map.get(k) : null),
    setItem: (k, v) => map.set(k, String(v)),
    removeItem: (k) => map.delete(k),
    get length() {
      return map.size;
    },
    key: (i) => Array.from(map.keys())[i] ?? null,
  };
}

function loadJobSnapshot(jobId, storage) {
  const raw = storage.getItem(`${STORAGE_PREFIX}${jobId}`);
  if (!raw) return null;
  const parsed = JSON.parse(raw);
  if (!parsed || parsed.jobId !== jobId) return null;
  return parsed;
}

function saveSnapshotPart(jobId, patch, storage) {
  const existing = loadJobSnapshot(jobId, storage) ?? {
    jobId,
    job: null,
    jobUpdatedAt: null,
    rowsPage: null,
    rowsFilterKey: null,
    rowsUpdatedAt: null,
    progress: null,
    progressUpdatedAt: null,
  };
  const next = { ...existing, ...patch };
  storage.setItem(`${STORAGE_PREFIX}${jobId}`, JSON.stringify(next));
  return next;
}

function createStaleWhileRevalidateStore(jobId, storage) {
  const cached = loadJobSnapshot(jobId, storage);
  let state = {
    job: cached?.job ?? null,
    rowsPage: cached?.rowsPage ?? null,
    progress: cached?.progress ?? null,
    connectionState: cached ? "stale" : "live",
    error: null,
    lastUpdatedAt:
      cached?.progressUpdatedAt ??
      cached?.jobUpdatedAt ??
      cached?.rowsUpdatedAt ??
      null,
  };

  async function fetchJob(fn, nowIso = "2026-12-01T02:00:00Z") {
    try {
      const data = await fn();
      saveSnapshotPart(jobId, { job: data, jobUpdatedAt: nowIso }, storage);
      state = {
        ...state,
        job: data,
        connectionState: "live",
        error: null,
        lastUpdatedAt: nowIso,
      };
    } catch (err) {
      state = {
        ...state,
        error: err.message,
        connectionState: state.job || state.progress || state.rowsPage ? "stale" : "error",
      };
    }
  }

  async function fetchRows(fn, filterKey = "all:0:25", nowIso = "2026-12-01T02:00:00Z") {
    try {
      const data = await fn();
      saveSnapshotPart(
        jobId,
        { rowsPage: data, rowsFilterKey: filterKey, rowsUpdatedAt: nowIso },
        storage
      );
      state = {
        ...state,
        rowsPage: data,
        connectionState: "live",
        error: null,
        lastUpdatedAt: nowIso,
      };
    } catch (err) {
      state = {
        ...state,
        error: err.message,
        connectionState: state.job || state.progress || state.rowsPage ? "stale" : "error",
      };
    }
  }

  async function fetchProgress(fn, nowIso = "2026-12-01T02:00:00Z") {
    try {
      const data = await fn();
      saveSnapshotPart(
        jobId,
        { progress: data, progressUpdatedAt: nowIso },
        storage
      );
      state = {
        ...state,
        progress: data,
        connectionState: "live",
        error: null,
        lastUpdatedAt: nowIso,
      };
    } catch (err) {
      state = {
        ...state,
        error: err.message,
        connectionState: state.job || state.progress || state.rowsPage ? "stale" : "error",
      };
    }
  }

  return { fetchJob, fetchRows, fetchProgress, getState: () => state };
}

test("1. Successful fetch stores a snapshot", async () => {
  const storage = createMemoryStorage();
  const store = createStaleWhileRevalidateStore("job-1", storage);
  await store.fetchJob(async () => ({ id: "job-1", total_rows: 10000, processed_rows: 203 }));
  const snap = loadJobSnapshot("job-1", storage);
  assert.equal(snap.job.total_rows, 10000);
  assert.equal(snap.job.processed_rows, 203);
});

test("2. API failure preserves existing job data", async () => {
  const storage = createMemoryStorage();
  const store = createStaleWhileRevalidateStore("job-1", storage);
  await store.fetchJob(async () => ({ id: "job-1", total_rows: 10000, processed_rows: 203 }));
  await store.fetchJob(async () => {
    throw new Error("Backend unavailable");
  });
  assert.equal(store.getState().job.total_rows, 10000);
  assert.equal(store.getState().job.processed_rows, 203);
  assert.equal(store.getState().connectionState, "stale");
});

test("3. API failure preserves input rows", async () => {
  const storage = createMemoryStorage();
  const store = createStaleWhileRevalidateStore("job-1", storage);
  await store.fetchRows(async () => ({
    job_id: "job-1",
    total: 10000,
    items: [{ id: "r1", raw_tracking_number: "PX100" }],
  }));
  await store.fetchRows(async () => {
    throw new Error("Backend unavailable");
  });
  assert.equal(store.getState().rowsPage.items.length, 1);
  assert.equal(store.getState().rowsPage.items[0].raw_tracking_number, "PX100");
});

test("4. API failure preserves progress and task counts", async () => {
  const storage = createMemoryStorage();
  const store = createStaleWhileRevalidateStore("job-1", storage);
  await store.fetchProgress(async () => ({
    job_id: "job-1",
    status: "running",
    processed_rows: 500,
    stages: { lookup_batch: { completed: 25, retry_wait: 333 } },
  }));
  await store.fetchProgress(async () => {
    throw new Error("Connection refused");
  });
  assert.equal(store.getState().progress.processed_rows, 500);
  assert.equal(store.getState().progress.stages.lookup_batch.completed, 25);
  assert.equal(store.getState().connectionState, "stale");
});

test("5. Cached data appears after browser refresh", async () => {
  const storage = createMemoryStorage();
  const beforeRefresh = createStaleWhileRevalidateStore("job-1", storage);
  await beforeRefresh.fetchJob(async () => ({ id: "job-1", total_rows: 10000, processed_rows: 203 }));
  await beforeRefresh.fetchProgress(async () => ({ job_id: "job-1", status: "running", processed_rows: 203 }));

  // Simulate browser refresh by creating a brand new store instance with the same storage.
  const afterRefresh = createStaleWhileRevalidateStore("job-1", storage);
  assert.equal(afterRefresh.getState().job.total_rows, 10000);
  assert.equal(afterRefresh.getState().progress.processed_rows, 203);
  assert.equal(afterRefresh.getState().connectionState, "stale");
});

test("6. Cache is isolated by job ID", async () => {
  const storage = createMemoryStorage();
  const storeA = createStaleWhileRevalidateStore("job-A", storage);
  const storeB = createStaleWhileRevalidateStore("job-B", storage);
  await storeA.fetchJob(async () => ({ id: "job-A", total_rows: 100 }));
  await storeB.fetchJob(async () => ({ id: "job-B", total_rows: 999 }));

  assert.equal(loadJobSnapshot("job-A", storage).job.total_rows, 100);
  assert.equal(loadJobSnapshot("job-B", storage).job.total_rows, 999);
  assert.equal(loadJobSnapshot("job-C", storage), null);
});

test("7. Backend recovery replaces cached data with fresh responses", async () => {
  const storage = createMemoryStorage();
  const store = createStaleWhileRevalidateStore("job-1", storage);
  await store.fetchProgress(
    async () => ({ job_id: "job-1", status: "running", processed_rows: 203 }),
    "2026-12-01T02:00:00Z"
  );
  await store.fetchProgress(async () => {
    throw new Error("Backend down");
  });
  assert.equal(store.getState().connectionState, "stale");

  // Backend recovers
  await store.fetchProgress(
    async () => ({ job_id: "job-1", status: "done", processed_rows: 10000 }),
    "2026-12-01T02:05:00Z"
  );
  assert.equal(store.getState().connectionState, "live");
  assert.equal(store.getState().progress.processed_rows, 10000);
  assert.equal(store.getState().lastUpdatedAt, "2026-12-01T02:05:00Z");
  assert.equal(loadJobSnapshot("job-1", storage).progress.processed_rows, 10000);
});

test("8. Failed responses never overwrite successful cached data", async () => {
  const storage = createMemoryStorage();
  const store = createStaleWhileRevalidateStore("job-1", storage);
  await store.fetchJob(
    async () => ({ id: "job-1", total_rows: 10000, processed_rows: 203 }),
    "2026-12-01T02:00:00Z"
  );
  await store.fetchJob(async () => {
    throw new Error("502 Bad Gateway");
  });
  const snap = loadJobSnapshot("job-1", storage);
  assert.equal(snap.job.processed_rows, 203);
  assert.equal(snap.jobUpdatedAt, "2026-12-01T02:00:00Z");
});

test("9. Initial load failure without cache displays an error", async () => {
  const storage = createMemoryStorage();
  const store = createStaleWhileRevalidateStore("job-new", storage);
  await store.fetchJob(async () => {
    throw new Error("Unable to reach the backend API.");
  });
  assert.equal(store.getState().connectionState, "error");
  assert.equal(store.getState().job, null);
  assert.match(store.getState().error, /Unable to reach/);
});

test("10. Stale state is clearly distinguished from live state", async () => {
  const storage = createMemoryStorage();
  const store = createStaleWhileRevalidateStore("job-1", storage);
  await store.fetchProgress(async () => ({ job_id: "job-1", status: "running", processed_rows: 50 }));
  assert.equal(store.getState().connectionState, "live");

  await store.fetchProgress(async () => {
    throw new Error("Network error");
  });
  assert.equal(store.getState().connectionState, "stale");
  assert.notEqual(store.getState().connectionState, "live");
});

// ---------------------------------------------------------------------------
// Deletion reconciliation, 404 invalidation, offline preservation & recovery
// ---------------------------------------------------------------------------

class ApiError extends Error {
  constructor(message, status) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

function removeJobSnapshot(jobId, storage) {
  storage.removeItem(`${STORAGE_PREFIX}${jobId}`);
}

function listCachedJobIds(storage) {
  const ids = [];
  for (let i = 0; i < storage.length; i += 1) {
    const k = storage.key(i);
    if (k && k.startsWith(STORAGE_PREFIX)) {
      ids.push(k.slice(STORAGE_PREFIX.length));
    }
  }
  return ids;
}

function reconcileCachedJobsWithList(authoritativeJobs, storage) {
  const activeIds = new Set(authoritativeJobs.map((j) => j.id));
  const removed = [];
  for (const jobId of listCachedJobIds(storage)) {
    if (!activeIds.has(jobId)) {
      removeJobSnapshot(jobId, storage);
      removed.push(jobId);
    }
  }
  return removed;
}

function loadJobsListSnapshot(storage) {
  const raw = storage.getItem(JOBS_LIST_KEY);
  return raw ? JSON.parse(raw) : null;
}

function saveJobsListSnapshot(jobs, nowIso, storage) {
  const snap = { jobs, updatedAt: nowIso };
  storage.setItem(JOBS_LIST_KEY, JSON.stringify(snap));
  return snap;
}

function createJobDetailsController(jobId, storage) {
  const cached = loadJobSnapshot(jobId, storage);
  let state = {
    job: cached?.job ?? null,
    jobNotFound: false,
    connectionState: cached?.job ? "stale" : "live",
    error: null,
  };

  async function loadJob(fn, nowIso = "2026-12-01T07:30:00Z") {
    try {
      const data = await fn();
      saveSnapshotPart(jobId, { job: data, jobUpdatedAt: nowIso }, storage);
      state = { job: data, jobNotFound: false, connectionState: "live", error: null };
    } catch (err) {
      if (err instanceof ApiError && err.status === 404) {
        removeJobSnapshot(jobId, storage);
        state = {
          job: null,
          jobNotFound: true,
          connectionState: "error",
          error: "Job no longer exists",
        };
      } else {
        state = {
          ...state,
          connectionState: state.job ? "stale" : "error",
          error: err.message,
        };
      }
    }
  }

  return { loadJob, getState: () => state };
}

test("11. Reconciling GET /jobs removes deleted job snapshots without clearing unrelated localStorage", () => {
  const storage = createMemoryStorage();
  storage.setItem("unrelated:user-pref", "dark");
  saveSnapshotPart("job-alive", { job: { id: "job-alive" } }, storage);
  saveSnapshotPart("job-deleted", { job: { id: "job-deleted" } }, storage);

  const removed = reconcileCachedJobsWithList([{ id: "job-alive" }], storage);
  assert.deepEqual(removed, ["job-deleted"]);
  assert.notEqual(loadJobSnapshot("job-alive", storage), null);
  assert.equal(loadJobSnapshot("job-deleted", storage), null);
  assert.equal(storage.getItem("unrelated:user-pref"), "dark");
});

test("12. Browser refresh after GET /jobs confirms deletion does not resurrect deleted jobs", () => {
  const storage = createMemoryStorage();
  saveSnapshotPart("job-deleted", { job: { id: "job-deleted" } }, storage);
  saveJobsListSnapshot([{ id: "job-deleted" }], "2026-12-01T07:00:00Z", storage);

  // Backend returns empty list (job was deleted)
  const backendJobs = [];
  saveJobsListSnapshot(backendJobs, "2026-12-01T07:30:00Z", storage);
  reconcileCachedJobsWithList(backendJobs, storage);

  // Simulate browser refresh
  assert.deepEqual(loadJobsListSnapshot(storage).jobs, []);
  assert.equal(loadJobSnapshot("job-deleted", storage), null);
});

test("13. Opening cached job detail when GET /jobs/{id} returns 404 clears cache and reports not found", async () => {
  const storage = createMemoryStorage();
  saveSnapshotPart("job-gone", { job: { id: "job-gone", filename: "old.csv" } }, storage);

  const ctrl = createJobDetailsController("job-gone", storage);
  assert.equal(ctrl.getState().job.id, "job-gone");

  await ctrl.loadJob(async () => {
    throw new ApiError("Job not found", 404);
  });

  assert.equal(ctrl.getState().jobNotFound, true);
  assert.equal(ctrl.getState().job, null);
  assert.equal(ctrl.getState().error, "Job no longer exists");
  assert.equal(loadJobSnapshot("job-gone", storage), null);

  // Browser refresh does not resurrect deleted job
  const afterRefresh = createJobDetailsController("job-gone", storage);
  assert.equal(afterRefresh.getState().job, null);
});

test("14. Backend unavailability (network error / 503) preserves cached data and does not treat job as deleted", async () => {
  const storage = createMemoryStorage();
  saveSnapshotPart("job-1", { job: { id: "job-1", filename: "keep.csv" } }, storage);

  const ctrl = createJobDetailsController("job-1", storage);
  await ctrl.loadJob(async () => {
    throw new ApiError("Unable to reach the backend API.", 0);
  });

  assert.equal(ctrl.getState().jobNotFound, false);
  assert.equal(ctrl.getState().connectionState, "stale");
  assert.equal(ctrl.getState().job.filename, "keep.csv");
  assert.notEqual(loadJobSnapshot("job-1", storage), null);

  // Backend recovers
  await ctrl.loadJob(async () => ({ id: "job-1", filename: "keep.csv", state: "done" }));
  assert.equal(ctrl.getState().connectionState, "live");
  assert.equal(ctrl.getState().job.state, "done");
});
