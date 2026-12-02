import test from "node:test";
import assert from "node:assert/strict";

// Mirror of pure helpers & polling state machine from EnrichmentProgressMonitor.tsx
const TERMINAL_STATES = new Set(["done", "failed", "cancelled"]);

function isTerminalJobState(state) {
  return TERMINAL_STATES.has(state);
}

function computeProgressPercentage(processed, total) {
  if (total <= 0) return 0;
  return Math.min(100, Math.max(0, Math.round((processed / total) * 10000) / 100));
}

const TASK_STATUS_BADGES = {
  queued: { label: "Queued", className: "badge-neutral" },
  running: { label: "Running", className: "badge-info" },
  retry_wait: { label: "Retry Wait", className: "badge-warning" },
  completed: { label: "Completed", className: "badge-success" },
  failed: { label: "Failed", className: "badge-danger" },
};

function createProgressPoller(fetchFn) {
  let inFlight = false;
  let latestStatus = null;
  let lastError = null;
  let latestData = null;

  async function pollOnce() {
    if (inFlight) return { skipped: true };
    if (latestStatus !== null && isTerminalJobState(latestStatus)) {
      return { stopped: true };
    }
    inFlight = true;
    try {
      const data = await fetchFn();
      latestData = data;
      latestStatus = data.status;
      lastError = null;
      return { data };
    } catch (err) {
      lastError = err instanceof Error ? err.message : String(err);
      return { error: lastError };
    } finally {
      inFlight = false;
    }
  }

  return {
    pollOnce,
    getState: () => ({ latestStatus, lastError, latestData, inFlight }),
  };
}

test("progress percentages are computed accurately", () => {
  assert.equal(computeProgressPercentage(0, 0), 0);
  assert.equal(computeProgressPercentage(203, 10000), 2.03);
  assert.equal(computeProgressPercentage(5000, 10000), 50);
  assert.equal(computeProgressPercentage(10000, 10000), 100);
  assert.equal(computeProgressPercentage(12000, 10000), 100);
});

test("task statuses map to distinct visual states", () => {
  assert.equal(TASK_STATUS_BADGES.queued.className, "badge-neutral");
  assert.equal(TASK_STATUS_BADGES.running.className, "badge-info");
  assert.equal(TASK_STATUS_BADGES.retry_wait.className, "badge-warning");
  assert.equal(TASK_STATUS_BADGES.completed.className, "badge-success");
  assert.equal(TASK_STATUS_BADGES.failed.className, "badge-danger");
});

test("polling refreshes data and stops after terminal job status", async () => {
  const responses = [
    { status: "queued", processed_rows: 0, total_rows: 10 },
    { status: "running", processed_rows: 5, total_rows: 10 },
    { status: "done", processed_rows: 10, total_rows: 10 },
  ];
  let calls = 0;
  const poller = createProgressPoller(async () => responses[calls++]);

  await poller.pollOnce();
  assert.equal(poller.getState().latestStatus, "queued");
  await poller.pollOnce();
  assert.equal(poller.getState().latestStatus, "running");
  await poller.pollOnce();
  assert.equal(poller.getState().latestStatus, "done");

  // Subsequent poll must stop without calling fetchFn again.
  const res = await poller.pollOnce();
  assert.equal(res.stopped, true);
  assert.equal(calls, 3);
});

test("API errors are handled without crashing and recover on next poll", async () => {
  let calls = 0;
  const poller = createProgressPoller(async () => {
    calls++;
    if (calls === 1) throw new Error("Network timeout");
    return { status: "running", processed_rows: 3, total_rows: 10 };
  });

  const r1 = await poller.pollOnce();
  assert.equal(r1.error, "Network timeout");
  assert.equal(poller.getState().lastError, "Network timeout");

  const r2 = await poller.pollOnce();
  assert.equal(r2.data.processed_rows, 3);
  assert.equal(poller.getState().lastError, null);
});

test("overlapping polling requests are prevented while in-flight", async () => {
  let resolveFirst;
  let calls = 0;
  const poller = createProgressPoller(
    () =>
      new Promise((resolve) => {
        calls++;
        resolveFirst = resolve;
      })
  );

  const p1 = poller.pollOnce();
  const p2 = poller.pollOnce();
  const r2 = await p2;
  assert.equal(r2.skipped, true);
  assert.equal(calls, 1);

  resolveFirst({ status: "running", processed_rows: 1, total_rows: 10 });
  const r1 = await p1;
  assert.equal(r1.data.processed_rows, 1);
});
