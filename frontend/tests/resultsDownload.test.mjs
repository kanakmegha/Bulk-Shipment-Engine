import test from "node:test";
import assert from "node:assert/strict";

// Mirrors getResultsDownloadState() in frontend/src/pages/JobDetailsPage.tsx
function getResultsDownloadState(job) {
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
  return {
    canDownload: false,
    isPartial: false,
    label: "Download Results CSV",
    filenameSuffix: "results.csv",
    disabledReason: "Download is available after processing completes.",
  };
}

test("1. Running job cannot use the standard download action", () => {
  const dl = getResultsDownloadState({ state: "running", processed_rows: 50, total_rows: 100 });
  assert.equal(dl.canDownload, false);
  assert.equal(dl.isPartial, false);
});

test("2. Queued and cancelling jobs cannot download", () => {
  assert.equal(
    getResultsDownloadState({ state: "queued", processed_rows: 0, total_rows: 100 }).canDownload,
    false
  );
  assert.equal(
    getResultsDownloadState({ state: "cancelling", processed_rows: 10, total_rows: 100 }).canDownload,
    false
  );
});

test("3. Completed (done) job enables standard Download Results CSV", () => {
  const dl = getResultsDownloadState({ state: "done", processed_rows: 100, total_rows: 100 });
  assert.equal(dl.canDownload, true);
  assert.equal(dl.isPartial, false);
  assert.equal(dl.label, "Download Results CSV");
  assert.equal(dl.filenameSuffix, "results.csv");
});

test("4. Failed job offers partial download only when processed_rows > 0", () => {
  const noRows = getResultsDownloadState({ state: "failed", processed_rows: 0, total_rows: 100 });
  assert.equal(noRows.canDownload, false);

  const partial = getResultsDownloadState({ state: "failed", processed_rows: 42, total_rows: 100 });
  assert.equal(partial.canDownload, true);
  assert.equal(partial.isPartial, true);
  assert.equal(partial.label, "Download Partial Results CSV");
  assert.equal(partial.filenameSuffix, "partial-results.csv");
});

test("5. Cancelled job offers partial download only when processed_rows > 0", () => {
  const noRows = getResultsDownloadState({ state: "cancelled", processed_rows: 0, total_rows: 100 });
  assert.equal(noRows.canDownload, false);

  const partial = getResultsDownloadState({ state: "cancelled", processed_rows: 15, total_rows: 100 });
  assert.equal(partial.canDownload, true);
  assert.equal(partial.isPartial, true);
  assert.equal(partial.label, "Download Partial Results CSV");
});

test("6. Button transitions from disabled to enabled when job moves from running to done", () => {
  let job = { state: "running", processed_rows: 80, total_rows: 100 };
  assert.equal(getResultsDownloadState(job).canDownload, false);

  // Live poll update transitions job to done
  job = { ...job, state: "done", processed_rows: 100 };
  const after = getResultsDownloadState(job);
  assert.equal(after.canDownload, true);
  assert.equal(after.isPartial, false);
  assert.equal(after.label, "Download Results CSV");
});
