import { useRef, useState, type DragEvent } from "react";
import { uploadJobCsv } from "../services/jobs";
import type { JobResponse } from "../types/job";
import { JobStateBadge } from "../components/common/StatusBadge";

interface UploadPageProps {
  onNavigate: (path: string) => void;
  onJobCreated: () => void;
}

function formatFileSize(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

export function UploadPage({ onNavigate, onJobCreated }: UploadPageProps) {
  const inputRef = useRef<HTMLInputElement | null>(null);
  const [selectedFile, setSelectedFile] = useState<File | null>(null);
  const [isDragging, setIsDragging] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [createdJob, setCreatedJob] = useState<JobResponse | null>(null);

  const handleSelectFile = (file: File | null) => {
    setError(null);
    setCreatedJob(null);
    setSelectedFile(file);
  };

  const handleDrop = (e: DragEvent<HTMLDivElement>) => {
    e.preventDefault();
    setIsDragging(false);
    const file = e.dataTransfer.files?.[0] ?? null;
    if (file) {
      handleSelectFile(file);
    }
  };

  const handleUpload = async () => {
    if (!selectedFile) return;
    setUploading(true);
    setError(null);
    try {
      const job = await uploadJobCsv(selectedFile);
      setCreatedJob(job);
      setSelectedFile(null);
      if (inputRef.current) {
        inputRef.current.value = "";
      }
      onJobCreated();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Upload failed.");
    } finally {
      setUploading(false);
    }
  };

  return (
    <div className="page">
      <div className="page-header">
        <div>
          <h1>Upload CSV</h1>
          <p className="page-subtitle">
            Upload a shipment CSV file to validate tracking numbers and create a
            new job.
          </p>
        </div>
        <button
          type="button"
          className="btn btn-secondary"
          onClick={() => onNavigate("/")}
        >
          Back to Jobs
        </button>
      </div>

      <section className="panel upload-panel">
        <div
          className={`dropzone ${isDragging ? "dropzone-active" : ""}`}
          onDragOver={(e) => {
            e.preventDefault();
            setIsDragging(true);
          }}
          onDragLeave={() => setIsDragging(false)}
          onDrop={handleDrop}
        >
          <input
            ref={inputRef}
            type="file"
            accept=".csv,text/csv"
            className="visually-hidden"
            id="csv-file-input"
            onChange={(e) => handleSelectFile(e.target.files?.[0] ?? null)}
          />
          <p className="dropzone-title">
            Drag and drop a CSV file here, or browse from your computer
          </p>
          <p className="dropzone-hint">
            Required column: <code>tracking_number</code>. Optional column:{" "}
            <code>order_id</code>. UTF-8 (with or without BOM) supported.
          </p>
          <button
            type="button"
            className="btn btn-secondary"
            onClick={() => inputRef.current?.click()}
            disabled={uploading}
          >
            Browse files
          </button>
        </div>

        {selectedFile && (
          <div className="selected-file-bar">
            <div>
              <div className="font-medium">{selectedFile.name}</div>
              <div className="text-muted text-sm">
                {formatFileSize(selectedFile.size)}
              </div>
            </div>
            <div className="header-actions">
              <button
                type="button"
                className="btn btn-secondary btn-sm"
                onClick={() => handleSelectFile(null)}
                disabled={uploading}
              >
                Remove
              </button>
              <button
                type="button"
                className="btn btn-primary"
                onClick={() => void handleUpload()}
                disabled={uploading}
              >
                {uploading ? "Uploading..." : "Upload & Create Job"}
              </button>
            </div>
          </div>
        )}

        {error && (
          <div className="alert alert-error" role="alert">
            <span>{error}</span>
          </div>
        )}

        {createdJob && (
          <div className="alert alert-success" role="status">
            <div className="success-summary">
              <div className="success-header">
                <strong>Job created successfully</strong>
                <JobStateBadge state={createdJob.state} />
              </div>
              <p className="text-sm">
                Job ID: <code className="mono-id">{createdJob.id}</code> (
                {createdJob.filename})
              </p>
              <div className="inline-stats">
                <span>Total rows: {createdJob.total_rows}</span>
                <span>Unique shipments: {createdJob.unique_shipments}</span>
                <span>Processed: {createdJob.processed_rows}</span>
                <span>Failed: {createdJob.failed_rows}</span>
              </div>
              <div>
                <button
                  type="button"
                  className="btn btn-primary btn-sm"
                  onClick={() => onNavigate(`/jobs/${createdJob.id}`)}
                >
                  Open Job Details
                </button>
              </div>
            </div>
          </div>
        )}
      </section>
    </div>
  );
}
