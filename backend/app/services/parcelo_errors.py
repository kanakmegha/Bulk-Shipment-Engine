"""Typed exception hierarchy for Parcelo HTTP client errors."""

from __future__ import annotations

from app.schemas.parcelo import RateLimitHeaders, RequestLogRecord


class ParceloError(Exception):
    """Base exception for all Parcelo transport, HTTP, and schema errors.

    Exposes structured metadata so higher-level coordinators (Phase 6) can make
    operation-aware retry and recovery decisions without automatic client retries.
    """

    def __init__(
        self,
        message: str,
        *,
        error_type: str,
        operation: str | None = None,
        http_status: int | None = None,
        upstream_error: str | None = None,
        retry_after: int | None = None,
        rate_limit: RateLimitHeaders | None = None,
        retry_candidate: bool = False,
        outcome_unknown: bool = False,
        log_record: RequestLogRecord | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.error_type = error_type
        self.operation = operation
        self.http_status = http_status
        self.upstream_error = upstream_error
        self.retry_after = retry_after
        self.rate_limit = rate_limit
        self.retry_candidate = retry_candidate
        self.outcome_unknown = outcome_unknown
        self.log_record = log_record


class ParceloClientError(ParceloError):
    """Non-retryable 4xx client/authentication error (e.g., 400, 401, other 403)."""


class ParceloKeyLockedError(ParceloError):
    """HTTP 403 key_locked due to repeated 429s; caller must honor retry_after."""


class ParceloNotFoundError(ParceloError):
    """HTTP 404 resource not found (e.g., shipment_not_found)."""


class ParceloCursorExpiredError(ParceloError):
    """HTTP 410 cursor_expired; caller must restart pagination from page 1."""


class ParceloRateLimitError(ParceloError):
    """HTTP 429 rate_limited; caller must honor retry_after and rate_limit headers."""


class ParceloConcurrencyError(ParceloError):
    """HTTP 503 too_many_concurrent; global 16-request limit reached."""


class ParceloServerError(ParceloError):
    """HTTP 500 or other 5xx / 503 service_unavailable errors."""


class ParceloTimeoutError(ParceloError):
    """HTTPX timeout error; upstream processing outcome is unknown."""


class ParceloConnectionError(ParceloError):
    """HTTPX connection or network error before response completion."""


class ParceloMalformedResponseError(ParceloError):
    """Corrupt/truncated JSON (including HTTP 200) or Pydantic validation failure.

    Upstream processing outcome is marked unknown because the server may have
    already processed the request before the response was corrupted.
    """
