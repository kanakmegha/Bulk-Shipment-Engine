"""Asynchronous HTTPX client for the Parcelo API (Phase 5A).

Preserves the Phase 1 ``check_parcelo_health()`` helper and provides a reusable
``ParceloClient`` with typed Pydantic responses, structured error classification,
and failure-safe request logging. Performs strictly one HTTP attempt per call
(no automatic retries).
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Generic, TypeVar

import httpx
from pydantic import BaseModel, ValidationError

from app.core.config import get_settings
from app.schemas.parcelo import (
    AddressValidateResponse,
    BatchLookupResponse,
    EventsPageResponse,
    ParceloAddress,
    RateLimitHeaders,
    RequestLogRecord,
)
from app.services.parcelo_errors import (
    ParceloClientError,
    ParceloConcurrencyError,
    ParceloConnectionError,
    ParceloCursorExpiredError,
    ParceloError,
    ParceloKeyLockedError,
    ParceloMalformedResponseError,
    ParceloNotFoundError,
    ParceloRateLimitError,
    ParceloServerError,
    ParceloTimeoutError,
)

logger = logging.getLogger(__name__)

T = TypeVar("T", bound=BaseModel)
LogHook = Callable[[RequestLogRecord], None]


@dataclass(frozen=True, slots=True)
class ParceloResponse(Generic[T]):
    """Typed successful response returned by ``ParceloClient``."""

    data: T
    http_status: int
    duration_ms: int
    rate_limit: RateLimitHeaders
    log_record: RequestLogRecord


def _parse_int_header(headers: httpx.Headers, name: str) -> int | None:
    raw = headers.get(name)
    if raw is None:
        return None
    try:
        return int(raw.strip())
    except ValueError:
        return None


def _extract_rate_limit_headers(headers: httpx.Headers) -> RateLimitHeaders:
    return RateLimitHeaders(
        limit=_parse_int_header(headers, "X-RateLimit-Limit"),
        remaining=_parse_int_header(headers, "X-RateLimit-Remaining"),
        reset=_parse_int_header(headers, "X-RateLimit-Reset"),
        retry_after=_parse_int_header(headers, "Retry-After"),
    )


def _extract_upstream_error(response: httpx.Response) -> str | None:
    try:
        payload = response.json()
        if isinstance(payload, dict) and isinstance(payload.get("error"), str):
            return payload["error"]
    except (ValueError, TypeError):
        pass
    return None


async def check_parcelo_health() -> bool:
    """Check whether the Parcelo mock service responds cleanly on GET /health.

    Never calls /__stats or /__reset.
    """
    settings = get_settings()
    url = f"{settings.parcelo_base_url.rstrip('/')}/health"
    try:
        async with httpx.AsyncClient(timeout=settings.parcelo_timeout_seconds) as client:
            response = await client.get(url)
            return response.status_code == 200
    except httpx.HTTPError:
        return False


class ParceloClient:
    """Reusable asynchronous HTTPX client for Parcelo ``/v1`` endpoints."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        api_key: str | None = None,
        timeout: httpx.Timeout | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        log_hook: LogHook | None = None,
    ) -> None:
        settings = get_settings()
        self.base_url = (base_url or settings.parcelo_base_url).rstrip("/")
        self._api_key = api_key if api_key is not None else settings.parcelo_api_key
        self.timeout = timeout or httpx.Timeout(
            connect=settings.parcelo_connect_timeout,
            read=settings.parcelo_read_timeout,
            write=settings.parcelo_write_timeout,
            pool=settings.parcelo_pool_timeout,
        )
        self._log_hook = log_hook
        self._client = httpx.AsyncClient(
            base_url=self.base_url,
            headers={"X-Api-Key": self._api_key},
            timeout=self.timeout,
            transport=transport,
        )

    @property
    def is_closed(self) -> bool:
        return self._client.is_closed

    async def aclose(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> ParceloClient:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    def _emit_log(self, record: RequestLogRecord) -> None:
        """Emit sanitized log metadata without ever masking HTTP results or errors."""
        if record.error_type is None:
            logger.info(
                "Parcelo request succeeded endpoint=%s status=%s duration_ms=%s attempt=%s",
                record.endpoint,
                record.http_status,
                record.duration_ms,
                record.attempt_number,
            )
        else:
            logger.warning(
                "Parcelo request failed endpoint=%s status=%s error_type=%s duration_ms=%s attempt=%s",
                record.endpoint,
                record.http_status,
                record.error_type,
                record.duration_ms,
                record.attempt_number,
            )

        if self._log_hook is not None:
            try:
                self._log_hook(record)
            except Exception:
                logger.exception(
                    "Parcelo request log_hook failed for endpoint=%s", record.endpoint
                )

    def _classify_http_error(
        self,
        response: httpx.Response,
        *,
        operation: str,
        endpoint: str,
        attempt_number: int,
        duration_ms: int,
        request_timestamp: datetime,
        task_id: uuid.UUID | None,
    ) -> ParceloError:
        status_code = response.status_code
        rate_limit = _extract_rate_limit_headers(response.headers)
        upstream_error = _extract_upstream_error(response)

        def _make(
            cls: type[ParceloError],
            error_type: str,
            message: str,
            *,
            retry_candidate: bool,
            outcome_unknown: bool = False,
        ) -> ParceloError:
            record = RequestLogRecord(
                endpoint=endpoint,
                attempt_number=attempt_number,
                http_status=status_code,
                duration_ms=duration_ms,
                request_timestamp=request_timestamp,
                error_type=error_type,
                error_message=message,
                task_id=task_id,
            )
            self._emit_log(record)
            return cls(
                message,
                error_type=error_type,
                operation=operation,
                http_status=status_code,
                upstream_error=upstream_error,
                retry_after=rate_limit.retry_after,
                rate_limit=rate_limit,
                retry_candidate=retry_candidate,
                outcome_unknown=outcome_unknown,
                log_record=record,
            )

        if status_code == 400:
            return _make(
                ParceloClientError,
                "bad_request",
                upstream_error or "Bad request",
                retry_candidate=False,
            )
        if status_code == 401:
            return _make(
                ParceloClientError,
                "invalid_api_key",
                upstream_error or "Unauthorized",
                retry_candidate=False,
            )
        if status_code == 403:
            if upstream_error == "key_locked":
                return _make(
                    ParceloKeyLockedError,
                    "key_locked",
                    "API key locked due to repeated rate limits",
                    retry_candidate=True,
                )
            return _make(
                ParceloClientError,
                upstream_error or "forbidden",
                upstream_error or "Forbidden",
                retry_candidate=False,
            )
        if status_code == 404:
            return _make(
                ParceloNotFoundError,
                upstream_error or "not_found",
                upstream_error or "Resource not found",
                retry_candidate=False,
            )
        if status_code == 410:
            return _make(
                ParceloCursorExpiredError,
                upstream_error or "cursor_expired",
                upstream_error or "Event cursor expired",
                retry_candidate=True,
            )
        if status_code == 429:
            return _make(
                ParceloRateLimitError,
                upstream_error or "rate_limited",
                upstream_error or "Rate limit exceeded",
                retry_candidate=True,
            )
        if status_code == 503:
            if upstream_error == "too_many_concurrent":
                return _make(
                    ParceloConcurrencyError,
                    "too_many_concurrent",
                    "Global concurrency limit exceeded",
                    retry_candidate=True,
                )
            return _make(
                ParceloServerError,
                upstream_error or "service_unavailable",
                upstream_error or "Service unavailable",
                retry_candidate=True,
            )
        if status_code >= 500:
            return _make(
                ParceloServerError,
                upstream_error or "internal_error",
                upstream_error or f"Server error ({status_code})",
                retry_candidate=True,
            )
        return _make(
            ParceloClientError,
            upstream_error or f"http_{status_code}",
            upstream_error or f"Unexpected HTTP status {status_code}",
            retry_candidate=False,
        )

    async def _request(
        self,
        method: str,
        endpoint: str,
        response_model: type[T],
        *,
        operation: str,
        params: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
        task_id: uuid.UUID | None = None,
        attempt_number: int = 1,
    ) -> ParceloResponse[T]:
        request_ts = datetime.now(timezone.utc)
        started = time.perf_counter()
        trace_times: dict[str, float] = {}

        async def _trace(event_name: str, info: dict[str, Any]) -> None:
            trace_times[event_name] = time.perf_counter()

        try:
            response = await self._client.request(
                method,
                endpoint,
                params=params,
                json=json_body,
                extensions={"trace": _trace},
            )
        except httpx.TimeoutException as exc:
            duration_ms = int((time.perf_counter() - started) * 1000)
            record = RequestLogRecord(
                endpoint=endpoint,
                attempt_number=attempt_number,
                http_status=None,
                duration_ms=duration_ms,
                request_timestamp=request_ts,
                error_type="timeout",
                error_message=str(exc) or "Request timed out",
                task_id=task_id,
            )
            self._emit_log(record)
            raise ParceloTimeoutError(
                record.error_message or "Request timed out",
                error_type="timeout",
                operation=operation,
                retry_candidate=True,
                outcome_unknown=True,
                log_record=record,
            ) from exc
        except httpx.HTTPError as exc:
            duration_ms = int((time.perf_counter() - started) * 1000)
            record = RequestLogRecord(
                endpoint=endpoint,
                attempt_number=attempt_number,
                http_status=None,
                duration_ms=duration_ms,
                request_timestamp=request_ts,
                error_type="connection_error",
                error_message=str(exc) or "Connection error",
                task_id=task_id,
            )
            self._emit_log(record)
            raise ParceloConnectionError(
                record.error_message or "Connection error",
                error_type="connection_error",
                operation=operation,
                retry_candidate=True,
                outcome_unknown=False,
                log_record=record,
            ) from exc

        t_after_http = time.perf_counter()
        duration_ms = int((t_after_http - started) * 1000)

        def _log_http_trace(status_code: int | None, parse_end: float) -> None:
            reused = "connection.connect_tcp.started" not in trace_times
            c_start = trace_times.get("connection.connect_tcp.started")
            c_end = trace_times.get("connection.connect_tcp.complete")
            sh_start = trace_times.get("http11.send_request_headers.started")
            sh_end = trace_times.get("http11.send_request_headers.complete")
            sb_end = trace_times.get("http11.send_request_body.complete")
            rh_start = trace_times.get("http11.receive_response_headers.started")
            rh_end = trace_times.get("http11.receive_response_headers.complete")
            rb_start = trace_times.get("http11.receive_response_body.started")
            rb_end = trace_times.get("http11.receive_response_body.complete")

            first_net = c_start if c_start is not None else sh_start
            pool_ms = ((first_net - started) * 1000.0) if first_net is not None else 0.0
            connect_ms = (
                ((c_end - c_start) * 1000.0)
                if (c_start is not None and c_end is not None)
                else 0.0
            )
            send_end = sb_end if sb_end is not None else sh_end
            send_ms = (
                ((send_end - sh_start) * 1000.0)
                if (sh_start is not None and send_end is not None)
                else 0.0
            )
            server_ms = (
                ((rh_end - rh_start) * 1000.0)
                if (rh_start is not None and rh_end is not None)
                else 0.0
            )
            body_ms = (
                ((rb_end - rb_start) * 1000.0)
                if (rb_start is not None and rb_end is not None)
                else 0.0
            )
            parse_ms = max(0.0, (parse_end - t_after_http) * 1000.0)
            total_ms = (parse_end - started) * 1000.0
            logger.info(
                "HttpTrace op=%s status=%s reused=%s pool_ms=%.2f connect_ms=%.2f "
                "send_ms=%.2f server_ms=%.2f body_ms=%.2f parse_ms=%.2f total_ms=%.2f",
                operation,
                status_code,
                reused,
                pool_ms,
                connect_ms,
                send_ms,
                server_ms,
                body_ms,
                parse_ms,
                total_ms,
            )

        if response.status_code != 200:
            _log_http_trace(response.status_code, t_after_http)
            raise self._classify_http_error(
                response,
                operation=operation,
                endpoint=endpoint,
                attempt_number=attempt_number,
                duration_ms=duration_ms,
                request_timestamp=request_ts,
                task_id=task_id,
            )

        rate_limit = _extract_rate_limit_headers(response.headers)

        try:
            raw_payload = response.json()
        except (json.JSONDecodeError, ValueError) as exc:
            record = RequestLogRecord(
                endpoint=endpoint,
                attempt_number=attempt_number,
                http_status=response.status_code,
                duration_ms=duration_ms,
                request_timestamp=request_ts,
                error_type="corrupt_json",
                error_message="Malformed or truncated JSON in HTTP 200 response",
                task_id=task_id,
            )
            self._emit_log(record)
            raise ParceloMalformedResponseError(
                record.error_message or "Malformed JSON",
                error_type="corrupt_json",
                operation=operation,
                http_status=response.status_code,
                rate_limit=rate_limit,
                retry_candidate=True,
                outcome_unknown=True,
                log_record=record,
            ) from exc

        try:
            parsed = response_model.model_validate(raw_payload)
        except ValidationError as exc:
            record = RequestLogRecord(
                endpoint=endpoint,
                attempt_number=attempt_number,
                http_status=response.status_code,
                duration_ms=duration_ms,
                request_timestamp=request_ts,
                error_type="invalid_schema",
                error_message="Response JSON failed schema validation",
                task_id=task_id,
            )
            self._emit_log(record)
            raise ParceloMalformedResponseError(
                record.error_message or "Schema validation failed",
                error_type="invalid_schema",
                operation=operation,
                http_status=response.status_code,
                rate_limit=rate_limit,
                retry_candidate=True,
                outcome_unknown=True,
                log_record=record,
            ) from exc

        t_parsed = time.perf_counter()
        _log_http_trace(response.status_code, t_parsed)
        record = RequestLogRecord(
            endpoint=endpoint,
            attempt_number=attempt_number,
            http_status=response.status_code,
            duration_ms=duration_ms,
            request_timestamp=request_ts,
            error_type=None,
            error_message=None,
            task_id=task_id,
        )
        self._emit_log(record)
        return ParceloResponse(
            data=parsed,
            http_status=response.status_code,
            duration_ms=duration_ms,
            rate_limit=rate_limit,
            log_record=record,
        )

    async def batch_lookup(
        self,
        tracking_numbers: list[str],
        *,
        task_id: uuid.UUID | None = None,
        attempt_number: int = 1,
    ) -> ParceloResponse[BatchLookupResponse]:
        """Call POST /v1/shipments:batchLookup for up to 25 tracking numbers."""
        return await self._request(
            "POST",
            "/v1/shipments:batchLookup",
            BatchLookupResponse,
            operation="batch_lookup",
            json_body={"tracking_numbers": tracking_numbers},
            task_id=task_id,
            attempt_number=attempt_number,
        )

    async def get_shipment_events(
        self,
        shipment_id: str,
        *,
        cursor: str | None = None,
        task_id: uuid.UUID | None = None,
        attempt_number: int = 1,
    ) -> ParceloResponse[EventsPageResponse]:
        """Call GET /v1/shipments/{id}/events with an optional pagination cursor."""
        params = {"cursor": cursor} if cursor is not None else None
        return await self._request(
            "GET",
            f"/v1/shipments/{shipment_id}/events",
            EventsPageResponse,
            operation="get_shipment_events",
            params=params,
            task_id=task_id,
            attempt_number=attempt_number,
        )

    async def validate_addresses(
        self,
        addresses: list[ParceloAddress],
        *,
        task_id: uuid.UUID | None = None,
        attempt_number: int = 1,
    ) -> ParceloResponse[AddressValidateResponse]:
        """Call POST /v1/addresses:validate for up to 10 destination addresses."""
        return await self._request(
            "POST",
            "/v1/addresses:validate",
            AddressValidateResponse,
            operation="validate_addresses",
            json_body={"addresses": [a.model_dump() for a in addresses]},
            task_id=task_id,
            attempt_number=attempt_number,
        )
