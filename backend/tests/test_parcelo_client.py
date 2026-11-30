import asyncio
import logging
import uuid

import httpx
import pytest

from app.schemas.parcelo import ParceloAddress, RequestLogRecord
from app.services.parcelo_client import ParceloClient
from app.services.parcelo_errors import (
    ParceloClientError,
    ParceloConcurrencyError,
    ParceloConnectionError,
    ParceloCursorExpiredError,
    ParceloKeyLockedError,
    ParceloMalformedResponseError,
    ParceloNotFoundError,
    ParceloRateLimitError,
    ParceloServerError,
    ParceloTimeoutError,
)


def _run(coro):
    return asyncio.run(coro)


def test_auth_header_base_url_and_granular_timeouts() -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(
            200,
            json={"results": [{"tracking_number": "PX1234567890", "found": False}]},
            headers={
                "X-RateLimit-Limit": "50",
                "X-RateLimit-Remaining": "99",
                "X-RateLimit-Reset": "1",
            },
        )

    timeout = httpx.Timeout(connect=3.0, read=10.0, write=5.0, pool=5.0)

    async def _go() -> None:
        async with ParceloClient(
            base_url="http://custom-parcelo:4999",
            api_key="secret-test-key",
            timeout=timeout,
            transport=httpx.MockTransport(handler),
        ) as client:
            assert client.timeout == timeout
            resp = await client.batch_lookup(["PX1234567890"])
            assert resp.http_status == 200
            assert resp.rate_limit.limit == 50
            assert resp.rate_limit.remaining == 99
            assert resp.rate_limit.reset == 1
        assert client.is_closed is True

    _run(_go())
    assert len(captured) == 1
    assert str(captured[0].url) == "http://custom-parcelo:4999/v1/shipments:batchLookup"
    assert captured[0].headers["x-api-key"] == "secret-test-key"


def test_all_three_successful_schemas() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/shipments:batchLookup":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "tracking_number": "PX1234567890",
                            "found": True,
                            "shipment": {
                                "id": "shp_1234567890",
                                "tracking_number": "PX1234567890",
                                "carrier": "UPS",
                                "status": "in_transit",
                                "origin": {"city": "Austin", "state": "TX", "country": "US"},
                                "destination": {
                                    "line1": "100 Main St",
                                    "city": "Denver",
                                    "postal_code": "80202",
                                    "country": "US",
                                },
                            },
                        },
                        {"tracking_number": "PX0000000001", "error": "temporarily_unavailable"},
                    ]
                },
            )
        if request.url.path == "/v1/shipments/shp_1234567890/events":
            assert request.url.params.get("cursor") == "cur_1"
            return httpx.Response(
                200,
                json={
                    "shipment_id": "shp_1234567890",
                    "events": [
                        {
                            "event_id": "evt_1",
                            "occurred_at": "2026-11-01T08:00:00Z",
                            "description": "Arrived at hub",
                            "location": "Denver, CO",
                        }
                    ],
                    "next_cursor": None,
                },
            )
        if request.url.path == "/v1/addresses:validate":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "index": 0,
                            "status": "valid",
                            "normalized": {
                                "line1": "100 Main St",
                                "city": "Denver",
                                "postal_code": "80202",
                                "country": "US",
                            },
                        }
                    ]
                },
            )
        return httpx.Response(404)

    async def _go() -> None:
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            lookup = await client.batch_lookup(["PX1234567890", "PX0000000001"])
            assert lookup.data.results[0].found is True
            assert lookup.data.results[0].shipment is not None
            assert lookup.data.results[0].shipment.id == "shp_1234567890"
            assert lookup.data.results[1].error == "temporarily_unavailable"

            events = await client.get_shipment_events("shp_1234567890", cursor="cur_1")
            assert events.data.shipment_id == "shp_1234567890"
            assert len(events.data.events) == 1
            assert events.data.next_cursor is None

            validated = await client.validate_addresses(
                [
                    ParceloAddress(
                        line1="100 Main St",
                        city="Denver",
                        postal_code="80202",
                        country="US",
                    )
                ]
            )
            assert validated.data.results[0].status == "valid"

    _run(_go())


def test_corrupt_json_on_http_200_marks_outcome_unknown() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            content=b'{"results":[{"index":0,"tracking_n',
            headers={"Content-Type": "application/json"},
        )

    async def _go() -> None:
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(ParceloMalformedResponseError) as exc_info:
                await client.batch_lookup(["PX1234567890"])
            err = exc_info.value
            assert err.http_status == 200
            assert err.operation == "batch_lookup"
            assert err.error_type == "corrupt_json"
            assert err.retry_candidate is True
            assert err.outcome_unknown is True

    _run(_go())
    assert calls == 1


def test_pydantic_validation_failure_marks_outcome_unknown() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"unexpected_key": []})

    async def _go() -> None:
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(ParceloMalformedResponseError) as exc_info:
                await client.batch_lookup(["PX1234567890"])
            assert exc_info.value.error_type == "invalid_schema"
            assert exc_info.value.outcome_unknown is True

    _run(_go())


@pytest.mark.parametrize(
    ("status_code", "body", "headers", "expected_cls", "expected_type", "retry_candidate"),
    [
        (400, {"error": "at most 25 tracking_numbers per call"}, {}, ParceloClientError, "bad_request", False),
        (401, {"error": "invalid_api_key"}, {}, ParceloClientError, "invalid_api_key", False),
        (403, {"error": "key_locked"}, {"Retry-After": "30"}, ParceloKeyLockedError, "key_locked", True),
        (404, {"error": "shipment_not_found"}, {}, ParceloNotFoundError, "shipment_not_found", False),
        (410, {"error": "cursor_expired"}, {}, ParceloCursorExpiredError, "cursor_expired", True),
        (
            429,
            {"error": "rate_limited", "bucket": "core"},
            {"Retry-After": "2", "X-RateLimit-Limit": "50", "X-RateLimit-Remaining": "0"},
            ParceloRateLimitError,
            "rate_limited",
            True,
        ),
        (500, {"error": "internal_error"}, {}, ParceloServerError, "internal_error", True),
        (503, {"error": "too_many_concurrent"}, {}, ParceloConcurrencyError, "too_many_concurrent", True),
        (503, {"error": "service_unavailable"}, {}, ParceloServerError, "service_unavailable", True),
    ],
)
def test_http_error_classification_and_no_retries(
    status_code: int,
    body: dict,
    headers: dict[str, str],
    expected_cls: type[Exception],
    expected_type: str,
    retry_candidate: bool,
) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status_code, json=body, headers=headers)

    async def _go() -> None:
        async with ParceloClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(expected_cls) as exc_info:
                await client.batch_lookup(["PX1234567890"])
            err = exc_info.value
            assert err.http_status == status_code
            assert err.error_type == expected_type
            assert err.retry_candidate is retry_candidate
            assert err.outcome_unknown is False
            if "Retry-After" in headers:
                assert err.retry_after == int(headers["Retry-After"])

    _run(_go())
    assert calls == 1


def test_timeout_and_connection_errors() -> None:
    timeout_calls = 0

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        nonlocal timeout_calls
        timeout_calls += 1
        raise httpx.ReadTimeout("timed out", request=request)

    conn_calls = 0

    def conn_handler(request: httpx.Request) -> httpx.Response:
        nonlocal conn_calls
        conn_calls += 1
        raise httpx.ConnectError("connection refused", request=request)

    async def _go() -> None:
        async with ParceloClient(transport=httpx.MockTransport(timeout_handler)) as client:
            with pytest.raises(ParceloTimeoutError) as exc_info:
                await client.batch_lookup(["PX1234567890"])
            assert exc_info.value.retry_candidate is True
            assert exc_info.value.outcome_unknown is True
            assert exc_info.value.http_status is None

        async with ParceloClient(transport=httpx.MockTransport(conn_handler)) as client:
            with pytest.raises(ParceloConnectionError) as exc_info:
                await client.batch_lookup(["PX1234567890"])
            assert exc_info.value.retry_candidate is True
            assert exc_info.value.outcome_unknown is False

    _run(_go())
    assert timeout_calls == 1
    assert conn_calls == 1


def test_request_metadata_logging_hook_failure_and_credential_redaction(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret_key = "super-secret-api-key-12345"
    task_id = uuid.uuid4()
    recorded: list[RequestLogRecord] = []

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"results": []})

    def failing_hook(record: RequestLogRecord) -> None:
        recorded.append(record)
        raise RuntimeError("log sink unavailable")

    async def _go() -> None:
        with caplog.at_level(logging.INFO):
            async with ParceloClient(
                api_key=secret_key,
                transport=httpx.MockTransport(handler),
                log_hook=failing_hook,
            ) as client:
                # Failing log_hook must NOT conceal the successful HTTP response.
                resp = await client.batch_lookup(
                    ["PX1234567890"], task_id=task_id, attempt_number=2
                )
                assert resp.http_status == 200
                assert resp.log_record.task_id == task_id
                assert resp.log_record.attempt_number == 2
                assert resp.log_record.endpoint == "/v1/shipments:batchLookup"
                assert resp.log_record.duration_ms >= 0

    _run(_go())
    assert len(recorded) == 1
    assert secret_key not in caplog.text
    assert secret_key not in str(recorded[0].model_dump())
