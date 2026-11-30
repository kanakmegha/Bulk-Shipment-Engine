"""Streaming CSV parser and tracking-number normalizer for shipment data."""

from __future__ import annotations

import csv
import io
import re
from dataclasses import dataclass
from enum import Enum
from typing import BinaryIO, Iterator, TextIO

TRACKING_NUMBER_PATTERN = re.compile(r"^PX[0-9]{10}$")
_STRIP_CHARS_PATTERN = re.compile(r"[\s-]+")

ERROR_EMPTY_TRACKING_NUMBER = "empty_tracking_number"
ERROR_INVALID_FORMAT = "invalid_format"


class CSVParseError(ValueError):
    """Raised when the CSV input has structural or syntax errors."""


class RowStatus(str, Enum):
    """Classification of a parsed non-blank CSV data row."""

    VALID = "valid"
    DUPLICATE = "duplicate"
    INVALID = "invalid"


@dataclass(frozen=True, slots=True)
class ParsedShipmentRow:
    """Immutable representation of a single non-blank shipment CSV row."""

    row_index: int
    raw_tracking_number: str
    normalized_tracking_number: str | None
    order_id: str | None
    status: RowStatus
    error_reason: str | None
    first_seen_row_index: int | None


@dataclass(frozen=True, slots=True)
class CSVParseSummary:
    """Aggregate counts produced while parsing a CSV input."""

    total_rows: int
    valid_unique_rows: int
    duplicate_rows: int
    invalid_rows: int
    blank_lines_skipped: int
    has_order_id_column: bool


@dataclass(slots=True)
class _ParseState:
    total_rows: int = 0
    valid_unique_rows: int = 0
    duplicate_rows: int = 0
    invalid_rows: int = 0
    blank_lines_skipped: int = 0
    has_order_id_column: bool = False


def normalize_tracking_number(raw: str) -> str:
    """Normalize a raw tracking number string.

    Trims leading/trailing whitespace, converts to uppercase, and removes
    all whitespace characters and hyphens.
    """
    return _STRIP_CHARS_PATTERN.sub("", raw.strip().upper())


def is_valid_tracking_number(normalized: str) -> bool:
    """Return True if a normalized tracking number matches ``^PX[0-9]{10}$``."""
    return bool(TRACKING_NUMBER_PATTERN.match(normalized))


def _is_blank_row(row: list[str]) -> bool:
    return not row or all(cell.strip() == "" for cell in row)


def _parse_headers(header_row: list[str]) -> tuple[int, int | None]:
    """Validate and resolve column indexes for recognized headers."""
    tracking_idx: int | None = None
    order_id_idx: int | None = None

    for idx, raw_name in enumerate(header_row):
        name = raw_name
        if idx == 0:
            name = name.lstrip("\ufeff")
        normalized_name = name.strip().lower()

        if normalized_name == "tracking_number":
            if tracking_idx is not None:
                raise CSVParseError("Duplicate recognized header: 'tracking_number'")
            tracking_idx = idx
        elif normalized_name == "order_id":
            if order_id_idx is not None:
                raise CSVParseError("Duplicate recognized header: 'order_id'")
            order_id_idx = idx

    if tracking_idx is None:
        raise CSVParseError("Missing required header: 'tracking_number'")

    return tracking_idx, order_id_idx


def _is_text_stream(source: BinaryIO | TextIO) -> bool:
    if isinstance(source, io.TextIOBase):
        return True
    if isinstance(source, (io.RawIOBase, io.BufferedIOBase)):
        return False
    # Duck-typed streams (e.g., SpooledTemporaryFile): check encoding attribute.
    return hasattr(source, "encoding") and getattr(source, "encoding") is not None


def _iter_rows_with_state(
    source: BinaryIO | TextIO,
    state: _ParseState,
) -> Iterator[ParsedShipmentRow]:
    wrapper: io.TextIOWrapper | None = None
    if _is_text_stream(source):
        text_stream: TextIO = source  # type: ignore[assignment]
    else:
        wrapper = io.TextIOWrapper(source, encoding="utf-8-sig", newline="")  # type: ignore[arg-type]
        text_stream = wrapper

    try:
        reader = csv.reader(text_stream, strict=True)

        try:
            header_row = next(reader)
        except StopIteration as exc:
            raise CSVParseError("CSV input is empty or missing a header row") from exc
        except (csv.Error, UnicodeDecodeError) as exc:
            raise CSVParseError(f"Malformed CSV header: {exc}") from exc

        if _is_blank_row(header_row):
            raise CSVParseError("CSV input is missing a valid header row")

        tracking_idx, order_id_idx = _parse_headers(header_row)
        state.has_order_id_column = order_id_idx is not None

        seen_tracking_numbers: dict[str, int] = {}
        row_index = 0

        while True:
            try:
                raw_row = next(reader)
            except StopIteration:
                break
            except (csv.Error, UnicodeDecodeError) as exc:
                raise CSVParseError(f"Malformed CSV syntax: {exc}") from exc

            if _is_blank_row(raw_row):
                state.blank_lines_skipped += 1
                continue

            row_index += 1
            state.total_rows += 1

            raw_tracking = raw_row[tracking_idx] if tracking_idx < len(raw_row) else ""
            order_id: str | None = None
            if order_id_idx is not None and order_id_idx < len(raw_row):
                stripped_order_id = raw_row[order_id_idx].strip()
                order_id = stripped_order_id if stripped_order_id else None

            normalized = normalize_tracking_number(raw_tracking)

            if not normalized:
                state.invalid_rows += 1
                yield ParsedShipmentRow(
                    row_index=row_index,
                    raw_tracking_number=raw_tracking,
                    normalized_tracking_number=None,
                    order_id=order_id,
                    status=RowStatus.INVALID,
                    error_reason=ERROR_EMPTY_TRACKING_NUMBER,
                    first_seen_row_index=None,
                )
            elif not is_valid_tracking_number(normalized):
                state.invalid_rows += 1
                yield ParsedShipmentRow(
                    row_index=row_index,
                    raw_tracking_number=raw_tracking,
                    normalized_tracking_number=normalized,
                    order_id=order_id,
                    status=RowStatus.INVALID,
                    error_reason=ERROR_INVALID_FORMAT,
                    first_seen_row_index=None,
                )
            elif normalized in seen_tracking_numbers:
                state.duplicate_rows += 1
                yield ParsedShipmentRow(
                    row_index=row_index,
                    raw_tracking_number=raw_tracking,
                    normalized_tracking_number=normalized,
                    order_id=order_id,
                    status=RowStatus.DUPLICATE,
                    error_reason=None,
                    first_seen_row_index=seen_tracking_numbers[normalized],
                )
            else:
                seen_tracking_numbers[normalized] = row_index
                state.valid_unique_rows += 1
                yield ParsedShipmentRow(
                    row_index=row_index,
                    raw_tracking_number=raw_tracking,
                    normalized_tracking_number=normalized,
                    order_id=order_id,
                    status=RowStatus.VALID,
                    error_reason=None,
                    first_seen_row_index=None,
                )
    finally:
        if wrapper is not None:
            # Detach so the caller's underlying binary stream remains open.
            wrapper.detach()


def iter_parsed_csv_rows(source: BinaryIO | TextIO) -> Iterator[ParsedShipmentRow]:
    """Stream and parse shipment rows incrementally from a binary or text CSV stream.

    Preserves caller ownership of ``source`` and does not close it.
    """
    state = _ParseState()
    yield from _iter_rows_with_state(source, state)


def parse_csv(
    source: BinaryIO | TextIO | bytes | str,
) -> tuple[list[ParsedShipmentRow], CSVParseSummary]:
    """Parse a CSV input into a list of rows and a summary.

    Intended for small inputs and unit tests; for large files use
    :func:`iter_parsed_csv_rows` to stream rows with bounded memory.
    """
    stream: BinaryIO | TextIO
    if isinstance(source, bytes):
        stream = io.BytesIO(source)
    elif isinstance(source, str):
        stream = io.StringIO(source)
    else:
        stream = source

    state = _ParseState()
    rows = list(_iter_rows_with_state(stream, state))
    summary = CSVParseSummary(
        total_rows=state.total_rows,
        valid_unique_rows=state.valid_unique_rows,
        duplicate_rows=state.duplicate_rows,
        invalid_rows=state.invalid_rows,
        blank_lines_skipped=state.blank_lines_skipped,
        has_order_id_column=state.has_order_id_column,
    )
    return rows, summary
