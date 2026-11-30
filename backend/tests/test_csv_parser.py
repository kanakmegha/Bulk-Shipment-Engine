import io
import tracemalloc
from typing import Iterator

import pytest

from app.services.csv_parser import (
    CSVParseError,
    ERROR_EMPTY_TRACKING_NUMBER,
    ERROR_INVALID_FORMAT,
    RowStatus,
    is_valid_tracking_number,
    iter_parsed_csv_rows,
    normalize_tracking_number,
    parse_csv,
)


def test_normalize_tracking_number_helpers() -> None:
    assert normalize_tracking_number("PX1234567890") == "PX1234567890"
    assert normalize_tracking_number("px1234567890") == "PX1234567890"
    assert normalize_tracking_number("PX-1234567890") == "PX1234567890"
    assert normalize_tracking_number(" PX 1234 567890 ") == "PX1234567890"
    assert normalize_tracking_number("\tpx - 1234\t5678-90\n") == "PX1234567890"
    assert normalize_tracking_number("   ") == ""

    assert is_valid_tracking_number("PX1234567890") is True
    assert is_valid_tracking_number("px1234567890") is False
    assert is_valid_tracking_number("AB1234567890") is False
    assert is_valid_tracking_number("PX123456789") is False
    assert is_valid_tracking_number("PX12345678901") is False
    assert is_valid_tracking_number("PX12345ABCDE") is False


def test_standard_valid_tracking_number() -> None:
    csv_data = "tracking_number,order_id\nPX1234567890,ORD-1001\n"
    rows, summary = parse_csv(csv_data)

    assert len(rows) == 1
    row = rows[0]
    assert row.row_index == 1
    assert row.raw_tracking_number == "PX1234567890"
    assert row.normalized_tracking_number == "PX1234567890"
    assert row.order_id == "ORD-1001"
    assert row.status == RowStatus.VALID
    assert row.error_reason is None
    assert row.first_seen_row_index is None

    assert summary.total_rows == 1
    assert summary.valid_unique_rows == 1
    assert summary.duplicate_rows == 0
    assert summary.invalid_rows == 0
    assert summary.blank_lines_skipped == 0
    assert summary.has_order_id_column is True


def test_lowercase_whitespace_and_hyphen_normalization() -> None:
    csv_data = (
        "tracking_number,order_id\n"
        "px1234567890,ORD-1\n"
        " PX 2345 678901 ,ORD-2\n"
        "PX-3456-7890-12,ORD-3\n"
    )
    rows, summary = parse_csv(csv_data)

    assert [r.normalized_tracking_number for r in rows] == [
        "PX1234567890",
        "PX2345678901",
        "PX3456789012",
    ]
    assert all(r.status == RowStatus.VALID for r in rows)
    assert summary.valid_unique_rows == 3


def test_duplicate_tracking_numbers_preserve_rows_and_reference_first_occurrence() -> None:
    csv_data = (
        "tracking_number,order_id\n"
        "PX1234567890,ORD-1\n"
        "px-1234567890,ORD-2\n"
        " PX 1234567890 ,ORD-3\n"
        "PX9876543210,ORD-4\n"
    )
    rows, summary = parse_csv(csv_data)

    assert len(rows) == 4
    assert rows[0].row_index == 1
    assert rows[0].status == RowStatus.VALID
    assert rows[0].order_id == "ORD-1"
    assert rows[0].first_seen_row_index is None

    assert rows[1].row_index == 2
    assert rows[1].status == RowStatus.DUPLICATE
    assert rows[1].order_id == "ORD-2"
    assert rows[1].normalized_tracking_number == "PX1234567890"
    assert rows[1].first_seen_row_index == 1

    assert rows[2].row_index == 3
    assert rows[2].status == RowStatus.DUPLICATE
    assert rows[2].order_id == "ORD-3"
    assert rows[2].normalized_tracking_number == "PX1234567890"
    assert rows[2].first_seen_row_index == 1

    assert rows[3].row_index == 4
    assert rows[3].status == RowStatus.VALID
    assert rows[3].order_id == "ORD-4"
    assert rows[3].first_seen_row_index is None

    assert summary.total_rows == 4
    assert summary.valid_unique_rows == 2
    assert summary.duplicate_rows == 2
    assert summary.invalid_rows == 0


def test_missing_required_tracking_number_header_raises() -> None:
    with pytest.raises(CSVParseError, match="tracking_number"):
        parse_csv("order_id,other\nORD-1,abc\n")


def test_missing_optional_order_id_header_is_accepted() -> None:
    rows, summary = parse_csv("tracking_number\nPX1234567890\n")

    assert len(rows) == 1
    assert rows[0].order_id is None
    assert rows[0].status == RowStatus.VALID
    assert summary.has_order_id_column is False


def test_empty_tracking_number_with_order_id_is_invalid() -> None:
    rows, summary = parse_csv("tracking_number,order_id\n,ORD-1\n   ,ORD-2\n")

    assert len(rows) == 2
    for idx, expected_order in enumerate(("ORD-1", "ORD-2"), start=1):
        row = rows[idx - 1]
        assert row.row_index == idx
        assert row.normalized_tracking_number is None
        assert row.order_id == expected_order
        assert row.status == RowStatus.INVALID
        assert row.error_reason == ERROR_EMPTY_TRACKING_NUMBER
        assert row.first_seen_row_index is None

    assert summary.invalid_rows == 2
    assert summary.blank_lines_skipped == 0


def test_malformed_tracking_numbers_are_invalid() -> None:
    csv_data = (
        "tracking_number,order_id\n"
        "AB1234567890,ORD-1\n"
        "PX12345,ORD-2\n"
        "PX12345678901,ORD-3\n"
        "PX12345ABCDE,ORD-4\n"
    )
    rows, summary = parse_csv(csv_data)

    assert len(rows) == 4
    assert all(r.status == RowStatus.INVALID for r in rows)
    assert all(r.error_reason == ERROR_INVALID_FORMAT for r in rows)
    assert [r.order_id for r in rows] == ["ORD-1", "ORD-2", "ORD-3", "ORD-4"]
    assert summary.invalid_rows == 4


def test_utf8_bom_with_binary_and_text_inputs() -> None:
    raw_text = "\ufefftracking_number,order_id\nPX1234567890,ORD-1\n"
    raw_bytes = raw_text.encode("utf-8")

    rows_bytes, summary_bytes = parse_csv(raw_bytes)
    rows_text, summary_text = parse_csv(raw_text)

    assert len(rows_bytes) == 1
    assert rows_bytes[0].normalized_tracking_number == "PX1234567890"
    assert summary_bytes.valid_unique_rows == 1

    assert len(rows_text) == 1
    assert rows_text[0].normalized_tracking_number == "PX1234567890"
    assert summary_text.valid_unique_rows == 1


def test_crlf_line_endings() -> None:
    csv_bytes = b"tracking_number,order_id\r\nPX1234567890,ORD-1\r\nPX9876543210,ORD-2\r\n"
    rows, summary = parse_csv(csv_bytes)

    assert len(rows) == 2
    assert [r.order_id for r in rows] == ["ORD-1", "ORD-2"]
    assert summary.valid_unique_rows == 2


def test_blank_whitespace_and_empty_comma_lines_are_skipped() -> None:
    csv_data = (
        "tracking_number,order_id\n"
        "\n"
        "   \n"
        ",\n"
        " , \n"
        "PX1234567890,ORD-1\n"
        "\r\n"
        "PX9876543210,ORD-2\n"
    )
    rows, summary = parse_csv(csv_data)

    assert len(rows) == 2
    assert [r.row_index for r in rows] == [1, 2]
    assert summary.total_rows == 2
    assert summary.blank_lines_skipped == 5


def test_quoted_fields_and_commas_inside_quoted_fields() -> None:
    csv_data = (
        "tracking_number,order_id\n"
        '"PX-1234567890","ORD-1, priority, fragile"\n'
        '" PX 9876543210 ","ORD-2, ""VIP"""\n'
    )
    rows, summary = parse_csv(csv_data)

    assert len(rows) == 2
    assert rows[0].normalized_tracking_number == "PX1234567890"
    assert rows[0].order_id == "ORD-1, priority, fragile"
    assert rows[1].normalized_tracking_number == "PX9876543210"
    assert rows[1].order_id == 'ORD-2, "VIP"'
    assert summary.valid_unique_rows == 2


def test_header_case_whitespace_and_unknown_columns() -> None:
    csv_data = (
        " extra_col , Tracking_Number , another_col ,  ORDER_ID \n"
        "foo,PX1234567890,bar,ORD-99\n"
    )
    rows, summary = parse_csv(csv_data)

    assert len(rows) == 1
    assert rows[0].normalized_tracking_number == "PX1234567890"
    assert rows[0].order_id == "ORD-99"
    assert summary.has_order_id_column is True


def test_duplicate_recognized_headers_raise() -> None:
    with pytest.raises(CSVParseError, match="tracking_number"):
        parse_csv("tracking_number,Tracking_Number\nPX1234567890,PX9876543210\n")

    with pytest.raises(CSVParseError, match="order_id"):
        parse_csv("tracking_number,order_id,ORDER_ID\nPX1234567890,ORD-1,ORD-2\n")


def test_empty_file_raises() -> None:
    with pytest.raises(CSVParseError):
        parse_csv("")
    with pytest.raises(CSVParseError):
        parse_csv(b"")


def test_malformed_csv_syntax_raises() -> None:
    # With strict=True, an unescaped quote inside a quoted field raises csv.Error.
    malformed = 'tracking_number,order_id\n"PX1234567890"extra,ORD-1\n'
    with pytest.raises(CSVParseError, match="Malformed CSV"):
        parse_csv(malformed)


def test_caller_owned_streams_remain_open_after_parsing() -> None:
    binary_stream = io.BytesIO(b"tracking_number,order_id\nPX1234567890,ORD-1\n")
    rows_bin = list(iter_parsed_csv_rows(binary_stream))
    assert len(rows_bin) == 1
    assert binary_stream.closed is False

    text_stream = io.StringIO("tracking_number,order_id\nPX1234567890,ORD-1\n")
    rows_txt = list(iter_parsed_csv_rows(text_stream))
    assert len(rows_txt) == 1
    assert text_stream.closed is False


class _SyntheticCSVStream(io.RawIOBase):
    """Generates CSV bytes on the fly so input buffering does not skew memory tests."""

    def __init__(self, num_rows: int) -> None:
        self._iter: Iterator[bytes] = self._generate(num_rows)
        self._buf = b""

    @staticmethod
    def _generate(num_rows: int) -> Iterator[bytes]:
        yield b"tracking_number,order_id\n"
        for i in range(num_rows):
            yield f"PX{i:010d},ORD-{i}\n".encode("ascii")

    def readable(self) -> bool:
        return True

    def readinto(self, b: bytearray | memoryview) -> int:  # type: ignore[override]
        while not self._buf:
            try:
                self._buf = next(self._iter)
            except StopIteration:
                return 0
        n = min(len(b), len(self._buf))
        b[:n] = self._buf[:n]
        self._buf = self._buf[n:]
        return n


def test_streaming_50k_rows_uses_bounded_memory() -> None:
    """Stream 50,000 unique rows and verify peak traced memory stays well bounded.

    50,000 unique 12-char tracking strings + int values in the dedup dict require
    ~6-8 MB in CPython. A 30 MB ceiling provides generous headroom across Python
    versions/architectures while still catching accidental full-row accumulation.
    """
    stream = _SyntheticCSVStream(num_rows=50_000)

    tracemalloc.start()
    try:
        count = 0
        for row in iter_parsed_csv_rows(stream):
            count += 1
            if count == 1:
                assert row.normalized_tracking_number == "PX0000000000"
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert count == 50_000
    assert stream.closed is False
    peak_mb = peak_bytes / (1024 * 1024)
    assert peak_mb < 30.0, f"Streaming peak memory too high: {peak_mb:.2f} MB"
