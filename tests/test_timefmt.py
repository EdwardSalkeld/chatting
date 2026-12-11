from datetime import datetime, timedelta, timezone

import pytest

from app.timefmt import ensure_utc, format_utc, parse_utc


def test_offsets_round_trip_to_utc() -> None:
    value = datetime(2026, 3, 9, 12, 34, 56, tzinfo=timezone(timedelta(hours=2)))
    assert format_utc(value) == "2026-03-09T10:34:56Z"
    assert parse_utc("2026-03-09T12:34:56+02:00") == ensure_utc(value)


def test_naive_timestamps_are_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        ensure_utc(datetime(2026, 3, 9))
    with pytest.raises(ValueError, match="timezone-aware"):
        format_utc(datetime(2026, 3, 9))
    with pytest.raises(ValueError, match="received_at must be timezone-aware"):
        parse_utc("2026-03-09T12:00:00", field_name="received_at")
