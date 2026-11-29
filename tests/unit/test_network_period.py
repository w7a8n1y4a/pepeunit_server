from datetime import UTC, datetime

import pytest

from app.use_cases.instances.monitoring.traffic import ReadInstanceTraffic


@pytest.mark.parametrize(
    ("now", "start", "end"),
    [
        (
            datetime(2024, 2, 28, 23, 59, tzinfo=UTC),
            datetime(2024, 1, 31, tzinfo=UTC),
            datetime(2024, 2, 29, tzinfo=UTC),
        ),
        (
            datetime(2024, 2, 29, tzinfo=UTC),
            datetime(2024, 2, 29, tzinfo=UTC),
            datetime(2024, 3, 31, tzinfo=UTC),
        ),
        (
            datetime(2026, 1, 1, tzinfo=UTC),
            datetime(2025, 12, 31, tzinfo=UTC),
            datetime(2026, 1, 31, tzinfo=UTC),
        ),
    ],
    ids=["before-leap-boundary", "at-leap-boundary", "year-rollover"],
)
def test_billing_period_tracks_the_last_day_of_short_months(
    now: datetime, start: datetime, end: datetime
) -> None:
    assert ReadInstanceTraffic.traffic_period(now, 31) == (start, end)
