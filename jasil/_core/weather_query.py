"""The arguments of a weather lookup, checked the same way by every provider that takes one."""

from datetime import UTC, datetime, timedelta

import jasil._core.state_keys as state_keys

#: The longest span one lookup covers. It keeps the lookup to a single request on every service: with the partial
#: hours at each end and the hour after, which holds what fell in the last one, it is at most 14 hourly records.
MAX_SPAN = timedelta(hours=12)

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def check_weather_query(
    latitude: float,
    longitude: float,
    start: datetime,
    end: datetime,
    *,
    max_wait_seconds: float,
    reservation_key: str | None,
) -> None:
    """Refuse a lookup no service could answer.

    The messages name the argument, never its value: a coordinate or a time is the host's user's.

    Raises:
        ValueError: When a coordinate is not finite or out of range, ``start`` or ``end`` has no timezone, ``end``
            is before ``start`` or more than :data:`MAX_SPAN` after it, ``max_wait_seconds`` is negative or not
            finite, or ``reservation_key`` is empty or too long.
    """
    # Written so that NaN, which compares false with everything, is refused too.
    if not -90 <= latitude <= 90:
        raise ValueError("latitude must be between -90 and 90 degrees")
    if not -180 <= longitude <= 180:
        raise ValueError("longitude must be between -180 and 180 degrees")
    if start.utcoffset() is None or end.utcoffset() is None:
        raise ValueError("start and end must carry a timezone")
    # Measured from one instant in UTC: two times in the same zone are otherwise compared by the clock on the wall,
    # which is an hour out over a change to or from summer time.
    span = (end - _EPOCH) - (start - _EPOCH)
    if span < timedelta(0):
        raise ValueError("end must not be before start")
    if span > MAX_SPAN:
        raise ValueError(f"end must be at most {MAX_SPAN // timedelta(hours=1)} hours after start")
    state_keys.check_max_wait(max_wait_seconds)
    if reservation_key is not None:
        state_keys.check_booking(reservation_key, name="reservation_key")
