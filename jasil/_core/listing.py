"""The shared parts of a filtered, time-bounded, keyset-paged listing.

Every operator listing works the same way: rows of one table inside a bounded time range, narrowed by optional
filters, newest first over ``(timestamp, id)``, one page at a time. The timestamp column of a listing never changes
after the insert, so a page boundary stays where it was while rows are added and updated.
"""

from collections.abc import Collection
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import Select, or_
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement

from jasil._core.cursors import decode_cursor, encode_cursor
from jasil._core.dialects import text_is_any
from jasil._core.limits import MAX_DASHBOARD_WINDOW_HOURS
from jasil._core.timestamps import as_utc

__all__ = ["DEFAULT_WINDOW", "MAX_ADMIN_WINDOW", "fetch_page", "match_any", "time_range"]

#: The time range a listing covers when the caller gives no start.
DEFAULT_WINDOW = timedelta(hours=24)
#: The longest time range a ``jasil.admin`` listing may cover, the same as its summaries' look-back window.
MAX_ADMIN_WINDOW = timedelta(hours=MAX_DASHBOARD_WINDOW_HOURS)


def time_range(
    from_ts: datetime | None, to_ts: datetime | None, *, now: datetime, maximum: timedelta
) -> tuple[datetime, datetime]:
    """Resolve and check a listing's time range.

    Args:
        from_ts: The start, inclusive; :data:`DEFAULT_WINDOW` before the end when ``None``.
        to_ts: The end, inclusive; ``now`` when ``None``.
        now: The current instant.
        maximum: The longest range accepted.

    Returns:
        ``(start, end)``, both aware and in UTC; a naive argument is taken as UTC.

    Raises:
        ValueError: When the start is after the end, the range is longer than ``maximum``, or an end of it is
            not a representable date.
    """
    try:
        end = as_utc(to_ts if to_ts is not None else now)
        start = as_utc(from_ts) if from_ts is not None else end - DEFAULT_WINDOW
    except OverflowError as error:
        raise ValueError("from_ts and to_ts must be representable dates in UTC") from error
    if start > end:
        raise ValueError(f"from_ts ({start.isoformat()}) is after to_ts ({end.isoformat()})")
    if end - start > maximum:
        raise ValueError(f"the time range may cover at most {maximum.days} days; page through longer ones")
    return start, end


def match_any(*filters: tuple[Any, Collection[str] | None], bind: Any) -> list[ColumnElement[bool]]:
    """Return one "``column`` is exactly one of ``values``" condition per filter that is set.

    Args:
        *filters: ``(column, values)`` pairs. ``None`` is no filter; an empty collection matches nothing.
        bind: The session's bind (an ``Engine`` or ``Connection``) for the columns' table.

    Returns:
        The conditions, to be combined with AND.
    """
    return [text_is_any(column, values, bind=bind) for column, values in filters if values is not None]


def fetch_page(
    statement: Select[Any],
    time_column: Any,
    id_column: Any,
    *,
    db: Session,
    cursor: str | None,
    limit: int,
    name: str,
) -> tuple[list[Any], str | None]:
    """Run ``statement`` for one page, newest first over ``(time_column, id_column)``.

    Args:
        statement: A select of one mapped class, already filtered and not ordered.
        time_column: The mapped timestamp attribute to page over.
        id_column: The mapped unique id attribute, the tiebreaker within one timestamp.
        db: Active database session.
        cursor: The previous page's cursor, or ``None`` for the first page.
        limit: Rows per page, already checked by the caller.
        name: What is being listed, for the error message of a bad cursor.

    Returns:
        The rows, and the cursor of the next page (``None`` after the last).

    Raises:
        ValueError: When ``cursor`` is not one this function returned.
    """
    if cursor is not None:
        moment, identifier = decode_cursor(cursor, name=name)
        # ``time < moment OR (time = moment AND id < identifier)``, written with a plain bound on the timestamp so
        # an index on it starts at the cursor instead of re-reading every earlier page.
        statement = statement.where(time_column <= moment, or_(time_column < moment, id_column < identifier))
    rows = list(db.scalars(statement.order_by(time_column.desc(), id_column.desc()).limit(limit + 1)))
    if len(rows) <= limit:
        return rows, None
    last = rows[limit - 1]
    return rows[:limit], encode_cursor(getattr(last, time_column.key), getattr(last, id_column.key))
