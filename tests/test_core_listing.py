"""The shared parts of the filtered, keyset-paged listings: the time range, the match-any filters and the page."""

from datetime import UTC, datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from jasil._core.listing import fetch_page, match_any, time_range
from jasil.jobs.models import JobWorker

NOW = datetime(2026, 1, 1, 12, tzinfo=UTC)
MAXIMUM = timedelta(days=31)


class TestTimeRange:
    def test_it_defaults_to_the_24_hours_before_now(self):
        assert time_range(None, None, now=NOW, maximum=MAXIMUM) == (NOW - timedelta(hours=24), NOW)

    def test_the_default_start_follows_the_given_end(self):
        end = NOW - timedelta(days=3)

        assert time_range(None, end, now=NOW, maximum=MAXIMUM) == (end - timedelta(hours=24), end)

    def test_both_ends_are_returned_in_utc(self):
        local = timezone(timedelta(hours=5))
        start = NOW - timedelta(hours=2)

        resolved = time_range(start.astimezone(local), NOW.replace(tzinfo=None), now=NOW, maximum=MAXIMUM)

        assert resolved == (start, NOW)
        assert all(moment.tzinfo is UTC for moment in resolved)

    def test_a_naive_now_is_taken_as_utc_like_a_naive_end(self):
        start = NOW - timedelta(hours=2)

        assert time_range(start, None, now=NOW.replace(tzinfo=None), maximum=MAXIMUM) == (start, NOW)

    def test_an_inverted_range_is_refused(self):
        with pytest.raises(ValueError, match="is after to_ts"):
            time_range(NOW, NOW - timedelta(seconds=1), now=NOW, maximum=MAXIMUM)

    def test_the_maximum_is_accepted_and_anything_longer_refused(self):
        assert time_range(NOW - MAXIMUM, NOW, now=NOW, maximum=MAXIMUM) == (NOW - MAXIMUM, NOW)
        with pytest.raises(ValueError, match="at most 31 days"):
            time_range(NOW - MAXIMUM - timedelta(microseconds=1), NOW, now=NOW, maximum=MAXIMUM)

    def test_an_end_with_no_day_before_it_is_a_value_error(self):
        with pytest.raises(ValueError, match="to_ts"):
            time_range(None, datetime.min.replace(tzinfo=UTC), now=NOW, maximum=MAXIMUM)


class TestPages:
    @pytest.fixture(autouse=True)
    def _workers(self, db):
        """Six rows, four of them sharing one timestamp, so the id has to break the tie."""
        moments = {"a": 0, "b": 1, "c": 1, "d": 1, "e": 1, "f": 2}
        for name, minutes in moments.items():
            at = NOW + timedelta(minutes=minutes)
            db.add(
                JobWorker(instance_id=name, started_at=at, last_heartbeat_at=at, role="odd" if name in "ace" else None)
            )
        db.commit()

    def _walk(self, db, limit, *conditions) -> list[list[str]]:
        pages, cursor = [], None
        while True:
            rows, cursor = fetch_page(
                select(JobWorker).where(*conditions),
                JobWorker.started_at,
                JobWorker.instance_id,
                db=db,
                cursor=cursor,
                limit=limit,
                name="workers",
            )
            pages.append([row.instance_id for row in rows])
            if cursor is None:
                return pages

    @pytest.mark.parametrize("limit", [1, 2, 3, 4, 5])
    def test_every_row_comes_once_newest_first(self, db, limit):
        pages = self._walk(db, limit)

        assert [name for page in pages for name in page] == ["f", "e", "d", "c", "b", "a"]
        assert all(len(page) == limit for page in pages[:-1])

    @pytest.mark.parametrize("limit", [6, 7])
    def test_a_page_that_holds_everything_is_the_last(self, db, limit):
        assert len(self._walk(db, limit)) == 1

    def test_no_rows_is_an_empty_last_page(self, db):
        assert self._walk(db, 2, JobWorker.instance_id == "nope") == [[]]

    def test_a_forged_cursor_is_refused(self, db):
        with pytest.raises(ValueError, match="invalid workers cursor"):
            fetch_page(
                select(JobWorker),
                JobWorker.started_at,
                JobWorker.instance_id,
                db=db,
                cursor="nope",
                limit=2,
                name="workers",
            )

    def test_match_any_skips_none_and_matches_nothing_for_an_empty_list(self, db):
        assert match_any((JobWorker.role, None), bind=db.get_bind()) == []
        assert self._walk(db, 6, *match_any((JobWorker.role, []), bind=db.get_bind())) == [[]]
        both = match_any((JobWorker.role, ["odd"]), (JobWorker.instance_id, ["a", "b"]), bind=db.get_bind())
        assert self._walk(db, 6, *both) == [["a"]]
