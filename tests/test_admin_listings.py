"""The paged operator listing of jobs: ``list_jobs``.

The rows are inserted directly, so every filterable column is under the test's control; the state machine that
writes them in production is covered by ``test_jobs``, ``test_event_log`` and ``test_job_attempts``.
"""

import inspect
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError
from sqlalchemy import event as sqlalchemy_event

import jasil.admin as jasil_admin
import jasil.testing as jasil_testing
from jasil.jobs.models import ProcessingJob

T0 = datetime(2026, 1, 1, 12, tzinfo=UTC)


@pytest.fixture
def clock():
    return jasil_testing.FixedClock(moment=T0)


@pytest.fixture(autouse=True)
def platform(tmp_path, session_factory, clock):
    return jasil_testing.install_test_platform(tmp_path, clock=clock)


def _job(db, job_id, *, minutes_ago=0, **overrides) -> None:
    at = T0 - timedelta(minutes=minutes_ago)
    values = {
        "id": job_id,
        "event_id": f"event-{job_id}",
        "event_type": "order.created",
        "subscriber_id": "invoice",
        "queue": "default",
        "source": "test",
        "payload": {"secret": "payload-value"},
        "status": "pending",
        "max_attempts": 3,
        "available_at": at,
        "created_at": at,
        "updated_at": at,
    }
    db.add(ProcessingJob(**values | overrides))
    db.commit()


def _jobs(**filters) -> list[str]:
    return [job.id for job in jasil_admin.list_jobs(jasil_admin.JobFilters(**filters)).jobs]


#: (listing, its filter model, the page's row field, the row inserter)
LISTINGS = [
    pytest.param(jasil_admin.list_jobs, jasil_admin.JobFilters, "jobs", _job, id="jobs"),
]


@pytest.mark.parametrize(("listing", "filter_model", "field", "insert"), LISTINGS)
class TestEveryListing:
    """What the three share: the range, the order, the pages, the bounds."""

    def _ids(self, page, field) -> list[str]:
        return [row.id for row in getattr(page, field)]

    def test_it_lists_the_last_24_hours_newest_first(self, db, listing, filter_model, field, insert):
        insert(db, "too-old", minutes_ago=24 * 60 + 1)
        insert(db, "oldest", minutes_ago=24 * 60)
        insert(db, "middle", minutes_ago=5)
        insert(db, "now", minutes_ago=0)
        insert(db, "future", minutes_ago=-1)

        page = listing()

        assert self._ids(page, field) == ["now", "middle", "oldest"]
        assert page.next_cursor is None

    def test_the_time_range_includes_both_ends(self, db, listing, filter_model, field, insert):
        for minutes in (10, 20, 30, 40):
            insert(db, f"m{minutes}", minutes_ago=minutes)

        filters = filter_model(from_ts=T0 - timedelta(minutes=30), to_ts=T0 - timedelta(minutes=20))

        assert self._ids(listing(filters), field) == ["m20", "m30"]

    def test_pages_split_rows_that_share_a_timestamp_exactly_once(self, db, listing, filter_model, field, insert):
        for name in ("a", "b", "c", "d", "e"):
            insert(db, name, minutes_ago=1)

        seen, cursor = [], None
        while True:
            page = listing(None, cursor, 2)
            seen += self._ids(page, field)
            cursor = page.next_cursor
            if cursor is None:
                break

        assert seen == ["e", "d", "c", "b", "a"]

    def test_a_row_added_after_the_first_page_does_not_shift_the_next(self, db, listing, filter_model, field, insert):
        for index, name in enumerate(("a", "b", "c")):
            insert(db, name, minutes_ago=10 + index)
        first = listing(limit=1)

        insert(db, "new", minutes_ago=1)

        assert self._ids(listing(cursor=first.next_cursor), field) == ["b", "c"]

    def test_an_empty_table_is_an_empty_last_page(self, listing, filter_model, field, insert):
        page = listing()

        assert self._ids(page, field) == []
        assert page.next_cursor is None

    @pytest.mark.parametrize("limit", [0, -1, 501, True, 1.5])
    def test_a_limit_out_of_range_is_refused(self, listing, filter_model, field, insert, limit):
        with pytest.raises(ValueError, match="limit must be an integer between 1 and 500"):
            listing(limit=limit)

    def test_the_bounds_are_accepted(self, db, listing, filter_model, field, insert):
        insert(db, "row")

        filters = filter_model(from_ts=T0 - timedelta(days=366), to_ts=T0)

        assert self._ids(listing(filters, limit=500), field) == ["row"]

    def test_a_range_that_is_inverted_or_too_long_is_refused(self, listing, filter_model, field, insert):
        with pytest.raises(ValueError, match="is after to_ts"):
            listing(filter_model(from_ts=T0, to_ts=T0 - timedelta(seconds=1)))
        with pytest.raises(ValueError, match="at most 366 days"):
            listing(filter_model(from_ts=T0 - timedelta(days=366, seconds=1), to_ts=T0))

    def test_a_forged_cursor_is_refused(self, listing, filter_model, field, insert):
        with pytest.raises(ValueError, match="cursor"):
            listing(cursor="nope")

    def test_a_misspelled_filter_is_refused_rather_than_matching_everything(self, listing, filter_model, field, insert):
        with pytest.raises(ValidationError):
            filter_model(event_typos=["order.created"])

    def test_it_accepts_no_session(self, listing, filter_model, field, insert):
        assert list(inspect.signature(listing).parameters) == ["filters", "cursor", "limit"]


class TestListJobs:
    @pytest.fixture(autouse=True)
    def _rows(self, db):
        _job(db, "a", minutes_ago=4, status="completed", subscriber_id="invoice", queue="default")
        _job(db, "b", minutes_ago=3, status="dead_letter", subscriber_id="mail", queue="mail")
        _job(db, "c", minutes_ago=2, status="pending", subscriber_id="mail", queue="mail", event_type="user.created")
        _job(db, "d", minutes_ago=1, status="dead_letter", subscriber_id="invoice", queue="default")

    @pytest.mark.parametrize(
        ("filters", "expected"),
        [
            ({}, ["d", "c", "b", "a"]),
            ({"statuses": ["dead_letter"]}, ["d", "b"]),
            ({"statuses": ["pending", "completed"]}, ["c", "a"]),
            ({"subscriber_ids": ["mail"]}, ["c", "b"]),
            ({"queues": ["default"]}, ["d", "a"]),
            ({"event_types": ["user.created"]}, ["c"]),
            ({"statuses": ["dead_letter"], "queues": ["mail"], "event_types": ["order.created"]}, ["b"]),
            ({"statuses": ["pending"], "queues": ["default"]}, []),
            ({"statuses": []}, []),
            ({"subscriber_ids": []}, []),
            ({"queues": []}, []),
            ({"event_types": []}, []),
        ],
    )
    def test_each_filter_narrows(self, filters, expected):
        assert _jobs(**filters) == expected

    def test_a_row_is_the_jobs_detail_without_its_history(self):
        [row] = jasil_admin.list_jobs(jasil_admin.JobFilters(statuses=["completed"])).jobs

        detail = jasil_admin.get_job("a")

        assert row.model_dump() == detail.model_dump(exclude={"history", "attempts_recorded"})


class TestPayloadsStayInTheDatabase:
    """A payload can be large and hold personal data, so a listing does not even select it."""

    @pytest.mark.parametrize(
        ("listing", "insert"),
        [
            pytest.param(jasil_admin.list_jobs, _job, id="jobs"),
        ],
    )
    def test_neither_the_result_nor_the_query_holds_it(self, db, db_engine, listing, insert):
        insert(db, "row")
        statements = []

        def record(_connection, _cursor, statement, *_rest) -> None:
            statements.append(statement)

        sqlalchemy_event.listen(db_engine, "before_cursor_execute", record)
        try:
            page = listing()
        finally:
            sqlalchemy_event.remove(db_engine, "before_cursor_execute", record)

        assert "payload" not in page.model_dump_json()
        assert statements and not any("payload" in statement for statement in statements)
