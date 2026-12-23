"""The paged operator listings: ``list_jobs``, ``list_events`` and ``list_attempts``.

The rows are inserted directly, so every filterable column is under the test's control; the state machine that
writes them in production is covered by ``test_jobs``, ``test_event_log`` and ``test_job_attempts``.
"""

import inspect
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError
from sqlalchemy import event as sqlalchemy_event

import jasil.admin as jasil_admin
import jasil.jobs.crud as jobs_crud
import jasil.settings as settings
import jasil.testing as jasil_testing
from jasil.event_log.models import EventLog
from jasil.events import META_REQUEST_ID, new_event
from jasil.jobs.models import JobAttempt, ProcessingJob
from jasil.jobs.registry import JobHandlerRegistry
from jasil.jobs.runner import JobRunner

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


def _event(db, event_id, *, minutes_ago=0, **overrides) -> None:
    values = {
        "id": event_id,
        "event_type": "order.created",
        "event_source": "test",
        "event_payload": {"secret": "payload-value"},
        "event_metadata": None,
        "status": "completed",
        "created_at": T0 - timedelta(minutes=minutes_ago),
    }
    db.add(EventLog(**values | overrides))
    db.commit()


def _attempt(db, attempt_id, *, minutes_ago=0, **overrides) -> None:
    values = {
        "id": attempt_id,
        "job_id": f"job-{attempt_id}",
        "event_id": f"event-{attempt_id}",
        "event_type": "order.created",
        "subscriber_id": "invoice",
        "queue": "default",
        "attempt": 1,
        "worker_id": "worker-1",
        "claimed_at": T0 - timedelta(minutes=minutes_ago),
        "outcome": "completed",
    }
    db.add(JobAttempt(**values | overrides))
    db.commit()


def _jobs(**filters) -> list[str]:
    return [job.id for job in jasil_admin.list_jobs(jasil_admin.JobFilters(**filters)).jobs]


def _events(**filters) -> list[str]:
    return [event.id for event in jasil_admin.list_events(jasil_admin.EventFilters(**filters)).events]


def _attempts(**filters) -> list[str]:
    return [attempt.id for attempt in jasil_admin.list_attempts(jasil_admin.AttemptFilters(**filters)).attempts]


#: (listing, its filter model, the page's row field, the row inserter)
LISTINGS = [
    pytest.param(jasil_admin.list_jobs, jasil_admin.JobFilters, "jobs", _job, id="jobs"),
    pytest.param(jasil_admin.list_events, jasil_admin.EventFilters, "events", _event, id="events"),
    pytest.param(jasil_admin.list_attempts, jasil_admin.AttemptFilters, "attempts", _attempt, id="attempts"),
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

    def test_a_filter_matches_the_exact_text(self, db, listing, filter_model, field, insert):
        """MySQL and MariaDB compare text ignoring case, accents and, in some collations, trailing spaces."""
        for name, event_type in (("plain", "cafe"), ("upper", "CAFÉ"), ("accent", "café"), ("space", "café ")):
            insert(db, name, event_type=event_type)

        assert self._ids(listing(filter_model(event_types=["café"])), field) == ["accent"]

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


class TestListEvents:
    @pytest.fixture
    def rows(self, db):
        _event(db, "a", minutes_ago=3, status="failed", error_message="boom", event_metadata={META_REQUEST_ID: "r1"})
        _event(db, "b", minutes_ago=2, status="queued", event_metadata={META_REQUEST_ID: "r2", "extra": "r1"})
        _event(db, "c", minutes_ago=1, status="completed", event_type="user.created")

    @pytest.mark.parametrize(
        ("filters", "expected"),
        [
            ({}, ["c", "b", "a"]),
            ({"statuses": ["failed", "queued"]}, ["b", "a"]),
            ({"event_types": ["user.created"]}, ["c"]),
            ({"request_id": "r1"}, ["a"]),
            ({"request_id": "r1", "statuses": ["queued"]}, []),
            ({"request_id": "R1"}, []),
            ({"request_id": "r1 "}, []),
            ({"request_id": "r"}, []),
            ({"request_id": ""}, []),
            ({"statuses": []}, []),
            ({"event_types": []}, []),
        ],
    )
    def test_each_filter_narrows(self, rows, filters, expected):
        assert _events(**filters) == expected

    def test_events_without_a_request_id_never_match_one(self, db):
        _event(db, "no-metadata", event_metadata=None)
        _event(db, "empty", event_metadata={})
        _event(db, "null", event_metadata={META_REQUEST_ID: None})
        _event(db, "elsewhere", event_metadata={"nested": {META_REQUEST_ID: "r1"}})

        assert _events(request_id="r1") == []
        assert _events(request_id="null") == []

    def test_a_request_id_with_special_characters_matches_only_itself(self, db):
        request_ids = ['a"b', "a'b", "a\\b", "a\\\\b", "a%b", "a_b", "axb", "%", "a\nb", 'x", "y": "z', "é", "e", "🚲"]
        for index, request_id in enumerate(request_ids):
            _event(db, f"event-{index}", event_metadata={META_REQUEST_ID: request_id})

        assert {request_id: _events(request_id=request_id) for request_id in request_ids} == {
            request_id: [f"event-{index}"] for index, request_id in enumerate(request_ids)
        }

    def test_a_row_carries_the_whole_lifecycle_but_the_payload(self, db):
        _event(
            db,
            "a",
            status="failed",
            handler_name="h",
            worker_id="w",
            error_message="boom",
            retry_count=2,
            processing_time_ms=7,
            event_metadata={META_REQUEST_ID: "r1", "extra": 1},
            processed_at=T0,
            completed_at=T0,
        )

        [row] = jasil_admin.list_events().events

        assert row.model_dump(exclude={"created_at", "processed_at", "completed_at"}) == {
            "id": "a",
            "event_type": "order.created",
            "event_source": "test",
            "status": "failed",
            "handler_name": "h",
            "worker_id": "w",
            "error_message": "boom",
            "retry_count": 2,
            "processing_time_ms": 7,
            "event_metadata": {META_REQUEST_ID: "r1", "extra": 1},
        }
        assert None not in (row.created_at, row.processed_at, row.completed_at)


class TestPayloadsStayInTheDatabase:
    """A payload can be large and hold personal data, so a listing does not even select it."""

    @pytest.mark.parametrize(
        ("listing", "insert"),
        [
            pytest.param(jasil_admin.list_jobs, _job, id="jobs"),
            pytest.param(jasil_admin.list_events, _event, id="events"),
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


class TestListAttempts:
    @pytest.fixture
    def rows(self, db):
        _attempt(db, "a", minutes_ago=4, outcome="failed", worker_id="w1")
        _attempt(db, "b", minutes_ago=3, outcome="completed", worker_id="w2", subscriber_id="mail", queue="mail")
        _attempt(db, "c", minutes_ago=2, outcome="lease_expired", worker_id="w1", event_type="user.created")
        _attempt(db, "open", minutes_ago=1, outcome=None, worker_id="w2")

    @pytest.mark.parametrize(
        ("filters", "expected"),
        [
            ({}, ["open", "c", "b", "a"]),
            ({"outcomes": ["failed", "lease_expired"]}, ["c", "a"]),
            ({"subscriber_ids": ["mail"]}, ["b"]),
            ({"queues": ["default"]}, ["open", "c", "a"]),
            ({"event_types": ["user.created"]}, ["c"]),
            ({"worker_id": "w2"}, ["open", "b"]),
            ({"worker_id": "w2", "outcomes": ["completed"]}, ["b"]),
            ({"worker_id": "nope"}, []),
            ({"outcomes": []}, []),
            ({"subscriber_ids": []}, []),
            ({"queues": []}, []),
            ({"event_types": []}, []),
        ],
    )
    def test_each_filter_narrows(self, rows, filters, expected):
        assert _attempts(**filters) == expected

    def test_the_worker_filter_matches_the_exact_text(self, db):
        _attempt(db, "lower", worker_id="host-a:1")
        _attempt(db, "upper", worker_id="HOST-A:1")

        assert _attempts(worker_id="host-a:1") == ["lower"]

    def test_a_job_that_failed_and_then_completed_is_found_by_its_failure(self, db, session_factory, clock):
        registry = JobHandlerRegistry()
        outcomes = iter([RuntimeError("boom"), None])

        def handler(_event) -> None:
            error = next(outcomes)
            if error is not None:
                raise error

        registry.register("order.created", "invoice", handler)
        job_id = jobs_crud.insert_job(
            new_event("order.created", {}, source="test"), "invoice", max_attempts=3, now=T0, db=db
        )
        runner = JobRunner(
            registry=registry,
            clock=clock,
            session_factory=session_factory,
            worker_id="worker-1",
            lease_seconds=60,
            max_runtime_seconds=600,
            heartbeat_interval_seconds=15,
            batch_size=10,
            backoff_base_seconds=1,
            backoff_max_seconds=1,
        )
        runner.run_once()
        clock.moment = T0 + timedelta(minutes=5)
        runner.run_once()

        page = jasil_admin.list_attempts(jasil_admin.AttemptFilters(outcomes=["failed"]))

        assert jasil_admin.get_job(job_id).status == "completed"
        assert [(attempt.job_id, attempt.error) for attempt in page.attempts] == [(job_id, "RuntimeError: boom")]

    def test_an_attempt_whose_job_was_pruned_is_still_listed(self, db):
        _job(db, "kept")
        _attempt(db, "a", minutes_ago=2, job_id="kept")
        _attempt(db, "b", minutes_ago=1, job_id="pruned")

        assert _attempts() == ["b", "a"]

    def test_it_says_whether_attempts_are_recorded(self, db, tmp_path, clock):
        assert jasil_admin.list_attempts().attempts_recorded is True

        jasil_testing.install_test_platform(
            tmp_path, clock=clock, settings=settings.JasilSettings(jobs=settings.JobSettings(record_attempts=False))
        )

        assert jasil_admin.list_attempts().attempts_recorded is False
