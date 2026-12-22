"""PostgreSQL conformance for adopting a baseline schema.

Skipped on the SQLite developer default and the MySQL/MariaDB matrix jobs; no SQL
is mocked here.
"""

from datetime import UTC, datetime

import pytest
from sqlalchemy import create_engine, inspect, text
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy.orm import Session

from jasil import migrations
from jasil.audit import _postgres as audit_pg
from jasil.event_log import crud as event_log_crud
from jasil.event_log.schema import EventFilters
from jasil.orm import legacy_table_names

pytest.importorskip("alembic", reason="migrations require the 'migrations' extra")


@pytest.fixture
def engine(mapped_base, database_url):
    engine = create_engine(database_url)
    if engine.dialect.name != "postgresql":
        engine.dispose()
        pytest.skip("requires the real PostgreSQL test service")

    def clean() -> None:
        mapped_base.metadata.drop_all(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {migrations.VERSION_TABLE}")
            for name in sorted(legacy_table_names()):
                connection.exec_driver_sql(f"DROP TABLE IF EXISTS {name}")
            # rev0006's functions outlive the tables; see ``test_migrations._drop_everything``.
            schema = connection.execute(text("SELECT current_schema()")).scalar_one()
            for statement in audit_pg.uninstall_statements(schema):
                connection.exec_driver_sql(statement)

    clean()
    yield engine
    clean()
    engine.dispose()


def test_a_rev0001_database_is_adopted_then_upgraded_to_head(engine):
    migrations.upgrade(engine, "rev0001")
    with engine.begin() as connection:
        connection.exec_driver_sql(f"DROP TABLE {migrations.VERSION_TABLE}")

    assert migrations.adopt_existing_schema(engine) is True
    assert migrations.db_revision(engine) == "rev0001"

    migrations.upgrade(engine)
    migrations.verify_schema_current(engine)
    inspector = inspect(engine)
    assert {"jasil_job_workers", "jasil_job_attempts"} <= set(inspector.get_table_names())
    assert "queue" in {column["name"] for column in inspector.get_columns("jasil_processing_jobs")}


def test_a_rev0001_database_without_the_gin_index_fails_closed(engine):
    migrations.upgrade(engine, "rev0001")
    with engine.begin() as connection:
        connection.exec_driver_sql(f"DROP TABLE {migrations.VERSION_TABLE}")
        connection.exec_driver_sql("DROP INDEX idx_event_log_metadata_gin")

    with pytest.raises(migrations.SchemaCompatibilityError, match=r"closest revision.*idx_event_log_metadata_gin"):
        migrations.adopt_existing_schema(engine)

    assert migrations.db_revision(engine) is None


def test_the_rename_keeps_the_gin_index_and_the_unique_constraint(engine):
    """PostgreSQL renames in place; the Postgres-only GIN index must follow its table."""
    migrations.upgrade(engine, "rev0002")

    migrations.upgrade(engine)

    inspector = inspect(engine)
    assert "idx_jasil_event_log_metadata_gin" in {i["name"] for i in inspector.get_indexes("jasil_event_log")}
    assert "idx_event_log_metadata_gin" not in {i["name"] for i in inspector.get_indexes("jasil_event_log")}
    assert [c["name"] for c in inspector.get_unique_constraints("jasil_processing_jobs")] == [
        "uq_jasil_processing_jobs_event_subscriber"
    ]
    assert not set(inspector.get_table_names()) & legacy_table_names()


def test_a_fresh_install_is_prefixed_and_has_the_gin_index(engine):
    migrations.upgrade(engine)

    assert "idx_jasil_event_log_metadata_gin" in {i["name"] for i in inspect(engine).get_indexes("jasil_event_log")}


def test_the_renamed_schema_is_adopted_and_requires_the_prefixed_gin_index(engine):
    migrations.upgrade(engine, "rev0002")
    migrations.upgrade(engine)
    with engine.begin() as connection:
        connection.exec_driver_sql(f"DROP TABLE {migrations.VERSION_TABLE}")
        connection.exec_driver_sql("DROP INDEX idx_jasil_event_log_metadata_gin")

    with pytest.raises(migrations.SchemaCompatibilityError, match=r"jasil_event_log.*missing index"):
        migrations.adopt_existing_schema(engine)


def test_the_rename_downgrades_in_place(engine):
    migrations.upgrade(engine)

    migrations.downgrade(engine, "rev0002")

    inspector = inspect(engine)
    assert legacy_table_names() <= set(inspector.get_table_names())
    assert "idx_event_log_metadata_gin" in {i["name"] for i in inspector.get_indexes("event_log")}


def test_the_request_id_filter_of_the_event_listing_can_use_the_gin_index(engine):
    """``@>`` matches the ``jsonb_path_ops`` operator class; ``->>`` would leave the index unused."""
    migrations.upgrade(engine)
    captured = []

    def capture(_connection, _cursor, statement, parameters, *_rest) -> None:
        captured.append((statement, parameters))

    sqlalchemy_event.listen(engine, "before_cursor_execute", capture)
    try:
        with Session(engine) as db:
            event_log_crud.list_events(
                EventFilters(request_id="r1"), now=datetime(2026, 1, 1, tzinfo=UTC), db=db, cursor=None, limit=100
            )
    finally:
        sqlalchemy_event.remove(engine, "before_cursor_execute", capture)
    [(statement, parameters)] = [entry for entry in captured if "jasil_event_log" in entry[0]]

    with engine.begin() as connection:
        # The table is empty, so the planner would rather scan it: ask what it can use, not what it prefers.
        connection.exec_driver_sql("SET LOCAL enable_seqscan = off")
        connection.exec_driver_sql("DROP INDEX idx_jasil_event_log_created")
        plan = "\n".join(connection.exec_driver_sql(f"EXPLAIN {statement}", parameters).scalars())

    assert "idx_jasil_event_log_metadata_gin" in plan
