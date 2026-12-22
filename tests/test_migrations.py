"""Packaged Alembic migrations.

The failure that matters here is **drift**: the migration creating a schema that
differs from what the models declare. Hosts using ``create_all`` in tests and
migrations in production would then run against two different schemas, and the
difference would only surface in production. ``test_the_migration_matches_the_models``
is the guard for that.
"""

import importlib.util
import logging
import re
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import ClassVar

import pytest
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy import (
    CheckConstraint,
    Column,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    UniqueConstraint,
    create_engine,
    inspect,
    text,
)

from jasil import migrations
from jasil.audit import _mysql as audit_mysql
from jasil.audit import _postgres as audit_pg
from jasil.orm import jasil_table_names, legacy_table_names

pytest.importorskip("alembic", reason="migrations require the 'migrations' extra")


@pytest.fixture
def engine(mapped_base, database_url):
    engine = create_engine(database_url)
    _drop_everything(engine, mapped_base)
    yield engine
    # A real server is shared across the run, so leave nothing behind.
    _drop_everything(engine, mapped_base)
    engine.dispose()


def _drop_everything(engine, mapped_base) -> None:
    """Remove JASIL's tables, its Alembic version table and the audit functions, if present."""
    mapped_base.metadata.drop_all(engine)
    with engine.begin() as connection:
        connection.exec_driver_sql(f"DROP TABLE IF EXISTS {migrations.VERSION_TABLE}")
        # Tables from before the ``jasil_`` prefix, left by a test that migrated
        # only to an older revision.
        for name in sorted(legacy_table_names()):
            connection.exec_driver_sql(f"DROP TABLE IF EXISTS {name}")
        # The audit routines (rev0006 on PostgreSQL, rev0008 on MySQL) outlive the tables: left behind,
        # they make a later test's plain ``create_all`` schema look partitioned to audit maintenance.
        if engine.dialect.name == "postgresql":
            schema = connection.execute(text("SELECT current_schema()")).scalar_one()
            for statement in audit_pg.uninstall_statements(schema):
                connection.exec_driver_sql(statement)
        if engine.dialect.name in ("mysql", "mariadb"):
            schema = connection.execute(text("SELECT DATABASE()")).scalar_one()
            for statement in audit_mysql.uninstall_statements(schema):
                connection.exec_driver_sql(statement)


def _drop_version_table(engine) -> None:
    with engine.begin() as connection:
        connection.exec_driver_sql(f"DROP TABLE {migrations.VERSION_TABLE}")


def _copied_jasil_metadata(mapped_base) -> MetaData:
    metadata = MetaData()
    for table_name in jasil_table_names():
        mapped_base.metadata.tables[table_name].to_metadata(metadata)
    return metadata


def _revision_metadata(revision: str) -> MetaData:
    """The schema ``revision`` builds, derived from the migrations' own downgrades."""
    return next(metadata for rev, metadata in migrations._revision_schemas() if rev == revision)


def _schema(engine) -> dict[str, dict]:
    """Snapshot JASIL's tables as {table: {column: type_string}}, the types as the database dialect spells them.

    ``str(type)`` compiles for the default dialect, which leaves out a MySQL ``DATETIME(6)``'s precision.
    """
    inspector = inspect(engine)
    present = set(inspector.get_table_names()) & jasil_table_names()
    return {
        table: {
            column["name"]: column["type"].compile(dialect=engine.dialect) for column in inspector.get_columns(table)
        }
        for table in present
    }


def _indexes(engine) -> dict[str, set[str]]:
    inspector = inspect(engine)
    present = set(inspector.get_table_names()) & jasil_table_names()
    return {table: {index["name"] for index in inspector.get_indexes(table)} for table in present}


class TestUpgrade:
    def test_it_creates_every_jasil_table(self, engine):
        migrations.upgrade(engine)

        assert set(inspect(engine).get_table_names()) >= jasil_table_names()

    def test_it_records_the_head_revision(self, engine):
        migrations.upgrade(engine)

        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_it_uses_a_dedicated_version_table(self, engine):
        """The host owns ``alembic_version``; colliding with it would make one
        project's history overwrite the other's."""
        migrations.upgrade(engine)

        tables = set(inspect(engine).get_table_names())
        assert migrations.VERSION_TABLE in tables
        assert "alembic_version" not in tables

    def test_it_is_idempotent(self, engine):
        migrations.upgrade(engine)

        migrations.upgrade(engine)

        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_existing_jobs_become_default_queue_jobs(self, engine):
        migrations.upgrade(engine, "rev0001")
        with engine.begin() as connection:
            connection.execute(
                text(
                    """INSERT INTO processing_jobs (
                        id, event_id, event_type, subscriber_id, source, payload,
                        max_attempts, available_at, created_at, updated_at
                    ) VALUES (
                        'job-1', 'event-1', 'event.created', 'subscriber', 'test', '{}',
                        3, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                    )"""
                )
            )

        migrations.upgrade(engine)

        with engine.connect() as connection:
            assert (
                connection.execute(text("SELECT queue FROM jasil_processing_jobs WHERE id = 'job-1'")).scalar_one()
                == "default"
            )

    def test_old_writers_receive_the_database_default_queue(self, engine):
        migrations.upgrade(engine)

        with engine.begin() as connection:
            connection.execute(
                text(
                    """INSERT INTO jasil_processing_jobs (
                        id, event_id, event_type, subscriber_id, source, payload,
                        max_attempts, available_at, created_at, updated_at
                    ) VALUES (
                        'job-1', 'event-1', 'event.created', 'subscriber', 'test', '{}',
                        3, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                    )"""
                )
            )

        with engine.connect() as connection:
            assert (
                connection.execute(text("SELECT queue FROM jasil_processing_jobs WHERE id = 'job-1'")).scalar_one()
                == "default"
            )


class TestNoDrift:
    # The migration adds one index the ORM cannot declare: a PostgreSQL-only GIN
    # index on ``event_metadata`` (jsonb_path_ops) for ``@>`` correlation
    # queries. SQLite cannot build it, so it is created in the migration rather
    # than in ``__table_args__`` — an intentional difference, not drift.
    DIALECT_ONLY_INDEXES: ClassVar[frozenset[str]] = frozenset({"idx_jasil_event_log_metadata_gin"})

    def test_the_migration_matches_the_models(self, engine, mapped_base):
        """A migrated database and a ``create_all`` database must be identical.

        Drift here means tests (create_all) and production (migrations) run
        against different schemas. Both halves run against the *same* database in
        turn, so this holds on whichever backend the suite is pointed at.
        """
        migrations.upgrade(engine)
        migrated = _schema(engine)
        _drop_everything(engine, mapped_base)

        mapped_base.metadata.create_all(engine)
        created = _schema(engine)

        assert migrated == created

    @staticmethod
    def _same_boolean_default(
        context, inspected_column, metadata_column, inspected_default, metadata_default, rendered
    ):
        """Compare a boolean column's default as a boolean; ``None`` leaves every other default to alembic.

        The models say ``false()`` and MySQL reflects the stored ``0`` as the text ``'0'``, which alembic reads as a
        different default. A default that is not the same boolean is still a difference.
        """
        from sqlalchemy import Boolean
        from sqlalchemy.sql.elements import False_, True_

        if not isinstance(metadata_column.type, Boolean) or inspected_default is None:
            return None
        wanted = {False_: False, True_: True}.get(type(getattr(metadata_default, "arg", None)))
        found = {"0": False, "false": False, "1": True, "true": True}.get(str(inspected_default).strip("'\"()").lower())
        if wanted is None or found is None:
            return None
        return wanted != found

    def _diff(self, engine, mapped_base) -> list:
        """What alembic's autogenerate would change to make the database match the models, for JASIL's tables."""
        with engine.connect() as connection:
            context = MigrationContext.configure(
                connection,
                opts={
                    "compare_type": True,
                    "compare_server_default": self._same_boolean_default,
                    "include_object": migrations.jasil_include_object,
                    "version_table": migrations.VERSION_TABLE,
                },
            )
            diff = compare_metadata(context, mapped_base.metadata)
        # The PostgreSQL-only GIN index (see DIALECT_ONLY_INDEXES) is the one intended difference.
        return [
            change
            for change in diff
            if not (change[0] == "remove_index" and change[1].name in self.DIALECT_ONLY_INDEXES)
        ]

    def test_a_fresh_install_has_nothing_to_autogenerate(self, engine, mapped_base):
        """Types, nullability, server defaults, indexes, unique constraints and foreign keys all compare equal."""
        migrations.upgrade(engine)

        assert self._diff(engine, mapped_base) == []

    def test_a_legacy_install_migrated_through_the_rename_has_nothing_to_autogenerate(self, engine, mapped_base):
        migrations.upgrade(engine, "rev0002")
        migrations.upgrade(engine)

        assert self._diff(engine, mapped_base) == []

    def test_primary_keys_and_check_constraints_match_the_models(self, engine, mapped_base):
        """Autogenerate does not compare either, so they are read back and compared here."""
        migrations.upgrade(engine)
        inspector = inspect(engine)

        for table_name in sorted(jasil_table_names()):
            table = mapped_base.metadata.tables[table_name]
            assert inspector.get_pk_constraint(table_name)["constrained_columns"] == [
                column.name for column in table.primary_key.columns
            ], table_name
            expected = {c.name for c in table.constraints if isinstance(c, CheckConstraint) and c.name}
            assert {c["name"] for c in inspector.get_check_constraints(table_name)} >= expected, table_name

    def test_the_indexes_match_the_models(self, engine, mapped_base):
        migrations.upgrade(engine)
        migrated = _indexes(engine)
        _drop_everything(engine, mapped_base)

        mapped_base.metadata.create_all(engine)
        created = _indexes(engine)

        assert {table: names - self.DIALECT_ONLY_INDEXES for table, names in migrated.items()} == created

    def test_postgres_gets_the_metadata_gin_index(self, engine):
        """It is what makes ``event_metadata @> '{...}'`` usable on a large trail."""
        if engine.dialect.name != "postgresql":
            pytest.skip("GIN indexes are PostgreSQL-only")

        migrations.upgrade(engine)

        assert "idx_jasil_event_log_metadata_gin" in _indexes(engine)["jasil_event_log"]

    def test_the_unique_constraint_survives_the_migration(self, engine):
        """``(event_id, subscriber_id)`` uniqueness is the idempotent-consumer
        guarantee; losing it in the migration would let a subscriber run twice."""
        migrations.upgrade(engine)

        constraints = inspect(engine).get_unique_constraints("jasil_processing_jobs")

        assert any(set(c["column_names"]) == {"event_id", "subscriber_id"} for c in constraints)


class TestDowngrade:
    def test_it_removes_every_jasil_table(self, engine):
        migrations.upgrade(engine)

        migrations.downgrade(engine, "base")

        assert not set(inspect(engine).get_table_names()) & jasil_table_names()

    def test_the_durable_job_additions_can_downgrade_and_upgrade_again(self, engine):
        migrations.upgrade(engine)

        migrations.downgrade(engine, "rev0001")

        tables = set(inspect(engine).get_table_names())
        assert "queue" not in {column["name"] for column in inspect(engine).get_columns("processing_jobs")}
        assert not tables & {"job_workers", "job_attempts", "jasil_job_workers", "jasil_job_attempts"}

        migrations.upgrade(engine)

        tables = set(inspect(engine).get_table_names())
        assert "queue" in {column["name"] for column in inspect(engine).get_columns("jasil_processing_jobs")}
        assert {"jasil_job_workers", "jasil_job_attempts"} <= tables
        columns = {column["name"] for column in inspect(engine).get_columns("jasil_job_attempts")}
        assert {"job_id", "worker_id", "attempt", "outcome", "duration_ms", "claimed_at"} <= columns
        indexes = {index["name"] for index in inspect(engine).get_indexes("jasil_job_attempts")}
        assert {
            "idx_jasil_job_attempts_job",
            "idx_jasil_job_attempts_worker",
            "idx_jasil_job_attempts_event",
        } <= indexes
        claim = next(
            index
            for index in inspect(engine).get_indexes("jasil_processing_jobs")
            if index["name"] == "idx_jasil_processing_jobs_queue_claim"
        )
        assert claim["column_names"] == ["status", "queue", "available_at"]


class TestDowngradeOfAnInterruptedInstall:
    """A fresh install creates prefixed tables from ``rev0001`` on, so one stopped early has to downgrade as such."""

    @pytest.fixture
    def interrupted(self, engine, monkeypatch):
        def install_to(revision: str) -> None:
            with monkeypatch.context() as patch:
                patch.setattr(migrations, "_fresh_install_prefix", lambda _connection, _revision: "jasil_")
                migrations.upgrade(engine, revision)

        return install_to

    @pytest.mark.parametrize("revision", ["rev0001", "rev0002"])
    def test_it_downgrades_to_base_and_leaves_no_jasil_table(self, engine, interrupted, revision):
        interrupted(revision)
        assert migrations.db_revision(engine) == revision
        assert set(inspect(engine).get_table_names()) & jasil_table_names()

        migrations.downgrade(engine, "base")

        assert migrations.db_revision(engine) is None
        assert not set(inspect(engine).get_table_names()) & (jasil_table_names() | legacy_table_names())

    def test_it_downgrades_one_revision_and_upgrades_again(self, engine, interrupted):
        interrupted("rev0002")

        migrations.downgrade(engine, "rev0001")
        migrations.upgrade(engine)

        assert migrations.db_revision(engine) == migrations.head_revision()
        assert jasil_table_names() <= set(inspect(engine).get_table_names())

    def test_a_legacy_install_at_rev0002_downgrades_to_base(self, engine):
        migrations.upgrade(engine, "rev0002")
        assert legacy_table_names() <= set(inspect(engine).get_table_names())

        migrations.downgrade(engine, "base")

        assert not set(inspect(engine).get_table_names()) & (jasil_table_names() | legacy_table_names())


class TestPrefixDecisionUnderTheLock:
    """Another process may be part-way through ``rev0001`` while the lock is held, so the decision waits for the lock."""

    @pytest.fixture
    def events(self, monkeypatch):
        events: list[str] = []
        lock = migrations._one_run_at_a_time
        decide = migrations._migration_prefix

        @contextmanager
        def recording_lock(connection):
            with lock(connection):
                events.append("locked")
                yield
            events.append("unlocked")

        def recording_decision(connection, command_name, revision):
            events.append("decided")
            return decide(connection, command_name, revision)

        monkeypatch.setattr(migrations, "_one_run_at_a_time", recording_lock)
        monkeypatch.setattr(migrations, "_migration_prefix", recording_decision)
        return events

    def test_an_upgrade_decides_while_the_lock_is_held(self, engine, events):
        migrations.upgrade(engine)

        assert events == ["locked", "decided", "unlocked"]

    def test_a_downgrade_decides_while_the_lock_is_held(self, engine, events):
        migrations.upgrade(engine)
        events.clear()

        migrations.downgrade(engine, "base")

        assert events == ["locked", "decided", "unlocked"]
        assert not set(inspect(engine).get_table_names()) & jasil_table_names()


class TestPrefixRename:
    def test_rows_survive_the_rename(self, engine):
        migrations.upgrade(engine, "rev0002")
        with engine.begin() as connection:
            connection.execute(
                text(
                    """INSERT INTO processing_jobs (
                        id, event_id, event_type, subscriber_id, source, payload,
                        max_attempts, available_at, created_at, updated_at
                    ) VALUES (
                        'job-1', 'event-1', 'event.created', 'subscriber', 'test', '{}',
                        3, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                    )"""
                )
            )

        migrations.upgrade(engine)

        with engine.connect() as connection:
            assert connection.execute(text("SELECT event_id FROM jasil_processing_jobs")).scalar_one() == "event-1"

    def test_no_unprefixed_table_or_index_is_left_behind(self, engine):
        migrations.upgrade(engine)

        inspector = inspect(engine)
        assert not set(inspector.get_table_names()) & legacy_table_names()
        names = {index["name"] for table in jasil_table_names() for index in inspector.get_indexes(table)}
        assert names
        assert all(name.startswith(("idx_jasil_", "sqlite_autoindex_", "uq_jasil_")) for name in names), names

    def test_the_unique_constraint_is_renamed(self, engine):
        migrations.upgrade(engine)

        constraints = inspect(engine).get_unique_constraints("jasil_processing_jobs")

        assert [c["name"] for c in constraints if set(c["column_names"]) == {"event_id", "subscriber_id"}] == [
            "uq_jasil_processing_jobs_event_subscriber"
        ]

    def test_the_rename_downgrades_to_the_unprefixed_schema_and_back(self, engine):
        migrations.upgrade(engine)

        migrations.downgrade(engine, "rev0002")

        inspector = inspect(engine)
        tables = set(inspector.get_table_names())
        assert legacy_table_names() <= tables
        assert not tables & jasil_table_names()
        assert any(
            set(c["column_names"]) == {"event_id", "subscriber_id"}
            and c["name"] == "uq_processing_jobs_event_subscriber"
            for c in inspector.get_unique_constraints("processing_jobs")
        )
        assert {"idx_event_log_created", "idx_event_log_type_status"} <= {
            index["name"] for index in inspector.get_indexes("event_log")
        }

        migrations.upgrade(engine)

        assert jasil_table_names() <= set(inspect(engine).get_table_names())

    def test_the_downgrade_refuses_to_take_an_unprefixed_name_the_host_owns(self, engine):
        """The prefix exists so a host's own ``event_log`` can coexist; renaming back onto it must not start."""
        migrations.upgrade(engine)
        with engine.begin() as connection:
            connection.execute(text("CREATE TABLE event_log (id INTEGER PRIMARY KEY)"))
            connection.execute(text("CREATE TABLE job_workers (id INTEGER PRIMARY KEY)"))

        with pytest.raises(RuntimeError, match="event_log, job_workers"):
            migrations.downgrade(engine, "rev0002")

        tables = set(inspect(engine).get_table_names())
        renamed_by_rev0003 = {f"jasil_{name}" for name in legacy_table_names()}
        assert renamed_by_rev0003 <= tables
        assert {"event_log", "job_workers"} <= tables


class TestDeadLetterNotified:
    def test_existing_dead_letters_are_not_called_back_after_the_upgrade(self, engine):
        migrations.upgrade(engine, "rev0003")
        with engine.begin() as connection:
            for status in ("dead_letter", "pending"):
                connection.execute(
                    text(
                        """INSERT INTO jasil_processing_jobs (
                            id, event_id, event_type, subscriber_id, source, payload, status,
                            max_attempts, available_at, created_at, updated_at
                        ) VALUES (
                            :status, :event_id, 'a.b', 's', 't', '{}', :status,
                            1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
                        )"""
                    ),
                    {"status": status, "event_id": f"e-{status}"},
                )

        migrations.upgrade(engine)

        with engine.connect() as connection:
            rows = dict(connection.execute(text("SELECT id, dead_letter_notified_at FROM jasil_processing_jobs")).all())
        assert rows["dead_letter"] is not None
        assert rows["pending"] is None

    def test_it_downgrades_and_upgrades_again(self, engine):
        migrations.upgrade(engine)

        migrations.downgrade(engine, "rev0003")
        columns = {c["name"] for c in inspect(engine).get_columns("jasil_processing_jobs")}
        assert not columns & {"dead_letter_notified_at", "dead_letter_notify_after", "dead_letter_attempts"}

        migrations.upgrade(engine)
        columns = {c["name"] for c in inspect(engine).get_columns("jasil_processing_jobs")}
        assert {"dead_letter_notified_at", "dead_letter_notify_after", "dead_letter_attempts"} <= columns


class TestEventOutboxUniqueEventId:
    """rev0009 makes a reused ``event_id`` a no-op by indexing it uniquely."""

    @staticmethod
    def _event_id_indexes(engine) -> dict[str, bool]:
        return {
            index["name"]: bool(index["unique"])
            for index in inspect(engine).get_indexes("jasil_event_outbox")
            if index["column_names"] == ["event_id"]
        }

    def test_the_upgrade_indexes_event_id_uniquely(self, engine):
        migrations.upgrade(engine)

        assert self._event_id_indexes(engine) == {"uq_jasil_event_outbox_event_id": True}

    def test_the_downgrade_removes_the_index(self, engine):
        migrations.upgrade(engine)

        migrations.downgrade(engine, "rev0008")

        assert self._event_id_indexes(engine) == {}
        assert migrations.db_revision(engine) == "rev0008"

    def test_a_database_at_rev0008_is_adopted_there_and_then_upgraded(self, engine):
        migrations.upgrade(engine, "rev0008")
        _drop_version_table(engine)

        assert migrations.adopt_existing_schema(engine) is True
        assert migrations.db_revision(engine) == "rev0008"

        migrations.upgrade(engine)
        assert self._event_id_indexes(engine) == {"uq_jasil_event_outbox_event_id": True}

    def test_online_create_index_can_be_unique(self, engine):
        from alembic.operations import Operations
        from alembic.runtime.migration import MigrationContext

        from jasil.migrations import _online

        metadata = MetaData()
        Table("host_scratch", metadata, Column("id", Integer, primary_key=True), Column("code", String(20)))
        metadata.create_all(engine)
        try:
            with engine.connect() as connection:
                context = MigrationContext.configure(connection)
                # A revision runs inside the context's transaction, which the PostgreSQL build commits early.
                with Operations.context(context), context.begin_transaction():
                    _online.create_index("uq_host_scratch_code", "host_scratch", ["code"], unique=True)

            indexes = inspect(engine).get_indexes("host_scratch")
            assert [(index["name"], bool(index["unique"])) for index in indexes] == [("uq_host_scratch_code", True)]
        finally:
            metadata.drop_all(engine)


class TestInstanceRowSeed:
    """rev0010 creates the ``jasil_instance`` row, so the first audit write never has to."""

    @staticmethod
    def _instance_ids(engine) -> list[str]:
        with engine.connect() as connection:
            return list(connection.execute(text("SELECT instance_id FROM jasil_instance")).scalars())

    def test_the_upgrade_creates_the_one_row(self, engine):
        migrations.upgrade(engine)

        (instance_id,) = self._instance_ids(engine)
        assert len(instance_id) == 36

    def test_a_row_that_exists_is_kept(self, engine):
        migrations.upgrade(engine, "rev0009")
        with engine.begin() as connection:
            connection.execute(text("INSERT INTO jasil_instance (id, instance_id) VALUES (1, 'existing')"))

        migrations.upgrade(engine)

        assert self._instance_ids(engine) == ["existing"]

    def test_the_id_survives_a_downgrade_and_upgrade(self, engine):
        migrations.upgrade(engine)
        before = self._instance_ids(engine)

        migrations.downgrade(engine, "rev0009")
        migrations.upgrade(engine)

        assert self._instance_ids(engine) == before

    def test_the_sql_script_seeds_nothing_because_its_id_would_be_shared(self):
        import io

        from alembic import command

        config = migrations._config()
        config.set_main_option("sqlalchemy.url", "postgresql://offline/none")
        config.output_buffer = io.StringIO()

        command.upgrade(config, "rev0009:rev0010", sql=True)

        assert "jasil_instance" not in config.output_buffer.getvalue()


class TestAuditScope:
    """rev0011 adds ``scope`` to the audit log and the format a checkpoint was sealed in."""

    @staticmethod
    def _columns(engine, table: str) -> set[str]:
        return {column["name"] for column in inspect(engine).get_columns(table)}

    def test_the_upgrade_adds_the_columns_and_the_index(self, engine):
        migrations.upgrade(engine)

        assert "scope" in self._columns(engine, "jasil_audit_log")
        assert "format_version" in self._columns(engine, "jasil_audit_checkpoints")
        index = next(
            i for i in inspect(engine).get_indexes("jasil_audit_log") if i["name"] == "idx_jasil_audit_log_scope"
        )
        assert index["column_names"] == ["scope", "occurred_at"]

    def test_checkpoints_sealed_before_it_are_format_1(self, engine):
        migrations.upgrade(engine, "rev0010")
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO jasil_audit_checkpoints "
                    "(window_start, window_end, row_count, hash, retention_days, legal_hold) "
                    "VALUES ('2026-01-01 12:00:00', '2026-01-01 12:15:00', 0, :hash, 90, :hold)"
                ),
                {"hash": "0" * 64, "hold": False},
            )

        migrations.upgrade(engine)

        with engine.connect() as connection:
            assert connection.execute(text("SELECT format_version FROM jasil_audit_checkpoints")).scalars().all() == [1]

    @staticmethod
    def _scope_index_state(engine) -> tuple[bool, set[str]]:
        """Whether the parent's index is valid, and the partitions that still have no index attached to it."""
        with engine.connect() as connection:
            valid = connection.execute(
                text("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass('idx_jasil_audit_log_scope')")
            ).scalar_one()
            missing = connection.execute(
                text(
                    "SELECT member.relname FROM pg_inherits AS link JOIN pg_class AS member ON member.oid = link.inhrelid"
                    " WHERE link.inhparent = to_regclass('jasil_audit_log') AND NOT EXISTS ("
                    "  SELECT 1 FROM pg_inherits AS attached JOIN pg_index AS built"
                    "  ON built.indexrelid = attached.inhrelid"
                    "  WHERE attached.inhparent = to_regclass('idx_jasil_audit_log_scope')"
                    "  AND built.indrelid = link.inhrelid)"
                )
            ).scalars()
            return valid, set(missing)

    def test_on_postgresql_every_partition_is_indexed_and_the_parent_index_is_valid(self, engine):
        if engine.dialect.name != "postgresql":
            pytest.skip("partitioned indexes are PostgreSQL-only")

        migrations.upgrade(engine)

        assert self._scope_index_state(engine) == (True, set())
        with engine.begin() as connection:
            connection.execute(text("SELECT jasil_audit_ensure_partitions(30)"))
        assert self._scope_index_state(engine) == (True, set())

    def test_on_postgresql_a_build_that_failed_part_way_is_resumed(self, engine):
        """The columns committed and one partition was indexed before the run failed; the next run finishes it."""
        if engine.dialect.name != "postgresql":
            pytest.skip("partitioned indexes are PostgreSQL-only")
        migrations.upgrade(engine, "rev0010")
        with engine.begin() as connection:
            connection.execute(text("ALTER TABLE jasil_audit_log ADD COLUMN scope VARCHAR(64)"))
            connection.execute(
                text("ALTER TABLE jasil_audit_checkpoints ADD COLUMN format_version INTEGER DEFAULT 1 NOT NULL")
            )
            connection.execute(
                text("CREATE INDEX idx_jasil_audit_log_scope ON ONLY jasil_audit_log (scope, occurred_at)")
            )
            first = connection.execute(
                text(
                    "SELECT inhrelid::regclass::text FROM pg_inherits WHERE inhparent = 'jasil_audit_log'::regclass LIMIT 1"
                )
            ).scalar_one()
            connection.execute(text(f"CREATE INDEX {first}_scope_occurred_at_idx ON {first} (scope, occurred_at)"))
            connection.execute(
                text(f"ALTER INDEX idx_jasil_audit_log_scope ATTACH PARTITION {first}_scope_occurred_at_idx")
            )
        assert self._scope_index_state(engine)[0] is False

        migrations.upgrade(engine)

        assert self._scope_index_state(engine) == (True, set())
        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_the_downgrade_removes_them(self, engine):
        migrations.upgrade(engine)

        migrations.downgrade(engine, "rev0010")

        assert "scope" not in self._columns(engine, "jasil_audit_log")
        assert "format_version" not in self._columns(engine, "jasil_audit_checkpoints")
        assert "idx_jasil_audit_log_scope" not in _indexes(engine)["jasil_audit_log"]
        assert migrations.db_revision(engine) == "rev0010"


class TestMicrosecondTimestamps:
    """rev0012 makes every timestamp column ``DATETIME(6)`` on MySQL and MariaDB and changes nothing elsewhere."""

    @staticmethod
    def _render(url: str, span: str, *, downgrade: bool = False) -> str:
        import io

        from alembic import command

        config = migrations._config()
        config.set_main_option("sqlalchemy.url", url)
        config.output_buffer = io.StringIO()
        (command.downgrade if downgrade else command.upgrade)(config, span, sql=True)
        return config.output_buffer.getvalue()

    @staticmethod
    def _timestamp_columns() -> list[Column]:
        """The timestamp columns of the schema rev0012 starts from."""
        from sqlalchemy import DateTime

        metadata = _revision_metadata("rev0011")
        return [
            column
            for table in metadata.tables.values()
            for column in table.columns
            if isinstance(column.type, DateTime)
        ]

    @pytest.mark.parametrize("url", ["mysql+pymysql://offline/none", "mariadb+pymysql://offline/none"])
    def test_on_mysql_it_restates_every_timestamp_column_in_one_alter_per_table(self, url):
        """``MODIFY COLUMN`` drops whatever it does not restate, so nullability, default and comment all must be."""
        sql = self._render(url, "rev0011:rev0012")
        columns = self._timestamp_columns()

        for column in columns:
            default = " DEFAULT CURRENT_TIMESTAMP(6)" if column.server_default is not None else ""
            nullability = "NULL" if column.nullable else "NOT NULL"
            assert f"MODIFY COLUMN {column.name} DATETIME(6) {nullability}{default} COMMENT '{column.comment}'" in sql
        assert sql.count("MODIFY COLUMN") == len(columns)
        assert sorted(re.findall(r"ALTER TABLE (\w+) ", sql)) == sorted({column.table.name for column in columns})

    def test_on_mysql_the_downgrade_restores_whole_second_columns(self):
        sql = self._render("mysql+pymysql://offline/none", "rev0012:rev0011", downgrade=True)

        assert "(6)" not in sql
        assert "MODIFY COLUMN occurred_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT" in sql
        assert sql.count("MODIFY COLUMN") == len(self._timestamp_columns())

    def test_it_renders_nothing_for_postgresql(self):
        sql = self._render("postgresql://offline/none", "rev0011:rev0012")

        assert "ALTER TABLE" not in sql
        assert "rev0012" in sql  # only the version stamp

    def test_it_downgrades_and_upgrades_again_changing_only_mysql_timestamps(self, engine):
        migrations.upgrade(engine, "rev0011")
        before = _schema(engine)

        migrations.upgrade(engine, "rev0012")
        after = _schema(engine)
        migrations.downgrade(engine, "rev0011")

        assert _schema(engine) == before
        if engine.dialect.name in ("mysql", "mariadb"):
            expected = {
                table: {name: "DATETIME(6)" if type_ == "DATETIME" else type_ for name, type_ in columns.items()}
                for table, columns in before.items()
            }
            assert after == expected
        else:
            assert after == before


class TestOutageSince:
    """rev0013 adds ``outage_since`` and ``outage_deferrals`` to the jobs table, and its downgrade drops them."""

    def test_it_adds_only_the_column_and_its_downgrade_drops_it(self, engine):
        migrations.upgrade(engine, "rev0012")
        before = _schema(engine)

        migrations.upgrade(engine, "rev0013")
        after = _schema(engine)
        migrations.downgrade(engine, "rev0012")

        assert _schema(engine) == before
        jobs = "jasil_processing_jobs"
        assert set(after[jobs]) - set(before[jobs]) == {"outage_since", "outage_deferrals"}
        assert {table: columns for table, columns in after.items() if table != jobs} == {
            table: columns for table, columns in before.items() if table != jobs
        }

    _OLD_COMMENT = "Claims the handler deferred with DeferJob; they do not count against max_attempts"
    _NEW_COMMENT = "Claims deferred by the handler (DeferJob) or by an outage; they do not count against max_attempts"

    def test_on_postgresql_it_rewords_the_deferrals_comment_and_the_downgrade_restores_it(self):
        upgrade = TestMicrosecondTimestamps._render("postgresql://offline/none", "rev0012:rev0013")
        downgrade = TestMicrosecondTimestamps._render("postgresql://offline/none", "rev0013:rev0012", downgrade=True)

        assert f"COMMENT ON COLUMN jasil_processing_jobs.deferrals IS '{self._NEW_COMMENT}'" in upgrade
        assert f"COMMENT ON COLUMN jasil_processing_jobs.deferrals IS '{self._OLD_COMMENT}'" in downgrade

    def test_on_mysql_the_comment_change_restates_the_whole_column(self):
        """``MODIFY COLUMN`` drops whatever it does not restate, so the type, nullability and default must be."""
        sql = TestMicrosecondTimestamps._render("mysql+pymysql://offline/none", "rev0012:rev0013")

        assert f"MODIFY deferrals INTEGER NOT NULL DEFAULT '0' COMMENT '{self._NEW_COMMENT}'" in sql


class TestAuditActionOwner:
    """rev0014 adds ``app_name`` to the audit catalog, and its downgrade drops it."""

    def test_it_adds_only_the_column_and_its_downgrade_drops_it(self, engine):
        migrations.upgrade(engine, "rev0013")
        before = _schema(engine)

        migrations.upgrade(engine, "rev0014")
        after = _schema(engine)
        migrations.downgrade(engine, "rev0013")

        assert _schema(engine) == before
        actions = "jasil_audit_actions"
        assert set(after[actions]) - set(before[actions]) == {"app_name"}
        assert {table: columns for table, columns in after.items() if table != actions} == {
            table: columns for table, columns in before.items() if table != actions
        }

    def test_on_postgresql_the_downgrade_first_removes_the_catalog_policies(self):
        downgrade = TestMicrosecondTimestamps._render("postgresql://offline/none", "rev0014:rev0013", downgrade=True)

        assert "DROP POLICY IF EXISTS jasil_audit_actions_app_update ON jasil_audit_actions" in downgrade
        assert downgrade.index("DISABLE ROW LEVEL SECURITY") < downgrade.index("DROP COLUMN app_name")


class TestMysqlAuditProcedureLocksRender:
    """rev0015 recreates the procedures only where they are installed, which only a live server can answer."""

    @pytest.mark.parametrize("url", ["mysql+pymysql://offline/none", "mariadb+pymysql://offline/none"])
    def test_it_refuses_to_render_offline_for_mysql(self, url):
        with pytest.raises(RuntimeError, match="rev0015"):
            TestMicrosecondTimestamps._render(url, "rev0014:rev0015")

    def test_it_renders_nothing_for_postgresql(self):
        sql = TestMicrosecondTimestamps._render("postgresql://offline/none", "rev0014:rev0015")

        assert "PROCEDURE" not in sql
        assert "rev0015" in sql  # only the version stamp


class TestRevisionTransactions:
    """Each revision commits on its own, so no lock one takes is held through the next."""

    @pytest.fixture
    def failing_build(self, monkeypatch):
        """Make the named index builds fail, as an interrupted ``CREATE INDEX CONCURRENTLY`` would."""
        from jasil.migrations import _online

        def fail(names, where="create_index"):
            original = getattr(_online, where)

            def build(name, *args, **kwargs):
                if name in names:
                    raise RuntimeError(f"build of {name} interrupted")
                return original(name, *args, **kwargs)

            monkeypatch.setattr(_online, where, build)
            return lambda: monkeypatch.setattr(_online, where, original)

        return fail

    def test_a_failed_revision_keeps_the_ones_before_it(self, engine, failing_build):
        failing_build({"idx_jasil_processing_jobs_dead_letter"})

        with pytest.raises(RuntimeError, match="interrupted"):
            migrations.upgrade(engine)

        assert migrations.db_revision(engine) == "rev0003"

    def test_a_fresh_install_that_failed_inside_its_second_revision_is_resumed(self, engine, failing_build):
        """The first revision already created the prefixed tables, so the second must keep finding them."""
        if engine.dialect.name != "postgresql":
            pytest.skip("only PostgreSQL commits a revision's changes before building its index")
        restore = failing_build({"idx_jasil_processing_jobs_worker_claim"}, where="_create_concurrently")
        with pytest.raises(RuntimeError, match="interrupted"):
            migrations.upgrade(engine)
        assert migrations.db_revision(engine) == "rev0001"
        restore()

        migrations.upgrade(engine)

        assert migrations.db_revision(engine) == migrations.head_revision()
        assert "processing_jobs" not in inspect(engine).get_table_names()

    def test_an_upgrade_that_failed_in_an_index_build_is_resumed(self, engine, failing_build):
        if engine.dialect.name != "postgresql":
            pytest.skip("only PostgreSQL commits a revision's changes before building its index")
        restore = failing_build({"idx_jasil_processing_jobs_dead_letter"}, where="_create_concurrently")
        with pytest.raises(RuntimeError, match="interrupted"):
            migrations.upgrade(engine)
        columns = {c["name"] for c in inspect(engine).get_columns("jasil_processing_jobs")}
        assert "dead_letter_notified_at" in columns  # committed before the build
        assert migrations.db_revision(engine) == "rev0003"
        restore()

        migrations.upgrade(engine)

        assert migrations.db_revision(engine) == migrations.head_revision()
        assert _index_validity(engine, "idx_jasil_processing_jobs_dead_letter") is True

    def test_an_index_a_failed_build_left_invalid_is_rebuilt(self, engine, failing_build):
        if engine.dialect.name != "postgresql":
            pytest.skip("only PostgreSQL leaves an invalid index behind")
        restore = failing_build({"idx_jasil_processing_jobs_dead_letter"}, where="_create_concurrently")
        with pytest.raises(RuntimeError, match="interrupted"):
            migrations.upgrade(engine)
        restore()
        with engine.begin() as connection:
            connection.execute(
                text(
                    "CREATE INDEX idx_jasil_processing_jobs_dead_letter ON jasil_processing_jobs "
                    "(status, dead_letter_notified_at, dead_letter_notify_after)"
                )
            )
            connection.execute(
                text(
                    "UPDATE pg_index SET indisvalid = false "
                    "WHERE indexrelid = 'idx_jasil_processing_jobs_dead_letter'::regclass"
                )
            )

        migrations.upgrade(engine)

        assert _index_validity(engine, "idx_jasil_processing_jobs_dead_letter") is True

    def test_the_jobs_table_indexes_are_built_concurrently_on_postgresql(self, engine):
        if engine.dialect.name != "postgresql":
            pytest.skip("CONCURRENTLY is PostgreSQL's")

        migrations.upgrade(engine)

        for name in (
            "idx_jasil_processing_jobs_queue_claim",
            "idx_jasil_processing_jobs_worker_claim",
            "idx_jasil_processing_jobs_dead_letter",
        ):
            assert _index_validity(engine, name) is True


def _index_validity(engine, name: str) -> bool | None:
    with engine.connect() as connection:
        return connection.execute(
            text("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(:name)"), {"name": name}
        ).scalar()


class TestOfflineSql:
    @pytest.mark.parametrize("span", ["rev0002:rev0003", "base:rev0003"])
    def test_the_prefix_rename_can_be_rendered_as_sql(self, span):
        """``alembic upgrade --sql`` has no database to inspect."""
        import io

        from alembic import command

        config = migrations._config()
        config.set_main_option("sqlalchemy.url", "postgresql://offline/none")
        config.output_buffer = io.StringIO()

        command.upgrade(config, span, sql=True)

        sql = config.output_buffer.getvalue()
        assert "RENAME TO jasil_event_log" in sql
        assert 'RENAME CONSTRAINT "uq_processing_jobs_event_subscriber"' in sql

    def test_the_jobs_table_indexes_render_outside_the_revision_transaction(self):
        import io

        from alembic import command

        config = migrations._config()
        config.set_main_option("sqlalchemy.url", "postgresql://offline/none")
        config.output_buffer = io.StringIO()

        command.upgrade(config, "rev0003:rev0005", sql=True)

        sql = config.output_buffer.getvalue()
        build = sql.index("CREATE INDEX CONCURRENTLY idx_jasil_processing_jobs_dead_letter")
        assert sql.rindex("COMMIT", 0, build) > sql.rindex("ADD COLUMN dead_letter_notified_at", 0, build)

    def test_the_outbox_event_id_index_renders_unique_and_concurrent(self):
        import io

        from alembic import command

        config = migrations._config()
        config.set_main_option("sqlalchemy.url", "postgresql://offline/none")
        config.output_buffer = io.StringIO()

        command.upgrade(config, "rev0008:rev0009", sql=True)

        assert "CREATE UNIQUE INDEX CONCURRENTLY uq_jasil_event_outbox_event_id ON jasil_event_outbox (event_id)" in (
            config.output_buffer.getvalue()
        )


class TestOfflineAuditTrail:
    """rev0006 qualifies its functions with the target schema, which ``--sql`` cannot ask a database for."""

    def _render(self, span, *x_arguments):
        import argparse
        import io

        from alembic import command

        config = migrations._config()
        config.set_main_option("sqlalchemy.url", "postgresql://offline/none")
        config.output_buffer = io.StringIO()
        config.cmd_opts = argparse.Namespace(x=list(x_arguments))
        command.upgrade(config, span, sql=True) if span.startswith("rev0005") else command.downgrade(
            config, span, sql=True
        )
        return config.output_buffer.getvalue()

    def test_the_upgrade_renders_with_the_schema_given(self):
        sql = self._render("rev0005:rev0006", "schema=audit_home")

        assert '"audit_home".jasil_audit_ensure_partitions' in sql

    def test_the_downgrade_renders_with_the_schema_given(self):
        sql = self._render("rev0006:rev0005", "schema=audit_home")

        assert '"audit_home".jasil_audit_ensure_partitions' in sql

    def test_the_jobs_index_is_built_after_the_rest_commits(self):
        """The audit trail and the new column commit first, so the concurrent build blocks no worker."""
        sql = self._render("rev0005:rev0006", "schema=audit_home")

        build = sql.index("CREATE INDEX CONCURRENTLY idx_jasil_processing_jobs_created")
        committed = sql.rindex("COMMIT", 0, build)
        assert committed > sql.index("ADD COLUMN event_timestamp")
        assert committed > sql.index("CREATE TABLE jasil_audit_log")

    def test_without_a_schema_it_says_how_to_give_one(self):
        with pytest.raises(RuntimeError, match="-x schema="):
            self._render("rev0005:rev0006")


class TestOfflineMysqlAuditTrail:
    """rev0008 partitions the audit log by the days its rows fall on, which ``--sql`` cannot read."""

    def _render(self, url: str) -> str:
        import io

        from alembic import command

        config = migrations._config()
        config.set_main_option("sqlalchemy.url", url)
        config.output_buffer = io.StringIO()
        command.upgrade(config, "rev0007:rev0008", sql=True)
        return config.output_buffer.getvalue()

    @pytest.mark.parametrize("url", ["mysql+pymysql://offline/none", "mariadb+pymysql://offline/none"])
    def test_it_refuses_to_render_for_mysql_and_says_why(self, url):
        with pytest.raises(RuntimeError, match="cannot be rendered as SQL for MySQL"):
            self._render(url)

    def test_it_renders_nothing_for_postgresql(self):
        sql = self._render("postgresql://offline/none")

        assert "jasil_audit_log" not in sql
        assert "rev0008" in sql  # only the version stamp


class TestAdoptExistingSchema:
    def test_an_empty_database_is_not_stamped_and_can_be_upgraded(self, engine):
        assert migrations.adopt_existing_schema(engine) is False
        assert migrations.db_revision(engine) is None

        migrations.upgrade(engine)

        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_a_complete_unversioned_schema_is_adopted_idempotently(self, engine):
        migrations.upgrade(engine)
        _drop_version_table(engine)

        assert migrations.adopt_existing_schema(engine) is True
        assert migrations.db_revision(engine) == migrations.head_revision()
        assert migrations.adopt_existing_schema(engine) is False

        migrations.upgrade(engine)
        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_a_partial_schema_fails_without_recording_a_revision(self, engine, mapped_base):
        mapped_base.metadata.create_all(engine)
        mapped_base.metadata.tables["jasil_event_outbox"].drop(engine)

        with pytest.raises(migrations.SchemaCompatibilityError, match=r"missing tables: jasil_event_outbox"):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_missing_column_is_identified_without_recording_a_revision(self, engine, mapped_base):
        migrations.upgrade(engine)
        _drop_version_table(engine)
        expected_index = next(
            index
            for index in mapped_base.metadata.tables["jasil_event_outbox"].indexes
            if index.name == "idx_jasil_event_outbox_relayed"
        )
        expected_index.drop(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("ALTER TABLE jasil_event_outbox DROP COLUMN relayed_at")

        with pytest.raises(
            migrations.SchemaCompatibilityError, match=r"jasil_event_outbox.*missing column 'relayed_at'"
        ):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_an_unexpected_column_is_rejected(self, engine):
        migrations.upgrade(engine)
        _drop_version_table(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("ALTER TABLE jasil_event_outbox ADD COLUMN legacy_value VARCHAR(20)")

        with pytest.raises(
            migrations.SchemaCompatibilityError, match=r"jasil_event_outbox.*unexpected column 'legacy_value'"
        ):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_missing_required_index_is_rejected(self, engine, mapped_base):
        migrations.upgrade(engine)
        _drop_version_table(engine)
        expected_index = next(
            index
            for index in mapped_base.metadata.tables["jasil_event_outbox"].indexes
            if index.name == "idx_jasil_event_outbox_relayed"
        )
        expected_index.drop(engine)

        with pytest.raises(
            migrations.SchemaCompatibilityError,
            match=r"jasil_event_outbox.*missing index 'idx_jasil_event_outbox_relayed'",
        ):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_wrong_column_type_is_rejected(self, engine, mapped_base):
        metadata = _copied_jasil_metadata(mapped_base)
        metadata.tables["jasil_event_outbox"].c.event_type.type = Integer()
        metadata.create_all(engine)

        with pytest.raises(migrations.SchemaCompatibilityError, match=r"jasil_event_outbox.event_type.*expected type"):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_wrong_nullability_is_rejected(self, engine, mapped_base):
        metadata = _copied_jasil_metadata(mapped_base)
        metadata.tables["jasil_event_outbox"].c.event_type.nullable = True
        metadata.create_all(engine)

        with pytest.raises(migrations.SchemaCompatibilityError, match=r"jasil_event_outbox.event_type.*nullable=False"):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_missing_primary_key_is_rejected(self, engine, mapped_base):
        metadata = _copied_jasil_metadata(mapped_base)
        copied_table = metadata.tables["jasil_event_outbox"]
        columns = [
            Column(
                column.name,
                column.type,
                nullable=column.nullable,
                server_default=column.server_default,
                comment=column.comment,
            )
            for column in copied_table.columns
        ]
        metadata.remove(copied_table)
        table = Table("jasil_event_outbox", metadata, *columns)
        Index("idx_jasil_event_outbox_relayed", table.c.relayed_at, table.c.created_at)
        metadata.create_all(engine)

        with pytest.raises(migrations.SchemaCompatibilityError, match=r"jasil_event_outbox.*expected primary key"):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_missing_unique_constraint_is_rejected(self, engine, mapped_base):
        metadata = _copied_jasil_metadata(mapped_base)
        table = metadata.tables["jasil_processing_jobs"]
        constraint = next(item for item in table.constraints if isinstance(item, UniqueConstraint))
        table.constraints.remove(constraint)
        metadata.create_all(engine)

        with pytest.raises(
            migrations.SchemaCompatibilityError,
            match=r"jasil_processing_jobs.*missing unique constraint 'uq_jasil_processing_jobs_event_subscriber'",
        ):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_an_additional_non_unique_index_is_allowed(self, engine, mapped_base):
        migrations.upgrade(engine)
        _drop_version_table(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE INDEX idx_host_event_outbox_event_id ON jasil_event_outbox (event_id)")

        assert migrations.adopt_existing_schema(engine) is True
        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_a_missing_server_default_is_rejected(self, engine, mapped_base):
        """A previous-release writer omits the newer columns and relies on their database default."""
        metadata = _copied_jasil_metadata(mapped_base)
        metadata.tables["jasil_processing_jobs"].c.queue.server_default = None
        metadata.create_all(engine)

        with pytest.raises(
            migrations.SchemaCompatibilityError, match=r"jasil_processing_jobs\.queue: missing server default"
        ):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_missing_check_constraint_is_rejected(self, engine, mapped_base):
        if engine.dialect.name == "sqlite":  # SQLite cannot drop a constraint, so build the table without it
            metadata = _copied_jasil_metadata(mapped_base)
            table = metadata.tables["jasil_instance"]
            table.constraints.remove(next(item for item in table.constraints if isinstance(item, CheckConstraint)))
            metadata.create_all(engine)
        else:  # the migrated schema, which otherwise matches head on every dialect
            migrations.upgrade(engine)
            _drop_version_table(engine)
            with engine.begin() as connection:
                # DROP CONSTRAINT on every server: MariaDB has no DROP CHECK, and MySQL 8.0.19+ takes this form.
                connection.exec_driver_sql("ALTER TABLE jasil_instance DROP CONSTRAINT ck_jasil_instance_single")

        with pytest.raises(
            migrations.SchemaCompatibilityError,
            match=r"jasil_instance: missing check constraint 'ck_jasil_instance_single'",
        ):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_an_additional_unique_index_is_rejected(self, engine):
        """It refuses writes JASIL makes: here, a second subscriber's job for the same event."""
        migrations.upgrade(engine)
        _drop_version_table(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE UNIQUE INDEX uq_host_outbox_type ON jasil_event_outbox (event_type)")

        with pytest.raises(migrations.SchemaCompatibilityError, match=r"unexpected index 'uq_host_outbox_type'"):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_plain_postgresql_audit_log_is_rejected(self, engine, mapped_base):
        """``create_all`` builds no partitions, triggers or functions, and ``upgrade`` would never add them."""
        if engine.dialect.name != "postgresql":
            pytest.skip("only PostgreSQL partitions the audit log")
        mapped_base.metadata.create_all(engine)

        with pytest.raises(migrations.SchemaCompatibilityError) as caught:
            migrations.adopt_existing_schema(engine)

        message = str(caught.value)
        assert "jasil_audit_log: not partitioned" in message
        assert "missing trigger 'jasil_audit_log_no_update_delete'" in message
        assert "missing function 'jasil_audit_drop_partitions(timestamptz, timestamptz)'" in message
        assert migrations.db_revision(engine) is None

    def test_a_plain_mysql_audit_log_is_adopted_at_the_revision_before_its_protections(self, engine):
        """rev0006 and rev0007 built a plain table on MySQL; ``upgrade`` then partitions and protects it."""
        if engine.dialect.name not in ("mysql", "mariadb"):
            pytest.skip("only MySQL and MariaDB gain the protections in rev0008")
        migrations.upgrade(engine, "rev0007")
        _drop_version_table(engine)

        assert migrations.adopt_existing_schema(engine) is True
        assert migrations.db_revision(engine) == "rev0007"

        migrations.upgrade(engine)
        assert migrations.adopt_existing_schema(engine) is False
        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_a_mysql_create_all_schema_is_rejected(self, engine, mapped_base):
        """``create_all`` builds the head's tables without rev0008's protections, which the rejection names."""
        if engine.dialect.name not in ("mysql", "mariadb"):
            pytest.skip("only MySQL and MariaDB gain the protections in rev0008")
        mapped_base.metadata.create_all(engine)

        with pytest.raises(migrations.SchemaCompatibilityError) as caught:
            migrations.adopt_existing_schema(engine)

        message = str(caught.value)
        assert f"(closest revision {migrations.head_revision()})" in message
        for missing in (
            "missing partitioning",
            "missing trigger 'jasil_audit_log_no_update'",
            "missing trigger 'jasil_audit_log_no_delete'",
            "missing procedure 'jasil_audit_ensure_partitions'",
            "missing procedure 'jasil_audit_drop_partitions'",
        ):
            assert f"jasil_audit_log: {missing}" in message
        assert migrations.db_revision(engine) is None

    def test_a_mysql_audit_log_with_part_of_its_protections_matches_no_revision(self, engine):
        if engine.dialect.name not in ("mysql", "mariadb"):
            pytest.skip("only MySQL and MariaDB gain the protections in rev0008")
        migrations.upgrade(engine)
        _drop_version_table(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP TRIGGER jasil_audit_log_no_delete")

        with pytest.raises(migrations.SchemaCompatibilityError) as caught:
            migrations.adopt_existing_schema(engine)

        message = str(caught.value)
        assert f"(closest revision {migrations.head_revision()})" in message
        assert "jasil_audit_log: missing trigger 'jasil_audit_log_no_delete'" in message
        assert migrations.db_revision(engine) is None

    def test_a_protected_mysql_audit_log_is_adopted_at_the_head(self, engine):
        if engine.dialect.name not in ("mysql", "mariadb"):
            pytest.skip("only MySQL and MariaDB gain the protections in rev0008")
        migrations.upgrade(engine)
        _drop_version_table(engine)

        assert migrations.adopt_existing_schema(engine) is True
        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_an_existing_head_revision_is_not_restamped(self, engine):
        migrations.upgrade(engine)

        assert migrations.adopt_existing_schema(engine) is False
        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_an_existing_older_revision_is_preserved(self, engine):
        metadata = MetaData()
        version_table = Table(
            migrations.VERSION_TABLE,
            metadata,
            Column("version_num", String(32), primary_key=True),
        )
        metadata.create_all(engine)
        with engine.begin() as connection:
            connection.execute(version_table.insert().values(version_num="older_revision"))

        assert migrations.adopt_existing_schema(engine) is False
        assert migrations.db_revision(engine) == "older_revision"

    def test_a_baseline_schema_is_adopted_at_its_revision_then_upgraded(self, engine):
        migrations.upgrade(engine, "rev0001")
        _drop_version_table(engine)
        assert "job_workers" not in inspect(engine).get_table_names()

        assert migrations.adopt_existing_schema(engine) is True
        assert migrations.db_revision(engine) == "rev0001"
        assert migrations.adopt_existing_schema(engine) is False

        migrations.upgrade(engine)
        assert migrations.db_revision(engine) == migrations.head_revision()
        migrations.verify_schema_current(engine)
        assert _schema(engine)["jasil_processing_jobs"].keys() >= {"queue"}

    def test_an_unversioned_pre_prefix_schema_is_adopted_then_renamed(self, engine):
        """Adoption is how a 0.8 database created without migrations reaches 0.9."""
        migrations.upgrade(engine, "rev0002")
        _drop_version_table(engine)

        assert migrations.adopt_existing_schema(engine) is True
        assert migrations.db_revision(engine) == "rev0002"

        migrations.upgrade(engine)

        tables = set(inspect(engine).get_table_names())
        assert jasil_table_names() <= tables
        assert not tables & legacy_table_names()

    def test_upgrade_refuses_an_unversioned_pre_prefix_schema(self, engine):
        """Creating empty prefixed tables beside the old ones would strand the data."""
        migrations.upgrade(engine, "rev0002")
        _drop_version_table(engine)

        with pytest.raises(migrations.SchemaCompatibilityError, match="adopt_existing_schema"):
            migrations.upgrade(engine)

        tables = set(inspect(engine).get_table_names())
        assert not tables & jasil_table_names()

    def test_upgrade_refuses_an_unversioned_prefixed_schema(self, engine):
        """Running the unprefixed revisions beside prefixed tables would duplicate them."""
        migrations.upgrade(engine)
        _drop_version_table(engine)

        with pytest.raises(migrations.SchemaCompatibilityError, match="adopt_existing_schema"):
            migrations.upgrade(engine)

        assert not set(inspect(engine).get_table_names()) & legacy_table_names()

    def test_a_baseline_schema_with_a_wrong_column_type_fails_closed(self, engine):
        migrations.upgrade(engine, "rev0001")
        _drop_version_table(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP TABLE event_outbox")
        metadata = _revision_metadata("rev0001")
        metadata.tables["event_outbox"].c.event_type.type = Integer()
        metadata.tables["event_outbox"].create(engine)

        with pytest.raises(migrations.SchemaCompatibilityError, match=r"closest revision rev0001.*event_type"):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_baseline_schema_missing_a_table_fails_closed(self, engine):
        migrations.upgrade(engine, "rev0001")
        _drop_version_table(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP TABLE event_outbox")

        with pytest.raises(migrations.SchemaCompatibilityError, match=r"closest revision rev0001.*missing tables"):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_baseline_schema_with_a_later_revisions_table_is_not_adopted_as_the_baseline(self, engine):
        migrations.upgrade(engine, "rev0001")
        _drop_version_table(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE job_workers (instance_id VARCHAR(36) PRIMARY KEY)")

        with pytest.raises(migrations.SchemaCompatibilityError):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None

    def test_a_hosts_own_event_log_table_is_not_mistaken_for_jaisls(self, engine):
        """The collision the prefix exists to avoid: a host with its own ``event_log``
        must be able to adopt and migrate without JASIL touching it."""
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE event_log (host_id INTEGER PRIMARY KEY, note VARCHAR(20))")
            connection.exec_driver_sql("INSERT INTO event_log (host_id, note) VALUES (1, 'mine')")

        assert migrations.adopt_existing_schema(engine) is False
        migrations.upgrade(engine)

        assert jasil_table_names() <= set(inspect(engine).get_table_names())
        with engine.connect() as connection:
            assert connection.execute(text("SELECT note FROM event_log")).scalar_one() == "mine"

    def test_a_hosts_own_event_log_table_does_not_break_adopting_the_prefixed_schema(self, engine):
        migrations.upgrade(engine)
        _drop_version_table(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE event_log (host_id INTEGER PRIMARY KEY)")

        assert migrations.adopt_existing_schema(engine) is True
        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_postgres_requires_the_metadata_gin_index(self, engine):
        if engine.dialect.name != "postgresql":
            pytest.skip("GIN indexes are PostgreSQL-only")
        migrations.upgrade(engine)
        _drop_version_table(engine)
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP INDEX idx_jasil_event_log_metadata_gin")

        with pytest.raises(
            migrations.SchemaCompatibilityError,
            match=r"jasil_event_log.*missing index 'idx_jasil_event_log_metadata_gin'",
        ):
            migrations.adopt_existing_schema(engine)

        assert migrations.db_revision(engine) is None


class TestSchemaVerification:
    def test_an_unmigrated_database_is_reported(self, engine):
        with pytest.raises(RuntimeError, match="out of date"):
            migrations.verify_schema_current(engine)

    def test_the_error_names_the_remedy(self, engine):
        with pytest.raises(RuntimeError, match=r"jasil\.migrations\.upgrade"):
            migrations.verify_schema_current(engine)

    def test_a_migrated_database_passes(self, engine):
        migrations.upgrade(engine)

        migrations.verify_schema_current(engine)

    def test_a_database_behind_head_is_reported(self, engine):
        migrations.upgrade(engine, "rev0005")

        with pytest.raises(RuntimeError, match="'rev0005'"):
            migrations.verify_schema_current(engine)

    def test_a_database_a_newer_release_migrated_passes_with_a_warning(self, engine, caplog):
        """During a rolling deploy the previous release restarts against the schema the next one migrated."""
        migrations.upgrade(engine)
        with engine.begin() as connection:
            connection.execute(text("UPDATE jasil_alembic_version SET version_num = 'rev9999'"))

        with caplog.at_level(logging.WARNING, logger="jasil.migrations"):
            migrations.verify_schema_current(engine)

        assert "rev9999" in caplog.text


class TestHostIsolation:
    def test_host_tables_are_out_of_scope(self):
        """The scoping hook is what stops JASIL's autogenerate from dropping the
        host's tables, which share the same registry."""
        assert migrations.jasil_include_object(None, "users", "table", True, None) is False
        assert migrations.jasil_include_object(None, "jasil_event_log", "table", True, None) is True

    def test_an_unprefixed_name_is_the_hosts(self):
        """The prefix exists so a host's own ``event_log`` is never JASIL's to diff or drop."""
        assert migrations.jasil_include_object(None, "event_log", "table", True, None) is False

    def test_non_table_objects_are_always_included(self):
        assert migrations.jasil_include_object(None, "some_index", "index", True, None) is True


class TestRevisionSchemas:
    def test_every_derived_schema_matches_the_real_migration(self, engine, mapped_base):
        """The downgrade-derived schema of each revision equals what upgrading to it builds."""
        derived = migrations._revision_schemas()
        assert derived[0][0] == migrations.head_revision()
        for revision, metadata in derived:
            _drop_everything(engine, mapped_base)
            migrations.upgrade(engine, revision)
            _drop_version_table(engine)
            with engine.connect() as connection:
                differences, _ = migrations._schema_differences(connection, inspect(connection), metadata, revision)
            assert differences == [], revision

    def test_an_unsupported_downgrade_operation_is_refused(self, mapped_base):
        ops = migrations._MetadataOps(_copied_jasil_metadata(mapped_base))

        with pytest.raises(NotImplementedError, match=r"op\.add_column"):
            ops.add_column("jasil_event_log", Column("extra", Integer))

    def test_a_comment_change_is_applied_to_the_column(self, mapped_base):
        metadata = _copied_jasil_metadata(mapped_base)
        ops = migrations._MetadataOps(metadata)

        ops.alter_column("jasil_processing_jobs", "deferrals", comment="older", existing_type=Integer())

        assert metadata.tables["jasil_processing_jobs"].c.deferrals.comment == "older"

    def test_an_alter_column_that_changes_more_than_the_comment_is_refused(self, mapped_base):
        ops = migrations._MetadataOps(_copied_jasil_metadata(mapped_base))

        with pytest.raises(NotImplementedError, match=r"op\.alter_column\(nullable\)"):
            ops.alter_column("jasil_processing_jobs", "deferrals", nullable=True)

    def test_the_schema_before_rev0013_has_the_previous_deferrals_comment(self):
        deferrals = _revision_metadata("rev0012").tables["jasil_processing_jobs"].c.deferrals

        assert deferrals.comment == TestOutageSince._OLD_COMMENT

    def test_the_metadata_ops_reject_an_unknown_index(self, mapped_base):
        ops = migrations._MetadataOps(_copied_jasil_metadata(mapped_base))

        with pytest.raises(RuntimeError, match="unknown index"):
            ops.drop_index("idx_missing", table_name="jasil_event_log")


class TestASchemaQualifiedBaseIsRefused:
    """The migrations create JASIL's tables in the default schema; models in another one would never find them."""

    @pytest.fixture
    def host_schema(self, monkeypatch):
        import jasil.orm

        monkeypatch.setattr(jasil.orm, "get_active_base", lambda: SimpleNamespace(metadata=MetaData(schema="host")))

    @pytest.mark.parametrize(
        "run",
        [migrations.upgrade, lambda engine: migrations.downgrade(engine, "base"), migrations.adopt_existing_schema],
        ids=["upgrade", "downgrade", "adopt"],
    )
    def test_every_entry_point_refuses_it(self, engine, host_schema, run):
        with pytest.raises(migrations.SchemaCompatibilityError, match="'host'"):
            run(engine)

        assert migrations.db_revision(engine) is None


class _Connection:
    """Records the statements a lock helper runs and the isolation level each runs at.

    ``answers`` are what successive statements answer, the last one repeating; a lock request answers 1 when
    granted.
    """

    def __init__(self, dialect: str, *answers: int | None) -> None:
        self.dialect = type("Dialect", (), {"name": dialect})()
        self.statements: list[str] = []
        self.parameters: list[dict] = []
        self.levels: list[str] = []
        self.isolation_level = "READ COMMITTED"
        self._answers = list(answers or (1,))

    def execute(self, statement, parameters=None):
        self.statements.append(str(statement))
        self.parameters.append(parameters or {})
        self.levels.append(self.isolation_level)
        answer = self._answers.pop(0) if len(self._answers) > 1 else self._answers[0]
        return type("Result", (), {"scalar": lambda _self: answer})()

    def get_isolation_level(self) -> str:
        return self.isolation_level

    def execution_options(self, *, isolation_level: str) -> "_Connection":
        self.isolation_level = isolation_level
        return self

    def in_transaction(self) -> bool:
        return True

    def commit(self) -> None:
        self.statements.append("COMMIT")

    def rollback(self) -> None:
        self.statements.append("ROLLBACK")


class TestOneRunAtATime:
    """Processes that upgrade at once (replicas starting together) must queue, not collide."""

    def test_postgresql_holds_a_session_lock_across_the_revision_commits(self):
        """Each revision commits on its own, so a transaction lock would be gone after the first one."""
        connection = _Connection("postgresql")

        with migrations._one_run_at_a_time(connection):
            assert connection.statements == ["SELECT pg_try_advisory_lock(hashtext(:name))", "COMMIT"]

        assert connection.statements[-1] == "SELECT pg_advisory_unlock(hashtext(:name))"
        assert "ROLLBACK" not in connection.statements

    def test_postgresql_asks_for_the_lock_outside_a_transaction_until_it_is_granted(self, monkeypatch):
        """A session blocked in ``pg_advisory_lock`` holds a snapshot, which a concurrent index build waits for."""
        monkeypatch.setattr(migrations, "_PG_LOCK_RETRY_SECONDS", 0)
        connection = _Connection("postgresql", 0, 0, 1)

        with migrations._one_run_at_a_time(connection):
            assert connection.statements == ["SELECT pg_try_advisory_lock(hashtext(:name))"] * 3 + ["COMMIT"]
            assert connection.levels == ["AUTOCOMMIT"] * 3
            assert connection.isolation_level == "READ COMMITTED"  # the revisions run at the caller's level

    def test_postgresql_gives_up_once_the_wait_runs_out(self, monkeypatch):
        monkeypatch.setattr(migrations, "_RUN_LOCK_WAIT_SECONDS", 0)
        connection = _Connection("postgresql", 0)

        with (
            pytest.raises(RuntimeError, match="'jasil_migrations'"),
            migrations._one_run_at_a_time(connection),
        ):
            pytest.fail("ran without the lock")

        assert connection.statements == ["SELECT pg_try_advisory_lock(hashtext(:name))", "COMMIT"]
        assert connection.isolation_level == "READ COMMITTED"

    def test_postgresql_releases_the_lock_after_a_failed_run(self):
        connection = _Connection("postgresql")

        with pytest.raises(RuntimeError, match="boom"), migrations._one_run_at_a_time(connection):
            raise RuntimeError("boom")

        # The failed transaction is ended first, or the unlock could not run in it.
        assert connection.statements[-2:] == ["ROLLBACK", "SELECT pg_advisory_unlock(hashtext(:name))"]

    @pytest.mark.parametrize("dialect", ["mysql", "mariadb"])
    def test_mysql_holds_a_session_lock_and_releases_it_even_when_the_run_fails(self, dialect):
        connection = _Connection(dialect)

        with pytest.raises(RuntimeError, match="boom"), migrations._one_run_at_a_time(connection):
            raise RuntimeError("boom")

        acquire, release = connection.statements
        assert acquire.startswith("SELECT GET_LOCK(") and release.startswith("SELECT RELEASE_LOCK(")
        assert "-1" not in acquire  # MariaDB answers NULL to a negative wait

    @pytest.mark.parametrize("dialect", ["mysql", "mariadb"])
    def test_mysql_waits_a_finite_time_for_the_lock(self, dialect):
        """MariaDB answers NULL to a negative wait, so 'forever' has to be a number."""
        connection = _Connection(dialect)

        with migrations._one_run_at_a_time(connection):
            pass

        assert connection.parameters[0]["wait"] == migrations._RUN_LOCK_WAIT_SECONDS > 0

    @pytest.mark.parametrize("answer", [0, None])
    def test_mysql_refuses_to_run_without_the_lock(self, answer):
        connection = _Connection("mysql", answer)

        with pytest.raises(RuntimeError, match="migration lock"), migrations._one_run_at_a_time(connection):
            pytest.fail("ran without the lock")

    def test_sqlite_is_not_locked(self):
        connection = _Connection("sqlite")

        with migrations._one_run_at_a_time(connection):
            pass

        assert connection.statements == []

    def test_an_upgrade_waits_for_one_already_running(self, engine):
        if engine.dialect.name == "sqlite":
            pytest.skip("SQLite takes a single process: JASIL refuses a multi-process SQLite deployment")
        hold, release, waiting = _LOCK_PROBES[engine.dialect.name]
        finished = threading.Event()
        with engine.connect() as holder:
            holder.execute(text(hold))
            upgrading = threading.Thread(target=lambda: (migrations.upgrade(engine), finished.set()))
            upgrading.start()
            try:
                assert _eventually(lambda: _scalar(engine, waiting) > 0), "the upgrade never waited for the lock"
                assert not finished.is_set()
            finally:
                holder.execute(text(release))
                holder.commit()
                upgrading.join(timeout=30)

        assert finished.is_set()
        assert migrations.db_revision(engine) == migrations.head_revision()

    def test_a_run_waiting_for_the_lock_lets_the_one_holding_it_build_indexes_concurrently(
        self, engine, database_url, monkeypatch
    ):
        """``CREATE INDEX CONCURRENTLY`` waits for every older snapshot, so the waiting run must hold none.

        The waiting run is another process: Alembic's ``context`` and ``op`` are module-wide, so two runs cannot
        share one.
        """
        if engine.dialect.name != "postgresql":
            pytest.skip("CONCURRENTLY is PostgreSQL's")
        from jasil.migrations import _online

        build = _online._create_concurrently
        waiting_run: list[subprocess.Popen[str]] = []

        def build_once_another_run_waits(*args, **kwargs):
            if not waiting_run:
                waiting_run.append(_upgrade_in_another_process(database_url))
                waiting = _LOCK_PROBES["postgresql"][2]
                assert _eventually(lambda: _scalar(engine, waiting) > 0, timeout=30), "it never waited for the lock"
            return build(*args, **kwargs)

        monkeypatch.setattr(_online, "_create_concurrently", build_once_another_run_waits)

        migrations.upgrade(engine)

        (other,) = waiting_run
        _, log = other.communicate(timeout=60)
        assert other.returncode == 0, log
        assert "Running upgrade" not in log  # it found nothing left to do
        assert migrations.db_revision(engine) == migrations.head_revision()


#: Per dialect: take the migration lock in another session, give it back, count the sessions waiting for it. A
#: PostgreSQL run waits between requests for it, so it is the session whose last statement asked.
_LOCK_PROBES = {
    "postgresql": (
        "SELECT pg_advisory_lock(hashtext('jasil_migrations'))",
        "SELECT pg_advisory_unlock(hashtext('jasil_migrations'))",
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
        " AND query LIKE '%pg_try_advisory_lock(%'",
    ),
    "mysql": (
        "SELECT GET_LOCK(CONCAT('jasil_migrations', ':', LEFT(SHA2(COALESCE(DATABASE(), ''), 256), 32)), 0)",
        "SELECT RELEASE_LOCK(CONCAT('jasil_migrations', ':', LEFT(SHA2(COALESCE(DATABASE(), ''), 256), 32)))",
        "SELECT count(*) FROM information_schema.processlist WHERE state = 'User lock'",
    ),
}


#: Upgrades the database at ``sys.argv[1]``, logging each revision it runs to stderr.
_UPGRADE_SCRIPT = """
import logging, sys
from sqlalchemy import create_engine
import jasil.orm
from jasil import migrations
jasil.orm.map_models()
logging.basicConfig()
logging.getLogger("alembic.runtime.migration").setLevel(logging.INFO)
migrations.upgrade(create_engine(sys.argv[1]))
"""


def _upgrade_in_another_process(database_url: str) -> subprocess.Popen[str]:
    return subprocess.Popen(  # noqa: S603 - fixed interpreter, no shell, no user input
        [sys.executable, "-c", _UPGRADE_SCRIPT, database_url],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )


def _scalar(engine, sql: str):
    with engine.connect() as connection:
        return connection.execute(text(sql)).scalar()


def _eventually(condition, timeout: float = 10.0) -> bool:
    """Poll ``condition`` (a query, so the loop is paced by the database) until it holds or time runs out."""
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            return False
    return True


def test_the_wheel_smoke_script_expects_exactly_the_packaged_revisions():
    """The smoke script gates the wheel and the publish job, so a stale revision name there blocks a release."""
    root = Path(migrations.__file__).resolve().parents[2]
    spec = importlib.util.spec_from_file_location("smoke_import", root / ".github" / "scripts" / "smoke_import.py")
    assert spec is not None and spec.loader is not None
    smoke = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(smoke)

    packaged = {path.name for path in (Path(migrations.__file__).parent / "versions").glob("rev*.py")}

    assert packaged == smoke.EXPECTED_REVISIONS
