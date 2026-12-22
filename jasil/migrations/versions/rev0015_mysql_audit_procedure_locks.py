"""0.30: the MySQL audit procedures take their lock names from SHA2, not MD5.

MySQL 9.7 moved ``MD5()`` to an optional component that is not installed by default, so the procedures
``rev0008`` installed — whose ``GET_LOCK`` names hash the database name with MD5 — fail on that server with
``FUNCTION ... MD5 does not exist`` every time maintenance calls them. This revision recreates both
procedures with the same bodies but lock names hashed with ``SHA2(..., 256)`` truncated to 32 hex characters,
which keeps every name inside the 64-character limit. Nothing changes on other databases, and a database
whose routines are not installed — a plain log table, an adopted schema — is left exactly as it is.

The retention floor of the installed ``jasil_audit_drop_partitions`` is kept, so a change made with
``jasil.audit.retention_floor_sql`` survives the upgrade. A floor that cannot be read from the body stops the
revision before anything changes. Only when that procedure is missing is the floor taken from
``AuditSettings.retention_floor_days``, with a warning.

Dropping a procedure removes the ``EXECUTE`` grants on it, so run ``jasil.audit.grants_sql`` for the
maintenance role again. DDL commits on these servers, so a run that fails part-way can leave one procedure
missing; running it again recreates both. A run that fails between dropping and creating the drop procedure
has lost its floor, and the next one takes it from the settings.

The procedure lock names change with this revision: while processes of the previous release and of this one
run side by side they hold different locks, so run audit maintenance with only one release's processes up.

Downgrading is a no-op. The previous release never named these locks from Python — they live inside the
procedure bodies — and SHA2 exists on every supported server, so the recreated procedures keep working under
it. The previous release's bodies cannot be restored: this codebase no longer renders them.

Revision ID: rev0015
Revises: rev0014
Create Date: 2026-12-22
"""

import logging
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from jasil.audit import _mysql as audit_mysql
from jasil.settings import get_settings

revision: str = "rev0015"
down_revision: str | None = "rev0014"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

logger = logging.getLogger(__name__)


def _mysql() -> bool:
    """Whether the target is MySQL or MariaDB, which a ``mariadb+`` URL names differently."""
    if op.get_bind().dialect.name not in ("mysql", "mariadb"):
        return False
    if op.get_context().as_sql:
        raise RuntimeError(
            "rev0015 cannot be rendered as SQL for MySQL or MariaDB: it recreates the audit procedures only "
            "where they are installed, which only a live server can answer. Run it against the database with "
            "jasil.migrations.upgrade."
        )
    return True


def upgrade() -> None:
    if _mysql():  # pragma: no cover - exercised on MySQL and MariaDB (tests/test_audit_mysql.py), not on SQLite
        bind = op.get_bind()
        if bind.execute(sa.text(audit_mysql.INSTALLED_SQL)).scalar() is None:
            return
        schema = bind.execute(sa.text("SELECT DATABASE()")).scalar_one()
        drop_procedure = bind.execute(sa.text(audit_mysql.DROP_BODY_SQL)).first()
        if drop_procedure is None:
            floor_days = get_settings().audit.retention_floor_days
            logger.warning(
                "%s is missing: recreating it with a retention floor of %d days, from the settings. If the floor "
                "was different, apply jasil.audit.retention_floor_sql",
                audit_mysql.DROP_PROCEDURE,
                floor_days,
            )
        else:
            floor_days = audit_mysql.declared_floor_days(drop_procedure[0])
        for statement in audit_mysql.procedures_ddl(schema, floor_days):
            op.execute(sa.text(statement))


def downgrade() -> None:
    """No-op: the recreated procedures keep working under the previous release (see the module docstring)."""
