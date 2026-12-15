"""0.29: the application that owns each audit catalog row, so several applications can share one catalog.

``jasil_audit_actions`` gains a nullable ``app_name``: the ``audit.app_name`` of the application whose
:func:`jasil.audit.sync_catalog` registers the action. Existing rows start NULL; the first sync whose catalog holds
such an id claims it, and JASIL's own actions stay NULL. A previous-release process during a rolling deploy neither
reads nor writes the column: the actions it inserts start NULL and are claimed by the next new-release sync, but it
still deprecates every row it does not register, so a second application syncs only once every host runs this release.

Downgrading drops the column and its values. On PostgreSQL it first drops the row-level security policies that
:func:`jasil.audit.grants_sql` puts on the catalog for a reader that writes its own rows, which read the column, and
turns row-level security off: run ``grants_sql`` again afterwards.

Revision ID: rev0014
Revises: rev0013
Create Date: 2026-12-15
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from jasil._core.limits import MAX_AUDIT_APP_NAME_LENGTH
from jasil.audit import _postgres as audit_pg
from jasil.migrations._names import PREFIX

revision: str = "rev0014"
down_revision: str | None = "rev0013"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_ACTIONS = f"{PREFIX}audit_actions"
_APP_NAME_COMMENT = "Application that registers the action; NULL for JASIL's own and unclaimed rows"


def upgrade() -> None:
    op.add_column(
        _ACTIONS,
        sa.Column("app_name", sa.String(MAX_AUDIT_APP_NAME_LENGTH), nullable=True, comment=_APP_NAME_COMMENT),
    )


def downgrade() -> None:
    if op.get_bind().dialect.name == "postgresql":
        for statement in audit_pg.drop_action_policies(_ACTIONS):
            op.execute(statement)
    op.drop_column(_ACTIONS, "app_name")
