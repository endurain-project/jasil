"""The SQL helpers a host runs itself: role grants and the retention floor."""

from datetime import date

import pytest

import jasil.audit as jasil_audit
from jasil.audit import _mysql as mysql
from jasil.audit import _postgres as pg


def _grants(**kwargs) -> list[str]:
    return jasil_audit.grants_sql("app_rt", "app_ro", **kwargs)


class TestGrants:
    def test_the_runtime_role_can_only_insert_into_the_log(self):
        statements = _grants()

        assert 'GRANT INSERT ON TABLE jasil_audit_log TO "app_rt"' in statements
        granted_on_log = [
            s for s in statements if s.startswith("GRANT") and "TABLE jasil_audit_log " in s and '"app_rt"' in s
        ]
        assert granted_on_log == ['GRANT INSERT ON TABLE jasil_audit_log TO "app_rt"']

    def test_the_runtime_role_cannot_touch_checkpoints_and_can_sync_the_catalog(self):
        statements = _grants()

        assert not any(s.startswith("GRANT") and "jasil_audit_checkpoints" in s and '"app_rt"' in s for s in statements)
        assert 'GRANT SELECT, INSERT, UPDATE ON TABLE jasil_audit_actions TO "app_rt"' in statements
        assert 'GRANT SELECT, INSERT ON TABLE jasil_instance TO "app_rt"' in statements

    def test_the_runtime_role_may_create_partitions_but_not_drop_them(self):
        statements = _grants()

        assert 'GRANT EXECUTE ON FUNCTION jasil_audit_ensure_partitions(integer) TO "app_rt"' in statements
        assert not any(
            "jasil_audit_drop_partitions" in s and s.startswith("GRANT") and "app_rt" in s for s in statements
        )

    def test_the_reader_role_can_only_select(self):
        granted = [s for s in _grants() if s.startswith("GRANT") and '"app_ro"' in s]

        assert sorted(granted) == sorted(
            f'GRANT SELECT ON TABLE {table} TO "app_ro"'
            for table in ("jasil_audit_log", "jasil_audit_actions", "jasil_audit_checkpoints", "jasil_instance")
        )

    def test_a_maintenance_role_gets_what_sealing_and_pruning_need(self):
        granted = [s for s in _grants(maintenance_role="app_mx") if s.startswith("GRANT") and '"app_mx"' in s]

        assert 'GRANT SELECT, INSERT ON TABLE jasil_audit_log TO "app_mx"' in granted
        assert 'GRANT SELECT, INSERT ON TABLE jasil_audit_checkpoints TO "app_mx"' in granted
        assert 'GRANT EXECUTE ON FUNCTION jasil_audit_drop_partitions(timestamptz, timestamptz) TO "app_mx"' in granted
        assert 'GRANT EXECUTE ON FUNCTION jasil_audit_ensure_partitions(integer) TO "app_mx"' in granted
        assert not any("UPDATE ON TABLE jasil_audit_log" in s or "DELETE" in s for s in granted)

    def test_there_is_no_maintenance_grant_unless_asked_for(self):
        assert not any("app_mx" in s for s in _grants())

    def test_nothing_ever_grants_update_delete_or_truncate_on_the_log(self):
        for statement in _grants(maintenance_role="app_mx"):
            if statement.startswith("GRANT") and "TABLE jasil_audit_log " in statement:
                assert not {"UPDATE", "DELETE", "TRUNCATE", "ALL"} & set(statement.replace(",", " ").split()[1:4])

    def test_each_role_is_reset_before_it_is_granted_anything(self):
        statements = _grants()

        for role in ('"app_rt"', '"app_ro"'):
            mine = [s for s in statements if role in s]
            assert mine[0].startswith("REVOKE ALL ON TABLE")
            first_grant = next(i for i, s in enumerate(mine) if s.startswith("GRANT"))
            assert all(s.startswith("REVOKE") for s in mine[:first_grant])

    def test_a_schema_qualifies_every_object(self):
        statements = _grants(schema="audit")

        assert 'GRANT INSERT ON TABLE "audit".jasil_audit_log TO "app_rt"' in statements
        assert 'GRANT EXECUTE ON FUNCTION "audit".jasil_audit_ensure_partitions(integer) TO "app_rt"' in statements

    def test_role_names_are_quoted(self):
        statements = jasil_audit.grants_sql('a"; DROP TABLE x; --', "ro")

        assert 'TO "a""; DROP TABLE x; --"' in " ".join(statements)

    def test_the_runtime_and_reader_roles_must_differ(self):
        with pytest.raises(ValueError, match="must differ"):
            jasil_audit.grants_sql("same", "same")

    def test_the_maintenance_and_reader_roles_must_differ(self):
        with pytest.raises(ValueError, match="must differ"):
            jasil_audit.grants_sql("app_rt", "app_ro", maintenance_role="app_ro")

    def test_an_empty_role_is_refused(self):
        with pytest.raises(ValueError, match="must not be empty"):
            jasil_audit.grants_sql("", "ro")


class TestAReaderThatAppends:
    """``reader_app_name`` lets the reader append rows and sync its own slice of the catalog, and nothing more."""

    BUILTINS = "'audit.retention.prune', 'audit.retention.change', 'audit.integrity.violation', 'audit.catalog.sync'"

    def test_it_may_insert_into_the_log_and_write_the_catalog_but_only_read_the_rest(self):
        granted = [s for s in _grants(reader_app_name="console") if s.startswith("GRANT") and '"app_ro"' in s]

        assert sorted(granted) == sorted(
            [
                'GRANT SELECT, INSERT ON TABLE jasil_audit_log TO "app_ro"',
                'GRANT SELECT, INSERT, UPDATE ON TABLE jasil_audit_actions TO "app_ro"',
                'GRANT SELECT ON TABLE jasil_audit_checkpoints TO "app_ro"',
                'GRANT SELECT ON TABLE jasil_instance TO "app_ro"',
            ]
        )

    def test_row_level_security_limits_its_catalog_writes_to_its_own_rows_and_jasils(self):
        statements = _grants(reader_app_name="console", maintenance_role="app_mx")
        # Disjoint: the reader can neither claim a built-in action nor give one of its own rows no owner.
        own = (
            f"(app_name = 'console' AND id NOT IN ({self.BUILTINS})) OR (app_name IS NULL AND id IN ({self.BUILTINS}))"
        )

        assert statements[-5:] == [
            "ALTER TABLE jasil_audit_actions ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY jasil_audit_actions_read ON jasil_audit_actions FOR SELECT USING (true)",
            'CREATE POLICY jasil_audit_actions_unrestricted ON jasil_audit_actions FOR ALL TO "app_rt", "app_mx" '
            "USING (true) WITH CHECK (true)",
            f'CREATE POLICY jasil_audit_actions_app_insert ON jasil_audit_actions FOR INSERT TO "app_ro" '
            f"WITH CHECK ({own})",
            f'CREATE POLICY jasil_audit_actions_app_update ON jasil_audit_actions FOR UPDATE TO "app_ro" '
            f"USING (app_name = 'console' OR app_name IS NULL) WITH CHECK ({own})",
        ]

    def test_the_policies_are_dropped_first_so_running_the_list_converges(self):
        statements = _grants(reader_app_name="console")
        first_policy = next(i for i, s in enumerate(statements) if "POLICY" in s)

        assert statements[first_policy : first_policy + 5] == [
            "DROP POLICY IF EXISTS jasil_audit_actions_read ON jasil_audit_actions",
            "DROP POLICY IF EXISTS jasil_audit_actions_unrestricted ON jasil_audit_actions",
            "DROP POLICY IF EXISTS jasil_audit_actions_app_insert ON jasil_audit_actions",
            "DROP POLICY IF EXISTS jasil_audit_actions_app_update ON jasil_audit_actions",
            "ALTER TABLE jasil_audit_actions ENABLE ROW LEVEL SECURITY",
        ]

    def test_without_it_the_reader_only_reads_and_row_security_stays_on_for_roles_this_list_does_not_name(self):
        """A role a former list gave the app policies keeps its table grants; with no policy for it, it writes nothing."""
        statements = _grants()

        assert statements[-7:] == [
            "DROP POLICY IF EXISTS jasil_audit_actions_read ON jasil_audit_actions",
            "DROP POLICY IF EXISTS jasil_audit_actions_unrestricted ON jasil_audit_actions",
            "DROP POLICY IF EXISTS jasil_audit_actions_app_insert ON jasil_audit_actions",
            "DROP POLICY IF EXISTS jasil_audit_actions_app_update ON jasil_audit_actions",
            "ALTER TABLE jasil_audit_actions ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY jasil_audit_actions_read ON jasil_audit_actions FOR SELECT USING (true)",
            'CREATE POLICY jasil_audit_actions_unrestricted ON jasil_audit_actions FOR ALL TO "app_rt" '
            "USING (true) WITH CHECK (true)",
        ]

    def test_a_runtime_role_that_also_maintains_is_named_once(self):
        statements = _grants(maintenance_role="app_rt")

        assert (
            'CREATE POLICY jasil_audit_actions_unrestricted ON jasil_audit_actions FOR ALL TO "app_rt" '
            "USING (true) WITH CHECK (true)"
        ) in statements

    def test_the_application_name_is_quoted_as_a_literal(self):
        statements = " ".join(_grants(reader_app_name="o'brien"))

        assert "app_name = 'o''brien'" in statements

    def test_a_schema_qualifies_the_policies_table(self):
        statements = _grants(reader_app_name="console", schema="audit")

        assert 'ALTER TABLE "audit".jasil_audit_actions ENABLE ROW LEVEL SECURITY' in statements

    @pytest.mark.parametrize(("app_name", "message"), [("", "must not be empty"), ("x" * 101, "exceeds")])
    def test_an_empty_or_overlong_application_name_is_refused(self, app_name, message):
        with pytest.raises(ValueError, match=message):
            _grants(reader_app_name=app_name)

    def test_on_mysql_the_catalog_grant_is_table_wide(self):
        statements = _mysql_grants(reader_app_name="console")
        granted = [s for s in statements if "`app_ro`" in s]

        assert sorted(granted) == sorted(
            [
                "GRANT SELECT, INSERT ON TABLE jasil_audit_log TO `app_ro`",
                "GRANT SELECT, INSERT, UPDATE ON TABLE jasil_audit_actions TO `app_ro`",
                "GRANT SELECT ON TABLE jasil_audit_checkpoints TO `app_ro`",
                "GRANT SELECT ON TABLE jasil_instance TO `app_ro`",
            ]
        )
        assert not any("POLICY" in s or "ROW LEVEL SECURITY" in s for s in statements)


class TestRetentionFloor:
    def test_it_bakes_the_floor_into_the_function(self):
        [statement] = jasil_audit.retention_floor_sql(45, schema="public")

        assert statement.startswith("CREATE OR REPLACE FUNCTION")
        assert "floor_days constant integer := 45;" in statement
        assert '"public".jasil_audit_drop_partitions' in statement

    def test_the_schema_has_no_default(self):
        with pytest.raises(TypeError, match="schema"):
            jasil_audit.retention_floor_sql(30)

    def test_it_follows_the_schema(self):
        [statement] = jasil_audit.retention_floor_sql(30, schema="audit")

        assert '"audit".jasil_audit_drop_partitions' in statement

    def test_a_floor_beyond_the_longest_retention_is_refused(self):
        with pytest.raises(ValueError, match="at most 36500"):
            jasil_audit.retention_floor_sql(36_501, schema="public")

    @pytest.mark.parametrize("floor_days", [0, -3])
    def test_a_floor_below_one_day_is_refused(self, floor_days):
        with pytest.raises(ValueError, match="at least 1"):
            jasil_audit.retention_floor_sql(floor_days, schema="public")

    def test_the_function_is_security_definer_with_a_pinned_search_path(self):
        [statement] = jasil_audit.retention_floor_sql(30, schema="public")

        assert "SECURITY DEFINER" in statement
        assert "SET search_path = pg_catalog" in statement

    @pytest.mark.parametrize(
        "statement", [pg.ensure_partitions_function("public"), pg.drop_partitions_function("public", 30)]
    )
    def test_a_lock_another_session_holds_cannot_stall_the_functions(self, statement):
        """Any role that can connect can take their advisory lock; waiting forever would hang maintenance."""
        assert "SET lock_timeout = '10s'" in statement

    def test_the_partition_function_is_pinned_too(self):
        statement = pg.ensure_partitions_function("public")

        assert "SECURITY DEFINER" in statement
        assert "SET search_path = pg_catalog" in statement
        assert "@" not in statement  # every placeholder was filled


class TestQuoting:
    def test_identifiers_double_their_quotes(self):
        assert pg.quote_ident('we"ird') == '"we""ird"'

    def test_literals_double_their_quotes(self):
        assert pg.quote_literal("it's") == "'it''s'"

    def test_a_hostile_schema_cannot_break_out_of_the_function_definition(self):
        statement = pg.drop_partitions_function("x'; DROP TABLE y; --", 30)

        assert "'x''; DROP TABLE y; --'" in statement
        assert '"x\'; DROP TABLE y; --"' in statement

    @pytest.mark.parametrize("schema", ['"@SCHEMA_LIT@', "p@SCHEMA_LIT@", "@LOG@"])
    def test_a_schema_naming_a_placeholder_is_quoted_and_not_substituted_again(self, schema):
        statement = pg.drop_partitions_function(schema, 30)

        assert pg.quote_ident(schema) + "." in statement
        assert pg.quote_literal(schema) in statement

    def test_a_schema_that_could_end_the_dollar_quoted_body_is_refused(self):
        with pytest.raises(ValueError, match=r"\$"):
            jasil_audit.retention_floor_sql(30, schema="a$body$; DROP TABLE y; --")

    def test_the_trigger_statements_target_the_parent_table(self):
        statements = pg.trigger_ddl("public")

        assert any("BEFORE UPDATE OR DELETE" in s and "FOR EACH ROW" in s for s in statements)
        assert any("BEFORE TRUNCATE" in s and "FOR EACH STATEMENT" in s for s in statements)


class TestMigrationStatements:
    def test_installing_defines_the_functions_before_the_triggers_that_use_them(self):
        statements = pg.install_statements("public", 30, 7)

        function = next(i for i, s in enumerate(statements) if "FUNCTION" in s and pg.FORBID_FUNCTION in s)
        trigger = next(i for i, s in enumerate(statements) if s.startswith("CREATE TRIGGER"))
        assert function < trigger

    def test_installing_closes_the_definer_functions_to_public_before_creating_partitions(self):
        statements = pg.install_statements("public", 30, 7)

        revoked = [i for i, s in enumerate(statements) if s.startswith("REVOKE ALL ON FUNCTION")]
        ensured = next(i for i, s in enumerate(statements) if s.startswith("SELECT"))
        assert len(revoked) == 2
        assert max(revoked) < ensured
        assert statements[ensured] == 'SELECT "public".jasil_audit_ensure_partitions(7)'

    def test_installing_bakes_in_the_floor(self):
        assert any("floor_days constant integer := 45;" in s for s in pg.install_statements("public", 45, 7))

    def test_uninstalling_drops_every_function_it_installed(self):
        installed = {
            name
            for s in pg.install_statements("public", 30, 7)
            for name in ("drop_partitions", "ensure_partitions", "forbid_mutation")
            if f"jasil_audit_{name}" in s
        }
        dropped = " ".join(pg.uninstall_statements("public"))

        assert installed == {"drop_partitions", "ensure_partitions", "forbid_mutation"}
        assert all(f"jasil_audit_{name}" in dropped for name in installed)

    def test_a_floor_below_one_day_cannot_be_installed(self):
        with pytest.raises(ValueError, match="at least 1"):
            pg.install_statements("public", 0, 7)


def _mysql_grants(**kwargs) -> list[str]:
    return jasil_audit.grants_sql("app_rt", "app_ro", dialect="mysql", **kwargs)


class TestMysqlGrants:
    def test_the_runtime_role_can_only_insert_into_the_log_and_add_partitions(self):
        granted = [s for s in _mysql_grants() if "`app_rt`" in s]

        assert granted == [
            "GRANT INSERT ON TABLE jasil_audit_log TO `app_rt`",
            "GRANT SELECT, INSERT ON TABLE jasil_instance TO `app_rt`",
            "GRANT SELECT, INSERT, UPDATE ON TABLE jasil_audit_actions TO `app_rt`",
            "GRANT EXECUTE ON PROCEDURE jasil_audit_ensure_partitions TO `app_rt`",
        ]

    def test_the_reader_role_can_only_select(self):
        granted = [s for s in _mysql_grants() if "`app_ro`" in s]

        assert sorted(granted) == sorted(
            f"GRANT SELECT ON TABLE {table} TO `app_ro`"
            for table in ("jasil_audit_log", "jasil_audit_actions", "jasil_audit_checkpoints", "jasil_instance")
        )

    def test_a_maintenance_role_may_run_both_procedures(self):
        granted = [s for s in _mysql_grants(maintenance_role="app_mx") if "`app_mx`" in s]

        assert "GRANT EXECUTE ON PROCEDURE jasil_audit_drop_partitions TO `app_mx`" in granted
        assert "GRANT EXECUTE ON PROCEDURE jasil_audit_ensure_partitions TO `app_mx`" in granted
        assert "GRANT SELECT, INSERT ON TABLE jasil_audit_checkpoints TO `app_mx`" in granted

    def test_nothing_ever_grants_a_change_drop_or_truncate_of_the_log(self):
        for statement in _mysql_grants(maintenance_role="app_mx"):
            if "TABLE jasil_audit_log " in statement:
                assert not {"UPDATE", "DELETE", "DROP", "ALTER", "ALL"} & set(statement.replace(",", " ").split())

    def test_it_only_grants(self):
        """MariaDB has no ``REVOKE IF EXISTS``, and revoking what was never granted fails."""
        assert all(s.startswith("GRANT ") for s in _mysql_grants(maintenance_role="app_mx"))

    def test_a_database_qualifies_every_object(self):
        statements = _mysql_grants(schema="audit")

        assert "GRANT INSERT ON TABLE `audit`.jasil_audit_log TO `app_rt`" in statements
        assert "GRANT EXECUTE ON PROCEDURE `audit`.jasil_audit_ensure_partitions TO `app_rt`" in statements

    def test_names_are_quoted_as_identifiers(self):
        statements = jasil_audit.grants_sql("a`; DROP TABLE x; --", "ro", schema="d`b", dialect="mysql")

        assert "TO `a``; DROP TABLE x; --`" in " ".join(statements)
        assert "`d``b`.jasil_audit_log" in " ".join(statements)

    def test_the_role_rules_hold_for_mysql_too(self):
        with pytest.raises(ValueError, match="must differ"):
            jasil_audit.grants_sql("same", "same", dialect="mysql")
        with pytest.raises(ValueError, match="must not be empty"):
            jasil_audit.grants_sql("", "ro", dialect="mysql")

    @pytest.mark.parametrize("dialect", ["mariadb", "sqlite", ""])
    def test_an_unknown_dialect_is_refused(self, dialect):
        with pytest.raises(ValueError, match="'postgresql' or 'mysql'"):
            jasil_audit.grants_sql("app_rt", "app_ro", dialect=dialect)
        with pytest.raises(ValueError, match="'postgresql' or 'mysql'"):
            jasil_audit.retention_floor_sql(30, schema="public", dialect=dialect)


class TestMysqlRetentionFloor:
    def test_it_replaces_the_procedure_with_the_floor_baked_in(self):
        drop, create = jasil_audit.retention_floor_sql(45, schema="jasil", dialect="mysql")

        assert drop == "DROP PROCEDURE IF EXISTS `jasil`.jasil_audit_drop_partitions"
        assert create.startswith("CREATE PROCEDURE `jasil`.jasil_audit_drop_partitions(")
        assert "DECLARE floor_days INT DEFAULT 45;" in create
        assert "SQL SECURITY DEFINER" in create

    @pytest.mark.parametrize(("floor_days", "message"), [(0, "at least 1"), (36_501, "at most 36500")])
    def test_the_floor_is_bounded(self, floor_days, message):
        with pytest.raises(ValueError, match=message):
            jasil_audit.retention_floor_sql(floor_days, schema="jasil", dialect="mysql")

    def test_every_placeholder_is_filled(self):
        for statement in (mysql.ensure_partitions_procedure("jasil"), mysql.drop_partitions_procedure("jasil", 30)):
            assert "@" not in statement.replace("@@SESSION", "").replace("@jasil_audit_ddl", "")

    @pytest.mark.parametrize(
        "statement", [mysql.ensure_partitions_procedure("jasil"), mysql.drop_partitions_procedure("jasil", 30)]
    )
    def test_the_procedures_wait_for_a_lock_for_ten_seconds_at_most(self, statement):
        assert "GET_LOCK(lock_name, 10)" in statement
        assert "SET SESSION lock_wait_timeout = 10;" in statement


class TestMysqlMigrationStatements:
    def test_installing_clears_a_failed_run_then_creates_the_triggers_before_rebuilding_the_table(self):
        statements = mysql.install_statements("jasil", 30, 7, [date(2026, 11, 2), date(2026, 11, 3)])

        assert statements[:4] == mysql.uninstall_statements("jasil")
        assert [s.split()[1] for s in statements[4:8]] == ["TRIGGER", "TRIGGER", "PROCEDURE", "PROCEDURE"]
        assert statements[8].startswith("ALTER TABLE jasil_audit_log PARTITION BY RANGE COLUMNS(occurred_at)")
        assert statements[-1] == "CALL `jasil`.jasil_audit_ensure_partitions(7)"

    def test_installing_bakes_in_the_floor(self):
        assert any("DECLARE floor_days INT DEFAULT 45;" in s for s in mysql.install_statements("jasil", 45, 7, []))

    def test_the_triggers_reject_update_and_delete(self):
        triggers = mysql.trigger_ddl()

        assert any("BEFORE UPDATE ON jasil_audit_log" in s and "append-only: UPDATE" in s for s in triggers)
        assert any("BEFORE DELETE ON jasil_audit_log" in s and "append-only: DELETE" in s for s in triggers)

    def test_uninstalling_drops_everything_it_installed(self):
        dropped = " ".join(mysql.uninstall_statements("jasil"))

        for name in (*mysql.TRIGGERS, mysql.ENSURE_PROCEDURE, mysql.DROP_PROCEDURE):
            assert f"`jasil`.{name}" in dropped

    def test_each_day_gets_a_partition_ending_at_the_next_midnight(self):
        clause = mysql.partition_clause([date(2026, 2, 28), date(2026, 3, 1)])

        assert clause == (
            "PARTITION BY RANGE COLUMNS(occurred_at) ("
            "PARTITION p20260228 VALUES LESS THAN ('2026-03-01 00:00:00'), "
            "PARTITION p20260301 VALUES LESS THAN ('2026-03-02 00:00:00'))"
        )
