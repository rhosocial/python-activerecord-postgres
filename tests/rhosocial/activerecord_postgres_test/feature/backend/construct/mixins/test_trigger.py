# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/mixins/test_trigger.py
"""Unit tests for PostgreSQL trigger mixin.

Tests for:
- PostgresTriggerMixin feature detection
- Format CREATE TRIGGER statement
- Format DROP TRIGGER statement
"""
import pytest  # noqa: F401

from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.mixins.ddl.trigger import PostgresTriggerMixin
from rhosocial.activerecord.backend.expression.objects import Function, Table, Trigger
from rhosocial.activerecord.backend.expression.statements import (
    CreateTriggerStatement,
    DropTriggerStatement,
    TriggerTiming,
    TriggerEvent,
    TriggerLevel,
)


class TestTriggerFeatureDetection:
    """Test trigger feature detection methods."""

    def test_supports_trigger(self):
        """Triggers are supported in all versions."""
        dialect = PostgresDialect((9, 5, 0))
        assert dialect.supports_trigger() is True

    def test_supports_create_trigger(self):
        """CREATE TRIGGER is supported in all versions."""
        dialect = PostgresDialect((9, 5, 0))
        assert dialect.supports_create_trigger() is True

    def test_supports_drop_trigger(self):
        """DROP TRIGGER is supported in all versions."""
        dialect = PostgresDialect((9, 5, 0))
        assert dialect.supports_drop_trigger() is True

    def test_supports_trigger_referencing_pg9(self):
        """PostgreSQL 9.5 does not support REFERENCING clause."""
        dialect = PostgresDialect((9, 5, 0))
        assert dialect.supports_trigger_referencing() is False

    def test_supports_trigger_referencing_pg10(self):
        """PostgreSQL 10 supports REFERENCING clause."""
        dialect = PostgresDialect((10, 0, 0))
        assert dialect.supports_trigger_referencing() is True

    def test_supports_trigger_when(self):
        """WHEN condition is supported in all versions."""
        dialect = PostgresDialect((9, 5, 0))
        assert dialect.supports_trigger_when() is True

    def test_supports_statement_trigger(self):
        """FOR EACH STATEMENT triggers are supported."""
        dialect = PostgresDialect((9, 5, 0))
        assert dialect.supports_statement_trigger() is True

    def test_supports_instead_of_trigger(self):
        """INSTEAD OF triggers are supported."""
        dialect = PostgresDialect((9, 5, 0))
        assert dialect.supports_instead_of_trigger() is True

    def test_supports_trigger_if_not_exists_pg9(self):
        """PostgreSQL 9.5 has no CREATE TRIGGER IF NOT EXISTS clause."""
        dialect = PostgresDialect((9, 5, 0))
        assert dialect.supports_trigger_if_not_exists() is False

    def test_supports_trigger_if_not_exists_pg18(self):
        """The clause never existed, so PostgreSQL 18 answers False too."""
        dialect = PostgresDialect((18, 0, 0))
        assert dialect.supports_trigger_if_not_exists() is False

    def test_supports_trigger_if_exists_pg96(self):
        """DROP TRIGGER IF EXISTS is in the PostgreSQL 9.6 synopsis."""
        dialect = PostgresDialect((9, 6, 0))
        assert dialect.supports_trigger_if_exists() is True

    def test_supports_trigger_if_exists_pg18(self):
        """DROP TRIGGER IF EXISTS is still in the PostgreSQL 18 synopsis."""
        dialect = PostgresDialect((18, 0, 0))
        assert dialect.supports_trigger_if_exists() is True


class TestFormatCreateTriggerStatement:
    """Test CREATE TRIGGER statement formatting."""

    def test_create_trigger_basic_before(self):
        """Test basic CREATE TRIGGER BEFORE statement."""
        dialect = PostgresDialect((14, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'update_timestamp'),
            table=Table(dialect, 'users'),
            timing=TriggerTiming.BEFORE,
            events=[TriggerEvent.UPDATE],
            function=Function(dialect, 'update_updated_at_column')
        )
        sql, params = expr.to_sql()
        assert 'CREATE TRIGGER "update_timestamp"' in sql
        assert "BEFORE UPDATE" in sql
        assert 'ON "users"' in sql
        assert 'EXECUTE FUNCTION "update_updated_at_column"()' in sql

    def test_create_trigger_basic_after(self):
        """Test basic CREATE TRIGGER AFTER statement."""
        dialect = PostgresDialect((14, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'log_insert'),
            table=Table(dialect, 'users'),
            timing=TriggerTiming.AFTER,
            events=[TriggerEvent.INSERT],
            function=Function(dialect, 'log_user_insert')
        )
        sql, params = expr.to_sql()
        assert "AFTER INSERT" in sql

    def test_create_trigger_multiple_events(self):
        """Test CREATE TRIGGER with multiple events."""
        dialect = PostgresDialect((14, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'audit_trigger'),
            table=Table(dialect, 'users'),
            timing=TriggerTiming.AFTER,
            events=[TriggerEvent.INSERT, TriggerEvent.UPDATE, TriggerEvent.DELETE],
            function=Function(dialect, 'audit_function')
        )
        sql, params = expr.to_sql()
        assert "INSERT OR UPDATE OR DELETE" in sql

    def test_create_trigger_update_of(self):
        """Test CREATE TRIGGER with UPDATE OF columns."""
        dialect = PostgresDialect((14, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'check_status'),
            table=Table(dialect, 'orders'),
            timing=TriggerTiming.BEFORE,
            events=[TriggerEvent.UPDATE],
            update_columns=["status", "updated_at"],
            function=Function(dialect, 'validate_status_change')
        )
        sql, params = expr.to_sql()
        assert 'UPDATE OF "status", "updated_at"' in sql

    def test_create_trigger_with_level_row(self):
        """Test CREATE TRIGGER with FOR EACH ROW."""
        dialect = PostgresDialect((14, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'test_trigger'),
            table=Table(dialect, 'users'),
            timing=TriggerTiming.BEFORE,
            events=[TriggerEvent.UPDATE],
            function=Function(dialect, 'test_func'),
            level=TriggerLevel.ROW
        )
        sql, params = expr.to_sql()
        assert "FOR EACH ROW" in sql

    def test_create_trigger_with_level_statement(self):
        """Test CREATE TRIGGER with FOR EACH STATEMENT."""
        dialect = PostgresDialect((14, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'test_trigger'),
            table=Table(dialect, 'users'),
            timing=TriggerTiming.AFTER,
            events=[TriggerEvent.INSERT],
            function=Function(dialect, 'test_func'),
            level=TriggerLevel.STATEMENT
        )
        sql, params = expr.to_sql()
        assert "FOR EACH STATEMENT" in sql

    def test_create_trigger_if_not_exists(self):
        """CREATE TRIGGER IF NOT EXISTS is refused, not rendered.

        PostgreSQL's CREATE TRIGGER synopsis has no such clause on any
        version; dropping it silently would hand back a statement the caller
        did not ask for.
        """
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        dialect = PostgresDialect((14, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'test_trigger'),
            table=Table(dialect, 'users'),
            timing=TriggerTiming.BEFORE,
            events=[TriggerEvent.UPDATE],
            function=Function(dialect, 'test_func'),
            if_not_exists=True
        )
        with pytest.raises(UnsupportedFeatureError, match="CREATE TRIGGER IF NOT EXISTS"):
            expr.to_sql()

    def test_create_trigger_with_referencing_pg10(self):
        """Test CREATE TRIGGER with REFERENCING clause on PG 10."""
        dialect = PostgresDialect((10, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'test_trigger'),
            table=Table(dialect, 'users'),
            timing=TriggerTiming.AFTER,
            events=[TriggerEvent.UPDATE],
            function=Function(dialect, 'test_func'),
            referencing="OLD TABLE AS old NEW TABLE AS new"
        )
        sql, params = expr.to_sql()
        assert "OLD TABLE AS old NEW TABLE AS new" in sql

    def test_create_trigger_no_level(self):
        """Test CREATE TRIGGER without FOR EACH clause (level=None)."""
        from rhosocial.activerecord.backend.expression.statements import TriggerLevel  # noqa: F401
        dialect = PostgresDialect((14, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'simple_trigger'),
            table=Table(dialect, 'users'),
            timing=TriggerTiming.BEFORE,
            events=[TriggerEvent.INSERT],
            function=Function(dialect, 'simple_func'),
            level=None,
        )
        sql, params = expr.to_sql()
        assert "FOR EACH" not in sql

    def test_create_trigger_with_condition(self):
        """Test CREATE TRIGGER with WHEN condition expression."""
        from rhosocial.activerecord.backend.expression import Column, Parameter
        from rhosocial.activerecord.backend.expression.predicates import ComparisonPredicate
        dialect = PostgresDialect((14, 0, 0))
        condition = ComparisonPredicate(dialect, "=", Column(dialect, "status"), Parameter(dialect, "ACTIVE"))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'check_status'),
            table=Table(dialect, 'users'),
            timing=TriggerTiming.BEFORE,
            events=[TriggerEvent.UPDATE],
            function=Function(dialect, 'validate_status'),
            condition=condition,
        )
        sql, params = expr.to_sql()
        assert "WHEN" in sql
        assert "%s" in sql
        assert params == ("ACTIVE",)

    def test_create_trigger_instead_of(self):
        """Test CREATE TRIGGER INSTEAD OF for views."""
        dialect = PostgresDialect((14, 0, 0))
        expr = CreateTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'view_trigger'),
            table=Table(dialect, 'user_view'),
            timing=TriggerTiming.INSTEAD_OF,
            events=[TriggerEvent.INSERT],
            function=Function(dialect, 'handle_view_insert')
        )
        sql, params = expr.to_sql()
        assert "INSTEAD OF INSERT" in sql


class TestFormatDropTriggerStatement:
    """Test DROP TRIGGER statement formatting."""

    def test_drop_trigger_without_table_is_refused(self):
        """PostgreSQL's DROP TRIGGER has no trigger-only form.

        The synopsis is ``DROP TRIGGER [ IF EXISTS ] name ON table_name``; the
        trigger-only spelling renders but the server rejects it, so the
        PostgreSQL formatter refuses it by name instead.
        """
        dialect = PostgresDialect((14, 0, 0))
        expr = DropTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'test_trigger')
        )
        with pytest.raises(ValueError, match="DROP TRIGGER requires a table"):
            expr.to_sql()

    def test_drop_trigger_with_table(self):
        """Test DROP TRIGGER with table name."""
        dialect = PostgresDialect((14, 0, 0))
        expr = DropTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'test_trigger'),
            table=Table(dialect, 'users')
        )
        sql, params = expr.to_sql()
        assert 'ON "users"' in sql

    def test_drop_trigger_if_exists(self):
        """Test DROP TRIGGER IF EXISTS."""
        dialect = PostgresDialect((14, 0, 0))
        expr = DropTriggerStatement(
            dialect,
            trigger=Trigger(dialect, 'test_trigger'),
            table=Table(dialect, 'users'),
            if_exists=True
        )
        sql, params = expr.to_sql()
        assert sql == 'DROP TRIGGER IF EXISTS "test_trigger" ON "users"'


class TestTriggerMixinDirect:
    """Test PostgresTriggerMixin directly (not through PostgresDialect)."""

    class _Host:
        version = (9, 5, 0)

        def version_at_least(self, floor):
            return self.version >= floor

    class _LowHost:
        version = (9, 4, 0)

        def version_at_least(self, floor):
            return self.version >= floor

    class _TriggerMixin(_Host, PostgresTriggerMixin):
        pass

    class _TriggerMixinLow(_LowHost, PostgresTriggerMixin):
        pass

    def test_supports_trigger(self):
        assert self._TriggerMixin().supports_trigger() is True

    def test_supports_create_trigger(self):
        assert self._TriggerMixin().supports_create_trigger() is True

    def test_supports_drop_trigger(self):
        assert self._TriggerMixin().supports_drop_trigger() is True

    def test_supports_trigger_if_not_exists_low(self):
        assert self._TriggerMixinLow().supports_trigger_if_not_exists() is False

    def test_supports_trigger_if_not_exists_high(self):
        assert self._TriggerMixin().supports_trigger_if_not_exists() is False

    def test_supports_trigger_if_exists_low(self):
        assert self._TriggerMixinLow().supports_trigger_if_exists() is True

    def test_supports_trigger_if_exists_high(self):
        assert self._TriggerMixin().supports_trigger_if_exists() is True
