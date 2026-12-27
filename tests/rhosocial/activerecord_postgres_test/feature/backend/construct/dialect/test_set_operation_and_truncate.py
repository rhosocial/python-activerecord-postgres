# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_set_operation_and_truncate.py
"""Tests for SetOperation and Truncate protocol support in PostgreSQL dialect."""
import pytest  # noqa: F401
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.dialect.protocols import (
    SetOperationSupport, TruncateSupport
)


class TestSetOperationSupport:
    """Test SetOperation protocol support."""

    def test_dialect_implements_set_operation_support(self):
        """Verify PostgresDialect implements SetOperationSupport protocol."""
        dialect = PostgresDialect()
        assert isinstance(dialect, SetOperationSupport)

    def test_supports_union(self):
        """Test UNION support."""
        dialect = PostgresDialect()
        assert dialect.supports_union() is True

    def test_supports_union_all(self):
        """Test UNION ALL support."""
        dialect = PostgresDialect()
        assert dialect.supports_union_all() is True

    def test_supports_intersect(self):
        """Test INTERSECT support."""
        dialect = PostgresDialect()
        assert dialect.supports_intersect() is True

    def test_supports_except(self):
        """Test EXCEPT support."""
        dialect = PostgresDialect()
        assert dialect.supports_except() is True

    def test_supports_set_operation_order_by(self):
        """Test ORDER BY support for set operations."""
        dialect = PostgresDialect()
        assert dialect.supports_set_operation_order_by() is True

    def test_supports_set_operation_limit_offset(self):
        """Test LIMIT/OFFSET support for set operations."""
        dialect = PostgresDialect()
        assert dialect.supports_set_operation_limit_offset() is True

    def test_supports_set_operation_for_update(self):
        """Locking clauses are refused on a compound query.

        PostgreSQL forbids ``FOR UPDATE`` both for a ``UNION`` result and for
        any of its inputs (the same for ``INTERSECT``/``EXCEPT``).
        """
        dialect = PostgresDialect()
        assert dialect.supports_set_operation_for_update() is False

    def test_supports_set_operation_parenthesized_arms(self):
        """PostgreSQL parenthesises compound arms (each may carry its own clauses)."""
        dialect = PostgresDialect()
        assert dialect.supports_set_operation_parenthesized_arms() is True

    def test_compound_arm_clauses_are_parenthesised(self):
        """An arm carrying ORDER BY / LIMIT renders wrapped in parentheses."""
        from rhosocial.activerecord.backend.expression import (
            Column,
            LimitOffsetClause,
            OrderByClause,
            QueryStatement,
            SetOperationStatement,
        )

        dialect = PostgresDialect()
        left = QueryStatement(
            dialect,
            select=[Column(dialect, "id")],
            from_="a",
            order_by=OrderByClause(dialect, [(Column(dialect, "id"), "DESC")]),
        )
        right = QueryStatement(
            dialect,
            select=[Column(dialect, "id")],
            from_="b",
            limit_offset=LimitOffsetClause(dialect, limit=5),
        )
        node = SetOperationStatement(dialect, op="union_all", parts=[left, right])

        sql, params = node.to_sql()

        assert sql == (
            '(SELECT "id" FROM "a" ORDER BY "id" DESC) '
            'UNION ALL (SELECT "id" FROM "b" LIMIT %s)'
        )
        assert params == (5,)

    def test_compound_arm_for_update_is_refused(self):
        """PostgreSQL refuses locking clauses inside a compound query."""
        from rhosocial.activerecord.backend.expression import (
            Column,
            ForUpdateClause,
            QueryStatement,
            SetOperationStatement,
        )

        dialect = PostgresDialect()
        left = QueryStatement(
            dialect,
            select=[Column(dialect, "id")],
            from_="a",
            for_update=ForUpdateClause(dialect),
        )
        right = QueryStatement(dialect, select=[Column(dialect, "id")], from_="b")
        node = SetOperationStatement(dialect, op="union_all", parts=[left, right])

        with pytest.raises(ValueError, match=r"arm 0.*FOR UPDATE"):
            node.to_sql()

    def test_trailing_order_by_and_limit_follow_the_compound(self):
        """Statement-level clauses render after the whole compound result."""
        from rhosocial.activerecord.backend.expression import (
            Column,
            LimitOffsetClause,
            OrderByClause,
            QueryStatement,
            SetOperationStatement,
        )

        dialect = PostgresDialect()
        left = QueryStatement(dialect, select=[Column(dialect, "id")], from_="a")
        right = QueryStatement(dialect, select=[Column(dialect, "id")], from_="b")
        node = SetOperationStatement(
            dialect,
            op="union_all",
            parts=[left, right],
            order_by=OrderByClause(dialect, [(Column(dialect, "id"), "DESC")]),
            limit_offset=LimitOffsetClause(dialect, limit=5, offset=1),
        )

        sql, params = node.to_sql()

        assert sql == (
            'SELECT "id" FROM "a" UNION ALL SELECT "id" FROM "b" '
            'ORDER BY "id" DESC LIMIT %s OFFSET %s'
        )
        assert params == (5, 1)


class TestTruncateSupport:
    """Test Truncate protocol support."""

    def test_dialect_implements_truncate_support(self):
        """Verify PostgresDialect implements TruncateSupport protocol."""
        dialect = PostgresDialect()
        assert isinstance(dialect, TruncateSupport)

    def test_supports_truncate(self):
        """Test TRUNCATE support."""
        dialect = PostgresDialect()
        assert dialect.supports_truncate() is True

    def test_supports_truncate_table_keyword(self):
        """Test TABLE keyword support in TRUNCATE."""
        dialect = PostgresDialect()
        assert dialect.supports_truncate_table_keyword() is True

    def test_supports_truncate_restart_identity_postgres84(self):
        """Test RESTART IDENTITY support in PostgreSQL 8.4+."""
        dialect_83 = PostgresDialect(version=(8, 3, 0))
        dialect_84 = PostgresDialect(version=(8, 4, 0))
        dialect_90 = PostgresDialect(version=(9, 0, 0))
        dialect_13 = PostgresDialect(version=(13, 0, 0))

        # PostgreSQL 8.3 does not support RESTART IDENTITY
        assert dialect_83.supports_truncate_restart_identity() is False
        # PostgreSQL 8.4+ supports RESTART IDENTITY
        assert dialect_84.supports_truncate_restart_identity() is True
        assert dialect_90.supports_truncate_restart_identity() is True
        assert dialect_13.supports_truncate_restart_identity() is True

    def test_supports_truncate_cascade(self):
        """Test CASCADE support in TRUNCATE."""
        dialect = PostgresDialect()
        assert dialect.supports_truncate_cascade() is True

    def test_format_truncate_statement_basic(self):
        """Test basic TRUNCATE statement formatting."""
        from rhosocial.activerecord.backend.expression.statements import TruncateStatement

        dialect = PostgresDialect()
        expr = TruncateStatement(dialect, table=Table(dialect, 'users'))
        sql, params = expr.to_sql()

        assert sql == 'TRUNCATE TABLE "users"'
        assert params == ()

    def test_format_truncate_statement_with_restart_identity(self):
        """Test TRUNCATE statement with RESTART IDENTITY."""
        from rhosocial.activerecord.backend.expression.statements import TruncateStatement

        dialect = PostgresDialect(version=(9, 0, 0))
        expr = TruncateStatement(dialect, table=Table(dialect, 'users'), restart_identity=True)
        sql, params = expr.to_sql()

        assert sql == 'TRUNCATE TABLE "users" RESTART IDENTITY'
        assert params == ()

    def test_format_truncate_statement_with_cascade(self):
        """Test TRUNCATE statement with CASCADE."""
        from rhosocial.activerecord.backend.expression.statements import TruncateStatement

        dialect = PostgresDialect()
        expr = TruncateStatement(dialect, table=Table(dialect, 'orders'), cascade=True)
        sql, params = expr.to_sql()

        assert sql == 'TRUNCATE TABLE "orders" CASCADE'
        assert params == ()

    def test_format_truncate_statement_with_restart_identity_and_cascade(self):
        """Test TRUNCATE statement with both RESTART IDENTITY and CASCADE."""
        from rhosocial.activerecord.backend.expression.statements import TruncateStatement

        dialect = PostgresDialect(version=(9, 0, 0))
        expr = TruncateStatement(
            dialect,
            table=Table(dialect, 'orders'),
            restart_identity=True,
            cascade=True
        )
        sql, params = expr.to_sql()

        assert sql == 'TRUNCATE TABLE "orders" RESTART IDENTITY CASCADE'
        assert params == ()

    def test_format_truncate_statement_restart_identity_unsupported_version(self):
        """Test TRUNCATE with RESTART IDENTITY on unsupported version raises error."""
        import pytest
        from rhosocial.activerecord.backend.expression.statements import TruncateStatement
        from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

        # PostgreSQL 8.3 does not support RESTART IDENTITY
        dialect = PostgresDialect(version=(8, 3, 0))
        expr = TruncateStatement(dialect, table=Table(dialect, 'users'), restart_identity=True)

        # RESTART IDENTITY should raise UnsupportedFeatureError on unsupported version
        with pytest.raises(UnsupportedFeatureError, match="RESTART IDENTITY"):
            expr.to_sql()
