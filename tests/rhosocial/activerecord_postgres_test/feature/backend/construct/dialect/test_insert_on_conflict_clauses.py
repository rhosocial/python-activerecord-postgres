# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_insert_on_conflict_clauses.py
"""Tests for PostgreSQL ON CONFLICT clause capability and rendering.

Covers:
- Capability switches: single clause supported, multiple clauses rejected.
- Single ON CONFLICT DO NOTHING / DO UPDATE rendering (incl. EXCLUDED).
- Multiple ON CONFLICT clauses rejected by the generic gate.
"""

import pytest

from rhosocial.activerecord.backend.dialect import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import (
    Column,
    InsertStatement,
    Parameter,
    OnConflictClause,
    ProposedValue,
    ValuesSource,
)
from rhosocial.activerecord.backend.expression.predicates import ComparisonPredicate
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.expression.objects import Table


@pytest.fixture
def dialect():
    return PostgresDialect(version=(15, 0, 0))


class TestOnConflictCapabilities:
    """Capability switch tests."""

    def test_supports_upsert_pg94(self):
        assert PostgresDialect((9, 4, 0)).supports_upsert() is False

    def test_supports_upsert_pg95(self):
        assert PostgresDialect((9, 5, 0)).supports_upsert() is True

    def test_supports_upsert_modern(self):
        assert PostgresDialect((16, 0, 0)).supports_upsert() is True

    def test_supports_on_conflict_clause(self, dialect):
        assert dialect.supports_on_conflict_clause() is True

    def test_supports_every_part_of_the_clause(self, dialect):
        """PostgreSQL expresses the target and both actions, plus the guard."""
        assert dialect.supports_on_conflict_target() is True
        assert dialect.supports_on_conflict_do_nothing() is True
        assert dialect.supports_on_conflict_do_update() is True
        assert dialect.supports_on_conflict_update_where() is True

    def test_supports_on_conflict_clause_old_version(self):
        assert PostgresDialect((9, 4, 0)).supports_on_conflict_clause() is True

    def test_does_not_support_multiple_on_conflict_clauses(self, dialect):
        assert dialect.supports_multiple_on_conflict_clauses() is False

    def test_multiple_on_conflict_clauses_rejected(self, dialect):
        """PostgreSQL grammar allows only one ON CONFLICT clause per INSERT."""
        source = ValuesSource(dialect, values_list=[[Parameter(dialect, 1)]])
        clause1 = OnConflictClause(dialect, conflict_target=["col_a"], do_nothing=True)
        clause2 = OnConflictClause(dialect, conflict_target=["col_b"], do_nothing=True)
        expr = InsertStatement(dialect, into=Table(dialect, 't'), source=source, on_conflict=[clause1, clause2])

        with pytest.raises(UnsupportedFeatureError, match="multiple ON CONFLICT clauses"):
            expr.to_sql()


class TestOnConflictRendering:
    """SQL rendering tests for a single ON CONFLICT clause."""

    def test_do_nothing(self, dialect):
        source = ValuesSource(dialect, values_list=[[Parameter(dialect, 1)]])
        clause = OnConflictClause(dialect, conflict_target=["id"], do_nothing=True)
        expr = InsertStatement(dialect, into=Table(dialect, 'users'), columns=["id"], source=source, on_conflict=clause)
        sql, params = expr.to_sql()
        assert sql == 'INSERT INTO "users" ("id") VALUES (%s) ON CONFLICT ("id") DO NOTHING'
        assert params == (1,)

    def test_do_update_with_excluded(self, dialect):
        """EXCLUDED pseudo-table must not be double-quoted in PostgreSQL."""
        source = ValuesSource(
            dialect, values_list=[[Parameter(dialect, 1), Parameter(dialect, "new_name")]]
        )
        clause = OnConflictClause(
            dialect,
            conflict_target=["id"],
            update_assignments={"name": ProposedValue(dialect, "name")},
        )
        expr = InsertStatement(
            dialect, into=Table(dialect, 'users'), columns=["id", "name"], source=source, on_conflict=clause
        )
        sql, params = expr.to_sql()
        assert sql == (
            'INSERT INTO "users" ("id", "name") VALUES (%s, %s) '
            'ON CONFLICT ("id") DO UPDATE SET "name" = excluded."name"'
        )
        assert params == (1, "new_name")

    def test_do_update_with_where(self, dialect):
        source = ValuesSource(
            dialect, values_list=[[Parameter(dialect, 1), Parameter(dialect, 10)]]
        )
        clause = OnConflictClause(
            dialect,
            conflict_target=["id"],
            update_assignments={"qty": ProposedValue(dialect, "qty")},
            update_where=ComparisonPredicate(
                dialect, ">", Column(dialect, "qty", "users"), ProposedValue(dialect, "qty")
            ),
        )
        expr = InsertStatement(
            dialect, into=Table(dialect, 'users'), columns=["id", "qty"], source=source, on_conflict=clause
        )
        sql, params = expr.to_sql()
        assert sql == (
            'INSERT INTO "users" ("id", "qty") VALUES (%s, %s) '
            'ON CONFLICT ("id") DO UPDATE SET "qty" = excluded."qty" '
            'WHERE "users"."qty" > excluded."qty"'
        )
        assert params == (1, 10)

    def test_do_nothing_with_a_partial_index_predicate(self, dialect):
        """A partial unique index is inferred through its predicate."""
        source = ValuesSource(dialect, values_list=[[Parameter(dialect, 1)]])
        clause = OnConflictClause(
            dialect,
            conflict_target=["id"],
            do_nothing=True,
            conflict_target_where=ComparisonPredicate(
                dialect, ">", Column(dialect, "id"), Parameter(dialect, 0)
            ),
        )
        expr = InsertStatement(
            dialect, into=Table(dialect, 'users'), columns=["id"], source=source, on_conflict=clause
        )
        sql, params = expr.to_sql()
        assert sql == (
            'INSERT INTO "users" ("id") VALUES (%s) '
            'ON CONFLICT ("id") WHERE "id" > %s DO NOTHING'
        )
        assert params == (1, 0)

    def test_do_nothing_on_a_named_constraint(self, dialect):
        """``ON CONFLICT ON CONSTRAINT`` replaces the column list."""
        source = ValuesSource(dialect, values_list=[[Parameter(dialect, 1)]])
        clause = OnConflictClause(
            dialect, None, do_nothing=True, conflict_constraint="users_id_key"
        )
        expr = InsertStatement(
            dialect, into=Table(dialect, 'users'), columns=["id"], source=source, on_conflict=clause
        )
        sql, params = expr.to_sql()
        assert sql == (
            'INSERT INTO "users" ("id") VALUES (%s) '
            'ON CONFLICT ON CONSTRAINT "users_id_key" DO NOTHING'
        )
        assert params == (1,)
