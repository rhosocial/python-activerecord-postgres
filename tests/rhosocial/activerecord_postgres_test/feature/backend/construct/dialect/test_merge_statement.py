# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_merge_statement.py
"""Tests for PostgreSQL's MERGE formatter.

PostgreSQL 15 introduced MERGE with ``DO NOTHING`` in every branch;
``WHEN NOT MATCHED BY SOURCE`` arrived in 17. The shared formatter is used,
with the version gates answering for each part. Pure construction -- no
database.
"""

import pytest

from rhosocial.activerecord.backend.dialect import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import (
    Column,
    ComparisonPredicate,
    MergeAction,
    MergeActionType,
    MergeStatement,
    Parameter,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.sources import NamedRelationRef
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect


def _merge(dialect, *, matched=(), not_matched=(), by_source=()):
    return MergeStatement(
        dialect,
        target_table=Table(dialect, "tgt"),
        source=NamedRelationRef(dialect, Table(dialect, "src")),
        on_condition=ComparisonPredicate(
            dialect, "=", Column(dialect, "id", "tgt"), Column(dialect, "id", "src")
        ),
        when_matched=list(matched),
        when_not_matched=list(not_matched),
        when_not_matched_by_source=list(by_source),
    )


def _update(dialect, **assignments):
    return MergeAction(
        dialect,
        MergeActionType.UPDATE,
        assignments={col: Column(dialect, col, "src") for col in assignments},
    )


def _insert(dialect, **assignments):
    return MergeAction(
        dialect,
        MergeActionType.INSERT,
        assignments={col: Column(dialect, col, "src") for col in assignments},
    )


class TestPostgresMergeCapabilities:
    def test_merge_arrived_in_15(self):
        assert PostgresDialect((14, 0, 0)).supports_merge_statement() is False
        assert PostgresDialect((15, 0, 0)).supports_merge_statement() is True

    def test_do_nothing_arrived_with_the_statement(self):
        assert PostgresDialect((16, 0, 0)).supports_merge_do_nothing() is True
        assert PostgresDialect((14, 0, 0)).supports_merge_do_nothing() is False

    def test_by_source_arrived_in_17(self):
        assert PostgresDialect((16, 0, 0)).supports_merge_when_not_matched_by_source() is False
        assert PostgresDialect((17, 0, 0)).supports_merge_when_not_matched_by_source() is True


class TestPostgresMergeRendering:
    def test_matched_update_with_condition(self):
        dialect = PostgresDialect((15, 0, 0))
        action = _update(dialect, name=True)
        action.condition = ComparisonPredicate(
            dialect, ">", Column(dialect, "qty", "src"), Parameter(dialect, 0)
        )
        sql, params = _merge(dialect, matched=[action]).to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            'WHEN MATCHED AND "src"."qty" > %s THEN UPDATE SET "name" = "src"."name"'
        )
        assert params == (0,)

    def test_matched_delete(self):
        dialect = PostgresDialect((15, 0, 0))
        sql, params = _merge(
            dialect, matched=[MergeAction(dialect, MergeActionType.DELETE)]
        ).to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            "WHEN MATCHED THEN DELETE"
        )
        assert params == ()

    def test_not_matched_insert(self):
        dialect = PostgresDialect((15, 0, 0))
        sql, params = _merge(
            dialect, not_matched=[_insert(dialect, id=True, name=True)]
        ).to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            'WHEN NOT MATCHED THEN INSERT ("id", "name") VALUES ("src"."id", "src"."name")'
        )
        assert params == ()

    def test_do_nothing_in_both_branches(self):
        dialect = PostgresDialect((15, 0, 0))
        sql, params = _merge(
            dialect,
            matched=[MergeAction(dialect, MergeActionType.DO_NOTHING)],
            not_matched=[MergeAction(dialect, MergeActionType.DO_NOTHING)],
        ).to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            "WHEN MATCHED THEN DO NOTHING "
            "WHEN NOT MATCHED THEN DO NOTHING"
        )
        assert params == ()

    def test_by_source_at_17(self):
        dialect = PostgresDialect((17, 0, 0))
        sql, params = _merge(
            dialect, by_source=[MergeAction(dialect, MergeActionType.DELETE)]
        ).to_sql()
        assert sql == (
            'MERGE INTO "tgt" USING "src" ON "tgt"."id" = "src"."id" '
            "WHEN NOT MATCHED BY SOURCE THEN DELETE"
        )
        assert params == ()


class TestPostgresMergeRefusals:
    def test_merge_before_15_raises(self):
        dialect = PostgresDialect((14, 0, 0))
        with pytest.raises(UnsupportedFeatureError, match="does not support merge statement"):
            _merge(dialect, matched=[MergeAction(dialect, MergeActionType.DELETE)]).to_sql()

    def test_by_source_before_17_raises(self):
        dialect = PostgresDialect((16, 0, 0))
        with pytest.raises(UnsupportedFeatureError, match="no WHEN NOT MATCHED BY SOURCE"):
            _merge(
                dialect, by_source=[MergeAction(dialect, MergeActionType.DELETE)]
            ).to_sql()

    def test_matched_insert_is_refused(self):
        dialect = PostgresDialect((15, 0, 0))
        with pytest.raises(UnsupportedFeatureError, match="WHEN MATCHED branch accepts only"):
            _merge(dialect, matched=[_insert(dialect, id=True)]).to_sql()

    def test_not_matched_update_is_refused(self):
        dialect = PostgresDialect((15, 0, 0))
        with pytest.raises(UnsupportedFeatureError, match="WHEN NOT MATCHED branch accepts only"):
            _merge(dialect, not_matched=[_update(dialect, name=True)]).to_sql()
