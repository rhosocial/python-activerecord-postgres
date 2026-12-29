# tests/rhosocial/activerecord_postgres_test/feature/backend/suggestion/upsert/test_upsert_suggestion.py
"""PostgreSQL's upsert answer, and how the clause spells a proposed value.

Every case builds a connectionless :class:`PostgresDialect`: the answer turns
on the server version the dialect carries, and the rendering case assembles an
INSERT straight out of the expression layer. No driver, connection or server is
involved.
"""

from rhosocial.activerecord.backend.expression import (
    InsertStatement,
    OnConflictClause,
    Parameter,
    ProposedValue,
    ValuesSource,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.suggestion import (
    ConflictAction,
    ObjectKind,
    SuggestionAnswerStatus,
    UpsertFallback,
    UpsertMechanism,
    UpsertRequest,
    UpsertSuggestion,
    UpsertTargetMode,
)

BEFORE_ON_CONFLICT = (9, 4, 0)
ON_CONFLICT = (9, 5, 0)
PG16 = (16, 0, 0)


def _dialect(version=PG16):
    return PostgresDialect(version=version)


class TestTheAnswer:
    """What the clause can honour for a table, by action and target."""

    def test_a_named_target_is_satisfied_explicitly(self):
        answer = _dialect().suggest_upsert(
            UpsertRequest(
                action=ConflictAction.DO_UPDATE,
                target=("owner", "item_key"),
                update_columns=("note",),
            )
        )

        assert isinstance(answer, UpsertSuggestion)
        assert answer.status is SuggestionAnswerStatus.SATISFIED
        assert answer.mechanism is UpsertMechanism.CONFLICT_CLAUSE
        assert answer.target_mode is UpsertTargetMode.EXPLICIT

    def test_do_nothing_without_a_target_is_satisfied_implicitly(self):
        answer = _dialect().suggest_upsert(UpsertRequest(action=ConflictAction.DO_NOTHING))

        assert answer.status is SuggestionAnswerStatus.SATISFIED
        assert answer.mechanism is UpsertMechanism.CONFLICT_CLAUSE
        assert answer.target_mode is UpsertTargetMode.IMPLICIT

    def test_do_update_without_a_target_is_refused(self):
        answer = _dialect().suggest_upsert(UpsertRequest(action=ConflictAction.DO_UPDATE, update_columns=("note",)))

        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.mechanism is None
        assert answer.target_mode is None
        assert "inference specification" in answer.reason
        assert "constraint name" in answer.reason

    def test_a_guarded_update_is_still_satisfied(self):
        answer = _dialect().suggest_upsert(
            UpsertRequest(
                action=ConflictAction.DO_UPDATE,
                target=("owner", "item_key"),
                update_columns=("note",),
                guarded_update=True,
            )
        )

        assert answer.status is SuggestionAnswerStatus.SATISFIED
        assert answer.target_mode is UpsertTargetMode.EXPLICIT


class TestTheRefusals:
    """The two facts that end the question before the clause is considered."""

    def test_a_version_before_9_5_refuses_with_a_newer_version(self):
        answer = _dialect(BEFORE_ON_CONFLICT).suggest_upsert(UpsertRequest(action=ConflictAction.DO_NOTHING))

        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.mechanism is None
        assert answer.alternatives == (UpsertFallback.NEWER_VERSION,)
        assert "9.5" in answer.reason

    def test_9_5_itself_is_old_enough(self):
        assert _dialect(ON_CONFLICT).supports_upsert() is True
        answer = _dialect(ON_CONFLICT).suggest_upsert(UpsertRequest(action=ConflictAction.DO_NOTHING))

        assert answer.status is SuggestionAnswerStatus.SATISFIED

    def test_a_view_is_refused_as_not_writable(self):
        answer = _dialect().suggest_upsert(UpsertRequest(action=ConflictAction.DO_NOTHING, object_kind=ObjectKind.VIEW))

        assert answer.status is SuggestionAnswerStatus.REFUSED
        assert answer.mechanism is None
        assert answer.alternatives == (UpsertFallback.WRITABLE_OBJECT,)
        assert "view" in answer.reason

    def test_a_view_is_refused_even_when_the_version_is_too_old(self):
        answer = _dialect(BEFORE_ON_CONFLICT).suggest_upsert(
            UpsertRequest(action=ConflictAction.DO_NOTHING, object_kind=ObjectKind.VIEW)
        )

        assert answer.alternatives == (UpsertFallback.WRITABLE_OBJECT,)


class TestTheRendering:
    """The clause the satisfied answer describes, spelled by PostgreSQL."""

    def test_a_proposed_value_in_do_update_spells_excluded(self):
        dialect = _dialect()
        clause = OnConflictClause(
            dialect,
            ["id"],
            update_assignments={"name": ProposedValue(dialect, "name")},
        )
        source = ValuesSource(dialect, values_list=[[Parameter(dialect, 1)]])
        statement = InsertStatement(
            dialect,
            into=Table(dialect, "people"),
            source=source,
            on_conflict=clause,
        )
        sql, params = statement.to_sql()

        assert 'ON CONFLICT ("id")' in sql
        assert 'DO UPDATE SET "name" = excluded."name"' in sql
        assert params == (1,)

    def test_do_nothing_renders_without_a_target(self):
        dialect = _dialect()
        clause = OnConflictClause(dialect, None, do_nothing=True)
        source = ValuesSource(dialect, values_list=[[Parameter(dialect, 1)]])
        statement = InsertStatement(
            dialect,
            into=Table(dialect, "people"),
            source=source,
            on_conflict=clause,
        )
        sql, params = statement.to_sql()

        assert "ON CONFLICT DO NOTHING" in sql
        assert params == (1,)
