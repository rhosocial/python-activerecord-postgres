# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_alter_table_suggestion.py
"""PostgreSQL's per-operation ALTER answers: chains, order and refusals.

Offline only: a real ``PostgresDialect`` and expression nodes render the SQL;
no connection is opened.  Every satisfied answer must carry the complete
statement chain (``VALUED``) with one expression per reported step, and every
answer must be the operation's own value class carrying reports for every
requested property.
"""

import pytest

from rhosocial.activerecord.backend.expression.column_types import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.predicates import ComparisonPredicate
from rhosocial.activerecord.backend.expression.statements import (
    ColumnCheckConstraint,
    ColumnConstraint,
    ColumnDefaultConstraint,
    ColumnDefinition,
    ColumnNotNullConstraint,
    CreateIndexStatement,
    DropIndexStatement,
    IndexDefinition,
    TableCheckConstraint,
    TableConstraint,
    TablePrimaryKeyConstraint,
)
from rhosocial.activerecord.backend.expression.types import DataType
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression import (
    PostgresCommentOnStatement,
)
from rhosocial.activerecord.backend.suggestion import (
    AlterAddColumnRequest,
    AlterAddConstraintRequest,
    AlterAddIndexRequest,
    AlterAddPrimaryKeyRequest,
    AlterAlterSequenceRequest,
    AlterCommentRequest,
    AlterCreateSequenceRequest,
    AlterDropColumnRequest,
    AlterDropConstraintRequest,
    AlterDropIndexRequest,
    AlterDropPrimaryKeyRequest,
    AlterDropSequenceRequest,
    AlterModifyColumnRequest,
    AlterPartitionRequest,
    AlterRenameColumnRequest,
    AlterRenameConstraintRequest,
    AlterRenameIndexRequest,
    AlterRenameTableRequest,
    AlterReorderColumnRequest,
    AlterTableOptionsRequest,
    AlterTableOperation,
    AlterTableProperty,
    ChangePointFallback,
    CommentTarget,
    FailurePolicy,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableObjectOperation,
    resolve_alter_suggestion,
)


@pytest.fixture
def dialect():
    return PostgresDialect(version=(15, 0, 0))


def _table(dialect):
    return Table(dialect, "demo")


def _column(
    dialect,
    name,
    sql_type,
    *,
    not_null=False,
    default=None,
    check=None,
):
    constraints = []
    if not_null:
        constraints.append(ColumnConstraint(dialect, branch=ColumnNotNullConstraint(dialect)))
    if default is not None:
        constraints.append(
            ColumnConstraint(dialect, branch=ColumnDefaultConstraint(dialect, default))
        )
    if check is not None:
        constraints.append(ColumnConstraint(dialect, branch=ColumnCheckConstraint(dialect, check)))
    return ColumnDefinition(
        dialect, name, DataType.as_type(dialect, sql_type), constraints=constraints
    )


def _sql(answer):
    return [statement.to_sql()[0] for statement in answer.statements]


def _assert_valued_without_absorbed(answer):
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.statements
    assert len(answer.statements) == len(answer.steps)
    assert all(step.statement is not None for step in answer.steps)
    return answer


# ------------------------------------------------------------ column properties


def test_type_change_is_one_set_data_type_statement(dialect):
    answer = _assert_valued_without_absorbed(
        dialect.suggest_alter_modify_column(
            AlterModifyColumnRequest(
                table=_table(dialect),
                name="code",
                old_declaration=_column(
                    dialect, "code", "VARCHAR(20)", not_null=True, default="guest"
                ),
                new_declaration=_column(dialect, "code", "TEXT", not_null=True, default="guest"),
                requested=(AlterTableProperty.COLUMNS,),
            )
        )
    )
    # NOT NULL and DEFAULT did not change, so they are not restated.
    assert answer.step_roles == ("modify_column",)
    assert _sql(answer) == ['ALTER TABLE "demo" ALTER COLUMN "code" SET DATA TYPE TEXT']
    assert answer.property_reports[0].honoured is True


def test_nullability_changes_use_set_and_drop_not_null(dialect):
    table = _table(dialect)
    tightened = dialect.suggest_alter_modify_column(
        AlterModifyColumnRequest(
            table=table,
            name="code",
            old_declaration=_column(dialect, "code", "INTEGER"),
            new_declaration=_column(dialect, "code", "INTEGER", not_null=True),
        )
    )
    relaxed = dialect.suggest_alter_modify_column(
        AlterModifyColumnRequest(
            table=table,
            name="code",
            old_declaration=_column(dialect, "code", "INTEGER", not_null=True),
            new_declaration=_column(dialect, "code", "INTEGER"),
        )
    )
    assert _sql(_assert_valued_without_absorbed(tightened)) == [
        'ALTER TABLE "demo" ALTER COLUMN "code" SET NOT NULL'
    ]
    assert _sql(_assert_valued_without_absorbed(relaxed)) == [
        'ALTER TABLE "demo" ALTER COLUMN "code" DROP NOT NULL'
    ]


def test_default_add_change_and_drop_are_valued(dialect):
    table = _table(dialect)

    added = dialect.suggest_alter_modify_column(
        AlterModifyColumnRequest(
            table=table,
            name="code",
            old_declaration=_column(dialect, "code", "INTEGER"),
            new_declaration=_column(dialect, "code", "INTEGER", default=0),
        )
    )
    changed = dialect.suggest_alter_modify_column(
        AlterModifyColumnRequest(
            table=table,
            name="code",
            old_declaration=_column(dialect, "code", "INTEGER", default=0),
            new_declaration=_column(dialect, "code", "INTEGER", default=1),
        )
    )
    dropped = dialect.suggest_alter_modify_column(
        AlterModifyColumnRequest(
            table=table,
            name="code",
            old_declaration=_column(dialect, "code", "INTEGER", default=0),
            new_declaration=_column(dialect, "code", "INTEGER"),
        )
    )
    assert _sql(_assert_valued_without_absorbed(added)) == [
        'ALTER TABLE "demo" ALTER COLUMN "code" SET DEFAULT 0'
    ]
    assert _sql(_assert_valued_without_absorbed(changed)) == [
        'ALTER TABLE "demo" ALTER COLUMN "code" SET DEFAULT 1'
    ]
    assert _sql(_assert_valued_without_absorbed(dropped)) == [
        'ALTER TABLE "demo" ALTER COLUMN "code" DROP DEFAULT'
    ]


def test_type_default_and_nullability_chain_in_dependency_order(dialect):
    answer = _assert_valued_without_absorbed(
        dialect.suggest_alter_modify_column(
            AlterModifyColumnRequest(
                table=_table(dialect),
                name="code",
                old_declaration=_column(dialect, "code", "VARCHAR(20)"),
                new_declaration=_column(dialect, "code", "TEXT", not_null=True, default="n/a"),
            )
        )
    )
    assert answer.step_roles == (
        "modify_column",
        "modify_column",
        "modify_column",
    )
    assert _sql(answer) == [
        'ALTER TABLE "demo" ALTER COLUMN "code" SET DATA TYPE TEXT',
        'ALTER TABLE "demo" ALTER COLUMN "code" SET DEFAULT \'n/a\'',
        'ALTER TABLE "demo" ALTER COLUMN "code" SET NOT NULL',
    ]
    assert answer.failure_policy is FailurePolicy.ATOMIC
    assert answer.advisories == ()
    assert answer.requires_data is False


def test_identical_declarations_are_absent_not_an_empty_valued_chain(dialect):
    answer = dialect.suggest_alter_modify_column(
        AlterModifyColumnRequest(
            table=_table(dialect),
            name="code",
            old_declaration=_column(dialect, "code", "INTEGER", not_null=True, default=0),
            new_declaration=_column(dialect, "code", "INTEGER", not_null=True, default=0),
            requested=(AlterTableProperty.COLUMNS,),
        )
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.steps == ()
    assert answer.statements == ()
    assert not answer.is_actionable
    assert answer.property_reports[0].honoured is True


def test_a_data_change_is_carried_but_not_complete(dialect):
    answer = dialect.suggest_alter_modify_column(
        AlterModifyColumnRequest(
            table=_table(dialect),
            name="code",
            old_declaration=_column(dialect, "code", "BIGINT"),
            new_declaration=_column(dialect, "code", "INTEGER"),
            data_change=True,
        )
    )
    assert answer.requires_data is True
    assert answer.is_complete is False


# ---------------------------------------------------------- column add/drop/rename


def test_add_drop_and_rename_are_one_statement_each(dialect):
    table = _table(dialect)
    added = _assert_valued_without_absorbed(
        dialect.suggest_alter_add_column(
            AlterAddColumnRequest(table=table, declaration=_column(dialect, "code", "INTEGER"))
        )
    )
    dropped = _assert_valued_without_absorbed(
        dialect.suggest_alter_drop_column(AlterDropColumnRequest(table=table, name="legacy"))
    )
    renamed = _assert_valued_without_absorbed(
        dialect.suggest_alter_rename_column(
            AlterRenameColumnRequest(table=table, name="old", new_name="new")
        )
    )
    assert added.step_roles == ("add_column",)
    assert dropped.step_roles == ("drop_column",)
    assert renamed.step_roles == ("rename_column",)
    assert _sql(added) == ['ALTER TABLE "demo" ADD COLUMN "code" INTEGER']
    assert _sql(dropped) == ['ALTER TABLE "demo" DROP COLUMN "legacy"']
    assert _sql(renamed) == ['ALTER TABLE "demo" RENAME COLUMN "old" TO "new"']


def test_a_requested_column_position_is_refused_with_rebuild(dialect):
    from rhosocial.activerecord.backend.suggestion import ColumnPosition, ColumnPositionKind

    answer = dialect.suggest_alter_add_column(
        AlterAddColumnRequest(
            table=_table(dialect),
            declaration=_column(dialect, "code", "INTEGER"),
            position=ColumnPosition(ColumnPositionKind.AFTER, after="id"),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.fallbacks == (ChangePointFallback.REBUILD,)
    assert answer.reports_cover((AlterTableProperty.ORDER,))
    assert answer.property_reports


# ---------------------------------------------------------------------- indexes


def test_index_changes_use_standalone_statements_not_alter_table(dialect):
    table = _table(dialect)
    dropped = _assert_valued_without_absorbed(
        dialect.suggest_alter_drop_index(AlterDropIndexRequest(table=table, name="idx_old"))
    )
    created = _assert_valued_without_absorbed(
        dialect.suggest_alter_add_index(
            AlterAddIndexRequest(
                table=table,
                declaration=IndexDefinition(dialect, "idx_new", ["code"], unique=True),
            )
        )
    )
    renamed = _assert_valued_without_absorbed(
        dialect.suggest_alter_rename_index(
            AlterRenameIndexRequest(table=table, name="idx_alt", new_name="idx_value")
        )
    )
    assert dropped.step_roles == ("drop_index",)
    assert created.step_roles == ("add_index",)
    assert renamed.step_roles == ("add_index",)
    assert _sql(dropped) == ['DROP INDEX "idx_old"']
    assert _sql(created) == ['CREATE UNIQUE INDEX "idx_new" ON "demo" ("code")']
    assert _sql(renamed) == ['ALTER INDEX "idx_alt" RENAME TO "idx_value"']
    assert isinstance(dropped.statements[0], DropIndexStatement)
    assert isinstance(created.statements[0], CreateIndexStatement)


# --------------------------------------------------------------------- comments


def test_comments_are_comment_on_statements(dialect):
    table = _table(dialect)
    table_comment = _assert_valued_without_absorbed(
        dialect.suggest_alter_comment(
            AlterCommentRequest(
                table=table,
                target=CommentTarget.TABLE,
                change=TableObjectOperation.ALTER,
                new_text="demo table",
            )
        )
    )
    column_comment = _assert_valued_without_absorbed(
        dialect.suggest_alter_comment(
            AlterCommentRequest(
                table=table,
                target=CommentTarget.COLUMN,
                column="code",
                change=TableObjectOperation.ALTER,
                clear=True,
            )
        )
    )
    assert table_comment.step_roles == ("comment",)
    assert column_comment.step_roles == ("comment",)
    assert isinstance(table_comment.statements[0], PostgresCommentOnStatement)
    assert table_comment.statements[0].to_sql() == (
        'COMMENT ON TABLE "demo" IS %s',
        ("demo table",),
    )
    assert column_comment.statements[0].to_sql() == ('COMMENT ON COLUMN "demo"."code" IS NULL', ())


def test_a_comment_without_text_or_a_clear_is_refused(dialect):
    answer = dialect.suggest_alter_comment(
        AlterCommentRequest(
            table=_table(dialect),
            target=CommentTarget.TABLE,
            change=TableObjectOperation.ALTER,
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert ChangePointFallback.SUPPLY_DECLARATION in answer.fallbacks
    assert "clear=True" in answer.reason


# -------------------------------------------------------------------- sequences


def test_sequence_create_drop_and_alter_keep_their_order(dialect):
    table = _table(dialect)
    created = _assert_valued_without_absorbed(
        dialect.suggest_alter_create_sequence(
            AlterCreateSequenceRequest(table=table, name="demo_seq")
        )
    )
    dropped = _assert_valued_without_absorbed(
        dialect.suggest_alter_drop_sequence(
            AlterDropSequenceRequest(table=table, name="demo_old_seq")
        )
    )
    altered = _assert_valued_without_absorbed(
        dialect.suggest_alter_alter_sequence(
            AlterAlterSequenceRequest(table=table, name="demo_seq", new_name="demo_seq2")
        )
    )
    renamed = _assert_valued_without_absorbed(
        dialect.suggest_alter_rename_table(AlterRenameTableRequest(table=table, new_name="demo_v2"))
    )
    assert created.step_roles == ("sequence_create",)
    assert dropped.step_roles == ("sequence_drop",)
    assert altered.step_roles == ("sequence_drop", "sequence_create")
    assert renamed.step_roles == ("rename_table",)
    assert _sql(created) == ['CREATE SEQUENCE "demo_seq"']
    assert _sql(dropped) == ['DROP SEQUENCE "demo_old_seq"']
    assert _sql(altered) == ['DROP SEQUENCE "demo_seq"', 'CREATE SEQUENCE "demo_seq2"']
    assert _sql(renamed) == ['ALTER TABLE "demo" RENAME TO "demo_v2"']


# --------------------------------------------------------------------- refusals


def test_reorder_is_refused_with_the_rebuild_route_and_no_partial_chain(dialect):
    answer = dialect.suggest_alter_reorder_column(
        AlterReorderColumnRequest(table=_table(dialect), name="code")
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.fallbacks == (ChangePointFallback.REBUILD,)
    assert "column code" in answer.reason
    assert "rebuild" in answer.reason
    assert answer.steps == ()
    assert answer.statements == ()
    assert not answer.is_actionable


def test_a_column_property_alter_column_cannot_express_is_refused(dialect):
    predicate = ComparisonPredicate(dialect, ">", Column(dialect, "code"), Column(dialect, "limit"))
    answer = dialect.suggest_alter_modify_column(
        AlterModifyColumnRequest(
            table=_table(dialect),
            name="code",
            old_declaration=_column(dialect, "code", "INTEGER"),
            new_declaration=_column(dialect, "code", "INTEGER", check=predicate),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.fallbacks == (ChangePointFallback.REBUILD,)
    assert "ALTER COLUMN cannot express" in answer.reason
    assert answer.steps == ()


def test_partition_scheme_and_table_options_are_refused(dialect):
    partition = dialect.suggest_alter_partition(AlterPartitionRequest(table=_table(dialect)))
    options = dialect.suggest_alter_table_options(AlterTableOptionsRequest(table=_table(dialect)))
    assert partition.status is SuggestionAnswerStatus.REFUSED
    assert partition.fallbacks == (ChangePointFallback.REBUILD,)
    assert options.status is SuggestionAnswerStatus.REFUSED
    assert options.fallbacks == (ChangePointFallback.OTHER_CLAUSE,)


# ------------------------------------------------------------- protocol matrix


def _requests(dialect):
    table = _table(dialect)
    declaration = _column(dialect, "code", "INTEGER")
    return {
        AlterTableOperation.ADD_COLUMN: AlterAddColumnRequest(table=table, declaration=declaration),
        AlterTableOperation.DROP_COLUMN: AlterDropColumnRequest(table=table, name="legacy"),
        AlterTableOperation.RENAME_COLUMN: AlterRenameColumnRequest(
            table=table, name="old", new_name="new"
        ),
        AlterTableOperation.MODIFY_COLUMN: AlterModifyColumnRequest(
            table=table,
            name="code",
            old_declaration=_column(dialect, "code", "INTEGER"),
            new_declaration=_column(dialect, "code", "TEXT"),
        ),
        AlterTableOperation.REORDER_COLUMN: AlterReorderColumnRequest(table=table, name="code"),
        AlterTableOperation.ADD_INDEX: AlterAddIndexRequest(
            table=table, declaration=IndexDefinition(dialect, "ix_code", ["code"])
        ),
        AlterTableOperation.DROP_INDEX: AlterDropIndexRequest(table=table, name="ix_code"),
        AlterTableOperation.RENAME_INDEX: AlterRenameIndexRequest(
            table=table, name="ix_code", new_name="ix_value"
        ),
        AlterTableOperation.ADD_CONSTRAINT: _add_constraint_request(dialect, table),
        AlterTableOperation.DROP_CONSTRAINT: _drop_constraint_request(table),
        AlterTableOperation.RENAME_CONSTRAINT: _rename_constraint_request(table),
        AlterTableOperation.ADD_PRIMARY_KEY: _add_primary_key_request(dialect, table),
        AlterTableOperation.DROP_PRIMARY_KEY: _drop_primary_key_request(table),
        AlterTableOperation.COMMENT: AlterCommentRequest(
            table=table, target=CommentTarget.TABLE, new_text="demo"
        ),
        AlterTableOperation.CREATE_SEQUENCE: AlterCreateSequenceRequest(
            table=table, name="demo_seq"
        ),
        AlterTableOperation.DROP_SEQUENCE: AlterDropSequenceRequest(table=table, name="demo_seq"),
        AlterTableOperation.ALTER_SEQUENCE: AlterAlterSequenceRequest(
            table=table, name="demo_seq", new_name="demo_seq2"
        ),
        AlterTableOperation.PARTITION: AlterPartitionRequest(table=table),
        AlterTableOperation.TABLE_OPTIONS: AlterTableOptionsRequest(table=table),
        AlterTableOperation.RENAME_TABLE: AlterRenameTableRequest(table=table, new_name="demo_v2"),
    }


def _add_constraint_request(dialect, table):
    condition = ComparisonPredicate(dialect, ">", Column(dialect, "code"), Column(dialect, "limit"))
    return AlterAddConstraintRequest(
        table=table,
        declaration=TableConstraint(
            dialect, branch=TableCheckConstraint(dialect, condition), name="ck_demo"
        ),
    )


def _drop_constraint_request(table):
    return AlterDropConstraintRequest(table=table, name="ck_demo")


def _rename_constraint_request(table):
    return AlterRenameConstraintRequest(table=table, name="ck_demo", new_name="ck_demo2")


def _add_primary_key_request(dialect, table):
    return AlterAddPrimaryKeyRequest(
        table=table,
        declaration=TableConstraint(
            dialect,
            branch=TablePrimaryKeyConstraint(dialect, columns=["id"]),
            name="pk_demo",
        ),
    )


def _drop_primary_key_request(table):
    return AlterDropPrimaryKeyRequest(table=table, name="pk_demo")


def test_no_aggregate_alter_method_survives(dialect):
    assert not hasattr(dialect, "suggest_alter_table")


@pytest.mark.parametrize("operation", list(AlterTableOperation), ids=lambda op: op.value)
def test_every_operation_resolves_through_its_own_protocol(dialect, operation):
    request = _requests(dialect)[operation]
    resolution = resolve_alter_suggestion(dialect, request)
    assert resolution.implemented is True
    answer = resolution.answer
    assert (
        type(answer).__name__
        == "Alter"
        + "".join(part.capitalize() for part in operation.value.split("_"))
        + "Suggestion"
    )
    assert answer.reports_cover(request.requested)
    if answer.status is SuggestionAnswerStatus.REFUSED:
        assert answer.state is SuggestionValueState.ABSENT
        assert answer.alternatives or answer.fallbacks
        assert answer.reason
        return
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    if answer.state is SuggestionValueState.VALUED:
        assert answer.statements == tuple(step.statement for step in answer.steps)
    else:
        assert answer.statements == ()
