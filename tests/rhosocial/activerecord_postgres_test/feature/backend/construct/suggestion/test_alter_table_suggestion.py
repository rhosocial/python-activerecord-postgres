# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_alter_table_suggestion.py
"""PostgreSQL's ALTER TABLE plan: the materialised chain, order and refusals.

Offline only: a real ``PostgresDialect`` and expression nodes render the SQL;
no connection is opened.  Every satisfied answer must carry the complete
statement chain (``VALUED``) with one expression per reported step.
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
)
from rhosocial.activerecord.backend.expression.types import DataType
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression import (
    PostgresCommentOnStatement,
)
from rhosocial.activerecord.backend.suggestion import (
    AlterStepRole,
    AlterTableProperty,
    AlterTableRequest,
    ChangePointFallback,
    ColumnChangeShape,
    CommentChangeShape,
    CommentTarget,
    FailurePolicy,
    IndexChangeShape,
    SequenceChangeShape,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableObjectOperation,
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
        dialect.suggest_alter_table(
            AlterTableRequest(
                table=_table(dialect),
                columns=(
                    ColumnChangeShape(
                        "code",
                        TableObjectOperation.ALTER,
                        old_declaration=_column(
                            dialect, "code", "VARCHAR(20)", not_null=True, default="guest"
                        ),
                        new_declaration=_column(
                            dialect, "code", "TEXT", not_null=True, default="guest"
                        ),
                    ),
                ),
                requested=(AlterTableProperty.COLUMNS,),
            )
        )
    )
    # NOT NULL and DEFAULT did not change, so they are not restated.
    assert answer.step_roles == (AlterStepRole.MODIFY_COLUMN,)
    assert _sql(answer) == ['ALTER TABLE "demo" ALTER COLUMN "code" SET DATA TYPE TEXT']
    assert answer.property_reports[0].honoured is True


def test_nullability_changes_use_set_and_drop_not_null(dialect):
    table = _table(dialect)
    tightened = dialect.suggest_alter_table(
        AlterTableRequest(
            table=table,
            columns=(
                ColumnChangeShape(
                    "code",
                    TableObjectOperation.ALTER,
                    old_declaration=_column(dialect, "code", "INTEGER"),
                    new_declaration=_column(dialect, "code", "INTEGER", not_null=True),
                ),
            ),
        )
    )
    relaxed = dialect.suggest_alter_table(
        AlterTableRequest(
            table=table,
            columns=(
                ColumnChangeShape(
                    "code",
                    TableObjectOperation.ALTER,
                    old_declaration=_column(dialect, "code", "INTEGER", not_null=True),
                    new_declaration=_column(dialect, "code", "INTEGER"),
                ),
            ),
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

    added = dialect.suggest_alter_table(
        AlterTableRequest(
            table=table,
            columns=(
                ColumnChangeShape(
                    "code",
                    TableObjectOperation.ALTER,
                    old_declaration=_column(dialect, "code", "INTEGER"),
                    new_declaration=_column(dialect, "code", "INTEGER", default=0),
                ),
            ),
        )
    )
    changed = dialect.suggest_alter_table(
        AlterTableRequest(
            table=table,
            columns=(
                ColumnChangeShape(
                    "code",
                    TableObjectOperation.ALTER,
                    old_declaration=_column(dialect, "code", "INTEGER", default=0),
                    new_declaration=_column(dialect, "code", "INTEGER", default=1),
                ),
            ),
        )
    )
    dropped = dialect.suggest_alter_table(
        AlterTableRequest(
            table=table,
            columns=(
                ColumnChangeShape(
                    "code",
                    TableObjectOperation.ALTER,
                    old_declaration=_column(dialect, "code", "INTEGER", default=0),
                    new_declaration=_column(dialect, "code", "INTEGER"),
                ),
            ),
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
        dialect.suggest_alter_table(
            AlterTableRequest(
                table=_table(dialect),
                columns=(
                    ColumnChangeShape(
                        "code",
                        TableObjectOperation.ALTER,
                        old_declaration=_column(dialect, "code", "VARCHAR(20)"),
                        new_declaration=_column(
                            dialect, "code", "TEXT", not_null=True, default="n/a"
                        ),
                    ),
                ),
            )
        )
    )
    assert answer.step_roles == (
        AlterStepRole.MODIFY_COLUMN,
        AlterStepRole.MODIFY_COLUMN,
        AlterStepRole.MODIFY_COLUMN,
    )
    assert _sql(answer) == [
        'ALTER TABLE "demo" ALTER COLUMN "code" SET DATA TYPE TEXT',
        'ALTER TABLE "demo" ALTER COLUMN "code" SET DEFAULT \'n/a\'',
        'ALTER TABLE "demo" ALTER COLUMN "code" SET NOT NULL',
    ]
    assert answer.ordered is True
    assert answer.failure_policy is FailurePolicy.ATOMIC
    assert answer.advisories == ()
    assert answer.requires_data is False


def test_identical_declarations_are_absent_not_an_empty_valued_chain(dialect):
    answer = dialect.suggest_alter_table(
        AlterTableRequest(
            table=_table(dialect),
            columns=(
                ColumnChangeShape(
                    "code",
                    TableObjectOperation.ALTER,
                    old_declaration=_column(dialect, "code", "INTEGER", not_null=True, default=0),
                    new_declaration=_column(dialect, "code", "INTEGER", not_null=True, default=0),
                ),
            ),
            requested=(AlterTableProperty.COLUMNS,),
        )
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.steps == ()
    assert answer.statements == ()
    assert not answer.is_actionable
    assert answer.property_reports[0].honoured is True


# ---------------------------------------------------------- column add/drop/rename


def test_add_drop_and_rename_are_one_statement_each(dialect):
    answer = _assert_valued_without_absorbed(
        dialect.suggest_alter_table(
            AlterTableRequest(
                table=_table(dialect),
                columns=(
                    ColumnChangeShape("legacy", TableObjectOperation.DROP),
                    ColumnChangeShape("old", TableObjectOperation.RENAME, new_name="new"),
                    ColumnChangeShape(
                        "code",
                        TableObjectOperation.CREATE,
                        new_declaration=_column(dialect, "code", "INTEGER"),
                    ),
                ),
            )
        )
    )
    assert answer.step_roles == (
        AlterStepRole.DROP_COLUMN,
        AlterStepRole.RENAME_COLUMN,
        AlterStepRole.ADD_COLUMN,
    )
    assert _sql(answer) == [
        'ALTER TABLE "demo" DROP COLUMN "legacy"',
        'ALTER TABLE "demo" RENAME COLUMN "old" TO "new"',
        'ALTER TABLE "demo" ADD COLUMN "code" INTEGER',
    ]


# ---------------------------------------------------------------------- indexes


def test_index_changes_use_standalone_statements_not_alter_table(dialect):
    answer = _assert_valued_without_absorbed(
        dialect.suggest_alter_table(
            AlterTableRequest(
                table=_table(dialect),
                indexes=(
                    IndexChangeShape("idx_old", TableObjectOperation.DROP),
                    IndexChangeShape(
                        "idx_alt",
                        TableObjectOperation.ALTER,
                        declaration=IndexDefinition(dialect, "idx_alt", ["code"]),
                    ),
                    IndexChangeShape(
                        "idx_new",
                        TableObjectOperation.CREATE,
                        declaration=IndexDefinition(dialect, "idx_new", ["code"], unique=True),
                    ),
                ),
            )
        )
    )
    assert answer.step_roles == (
        AlterStepRole.DROP_INDEX,
        AlterStepRole.DROP_INDEX,
        AlterStepRole.ADD_INDEX,
        AlterStepRole.ADD_INDEX,
    )
    assert _sql(answer) == [
        'DROP INDEX "idx_old"',
        'DROP INDEX "idx_alt"',
        'CREATE INDEX "idx_alt" ON "demo" ("code")',
        'CREATE UNIQUE INDEX "idx_new" ON "demo" ("code")',
    ]
    assert [type(statement) for statement in answer.statements] == [
        DropIndexStatement,
        DropIndexStatement,
        CreateIndexStatement,
        CreateIndexStatement,
    ]


# --------------------------------------------------------------------- comments


def test_comments_are_comment_on_statements(dialect):
    answer = _assert_valued_without_absorbed(
        dialect.suggest_alter_table(
            AlterTableRequest(
                table=_table(dialect),
                comments=(
                    CommentChangeShape(
                        CommentTarget.TABLE,
                        TableObjectOperation.ALTER,
                        new_text="demo table",
                    ),
                    CommentChangeShape(
                        CommentTarget.COLUMN,
                        TableObjectOperation.ALTER,
                        column="code",
                        clear=True,
                    ),
                ),
            )
        )
    )
    assert answer.step_roles == (AlterStepRole.COMMENT, AlterStepRole.COMMENT)
    assert all(isinstance(statement, PostgresCommentOnStatement) for statement in answer.statements)
    assert answer.statements[0].to_sql() == ('COMMENT ON TABLE "demo" IS %s', ("demo table",))
    assert answer.statements[1].to_sql() == ('COMMENT ON COLUMN "demo"."code" IS NULL', ())


def test_a_comment_without_text_or_a_clear_is_refused(dialect):
    answer = dialect.suggest_alter_table(
        AlterTableRequest(
            table=_table(dialect),
            comments=(CommentChangeShape(CommentTarget.TABLE, TableObjectOperation.ALTER),),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert ChangePointFallback.SUPPLY_DECLARATION in answer.alternatives
    assert "clear=True" in answer.reason


# -------------------------------------------------------------------- sequences


def test_sequence_create_precedes_the_chain_and_drop_follows_it(dialect):
    answer = _assert_valued_without_absorbed(
        dialect.suggest_alter_table(
            AlterTableRequest(
                table=_table(dialect),
                sequences=(
                    SequenceChangeShape(TableObjectOperation.CREATE, name="demo_seq"),
                    SequenceChangeShape(TableObjectOperation.DROP, name="demo_old_seq"),
                ),
                rename="demo_v2",
            )
        )
    )
    assert answer.step_roles == (
        AlterStepRole.SEQUENCE_CREATE,
        AlterStepRole.SEQUENCE_DROP,
        AlterStepRole.RENAME_TABLE,
    )
    assert _sql(answer) == [
        'CREATE SEQUENCE "demo_seq"',
        'DROP SEQUENCE "demo_old_seq"',
        'ALTER TABLE "demo" RENAME TO "demo_v2"',
    ]


# --------------------------------------------------------------------- refusals


def test_reorder_is_refused_with_the_rebuild_route_and_no_partial_chain(dialect):
    answer = dialect.suggest_alter_table(
        AlterTableRequest(
            table=_table(dialect),
            columns=(
                ColumnChangeShape("code", TableObjectOperation.REORDER),
                ColumnChangeShape(
                    "extra",
                    TableObjectOperation.CREATE,
                    new_declaration=_column(dialect, "extra", "INTEGER"),
                ),
            ),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.alternatives == (ChangePointFallback.REBUILD,)
    assert "column code" in answer.reason
    assert "rebuild" in answer.reason
    assert answer.steps == ()
    assert answer.statements == ()
    assert not answer.is_actionable


def test_a_column_property_alter_column_cannot_express_is_refused(dialect):
    predicate = ComparisonPredicate(dialect, ">", Column(dialect, "code"), Column(dialect, "limit"))
    answer = dialect.suggest_alter_table(
        AlterTableRequest(
            table=_table(dialect),
            columns=(
                ColumnChangeShape(
                    "code",
                    TableObjectOperation.ALTER,
                    old_declaration=_column(dialect, "code", "INTEGER"),
                    new_declaration=_column(dialect, "code", "INTEGER", check=predicate),
                ),
            ),
        )
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.alternatives == (ChangePointFallback.REBUILD,)
    assert "ALTER COLUMN cannot express" in answer.reason
    assert answer.steps == ()


# ------------------------------------------------------------- chain invariants


def test_every_reported_step_carries_its_own_statement(dialect):
    answer = _assert_valued_without_absorbed(
        dialect.suggest_alter_table(
            AlterTableRequest(
                table=_table(dialect),
                columns=(
                    ColumnChangeShape("legacy", TableObjectOperation.DROP),
                    ColumnChangeShape(
                        "code",
                        TableObjectOperation.CREATE,
                        new_declaration=_column(dialect, "code", "INTEGER"),
                    ),
                ),
                indexes=(
                    IndexChangeShape(
                        "idx_code",
                        TableObjectOperation.CREATE,
                        declaration=IndexDefinition(dialect, "idx_code", ["code"]),
                    ),
                ),
                comments=(
                    CommentChangeShape(
                        CommentTarget.TABLE,
                        TableObjectOperation.ALTER,
                        new_text="demo",
                    ),
                ),
                sequences=(SequenceChangeShape(TableObjectOperation.CREATE, name="demo_seq"),),
                rename="demo_v2",
            )
        )
    )
    assert answer.step_roles == (
        AlterStepRole.SEQUENCE_CREATE,
        AlterStepRole.DROP_COLUMN,
        AlterStepRole.ADD_COLUMN,
        AlterStepRole.ADD_INDEX,
        AlterStepRole.COMMENT,
        AlterStepRole.RENAME_TABLE,
    )
    assert answer.statements == tuple(step.statement for step in answer.steps)
    assert _sql(answer) == [
        'CREATE SEQUENCE "demo_seq"',
        'ALTER TABLE "demo" DROP COLUMN "legacy"',
        'ALTER TABLE "demo" ADD COLUMN "code" INTEGER',
        'CREATE INDEX "idx_code" ON "demo" ("code")',
        'COMMENT ON TABLE "demo" IS %s',
        'ALTER TABLE "demo" RENAME TO "demo_v2"',
    ]
