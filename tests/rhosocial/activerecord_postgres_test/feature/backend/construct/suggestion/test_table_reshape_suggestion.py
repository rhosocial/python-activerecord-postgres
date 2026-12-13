# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_table_reshape_suggestion.py
"""PostgreSQL's table reshape, swap and data-copy answers.

Offline only: a real ``PostgresDialect`` and expression nodes render the SQL;
no connection is opened.  A satisfied answer must be ``VALUED`` with every
step carrying its statement; a refusal must be ``REFUSED``/``ABSENT`` with a
reason and an alternative.  No answer may report ``ABSORBED``.
"""

from types import SimpleNamespace

import pytest

from rhosocial.activerecord.backend.expression import (
    Column,
    ComparisonPredicate,
    Parameter,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    ColumnConstraint,
    ColumnDefinition,
    ColumnPrimaryKeyConstraint,
    CreateTableStatement,
)
from rhosocial.activerecord.backend.expression.types import DataType
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.suggestion import (
    ChangePointFallback,
    DataCopyRequest,
    DataCopyRoute,
    DependentsPolicy,
    IdentityPolicy,
    ReshapeMode,
    ReshapeProperty,
    ReshapeRoute,
    ReshapeStepRole,
    ReshapeStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
    SwapStrategy,
    TableReshapeRequest,
    TableSwapRequest,
)


@pytest.fixture
def dialect():
    return PostgresDialect(version=(15, 0, 0))


def _sql(statements):
    return [statement.to_sql()[0] for statement in statements]


def test_shadow_reshape_is_valued_with_a_full_payload(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders"),),
            staging_names=("orders_stg",),
            backup_names=("orders_bak",),
            requested=(
                ReshapeProperty.ROUTE,
                ReshapeProperty.SWAP,
                ReshapeProperty.COPY,
                ReshapeProperty.DEPENDENTS,
            ),
        )
    )

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.route is ReshapeRoute.SHADOW
    assert answer.dependents_policy is DependentsPolicy.FOLLOW
    assert answer.requires_data is True
    assert answer.requires_quiesce is True
    assert len(answer.swaps) == 1
    assert len(answer.copies) == 1
    assert all(step.statement is not None for step in answer.steps)
    assert answer.reports_cover(
        (
            ReshapeProperty.ROUTE,
            ReshapeProperty.SWAP,
            ReshapeProperty.COPY,
            ReshapeProperty.DEPENDENTS,
        )
    )
    assert answer.property_reports[0].honoured is True
    assert _sql(answer.statements) == [
        'CREATE TABLE "orders_stg" (LIKE "orders" INCLUDING ALL)',
        'ALTER TABLE "orders" RENAME TO "orders_bak"',
        'ALTER TABLE "orders_stg" RENAME TO "orders"',
        'DROP TABLE IF EXISTS "orders_bak"',
    ]
    assert [step.role for step in answer.steps] == [
        ReshapeStepRole.CREATE_STAGING,
        ReshapeStepRole.SWAP_BEFORE,
        ReshapeStepRole.SWAP_AFTER,
        ReshapeStepRole.CLEANUP,
    ]
    assert answer.window == "0"


def test_shadow_reshape_generates_names_and_defaults_chunk_key(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders"),),
        )
    )

    assert answer.state is SuggestionValueState.VALUED
    assert answer.swaps[0].statements[0].to_sql()[0] == (
        'ALTER TABLE "orders" RENAME TO "orders_backup"'
    )
    assert answer.copies[0].route is DataCopyRoute.INSERT_SELECT
    assert answer.copies[0].chunk_key == ("ctid",)
    assert answer.copies[0].batch_limit == 1000
    assert answer.copies[0].copy_statements == ()


def test_target_declaration_builds_the_staging_create_exactly(dialect):
    declaration = CreateTableStatement(
        dialect,
        Table(dialect, "orders"),
        [
            ColumnDefinition(
                dialect,
                "id",
                DataType.as_type(dialect, "INTEGER"),
                constraints=[
                    ColumnConstraint(
                        dialect, branch=ColumnPrimaryKeyConstraint(dialect)
                    )
                ],
            )
        ],
    )
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders"),),
            target_declarations=(declaration,),
            staging_names=("orders_stg",),
            backup_names=("orders_bak",),
        )
    )

    assert answer.state is SuggestionValueState.VALUED
    assert _sql(answer.statements)[0] == (
        'CREATE TABLE "orders_stg" ("id" INTEGER PRIMARY KEY)'
    )


def test_transactional_rename_swap_sql_and_atomicity(dialect):
    answer = dialect.suggest_table_swap(
        TableSwapRequest(
            table=Table(dialect, "orders"),
            staging_name="orders_stg",
            backup_name="orders_bak",
        )
    )

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.strategy is SwapStrategy.TRANSACTIONAL_RENAMES
    assert answer.atomic is True
    assert answer.window == "0"
    assert answer.is_actionable
    assert all(step.statement is not None for step in answer.steps)
    assert _sql(answer.statements) == [
        'ALTER TABLE "orders" RENAME TO "orders_bak"',
        'ALTER TABLE "orders_stg" RENAME TO "orders"',
    ]
    assert _sql(answer.rollback_statements) == [
        'ALTER TABLE "orders" RENAME TO "orders_stg"',
        'ALTER TABLE "orders_bak" RENAME TO "orders"',
    ]
    assert [step.role for step in answer.steps] == [
        ReshapeStepRole.SWAP_BEFORE,
        ReshapeStepRole.SWAP_AFTER,
    ]


def test_swap_without_table_reference_is_refused(dialect):
    answer = dialect.suggest_table_swap(
        TableSwapRequest(
            table=SimpleNamespace(name="orders"),
            staging_name="orders_stg",
            backup_name="orders_bak",
        )
    )

    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.strategy is SwapStrategy.UNSUPPORTED
    assert answer.alternatives == (ChangePointFallback.SUPPLY_DECLARATION,)
    assert not answer.is_actionable


def test_new_name_swap_makes_staging_visible_without_backup(dialect):
    answer = dialect.suggest_table_swap(
        TableSwapRequest(staging_name="orders_stg", final_name="orders_2026")
    )

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.atomic is True
    assert answer.window == "0"
    assert _sql(answer.statements) == [
        'ALTER TABLE "orders_stg" RENAME TO "orders_2026"'
    ]
    assert [step.role for step in answer.steps] == [ReshapeStepRole.SWAP_AFTER]
    assert _sql(answer.rollback_statements) == [
        'ALTER TABLE "orders_2026" RENAME TO "orders_stg"'
    ]


def test_insert_select_copy_names_chunk_key_and_batch(dialect):
    answer = dialect.suggest_data_copy(
        DataCopyRequest(
            source=Table(dialect, "orders"),
            target=Table(dialect, "orders_stg"),
            chunk_key=("id",),
            batch_size=500,
            order_key=("id",),
        )
    )

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.route is DataCopyRoute.INSERT_SELECT
    assert answer.chunk_key == ("id",)
    assert answer.batch_limit == 500
    assert answer.order_key == ("id",)
    assert answer.copy_statements == ()
    assert answer.identity_policy is IdentityPolicy.RESET
    assert answer.requires_quiesce is True
    assert answer.requires_data is True


def test_insert_select_copy_without_chunk_key_is_refused(dialect):
    answer = dialect.suggest_data_copy(
        DataCopyRequest(
            source=Table(dialect, "orders"),
            target=Table(dialect, "orders_stg"),
        )
    )

    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.alternatives == (ChangePointFallback.SUPPLY_FIELD,)
    assert not answer.is_actionable


def test_partition_target_attaches_with_concrete_statement(dialect):
    answer = dialect.suggest_data_copy(
        DataCopyRequest(
            source=Table(dialect, "orders"),
            target=Table(dialect, "orders_2026_01"),
            chunk_key=("id",),
            target_partition={
                "parent": "orders",
                "name": "orders_2026_01",
                "method": "RANGE",
                "bounds": {"from": "2026-01-01", "to": "2026-02-01"},
            },
        )
    )

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.route is DataCopyRoute.PARTITION_ATTACH
    assert answer.is_actionable
    assert _sql(answer.copy_statements) == [
        'ALTER TABLE "orders" ATTACH PARTITION "orders_2026_01" '
        "FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')"
    ]


def test_partition_target_without_bounds_is_refused(dialect):
    answer = dialect.suggest_data_copy(
        DataCopyRequest(
            source=Table(dialect, "orders"),
            target=Table(dialect, "orders_2026_01"),
            chunk_key=("id",),
            target_partition={"parent": "orders", "method": "RANGE"},
        )
    )

    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.alternatives == (
        ChangePointFallback.SUPPLY_DECLARATION,
        ChangePointFallback.OTHER_CLAUSE,
    )


def test_partition_reshape_carries_the_attach_copy(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders"),),
            staging_names=("orders_stg",),
            backup_names=("orders_bak",),
            target_partition={
                "parent": "orders",
                "method": "RANGE",
                "bounds": {"from": "2026-01-01", "to": "2026-02-01"},
            },
        )
    )

    assert answer.route is ReshapeRoute.SHADOW
    assert answer.copies[0].route is DataCopyRoute.PARTITION_ATTACH
    assert all(step.statement is not None for step in answer.steps)
    assert any(step.role is ReshapeStepRole.COPY for step in answer.steps)
    assert any(
        "ATTACH PARTITION" in sql for sql in _sql(answer.statements)
    )


def test_native_alter_column_type_route_is_complete(dialect):
    target_column = ColumnDefinition(
        dialect,
        "amount_new",
        DataType.as_type(dialect, "NUMERIC(12,2)"),
    )
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders"),),
            strategy=ReshapeStrategy.NATIVE,
            target_declarations=((target_column,),),
            column_mappings=((("amount", "amount_new"),),),
            requested=(ReshapeProperty.ROUTE, ReshapeProperty.NATIVE, ReshapeProperty.DEPENDENTS),
        )
    )

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.route is ReshapeRoute.NATIVE
    assert answer.native is not None and answer.native.is_actionable
    assert answer.native.atomic is True
    assert answer.native.online is False
    assert answer.dependents_policy is DependentsPolicy.FOLLOW
    assert answer.requires_data is False
    assert answer.reports_cover(
        (ReshapeProperty.ROUTE, ReshapeProperty.NATIVE, ReshapeProperty.DEPENDENTS)
    )
    assert _sql(answer.native.statements) == [
        'ALTER TABLE "orders" RENAME COLUMN "amount" TO "amount_new"',
        'ALTER TABLE "orders" ALTER COLUMN "amount_new" SET DATA TYPE NUMERIC(12,2)',
    ]


def test_native_request_without_facts_falls_back_to_shadow(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders"),),
            strategy=ReshapeStrategy.NATIVE,
            staging_names=("orders_stg",),
            backup_names=("orders_bak",),
        )
    )

    assert answer.state is SuggestionValueState.VALUED
    assert answer.route is ReshapeRoute.SHADOW
    assert answer.native is None
    assert answer.swaps and answer.copies


def test_auto_strategy_never_claims_the_native_route(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders"),),
            strategy=ReshapeStrategy.AUTO,
        )
    )

    assert answer.route is ReshapeRoute.SHADOW
    assert answer.native is None


def test_shadow_with_supplied_dependents_is_refused(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders"),),
            dependents=(object(),),
            requested=(ReshapeProperty.DEPENDENTS,),
        )
    )

    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.dependents_policy is DependentsPolicy.BLOCK
    assert answer.alternatives == (
        ChangePointFallback.AUTHORISED_PLAN,
        ChangePointFallback.MIGRATION,
    )
    assert not answer.is_actionable


def test_split_is_shadow_with_one_payload_per_target(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.SPLIT,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders_a"), Table(dialect, "orders_b")),
            staging_names=("orders_a_stg", "orders_b_stg"),
            split_rules=("region = 'a'", "region = 'b'"),
        )
    )

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.route is ReshapeRoute.SPLIT_MERGE
    assert len(answer.copies) == 2
    assert len(answer.swaps) == 2
    assert all(copy.is_actionable for copy in answer.copies)
    assert all(swap.is_actionable for swap in answer.swaps)
    assert all(step.statement is not None for step in answer.steps)
    assert _sql(answer.swaps[0].statements) == [
        'ALTER TABLE "orders" RENAME TO "orders_backup"',
        'ALTER TABLE "orders_a_stg" RENAME TO "orders_a"',
    ]
    assert _sql(answer.swaps[1].statements) == [
        'ALTER TABLE "orders_b_stg" RENAME TO "orders_b"'
    ]
    assert answer.copies[0].chunk_key == ("ctid",)
    assert answer.copies[1].chunk_key == ("ctid",)


def test_merge_is_shadow_with_one_copy_per_source(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.MERGE,
            (Table(dialect, "orders_eu"), Table(dialect, "orders_us")),
            (Table(dialect, "orders"),),
            staging_names=("orders_stg",),
            merge_rules=("region = 'eu'", "region = 'us'"),
        )
    )

    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.route is ReshapeRoute.SPLIT_MERGE
    assert len(answer.copies) == 2
    assert len(answer.swaps) == 1
    assert all(copy.is_actionable for copy in answer.copies)
    assert answer.swaps[0].is_actionable
    assert _sql(answer.swaps[0].statements) == [
        'ALTER TABLE "orders_eu" RENAME TO "orders_eu_backup"',
        'ALTER TABLE "orders_us" RENAME TO "orders_us_backup"',
        'ALTER TABLE "orders_stg" RENAME TO "orders"',
    ]
    assert all(step.statement is not None for step in answer.steps)


def test_split_copies_carry_each_branch_rule_as_its_source_filter(dialect):
    left = ComparisonPredicate(
        dialect, "=", Column(dialect, "region"), Parameter(dialect, "a")
    )
    right = ComparisonPredicate(
        dialect, "=", Column(dialect, "region"), Parameter(dialect, "b")
    )
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.SPLIT,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders_a"), Table(dialect, "orders_b")),
            staging_names=("orders_a_stg", "orders_b_stg"),
            split_rules=(left, right),
        )
    )

    assert [copy.source_filter for copy in answer.copies] == [left, right]


def test_merge_copies_carry_each_source_rule_as_its_source_filter(dialect):
    first = ComparisonPredicate(
        dialect, ">=", Column(dialect, "year"), Parameter(dialect, 2024)
    )
    second = ComparisonPredicate(
        dialect, ">=", Column(dialect, "year"), Parameter(dialect, 2025)
    )
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.MERGE,
            (Table(dialect, "orders_eu"), Table(dialect, "orders_us")),
            (Table(dialect, "orders"),),
            staging_names=("orders_stg",),
            merge_rules=(first, second),
        )
    )

    assert [copy.source_filter for copy in answer.copies] == [first, second]


def test_opaque_rules_leave_the_source_filter_unset(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.SPLIT,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders_a"), Table(dialect, "orders_b")),
            staging_names=("orders_a_stg", "orders_b_stg"),
            split_rules=("region = 'a'", "region = 'b'"),
        )
    )

    assert all(copy.source_filter is None for copy in answer.copies)


def test_split_with_one_partition_description_is_refused(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.SPLIT,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders_a"), Table(dialect, "orders_b")),
            target_partition={
                "parent": "orders",
                "method": "RANGE",
                "bounds": {"from": "2026-01-01", "to": "2026-02-01"},
            },
        )
    )

    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.route is ReshapeRoute.SPLIT_MERGE
    assert not answer.is_actionable


def test_non_table_reshape_reference_is_refused(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (object(),),
            (Table(dialect, "orders"),),
        )
    )

    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.alternatives == (ChangePointFallback.SUPPLY_DECLARATION,)


def test_a_reshape_target_must_keep_the_old_table_name(dialect):
    answer = dialect.suggest_table_reshape(
        TableReshapeRequest(
            ReshapeMode.RESHAPE,
            (Table(dialect, "orders"),),
            (Table(dialect, "orders_v2"),),
        )
    )

    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.alternatives == (
        ChangePointFallback.MIGRATION,
        ChangePointFallback.SUPPLY_DECLARATION,
    )


def test_answers_never_report_absorbed_or_empty_steps(dialect):
    answers = [
        dialect.suggest_table_reshape(
            TableReshapeRequest(
                ReshapeMode.RESHAPE,
                (Table(dialect, "orders"),),
                (Table(dialect, "orders"),),
            )
        ),
        dialect.suggest_table_swap(
            TableSwapRequest(
                table=Table(dialect, "orders"),
                staging_name="orders_stg",
                backup_name="orders_bak",
            )
        ),
        dialect.suggest_data_copy(
            DataCopyRequest(
                source=Table(dialect, "orders"),
                target=Table(dialect, "orders_stg"),
                chunk_key=("id",),
            )
        ),
    ]

    for answer in answers:
        assert answer.state is not SuggestionValueState.ABSORBED
        if answer.state is SuggestionValueState.VALUED:
            assert answer.status is SuggestionAnswerStatus.SATISFIED
            if getattr(answer, "steps", ()):
                assert all(step.statement is not None for step in answer.steps)
