# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/statements/test_partition_suggestions.py
"""Focused contract tests for PostgreSQL's eight partition suggestion mixins.

No server is required. Each method is exercised on a real PostgresDialect with a
concrete PostgresPartitionPlan / PartitionSpec, and the returned operations are
real expression nodes that render through the dialect's own formatters.
"""

from datetime import date

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression
from rhosocial.activerecord.backend.expression.column_types.column import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    DropTableStatement,
    PartitionByHashClause,
    PartitionByListClause,
    PartitionByRangeClause,
    PartitionClause,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresCreatePartitionStatement,
    PostgresDetachPartitionStatement,
)
from rhosocial.activerecord.backend.impl.postgres.partition import (
    HashBranch,
    HashPolicy,
    ListPolicy,
    PostgresPartitionPlan,
    RangePolicy,
)
from rhosocial.activerecord.backend.suggestion import (
    PartitionAddSuggestion,
    PartitionBuildSuggestion,
    PartitionDropSuggestion,
    PartitionMergeSuggestion,
    PartitionRetentionSuggestion,
    PartitionSplitSuggestion,
    PartitionTableAlterSuggestion,
    PartitionTableDropSuggestion,
)
from rhosocial.activerecord.backend.suggestion.protocols import (
    PartitionAddSuggestionSupport,
    PartitionBuildSuggestionSupport,
    PartitionDropSuggestionSupport,
    PartitionMergeSuggestionSupport,
    PartitionRetentionSuggestionSupport,
    PartitionSplitSuggestionSupport,
    PartitionTableAlterSuggestionSupport,
    PartitionTableDropSuggestionSupport,
)

CASES = [
    ("build", PartitionBuildSuggestionSupport, PartitionBuildSuggestion),
    ("table_drop", PartitionTableDropSuggestionSupport, PartitionTableDropSuggestion),
    ("table_alter", PartitionTableAlterSuggestionSupport, PartitionTableAlterSuggestion),
    ("add", PartitionAddSuggestionSupport, PartitionAddSuggestion),
    ("drop", PartitionDropSuggestionSupport, PartitionDropSuggestion),
    ("split", PartitionSplitSuggestionSupport, PartitionSplitSuggestion),
    ("merge", PartitionMergeSuggestionSupport, PartitionMergeSuggestion),
    ("retention", PartitionRetentionSuggestionSupport, PartitionRetentionSuggestion),
]

#: The plan facts each answer actually consumes, in request order.
REQUESTED_PROPERTIES = {
    "build": ("strategy", "keys", "definitions"),
    "add": ("table", "definitions"),
    "drop": ("table", "names"),
    "split": ("table", "source", "target"),
    "retention": ("strategy", "cutoff", "definitions", "table"),
    "table_alter": ("table", "strategy"),
    "table_drop": ("table",),
    "merge": ("strategy",),
}


def _assert_property_reports(suggestion, name):
    """Reports cover exactly the requested properties and explain every refusal."""
    requested = REQUESTED_PROPERTIES[name]
    assert tuple(report.name for report in suggestion.property_reports) == requested, name
    for report in suggestion.property_reports:
        if not report.honoured:
            assert report.reason, (name, report.name)


_CLAUSE_TYPES = {
    "RANGE": PartitionByRangeClause,
    "LIST": PartitionByListClause,
    "HASH": PartitionByHashClause,
}


def _dialect():
    return PostgresDialect(version=(14, 0, 0))


def _strategy(dialect, word, *columns):
    """A strategy clause carrying ``word`` over the given key columns."""
    return _CLAUSE_TYPES[word](dialect, [Column(dialect, name) for name in columns])


def _range_plan():
    return PostgresPartitionPlan(
        parent="orders",
        method="RANGE",
        columns=("created_at",),
        schema="public",
        policy=RangePolicy(bounds=((date(2024, 1, 1), date(2024, 2, 1)),)),
    )


def _empty_plan():
    """A valid plan that generates no concrete partition spec."""
    return PostgresPartitionPlan(parent="orders", method="RANGE", columns=("created_at",))


def test_dialect_satisfies_all_eight_protocols_and_returns_right_dataclass():
    dialect = _dialect()
    plan = _range_plan()
    for name, protocol, dataclass in CASES:
        assert isinstance(dialect, protocol), name
        suggestion = getattr(dialect, "suggest_partition_" + name)(
            _strategy(dialect, "RANGE", "created_at"), plan
        )
        assert isinstance(suggestion, dataclass), name


def test_build_renders_partition_by_clause_for_supported_method():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_build(
        _strategy(dialect, "RANGE", "created_at"), _range_plan()
    )
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 1
    clause = suggestion.operations[0]
    assert isinstance(clause, PartitionClause)
    assert isinstance(clause.keys[0], Column)
    sql, _ = clause.to_sql()
    assert "PARTITION BY RANGE" in sql and "created_at" in sql


def test_build_refuses_non_partition_strategy():
    assert _dialect().suggest_partition_build("KEY", _range_plan()).operations is False


def test_table_drop_renders_drop_table():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_table_drop(
        _strategy(dialect, "RANGE", "created_at"), _range_plan()
    )
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 1
    statement = suggestion.operations[0]
    assert isinstance(statement, DropTableStatement)
    assert isinstance(statement.table, Table) and statement.table.name == "orders"
    sql, _ = statement.to_sql()
    assert "DROP TABLE" in sql and "orders" in sql


def test_no_mechanism_points_are_false():
    """Every point community PostgreSQL cannot express reports explicit False.

    MERGE PARTITIONS and SPLIT PARTITION are Oracle syntax, not community
    PostgreSQL, so both are honestly False -- never "no action" (None).
    """
    dialect = _dialect()
    plan = _range_plan()
    assert (
        dialect.suggest_partition_table_alter(
            _strategy(dialect, "RANGE", "created_at"), plan
        ).operations
        is False
    )
    assert (
        dialect.suggest_partition_split(_strategy(dialect, "RANGE", "created_at"), plan).operations
        is False
    )
    assert (
        dialect.suggest_partition_merge(_strategy(dialect, "RANGE", "created_at"), plan).operations
        is False
    )


def test_merge_capability_and_suggestion_are_always_false():
    """Community PostgreSQL has no MERGE PARTITIONS at any version."""
    plan = _range_plan()

    unset = PostgresDialect()
    assert unset.version_or_none is None
    assert unset.supports_merge_partition() is False
    assert (
        unset.suggest_partition_merge(_strategy(unset, "RANGE", "created_at"), plan).operations
        is False
    )

    for version in ((13, 0, 0), (14, 0, 0), (14, 1, 0), (17, 0, 0), (18, 0, 0)):
        dialect = PostgresDialect(version=version)
        assert dialect.supports_merge_partition() is False
        assert (
            dialect.suggest_partition_merge(
                _strategy(dialect, "RANGE", "created_at"), plan
            ).operations
            is False
        )


def test_split_capability_and_suggestion_are_always_false():
    """Community PostgreSQL has no SPLIT PARTITION at any version."""
    plan = _range_plan()

    unset = PostgresDialect()
    assert unset.version_or_none is None
    assert unset.supports_split_partition() is False
    assert (
        unset.suggest_partition_split(_strategy(unset, "RANGE", "created_at"), plan).operations
        is False
    )

    for version in ((14, 0, 0), (16, 4, 0), (17, 0, 0), (18, 0, 0)):
        dialect = PostgresDialect(version=version)
        assert dialect.supports_split_partition() is False
        assert (
            dialect.suggest_partition_split(
                _strategy(dialect, "RANGE", "created_at"), plan
            ).operations
            is False
        )


def test_add_renders_create_table_partition_of():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_add(
        _strategy(dialect, "RANGE", "created_at"), _range_plan()
    )
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 1
    statement = suggestion.operations[0]
    assert isinstance(statement, PostgresCreatePartitionStatement)
    assert statement.partition_type == "RANGE"
    assert "from" in statement.partition_values and "to" in statement.partition_values
    sql, _ = statement.to_sql()
    assert "PARTITION OF" in sql and "FOR VALUES FROM" in sql


def test_add_hash_and_list_plans_render_for_values():
    dialect = _dialect()
    hash_plan = PostgresPartitionPlan(
        parent="events",
        method="HASH",
        columns="tenant",
        policy=HashPolicy(modulus=4, remainders=(0,)),
    )
    statement = dialect.suggest_partition_add(
        _strategy(dialect, "HASH", "tenant"), hash_plan
    ).operations[0]
    assert isinstance(statement, PostgresCreatePartitionStatement)
    assert "MODULUS 4, REMAINDER 0" in statement.to_sql()[0]

    list_plan = PostgresPartitionPlan(
        parent="tickets",
        method="LIST",
        columns="status",
        policy=ListPolicy(groups=(("open",),)),
    )
    statement = dialect.suggest_partition_add(
        _strategy(dialect, "LIST", "status"), list_plan
    ).operations[0]
    assert isinstance(statement, PostgresCreatePartitionStatement)
    assert "FOR VALUES IN" in statement.to_sql()[0]


def test_drop_leaf_is_detach_then_drop_chain():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_drop(
        _strategy(dialect, "RANGE", "created_at"), _range_plan()
    )
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 2
    detach, drop = suggestion.operations
    assert isinstance(detach, PostgresDetachPartitionStatement)
    assert detach.concurrently is True
    assert isinstance(drop, DropTableStatement)
    assert "DETACH PARTITION" in detach.to_sql()[0]
    assert "CONCURRENTLY" in detach.to_sql()[0]
    assert "DROP TABLE" in drop.to_sql()[0]


def test_drop_subtree_is_cascading_drop():
    plan = PostgresPartitionPlan(
        parent="events",
        method="HASH",
        columns="tenant",
        modulus=2,
        branches=(
            HashBranch(0, child=RangePolicy(bounds=((date(2024, 1, 1), date(2024, 2, 1)),))),
        ),
    )
    dialect = _dialect()
    suggestion = dialect.suggest_partition_drop(_strategy(dialect, "HASH", "tenant"), plan)
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 1
    statement = suggestion.operations[0]
    assert isinstance(statement, DropTableStatement) and statement.cascade is True
    assert isinstance(statement.table, Table)


def test_retention_needs_dated_range_plan():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_retention(
        _strategy(dialect, "RANGE", "created_at"), _range_plan()
    )
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 2
    assert isinstance(suggestion.operations[0], PostgresDetachPartitionStatement)
    assert isinstance(suggestion.operations[1], DropTableStatement)

    list_plan = PostgresPartitionPlan(
        parent="tickets",
        method="LIST",
        columns="status",
        policy=ListPolicy(groups=(("open",),)),
    )
    assert (
        dialect.suggest_partition_retention(
            _strategy(dialect, "LIST", "status"), list_plan
        ).operations
        is False
    )


def test_all_returned_operations_are_real_expressions():
    plan = _range_plan()
    dialect = _dialect()
    for name, _protocol, _dataclass in CASES:
        operations = getattr(dialect, "suggest_partition_" + name)(
            _strategy(dialect, "RANGE", "created_at"), plan
        ).operations
        if isinstance(operations, tuple):
            assert operations
            assert all(isinstance(op, BaseExpression) for op in operations), name
            for op in operations:
                op.to_sql()


def test_refusals_carry_a_reason_and_cover_requested_properties():
    """Every explicit False explains itself and reports exactly what it read."""
    dialect = _dialect()
    strategy = _strategy(dialect, "RANGE", "created_at")
    list_plan = PostgresPartitionPlan(
        parent="tickets",
        method="LIST",
        columns="status",
        policy=ListPolicy(groups=(("open",),)),
    )
    refusals = [
        ("build", dialect.suggest_partition_build("KEY", _range_plan())),
        ("add", dialect.suggest_partition_add(strategy, _empty_plan())),
        ("drop", dialect.suggest_partition_drop(strategy, _empty_plan())),
        ("split", dialect.suggest_partition_split(strategy, _range_plan())),
        ("merge", dialect.suggest_partition_merge(strategy, _range_plan())),
        ("retention", dialect.suggest_partition_retention(strategy, list_plan)),
        ("table_alter", dialect.suggest_partition_table_alter(strategy, _range_plan())),
        ("table_drop", dialect.suggest_partition_table_drop(strategy, object())),
    ]
    for name, suggestion in refusals:
        assert suggestion.operations is False, name
        assert suggestion.reason.strip(), name
        _assert_property_reports(suggestion, name)


def test_successful_answers_cover_requested_properties():
    dialect = _dialect()
    plan = _range_plan()
    strategy = _strategy(dialect, "RANGE", "created_at")
    for name in ("build", "add", "drop", "retention", "table_drop"):
        suggestion = getattr(dialect, "suggest_partition_" + name)(strategy, plan)
        assert suggestion.operations is not False, name
        _assert_property_reports(suggestion, name)


def test_split_and_merge_name_their_real_alternative_mechanism():
    """A refusal that has a real mechanism names it; the rest do not invent one."""
    dialect = _dialect()
    plan = _range_plan()
    strategy = _strategy(dialect, "RANGE", "created_at")
    for name in ("split", "merge"):
        suggestion = getattr(dialect, "suggest_partition_" + name)(strategy, plan)
        assert suggestion.alternatives, name
    assert dialect.suggest_partition_build("KEY", plan).alternatives == ()
