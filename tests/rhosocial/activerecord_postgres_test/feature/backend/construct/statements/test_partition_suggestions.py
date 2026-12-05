# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/statements/test_partition_suggestions.py
"""Focused contract tests for PostgreSQL's eight partition suggestion mixins.

No server is required. Each method is exercised on a real PostgresDialect with a
concrete PostgresPartitionPlan / PartitionSpec, and the returned operations are
real expression nodes that render through the dialect's own formatters.

The closed vocabularies are exercised as enums: the request carries
``PartitionStrategy`` / ``PartitionProperty`` / ``PartitionSubpartition`` members
and a refusal names its mechanism with a ``PartitionFallback`` member. The words
they carry are unchanged, so an artifact written before the enums still round
trips.
"""

from dataclasses import replace
from datetime import date

import pytest

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression
from rhosocial.activerecord.backend.expression.column_types.column import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    DropTableStatement,
    PartitionByHashClause,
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
    PartitionFallback,
    PartitionMergeSuggestion,
    PartitionProperty,
    PartitionRequest,
    PartitionRetentionSuggestion,
    PartitionSplitSuggestion,
    PartitionStrategy,
    PartitionSubpartition,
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

#: The plan facts each answer actually consumes, in request order. The
#: properties are enum members; the words they carry are the contract.
REQUESTED_PROPERTIES = {
    "build": (PartitionProperty.STRATEGY, PartitionProperty.KEYS, PartitionProperty.DEFINITIONS),
    "add": (PartitionProperty.TABLE, PartitionProperty.DEFINITIONS),
    "drop": (PartitionProperty.TABLE, PartitionProperty.NAMES),
    "split": (PartitionProperty.TABLE, PartitionProperty.SOURCE, PartitionProperty.TARGET),
    "retention": (
        PartitionProperty.STRATEGY,
        PartitionProperty.CUTOFF,
        PartitionProperty.DEFINITIONS,
        PartitionProperty.TABLE,
    ),
    "table_alter": (PartitionProperty.TABLE, PartitionProperty.STRATEGY),
    "table_drop": (PartitionProperty.TABLE,),
    "merge": (PartitionProperty.STRATEGY,),
}


def _assert_property_reports(suggestion, name):
    """Reports cover exactly the requested properties and explain every refusal."""
    requested = REQUESTED_PROPERTIES[name]
    assert tuple(report.name for report in suggestion.property_reports) == requested, name
    for report in suggestion.property_reports:
        if not report.honoured:
            assert report.reason, (name, report.name)


def _dialect():
    return PostgresDialect(version=(14, 0, 0))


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
    return PostgresPartitionPlan(parent="orders", method="RANGE", columns=("created_at"))


def _plan_columns(plan):
    columns = getattr(plan, "columns", ()) or ()
    if isinstance(columns, str):
        return (columns,)
    return tuple(columns)


def _plan_specs(plan):
    iterator = getattr(plan, "iter_specs", None)
    if iterator is None:
        return ()
    try:
        return tuple(iterator())
    except (TypeError, ValueError):
        return ()


def _request(intent, dialect, plan, subpartition=None):
    """Build the explicit ``PartitionRequest`` for ``intent`` from a plan double."""
    word = plan if isinstance(plan, str) else getattr(plan, "method", None)
    table = getattr(plan, "parent", None)
    definitions = _plan_specs(plan)
    names = (definitions[0].name,) if definitions else ()
    requested = REQUESTED_PROPERTIES[intent]
    # A word the vocabulary names travels as its member; a word it does not
    # (or no word at all, from a bare object) travels as itself -- the answer
    # owns that decision.
    try:
        strategy = PartitionStrategy(word)
    except ValueError:
        strategy = word
    if intent == "build":
        request = PartitionRequest.for_build(
            strategy, keys=_plan_columns(plan), definitions=definitions, requested=requested
        )
    elif intent == "add":
        request = PartitionRequest.for_add(
            strategy, table=table, definitions=definitions, requested=requested
        )
    elif intent == "drop":
        request = PartitionRequest.for_drop(strategy, table=table, names=names, requested=requested)
        # ``names`` names the leaf; definitions carry the spec facts (leaf vs branch).
        request = replace(request, definitions=definitions) if definitions else request
    elif intent == "split":
        request = PartitionRequest.for_split(strategy, table=table, requested=requested)
    elif intent == "merge":
        request = PartitionRequest.for_merge(strategy, table=table, requested=requested)
    elif intent == "retention":
        request = PartitionRequest.for_retention(
            strategy, table=table, definitions=definitions, requested=requested
        )
    elif intent == "table_alter":
        request = PartitionRequest.for_table_alter(strategy, table=table, requested=requested)
    else:
        request = PartitionRequest.for_table_drop(strategy, table=table, requested=requested)
    return replace(request, subpartition=subpartition) if subpartition is not None else request


def test_dialect_satisfies_all_eight_protocols_and_returns_right_dataclass():
    dialect = _dialect()
    plan = _range_plan()
    for name, protocol, dataclass in CASES:
        assert isinstance(dialect, protocol), name
        suggestion = getattr(dialect, "suggest_partition_" + name)(_request(name, dialect, plan))
        assert isinstance(suggestion, dataclass), name


def test_request_carries_enum_vocabulary_members():
    """The request speaks the closed vocabularies, not bare words."""
    request = PartitionRequest.for_build(PartitionStrategy.RANGE, keys=("created_at",))
    assert request.strategy is PartitionStrategy.RANGE
    assert all(
        isinstance(prop, PartitionProperty) for prop in request.requested
    )
    # A member equals the word it carries, so a historical spelling still reads.
    assert request.strategy == "RANGE"
    assert PartitionProperty.KEYS == "keys"


def test_build_renders_partition_by_clause_for_supported_method():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_build(_request("build", dialect, _range_plan()))
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 1
    clause = suggestion.operations[0]
    assert isinstance(clause, PartitionClause)
    assert isinstance(clause.keys[0], Column)
    sql, _ = clause.to_sql()
    assert "PARTITION BY RANGE" in sql and "created_at" in sql


def test_build_refuses_non_partition_strategy():
    dialect = _dialect()
    assert dialect.suggest_partition_build(_request("build", dialect, "KEY")).operations is False


def test_build_reports_subpartition_as_the_child_level_mechanism():
    """A nested declaration rides on the children, never on the parent clause.

    PostgreSQL has no ``SUBPARTITION BY`` word, so the build answer returns the
    parent clause and reports where the nested ``PARTITION BY`` is expressed --
    on each child partition's own CREATE TABLE statement (the add answer).
    """
    dialect = _dialect()
    request = replace(
        _request("build", dialect, _range_plan()),
        requested=(
            PartitionProperty.STRATEGY,
            PartitionProperty.KEYS,
            PartitionProperty.SUBPARTITION,
        ),
        subpartition=PartitionSubpartition(
            strategy=PartitionStrategy.HASH, keys=("tenant_bucket",), count=4
        ),
    )
    suggestion = dialect.suggest_partition_build(request)
    # The parent declaration itself is still actionable.
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 1
    by_name = {report.name: report for report in suggestion.property_reports}
    sub_report = by_name[PartitionProperty.SUBPARTITION]
    assert sub_report.honoured is False
    assert "SUBPARTITION BY" in sub_report.reason
    assert "PARTITION OF" in sub_report.reason
    # No clause was faked onto the parent.
    assert suggestion.operations[0].method == "RANGE"


def test_table_drop_renders_drop_table():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_table_drop(
        _request("table_drop", dialect, _range_plan())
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
        dialect.suggest_partition_table_alter(_request("table_alter", dialect, plan)).operations
        is False
    )
    assert dialect.suggest_partition_split(_request("split", dialect, plan)).operations is False
    assert dialect.suggest_partition_merge(_request("merge", dialect, plan)).operations is False


def test_merge_capability_and_suggestion_are_always_false():
    """Community PostgreSQL has no MERGE PARTITIONS at any version."""
    plan = _range_plan()

    unset = PostgresDialect()
    assert unset.version_or_none is None
    assert unset.supports_merge_partition() is False
    assert unset.suggest_partition_merge(_request("merge", unset, plan)).operations is False

    for version in ((13, 0, 0), (14, 0, 0), (14, 1, 0), (17, 0, 0), (18, 0, 0)):
        dialect = PostgresDialect(version=version)
        assert dialect.supports_merge_partition() is False
        assert dialect.suggest_partition_merge(_request("merge", dialect, plan)).operations is False


def test_split_capability_and_suggestion_are_always_false():
    """Community PostgreSQL has no SPLIT PARTITION at any version."""
    plan = _range_plan()

    unset = PostgresDialect()
    assert unset.version_or_none is None
    assert unset.supports_split_partition() is False
    assert unset.suggest_partition_split(_request("split", unset, plan)).operations is False

    for version in ((14, 0, 0), (16, 4, 0), (17, 0, 0), (18, 0, 0)):
        dialect = PostgresDialect(version=version)
        assert dialect.supports_split_partition() is False
        assert dialect.suggest_partition_split(_request("split", dialect, plan)).operations is False


def test_add_renders_create_table_partition_of():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_add(_request("add", dialect, _range_plan()))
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
    statement = dialect.suggest_partition_add(_request("add", dialect, hash_plan)).operations[0]
    assert isinstance(statement, PostgresCreatePartitionStatement)
    assert "MODULUS 4, REMAINDER 0" in statement.to_sql()[0]

    list_plan = PostgresPartitionPlan(
        parent="tickets",
        method="LIST",
        columns="status",
        policy=ListPolicy(groups=(("open",),)),
    )
    statement = dialect.suggest_partition_add(_request("add", dialect, list_plan)).operations[0]
    assert isinstance(statement, PostgresCreatePartitionStatement)
    assert "FOR VALUES IN" in statement.to_sql()[0]


def test_add_renders_nested_subpartition_clause():
    """A typed subpartition declaration lands on the child as PARTITION BY.

    The mechanism is PostgreSQL's own: a child partition that is itself
    partitioned declares its nested strategy on its CREATE TABLE statement.
    """
    dialect = _dialect()
    plan = PostgresPartitionPlan(
        parent="events",
        method="HASH",
        columns="tenant",
        policy=HashPolicy(modulus=2, remainders=(0,)),
    )
    request = _request(
        "add",
        dialect,
        plan,
        subpartition=PartitionSubpartition(
            strategy=PartitionStrategy.HASH, keys=("tenant",), count=2
        ),
    )
    suggestion = dialect.suggest_partition_add(request)
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 1
    statement = suggestion.operations[0]
    assert isinstance(statement, PostgresCreatePartitionStatement)
    assert isinstance(statement.partition_clause, PartitionByHashClause)
    sql, params = statement.to_sql()
    assert sql == (
        'CREATE TABLE "events_p0" PARTITION OF "events" '
        'FOR VALUES WITH (MODULUS 2, REMAINDER 0) '
        'PARTITION BY HASH ("tenant")'
    )
    assert params == ()


def test_add_renders_nested_subpartition_with_multi_column_range_keys():
    """A nested RANGE clause renders every key column in order."""
    dialect = _dialect()
    plan = _range_plan()
    request = _request(
        "add",
        dialect,
        plan,
        subpartition=PartitionSubpartition(
            strategy=PartitionStrategy.RANGE, keys=("tenant_id", "created_at")
        ),
    )
    statement = dialect.suggest_partition_add(request).operations[0]
    sql, params = statement.to_sql()
    assert 'PARTITION BY RANGE ("tenant_id", "created_at")' in sql
    # The nested clause renders after the branch's own FOR VALUES bounds.
    assert sql.index("FOR VALUES FROM") < sql.index("PARTITION BY RANGE")
    assert params == ()


def test_add_nested_subpartition_refuses_unsupported_strategy():
    """No PostgreSQL word spells the requested nested strategy: refuse, do not fake."""
    dialect = _dialect()
    request = _request(
        "add",
        dialect,
        _range_plan(),
        subpartition=PartitionSubpartition(strategy=PartitionStrategy.KEY, keys=("id",)),
    )
    suggestion = dialect.suggest_partition_add(request)
    assert suggestion.operations is False
    assert suggestion.alternatives == (PartitionFallback.REBUILD,)
    assert suggestion.reason
    _assert_property_reports(suggestion, "add")
    by_name = {report.name: report for report in suggestion.property_reports}
    assert by_name[PartitionProperty.DEFINITIONS].honoured is True


def test_add_nested_subpartition_refuses_without_keys():
    """A nested PARTITION BY clause needs at least one key expression."""
    dialect = _dialect()
    request = _request(
        "add",
        dialect,
        _range_plan(),
        subpartition=PartitionSubpartition(strategy=PartitionStrategy.HASH),
    )
    suggestion = dialect.suggest_partition_add(request)
    assert suggestion.operations is False
    assert suggestion.alternatives == (PartitionFallback.SUPPLY_FIELD,)
    assert "key" in suggestion.reason
    _assert_property_reports(suggestion, "add")


def test_add_request_subpartition_wins_over_the_plan_spec_child_fields():
    """The typed declaration is the request's own vocabulary and takes over."""
    dialect = _dialect()
    plan = PostgresPartitionPlan(
        parent="events",
        method="HASH",
        columns="tenant",
        policy=HashPolicy(modulus=2, remainders=(0,)),
    )
    request = _request(
        "add",
        dialect,
        plan,
        subpartition=PartitionSubpartition(
            strategy=PartitionStrategy.LIST, keys=("region",)
        ),
    )
    statement = dialect.suggest_partition_add(request).operations[0]
    sql, _ = statement.to_sql()
    assert 'PARTITION BY LIST ("region")' in sql


def test_add_plan_spec_child_fields_still_render_nested_clause():
    """The plan-driven path keeps its own (duck-typed) child facts."""
    dialect = _dialect()
    plan = PostgresPartitionPlan(
        parent="events",
        method="HASH",
        columns="tenant",
        modulus=2,
        branches=(
            HashBranch(
                0,
                child=RangePolicy(
                    columns=("created_at",),
                    bounds=((date(2024, 1, 1), date(2024, 2, 1)),),
                ),
            ),
        ),
    )
    request = _request("add", dialect, plan)
    statement = dialect.suggest_partition_add(request).operations[0]
    assert isinstance(statement.partition_clause, PartitionByRangeClause)
    sql, _ = statement.to_sql()
    assert 'PARTITION BY RANGE ("created_at")' in sql


def test_nested_list_subpartition_rejects_multi_column_keys_at_render():
    """A two-key nested LIST clause builds but the dialect refuses to render it."""
    dialect = _dialect()
    request = _request(
        "add",
        dialect,
        _range_plan(),
        subpartition=PartitionSubpartition(
            strategy=PartitionStrategy.LIST, keys=("region", "status")
        ),
    )
    statement = dialect.suggest_partition_add(request).operations[0]
    with pytest.raises(ValueError, match="exactly one key expression"):
        statement.to_sql()


def test_drop_leaf_is_detach_then_drop_chain():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_drop(_request("drop", dialect, _range_plan()))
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
    suggestion = dialect.suggest_partition_drop(_request("drop", dialect, plan))
    assert isinstance(suggestion.operations, tuple) and len(suggestion.operations) == 1
    statement = suggestion.operations[0]
    assert isinstance(statement, DropTableStatement) and statement.cascade is True
    assert isinstance(statement.table, Table)


def test_retention_needs_dated_range_plan():
    dialect = _dialect()
    suggestion = dialect.suggest_partition_retention(_request("retention", dialect, _range_plan()))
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
        dialect.suggest_partition_retention(_request("retention", dialect, list_plan)).operations
        is False
    )


def test_all_returned_operations_are_real_expressions():
    plan = _range_plan()
    dialect = _dialect()
    for name, _protocol, _dataclass in CASES:
        operations = getattr(dialect, "suggest_partition_" + name)(
            _request(name, dialect, plan)
        ).operations
        if isinstance(operations, tuple):
            assert operations
            assert all(isinstance(op, BaseExpression) for op in operations), name
            for op in operations:
                op.to_sql()


def test_refusals_carry_a_reason_and_cover_requested_properties():
    """Every explicit False explains itself and reports exactly what it read."""
    dialect = _dialect()
    list_plan = PostgresPartitionPlan(
        parent="tickets",
        method="LIST",
        columns="status",
        policy=ListPolicy(groups=(("open",),)),
    )
    refusals = [
        ("build", dialect.suggest_partition_build(_request("build", dialect, "KEY"))),
        ("add", dialect.suggest_partition_add(_request("add", dialect, _empty_plan()))),
        ("drop", dialect.suggest_partition_drop(_request("drop", dialect, _empty_plan()))),
        ("split", dialect.suggest_partition_split(_request("split", dialect, _range_plan()))),
        ("merge", dialect.suggest_partition_merge(_request("merge", dialect, _range_plan()))),
        (
            "retention",
            dialect.suggest_partition_retention(_request("retention", dialect, list_plan)),
        ),
        (
            "table_alter",
            dialect.suggest_partition_table_alter(_request("table_alter", dialect, _range_plan())),
        ),
        (
            "table_drop",
            dialect.suggest_partition_table_drop(_request("table_drop", dialect, object())),
        ),
    ]
    for name, suggestion in refusals:
        assert suggestion.operations is False, name
        assert suggestion.reason.strip(), name
        _assert_property_reports(suggestion, name)


def test_successful_answers_cover_requested_properties():
    dialect = _dialect()
    plan = _range_plan()
    for name in ("build", "add", "drop", "retention", "table_drop"):
        suggestion = getattr(dialect, "suggest_partition_" + name)(_request(name, dialect, plan))
        assert suggestion.operations is not False, name
        _assert_property_reports(suggestion, name)


def test_refusals_name_their_real_fallback_mechanism():
    """A refusal that has a real mechanism names its kind; the rest do not."""
    dialect = _dialect()
    plan = _range_plan()
    fallbacks = {
        "split": (PartitionFallback.DETACH_ATTACH,),
        "merge": (PartitionFallback.DETACH_ATTACH,),
        "table_alter": (PartitionFallback.REBUILD,),
    }
    for name, alternative in fallbacks.items():
        suggestion = getattr(dialect, "suggest_partition_" + name)(_request(name, dialect, plan))
        assert suggestion.operations is False, name
        assert suggestion.alternatives == alternative, name
        # The prose that used to live in the alternative is kept in the reason.
        assert suggestion.reason.strip(), name
    assert dialect.suggest_partition_build(_request("build", dialect, "KEY")).alternatives == ()
    assert dialect.suggest_partition_add(_request("add", dialect, _empty_plan())).alternatives == ()
