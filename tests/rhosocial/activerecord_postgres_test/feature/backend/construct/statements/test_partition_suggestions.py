# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/statements/test_partition_suggestions.py
"""Offline contracts for PostgreSQL's per-operation partition suggestions.

Every protocol an answer implements is discovered from the dialect itself --
``isinstance`` and ``partition_suggestion_outcome`` are the only surface read;
there is no test-side SUPPORTED / UNSUPPORTED / ALWAYS_REFUSED list. Happy paths
render real PostgreSQL SQL from the returned expression nodes.
"""

import dataclasses
from datetime import date

import pytest

from rhosocial.activerecord.backend.dialect.capability_surface import snapshot_dialect
from rhosocial.activerecord.backend.expression.column_types import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    DropTableStatement,
    PartitionClause,
    TruncateStatement,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresAttachPartitionStatement,
    PostgresCreatePartitionStatement,
    PostgresDetachPartitionStatement,
)
from rhosocial.activerecord.backend.impl.postgres.partition.plan import PartitionSpec
from rhosocial.activerecord.backend.suggestion import (
    CreateTableRequest,
    CreateTableSuggestion,
    DropTableRequest,
    DropTableSuggestion,
    PartitionDetachRequest,
    PartitionDropRequest,
    PartitionOperation,
    PartitionProperty,
    PartitionStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion import definitions as suggestion_values
from rhosocial.activerecord.backend.suggestion import protocols as suggestion_protocols
from rhosocial.activerecord.backend.suggestion import resolve_partition_suggestion


@pytest.fixture
def dialect():
    return PostgresDialect(version=(14, 0, 0))


def _suffix(operation):
    return "".join(part.capitalize() for part in operation.value.split("_"))


def _value_class(operation):
    return getattr(suggestion_values, "Partition%sSuggestion" % _suffix(operation))


def _protocol(operation):
    return getattr(suggestion_protocols, "Partition%sSuggestionSupport" % _suffix(operation))


def _spec(
    name="orders_p0",
    parent="orders",
    method="RANGE",
    bounds=None,
    *,
    is_leaf=True,
    range_end=None,
    child_method=None,
    child_columns=(),
):
    if bounds is None:
        bounds = {"from": date(2024, 1, 1), "to": date(2024, 2, 1)}
    return PartitionSpec(
        name=name,
        parent=parent,
        method=method,
        columns=("created_at",),
        bounds=bounds,
        level=1,
        is_leaf=is_leaf,
        range_end=range_end,
        child_method=child_method,
        child_columns=child_columns,
    )


def _fields(dialect, operation):
    table = Table(dialect, "orders")
    common = {"table": table}
    return {
        PartitionOperation.BUILD: {
            "keys": ("created_at",),
            "definitions": (),
        },
        PartitionOperation.ADD: dict(common, definitions=[_spec()]),
        PartitionOperation.SUB_ADD: dict(common, definitions=[_spec()]),
        PartitionOperation.DROP: dict(common, names=("orders_p0",)),
        PartitionOperation.SUB_DROP: dict(common, names=("orders_p0",)),
        PartitionOperation.TRUNCATE: dict(common, names=("orders_p0",)),
        PartitionOperation.DETACH: dict(common, names=("orders_p0",), concurrently=True),
        PartitionOperation.ATTACH: dict(common, names=("orders_p0",), definitions=[_spec()]),
        PartitionOperation.RETENTION: dict(
            common,
            definitions=[_spec(range_end=date(2024, 1, 31))],
            cutoff=date(2024, 2, 15),
        ),
        PartitionOperation.TABLE_DROP: common,
        PartitionOperation.EXCHANGE: dict(common, names=("orders_p0",)),
        PartitionOperation.SPLIT: dict(common, source="orders_p0", target=[_spec()]),
        PartitionOperation.MERGE: dict(common, source="orders_p0", target=[_spec()]),
        PartitionOperation.COALESCE: dict(common, count=2),
        PartitionOperation.REMOVE_PARTITIONING: common,
        PartitionOperation.MOVE: dict(common, names=("orders_p0",)),
        PartitionOperation.ANALYZE: dict(common, names=("orders_p0",)),
        PartitionOperation.CHECK: dict(common, names=("orders_p0",)),
        PartitionOperation.OPTIMIZE: dict(common, names=("orders_p0",)),
        PartitionOperation.REBUILD: dict(common, names=("orders_p0",)),
        PartitionOperation.REPAIR: dict(common, names=("orders_p0",)),
    }[operation]


def _request(dialect, operation, **overrides):
    strategy = (
        PartitionStrategy.HASH
        if operation is PartitionOperation.COALESCE
        else PartitionStrategy.RANGE
    )
    strategy = overrides.pop("strategy", strategy)
    fields = _fields(dialect, operation)
    fields.update(overrides)
    request_class = getattr(suggestion_values, "Partition%sRequest" % _suffix(operation))
    return request_class(strategy, **fields)


def _answer(dialect, operation, **overrides):
    request = _request(dialect, operation, **overrides)
    return getattr(dialect, "suggest_partition_" + operation.value)(request)


def _sql(answer):
    return " ".join(operation.to_sql()[0] for operation in answer.operations)


def _assert_invariants(answer):
    assert dataclasses.is_dataclass(answer)
    assert not hasattr(answer, "reason")
    if answer.state is SuggestionValueState.VALUED:
        assert answer.operations
        assert answer.is_actionable
    else:
        assert answer.operations == ()
        assert not answer.is_actionable
    if answer.status is SuggestionAnswerStatus.REFUSED:
        assert answer.state is SuggestionValueState.ABSENT
        assert answer.alternatives
        assert all(isinstance(item, PartitionOperation) for item in answer.alternatives)


# -- structural protocols and values ----------------------------------------


def test_protocol_surface_and_structural_resolution_agree(dialect):
    """Read the suggestion surface from the dialect, never from a test-side list."""
    for operation in PartitionOperation:
        method_name = "suggest_partition_" + operation.value
        offered = isinstance(dialect, _protocol(operation))
        assert offered == callable(getattr(dialect, method_name, None)), operation

        request_class = getattr(suggestion_values, "Partition%sRequest" % _suffix(operation))
        request = request_class(PartitionStrategy.RANGE)
        resolution = resolve_partition_suggestion(dialect, request)
        assert resolution.implemented is offered, operation
        if offered:
            assert type(resolution.answer) is _value_class(operation), operation
            _assert_invariants(resolution.answer)
        else:
            assert resolution.answer is None, operation


@pytest.mark.parametrize("operation", list(PartitionOperation), ids=lambda item: item.value)
def test_each_offered_operation_returns_its_own_frozen_value(dialect, operation):
    if not isinstance(dialect, _protocol(operation)):
        assert not hasattr(dialect, "suggest_partition_" + operation.value)
        return
    answer = _answer(dialect, operation)
    assert type(answer) is _value_class(operation)
    _assert_invariants(answer)
    with pytest.raises(dataclasses.FrozenInstanceError):
        answer.state = SuggestionValueState.ABSENT


@pytest.mark.parametrize("operation", list(PartitionOperation), ids=lambda item: item.value)
def test_every_answer_covers_exactly_the_requested_properties(dialect, operation):
    if not isinstance(dialect, _protocol(operation)):
        assert not hasattr(dialect, "suggest_partition_" + operation.value)
        return
    request = _request(dialect, operation)
    answer = getattr(dialect, "suggest_partition_" + operation.value)(request)
    assert answer.reports_cover(request.requested)
    assert len(answer.property_reports) == len(set(request.requested))
    assert {report.name for report in answer.property_reports} == set(request.requested)
    for report in answer.property_reports:
        assert isinstance(report.honoured, bool)
        if answer.status is SuggestionAnswerStatus.REFUSED and not report.honoured:
            assert report.reason


def test_no_fallback_vocabulary_and_unrequested_properties_are_not_reported(dialect):
    assert not hasattr(suggestion_values, "PartitionFallback")
    answer = _answer(
        dialect,
        PartitionOperation.DROP,
        requested=(PartitionProperty.TABLE,),
    )
    assert [report.name for report in answer.property_reports] == [PartitionProperty.TABLE]


def test_maintenance_capabilities_live_in_their_own_provider(dialect):
    groups = snapshot_dialect(dialect, "postgres").groups
    maintenance = groups["postgres:partition_maintenance"]
    declaration = groups.get("postgres:partition", {})
    sub = groups["postgres:subpartition_maintenance"]
    assert "supports_add_partition" in maintenance
    assert "supports_split_partition" in maintenance
    assert "supports_add_partition" not in declaration
    assert "supports_add_subpartition" in sub
    assert "supports_merge_subpartition" in sub


# -- real happy-path expressions and SQL ------------------------------------


def test_build_renders_the_parent_partition_by_clause(dialect):
    answer = _answer(dialect, PartitionOperation.BUILD)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert len(answer.operations) == 1
    clause = answer.operations[0]
    assert isinstance(clause, PartitionClause)
    assert isinstance(clause.keys[0], Column)
    assert clause.to_sql()[0] == ' PARTITION BY RANGE ("created_at")'


def test_build_refuses_a_non_partition_strategy(dialect):
    answer = _answer(dialect, PartitionOperation.BUILD, strategy=PartitionStrategy.KEY)
    assert answer.status is SuggestionAnswerStatus.REFUSED
    _assert_invariants(answer)
    by_name = {report.name: report for report in answer.property_reports}
    assert not by_name[PartitionProperty.STRATEGY].honoured
    assert by_name[PartitionProperty.STRATEGY].reason


def test_add_renders_create_table_partition_of(dialect):
    answer = _answer(dialect, PartitionOperation.ADD)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    statement = answer.operations[0]
    assert type(statement) is PostgresCreatePartitionStatement
    assert statement.to_sql()[0] == (
        'CREATE TABLE "orders_p0" PARTITION OF "orders" '
        "FOR VALUES FROM ('2024-01-01') TO ('2024-02-01')"
    )


def test_add_renders_nested_partition_by_from_a_typed_declaration(dialect):
    from rhosocial.activerecord.backend.suggestion import PartitionSubpartition

    answer = _answer(
        dialect,
        PartitionOperation.ADD,
        definitions=[_spec(bounds={"modulus": 2, "remainder": 0}, method="HASH")],
        strategy=PartitionStrategy.HASH,
        subpartition=PartitionSubpartition(strategy=PartitionStrategy.RANGE, keys=("tenant_id",)),
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    sql = _sql(answer)
    assert "FOR VALUES WITH (MODULUS 2, REMAINDER 0)" in sql
    assert 'PARTITION BY RANGE ("tenant_id")' in sql


def test_sub_add_uses_the_child_table_strategy(dialect):
    answer = _answer(dialect, PartitionOperation.SUB_ADD)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert type(answer) is _value_class(PartitionOperation.SUB_ADD)
    assert type(answer.operations[0]) is PostgresCreatePartitionStatement
    assert "PARTITION OF" in _sql(answer)


def test_drop_is_detach_then_drop_and_needs_a_name(dialect):
    leaf = _answer(dialect, PartitionOperation.DROP)
    assert leaf.status is SuggestionAnswerStatus.SATISFIED
    assert [type(op) for op in leaf.operations] == [
        PostgresDetachPartitionStatement,
        DropTableStatement,
    ]
    assert _sql(leaf) == (
        'ALTER TABLE "orders" DETACH PARTITION "orders_p0" CONCURRENTLY '
        'DROP TABLE IF EXISTS "orders_p0"'
    )

    unnamed = _answer(dialect, PartitionOperation.DROP, names=())
    assert unnamed.status is SuggestionAnswerStatus.REFUSED
    assert unnamed.state is SuggestionValueState.ABSENT
    assert unnamed.alternatives == (PartitionOperation.DROP,)


def test_sub_drop_uses_the_child_table_strategy(dialect):
    answer = _answer(dialect, PartitionOperation.SUB_DROP)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert [type(op) for op in answer.operations] == [
        PostgresDetachPartitionStatement,
        DropTableStatement,
    ]


def test_truncate_targets_the_child_table(dialect):
    answer = _answer(dialect, PartitionOperation.TRUNCATE)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert type(answer.operations[0]) is TruncateStatement
    assert _sql(answer) == 'TRUNCATE TABLE "orders_p0"'


def test_detach_and_attach_render_alter_table_statements(dialect):
    detach = _answer(dialect, PartitionOperation.DETACH)
    assert detach.status is SuggestionAnswerStatus.SATISFIED
    assert _sql(detach) == 'ALTER TABLE "orders" DETACH PARTITION "orders_p0" CONCURRENTLY'

    attach = _answer(dialect, PartitionOperation.ATTACH)
    assert attach.status is SuggestionAnswerStatus.SATISFIED
    assert type(attach.operations[0]) is PostgresAttachPartitionStatement
    assert _sql(attach) == (
        'ALTER TABLE "orders" ATTACH PARTITION "orders_p0" '
        "FOR VALUES FROM ('2024-01-01') TO ('2024-02-01')"
    )


def test_retention_uses_a_date_cutoff_and_the_drop_chain(dialect):
    answer = _answer(dialect, PartitionOperation.RETENTION)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert [type(op) for op in answer.operations] == [
        PostgresDetachPartitionStatement,
        DropTableStatement,
    ]
    assert "DETACH PARTITION" in _sql(answer)

    too_late = _answer(
        dialect,
        PartitionOperation.RETENTION,
        definitions=[_spec(range_end=date(2024, 12, 31))],
    )
    assert too_late.status is SuggestionAnswerStatus.SATISFIED
    assert too_late.state is SuggestionValueState.ABSENT
    assert too_late.operations == ()


def test_table_drop_renders_drop_table(dialect):
    answer = _answer(dialect, PartitionOperation.TABLE_DROP)
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert type(answer.operations[0]) is DropTableStatement
    assert _sql(answer) == 'DROP TABLE "orders"'


# -- explicit refusals and capability probes --------------------------------


@pytest.mark.parametrize(
    "operation",
    [
        PartitionOperation.EXCHANGE,
        PartitionOperation.SPLIT,
        PartitionOperation.MERGE,
        PartitionOperation.COALESCE,
        PartitionOperation.REMOVE_PARTITIONING,
        PartitionOperation.MOVE,
        PartitionOperation.ANALYZE,
        PartitionOperation.CHECK,
        PartitionOperation.OPTIMIZE,
        PartitionOperation.REBUILD,
        PartitionOperation.REPAIR,
    ],
)
def test_unspellable_operations_refuse_with_operation_alternatives(dialect, operation):
    answer = _answer(dialect, operation)
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.operations == ()
    assert answer.alternatives
    assert all(isinstance(item, PartitionOperation) for item in answer.alternatives)
    assert all(report.reason for report in answer.property_reports)


def test_concurrent_detach_on_an_old_server_is_refused(dialect, monkeypatch):
    monkeypatch.setattr(dialect, "supports_detach_partition_concurrently", lambda: False)
    monkeypatch.setattr(dialect, "version", (13, 0, 0))
    request = _request(dialect, PartitionOperation.DETACH, concurrently=True)
    answer = dialect.suggest_partition_detach(request)
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.alternatives == (PartitionOperation.DETACH,)
    _assert_invariants(answer)


def test_version_matrix_gates_concurrent_detach_and_the_drop_chain():
    """PG 10/11 has no DETACH ... CONCURRENTLY; PG 14 is where it arrives."""
    old = PostgresDialect(version=(10, 0, 0))
    old_detach = old.suggest_partition_detach(
        PartitionDetachRequest(
            PartitionStrategy.RANGE,
            table=Table(old, "orders"),
            names=("orders_p0",),
            concurrently=True,
        )
    )
    assert old_detach.status is SuggestionAnswerStatus.REFUSED
    assert old_detach.alternatives == (PartitionOperation.DETACH,)

    old_drop = old.suggest_partition_drop(
        PartitionDropRequest(
            PartitionStrategy.RANGE,
            table=Table(old, "orders"),
            names=("orders_p0",),
        )
    )
    assert [type(op) for op in old_drop.operations] == [DropTableStatement]

    new = PostgresDialect(version=(14, 0, 0))
    new_detach = new.suggest_partition_detach(
        PartitionDetachRequest(
            PartitionStrategy.RANGE,
            table=Table(new, "orders"),
            names=("orders_p0",),
            concurrently=True,
        )
    )
    assert new_detach.status is SuggestionAnswerStatus.SATISFIED
    assert new_detach.operations[0].to_sql()[0].endswith("CONCURRENTLY")

    new_drop = new.suggest_partition_drop(
        PartitionDropRequest(
            PartitionStrategy.RANGE,
            table=Table(new, "orders"),
            names=("orders_p0",),
        )
    )
    assert [type(op) for op in new_drop.operations] == [
        PostgresDetachPartitionStatement,
        DropTableStatement,
    ]


@pytest.mark.parametrize(
    "operation,probe,overrides",
    [
        (PartitionOperation.ADD, "supports_add_partition", {}),
        (PartitionOperation.DROP, "supports_drop_partition", {}),
        (PartitionOperation.TRUNCATE, "supports_truncate_partition", {}),
        (PartitionOperation.DETACH, "supports_detach_partition", {}),
        (PartitionOperation.ATTACH, "supports_attach_partition", {}),
        (PartitionOperation.SUB_ADD, "supports_add_subpartition", {}),
        (PartitionOperation.SUB_DROP, "supports_drop_subpartition", {}),
    ],
)
def test_capability_probes_gate_their_operation(dialect, monkeypatch, operation, probe, overrides):
    monkeypatch.setattr(dialect, probe, lambda: False)
    answer = _answer(dialect, operation, **overrides)
    assert answer.status is SuggestionAnswerStatus.REFUSED
    _assert_invariants(answer)


# -- CREATE TABLE / DROP TABLE ----------------------------------------------


def test_create_table_is_inline_and_transactional(dialect):
    protocol = suggestion_protocols.CreateTableSuggestionSupport
    assert isinstance(dialect, protocol)
    table = Table(dialect, "orders")
    answer = dialect.suggest_create_table(CreateTableRequest(table=table))
    assert type(answer) is CreateTableSuggestion
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.ABSORBED
    assert answer.inline is True
    assert answer.transactional_ddl is True
    assert answer.statements == ()


def test_drop_table_is_its_own_inline_suggestion(dialect):
    protocol = suggestion_protocols.DropTableSuggestionSupport
    assert isinstance(dialect, protocol)
    table = Table(dialect, "orders")
    answer = dialect.suggest_drop_table(DropTableRequest(table=table))
    assert type(answer) is DropTableSuggestion
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert answer.inline is True
    assert answer.transactional_ddl is True
    assert answer.statements[0].to_sql()[0] == 'DROP TABLE "orders"'
