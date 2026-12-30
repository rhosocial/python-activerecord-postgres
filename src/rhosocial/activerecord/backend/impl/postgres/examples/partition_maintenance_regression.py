# src/rhosocial/activerecord/backend/impl/postgres/examples/partition_maintenance_regression.py
"""Live regression walkthrough for PostgreSQL's partition-maintenance suggestions.

This example is also an operational check: it connects to a disposable
PostgreSQL database, reads the live partition catalogue, asks every partition
suggestion PostgreSQL implements, and shows the decision each one returns -- the
expression chain to run, the alternatives named by a refusal, or the structural
absence of a decision point.

Run it against a scratch database (the tables below are created and always
removed by ``--apply``)::

    POSTGRES_HOST=127.0.0.1 POSTGRES_PORT=5432 POSTGRES_DATABASE=ar_demo \
    POSTGRES_USER=postgres POSTGRES_PASSWORD=secret \
    python -m rhosocial.activerecord.backend.impl.postgres.examples.partition_maintenance_regression

The default is a dry run: it connects, reads the catalogue, prints each
suggestion's decision and SQL, and executes no DDL. Pass ``--apply`` to create
the scratch tables, execute every valued chain the server supports, and read the
catalogue back after each step. The scratch tables are dropped in either mode.

The table-lifecycle section prints the full CREATE/DROP TABLE plans: every step
role and its SQL, the failure policy and advisories, sequence dispositions, the
generated-key prelude, foreign keys last, and the PostgreSQL partition child
tables. PostgreSQL DDL is transactional, so a multi-step chain is ATOMIC.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable, Iterable, List, Optional, Sequence, Tuple

from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    DropTableStatement,
    IndexDefinition,
    TableConstraint,
    TableForeignKeyConstraint,
)
from rhosocial.activerecord.backend.expression.types import IntegerType
from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.impl.postgres.config import PostgresConnectionConfig
from rhosocial.activerecord.backend.impl.postgres.partition import (
    PostgresPartitionPlan,
    RangePolicy,
)
from rhosocial.activerecord.backend.impl.postgres.partition.plan import PartitionSpec
from rhosocial.activerecord.backend.suggestion import (
    CommentShape,
    ConstraintKind,
    ConstraintShape,
    CreateTableRequest,
    CreateTableSuggestion,
    DropTableRequest,
    GeneratedKeyPreference,
    GeneratedKeyRequest,
    IndexShape,
    PartitionAddRequest,
    PartitionAnalyzeRequest,
    PartitionAttachRequest,
    PartitionBuildRequest,
    PartitionCheckRequest,
    PartitionCoalesceRequest,
    PartitionDetachRequest,
    PartitionDropRequest,
    PartitionExchangeRequest,
    PartitionMergeRequest,
    PartitionMoveRequest,
    PartitionMoveTarget,
    PartitionOptimizeRequest,
    PartitionProperty,
    PartitionRebuildRequest,
    PartitionRemovePartitioningRequest,
    PartitionRepairRequest,
    PartitionRetentionRequest,
    PartitionSplitRequest,
    PartitionStrategy,
    PartitionSubAddRequest,
    PartitionSubDropRequest,
    PartitionTableDropRequest,
    PartitionTruncateRequest,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableStepRole,
)

#: The scratch tables this walkthrough owns; all are dropped at the end.
SCRATCH_TABLE = "ar_partition_regression"
STAGING_TABLE = "ar_partition_regression_stage"
ATTACH_TABLE = "ar_partition_regression_attach"
#: The table the CREATE TABLE plan is formatted for; it is never created.
LIFECYCLE_TABLE = "ar_partition_lifecycle"
PARTITION_COLUMN = "created_at"
SCHEMA = os.getenv("POSTGRES_SCHEMA", "public")

STRATEGY = PartitionStrategy.RANGE

#: operation -> (suggestion protocol method, capability probe).
OPERATIONS: Tuple[Tuple[str, str, Optional[str]], ...] = (
    ("build", "suggest_partition_build", None),
    ("add", "suggest_partition_add", "supports_add_partition"),
    ("attach", "suggest_partition_attach", "supports_attach_partition"),
    ("detach", "suggest_partition_detach", "supports_detach_partition"),
    ("exchange", "suggest_partition_exchange", "supports_exchange_partition"),
    ("truncate", "suggest_partition_truncate", "supports_truncate_partition"),
    ("split", "suggest_partition_split", "supports_split_partition"),
    ("merge", "suggest_partition_merge", "supports_merge_partition"),
    ("coalesce", "suggest_partition_coalesce", "supports_coalesce_partition"),
    ("analyze", "suggest_partition_analyze", "supports_analyze_partition"),
    ("check", "suggest_partition_check", "supports_check_partition"),
    ("optimize", "suggest_partition_optimize", "supports_optimize_partition"),
    ("rebuild", "suggest_partition_rebuild", "supports_rebuild_partition"),
    ("repair", "suggest_partition_repair", "supports_repair_partition"),
    ("move", "suggest_partition_move", "supports_move_partition"),
    ("sub_add", "suggest_partition_sub_add", "supports_add_subpartition"),
    ("sub_drop", "suggest_partition_sub_drop", "supports_drop_subpartition"),
    ("retention", "suggest_partition_retention", None),
    ("drop", "suggest_partition_drop", "supports_drop_partition"),
    (
        "remove_partitioning",
        "suggest_partition_remove_partitioning",
        "supports_remove_partitioning",
    ),
    ("table_drop", "suggest_partition_table_drop", None),
)

#: Scratch DDL, kept as readable SQL because it is the fixture, not the subject.
SETUP_SQL: Tuple[str, ...] = (
    f"CREATE TABLE {SCRATCH_TABLE} ("
    f" id BIGINT NOT NULL,"
    f" {PARTITION_COLUMN} DATE NOT NULL,"
    f" payload VARCHAR(255),"
    f" PRIMARY KEY (id, {PARTITION_COLUMN})"
    f") PARTITION BY RANGE ({PARTITION_COLUMN})",
    f"CREATE TABLE {SCRATCH_TABLE}_p1 PARTITION OF {SCRATCH_TABLE}"
    f" FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
    f"CREATE TABLE {SCRATCH_TABLE}_p2 PARTITION OF {SCRATCH_TABLE}"
    f" FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')",
    f"CREATE TABLE {STAGING_TABLE} ("
    f" id BIGINT NOT NULL, {PARTITION_COLUMN} DATE NOT NULL, payload VARCHAR(255))",
    f"CREATE TABLE {ATTACH_TABLE} ("
    f" id BIGINT NOT NULL, {PARTITION_COLUMN} DATE NOT NULL, payload VARCHAR(255))",
)


@dataclass
class Step:
    """One operation asked against the live scratch table."""

    operation: str
    method: str
    probe: Optional[str]
    request: Any
    executable: bool = True


@dataclass
class Summary:
    """What the walkthrough observed, one count per decision state."""

    valued: int = 0
    refused: int = 0
    absent: int = 0
    unimplemented: int = 0
    executed: int = 0
    skipped: int = 0
    failures: List[str] = field(default_factory=list)


def _spec(
    name: str,
    parent: str,
    *,
    start: date = date(2026, 1, 1),
    end: date = date(2026, 2, 1),
    is_leaf: bool = True,
    child_method: Optional[str] = None,
    child_columns: Tuple[str, ...] = (),
) -> PartitionSpec:
    """One RANGE child partition, as the executor's plan shape expects it."""
    return PartitionSpec(
        name=name,
        parent=parent,
        method="RANGE",
        columns=(PARTITION_COLUMN,),
        bounds={"from": start, "to": end},
        level=1,
        is_leaf=is_leaf,
        child_method=child_method,
        child_columns=child_columns,
        range_start=start,
        range_end=end,
    )


def _live_names(backend) -> List[str]:
    """The scratch table's partition names, read through the public catalogue."""
    backend.introspector.clear_cache()
    state = backend.introspector.get_partition_state(SCRATCH_TABLE, schema=SCHEMA)
    return [bound.name for bound in state.bounds]


def _drop_scratch(backend, dialect) -> None:
    """Remove this walkthrough's tables, including one detached by an earlier run.

    A detached partition outlives its parent, so the cleanup reads the catalogue
    for every table carrying the scratch prefix instead of naming only the
    parent.
    """
    rows = backend.fetch_all(
        "SELECT tablename FROM pg_tables WHERE schemaname = %s AND tablename LIKE %s",
        (SCHEMA, SCRATCH_TABLE + "%"),
    )
    for row in rows:
        name = row["tablename"]
        backend.execute(
            *DropTableStatement(
                dialect, Table(dialect, name, schema_name=SCHEMA), if_exists=True
            ).to_sql()
        )


def _steps(dialect, table: Table, names: Sequence[str]) -> List[Step]:
    """Ask every maintenance intent once, using the live partition names."""
    first = names[0] if names else f"{SCRATCH_TABLE}_p1"

    requests = {
        "build": PartitionBuildRequest(
            STRATEGY,
            keys=(PARTITION_COLUMN,),
            requested=(
                PartitionProperty.STRATEGY,
                PartitionProperty.KEYS,
                PartitionProperty.DEFINITIONS,
            ),
        ),
        "add": PartitionAddRequest(
            STRATEGY,
            table=table,
            definitions=[
                _spec(
                    f"{SCRATCH_TABLE}_p3",
                    SCRATCH_TABLE,
                    start=date(2026, 3, 1),
                    end=date(2026, 4, 1),
                )
            ],
        ),
        "attach": PartitionAttachRequest(
            STRATEGY,
            table=table,
            names=(ATTACH_TABLE,),
            definitions=[
                _spec(ATTACH_TABLE, SCRATCH_TABLE, start=date(2026, 4, 1), end=date(2026, 5, 1))
            ],
        ),
        "detach": PartitionDetachRequest(
            STRATEGY, table=table, names=(ATTACH_TABLE,), concurrently=True
        ),
        "exchange": PartitionExchangeRequest(
            STRATEGY, table=table, names=(first,), target=(Table(dialect, STAGING_TABLE),)
        ),
        "truncate": PartitionTruncateRequest(STRATEGY, table=table, names=(first,)),
        "split": PartitionSplitRequest(
            STRATEGY,
            table=table,
            source=f"{SCRATCH_TABLE}_p3",
            target=[
                _spec(
                    f"{SCRATCH_TABLE}_p2a",
                    SCRATCH_TABLE,
                    start=date(2026, 2, 1),
                    end=date(2026, 2, 15),
                ),
                _spec(
                    f"{SCRATCH_TABLE}_p2b",
                    SCRATCH_TABLE,
                    start=date(2026, 2, 15),
                    end=date(2026, 3, 1),
                ),
            ],
        ),
        "merge": PartitionMergeRequest(
            STRATEGY,
            table=table,
            source=f"{SCRATCH_TABLE}_p3",
            target=[
                _spec(
                    f"{SCRATCH_TABLE}_pm",
                    SCRATCH_TABLE,
                    start=date(2026, 2, 1),
                    end=date(2026, 3, 1),
                )
            ],
        ),
        "coalesce": PartitionCoalesceRequest(STRATEGY, table=table, count=1),
        "analyze": PartitionAnalyzeRequest(STRATEGY, table=table, names=(first,)),
        "check": PartitionCheckRequest(STRATEGY, table=table, names=(first,)),
        "optimize": PartitionOptimizeRequest(STRATEGY, table=table, names=(first,)),
        "rebuild": PartitionRebuildRequest(STRATEGY, table=table, names=(first,)),
        "repair": PartitionRepairRequest(STRATEGY, table=table, names=(first,)),
        "move": PartitionMoveRequest(
            STRATEGY,
            table=table,
            names=(first,),
            destination="pg_default",
            destination_kind=PartitionMoveTarget.TABLESPACE,
        ),
        "sub_add": PartitionSubAddRequest(
            STRATEGY,
            table=table,
            names=(first,),
            definitions=[
                _spec(
                    f"{SCRATCH_TABLE}_p2_s1",
                    first,
                    start=date(2026, 2, 1),
                    end=date(2026, 2, 15),
                    is_leaf=False,
                    child_method="RANGE",
                    child_columns=(PARTITION_COLUMN,),
                )
            ],
        ),
        "sub_drop": PartitionSubDropRequest(STRATEGY, table=table, names=(first,)),
        "retention": PartitionRetentionRequest(
            STRATEGY,
            table=table,
            cutoff=date(2026, 2, 15),
            definitions=[
                _spec(
                    f"{SCRATCH_TABLE}_p1",
                    SCRATCH_TABLE,
                    start=date(2026, 1, 1),
                    end=date(2026, 2, 1),
                )
            ],
        ),
        "drop": PartitionDropRequest(STRATEGY, table=table, names=(f"{SCRATCH_TABLE}_p3",)),
        "remove_partitioning": PartitionRemovePartitioningRequest(STRATEGY, table=table),
        "table_drop": PartitionTableDropRequest(STRATEGY, table=table),
    }
    return [
        Step(
            operation=operation,
            method=method,
            probe=probe,
            request=requests[operation],
            # Subpartition maintenance only applies to a partition that is
            # itself partitioned; the flat scratch table has none, so the
            # decision is shown without executing its child-table DDL.
            executable=operation not in ("build", "sub_add", "sub_drop"),
        )
        for operation, method, probe in OPERATIONS
    ]


def _print_answer(step: Step, answer: Any) -> str:
    """Print one decision and return the state word for the summary."""
    state = answer.state.value
    print(f"\n[{step.operation}] {step.method} -> {answer.status.value} / {state}")
    if answer.operations:
        for operation in answer.operations:
            sql, params = operation.to_sql()
            print(f"    SQL: {sql}")
            if params:
                print(f"    params: {tuple(params)}")
    if answer.alternatives:
        print("    alternatives: " + ", ".join(item.value for item in answer.alternatives))
    for report in answer.property_reports:
        mark = "honoured" if report.honoured else "refused"
        reason = f" -- {report.reason}" if report.reason else ""
        print(f"    property {report.name.value}: {mark}{reason}")
    return state


def _apply(backend, step: Step, answer: Any, summary: Summary) -> None:
    """Execute a valued chain on the scratch table and read the catalogue back."""
    for operation in answer.operations:
        backend.execute(*operation.to_sql())
    summary.executed += 1
    if step.operation == "table_drop":
        print("    applied: scratch table dropped")
        return
    names = _live_names(backend)
    print(f"    applied; catalogue now: {names or '<no partitions>'}")


def _suggestion_method(dialect: Any, operation: str) -> Any:
    """The suggestion-protocol method for one operation, written out.

    A member the dialect does not answer stays absent: ``AttributeError``
    is the structural answer the walkthrough reports.
    """
    try:
        if operation == "build":
            return dialect.suggest_partition_build
        if operation == "add":
            return dialect.suggest_partition_add
        if operation == "attach":
            return dialect.suggest_partition_attach
        if operation == "detach":
            return dialect.suggest_partition_detach
        if operation == "exchange":
            return dialect.suggest_partition_exchange
        if operation == "truncate":
            return dialect.suggest_partition_truncate
        if operation == "split":
            return dialect.suggest_partition_split
        if operation == "merge":
            return dialect.suggest_partition_merge
        if operation == "coalesce":
            return dialect.suggest_partition_coalesce
        if operation == "analyze":
            return dialect.suggest_partition_analyze
        if operation == "check":
            return dialect.suggest_partition_check
        if operation == "optimize":
            return dialect.suggest_partition_optimize
        if operation == "rebuild":
            return dialect.suggest_partition_rebuild
        if operation == "repair":
            return dialect.suggest_partition_repair
        if operation == "move":
            return dialect.suggest_partition_move
        if operation == "sub_add":
            return dialect.suggest_partition_sub_add
        if operation == "sub_drop":
            return dialect.suggest_partition_sub_drop
        if operation == "retention":
            return dialect.suggest_partition_retention
        if operation == "drop":
            return dialect.suggest_partition_drop
        if operation == "remove_partitioning":
            return dialect.suggest_partition_remove_partitioning
        if operation == "table_drop":
            return dialect.suggest_partition_table_drop
    except AttributeError:
        return None
    return None


def _capability_probe(dialect: Any, name: Optional[str]) -> Optional[Callable[[], bool]]:
    """The capability probe named by one step, written out."""
    if name is None:
        return None
    try:
        if name == "supports_add_partition":
            return dialect.supports_add_partition
        if name == "supports_attach_partition":
            return dialect.supports_attach_partition
        if name == "supports_detach_partition":
            return dialect.supports_detach_partition
        if name == "supports_exchange_partition":
            return dialect.supports_exchange_partition
        if name == "supports_truncate_partition":
            return dialect.supports_truncate_partition
        if name == "supports_split_partition":
            return dialect.supports_split_partition
        if name == "supports_merge_partition":
            return dialect.supports_merge_partition
        if name == "supports_coalesce_partition":
            return dialect.supports_coalesce_partition
        if name == "supports_analyze_partition":
            return dialect.supports_analyze_partition
        if name == "supports_check_partition":
            return dialect.supports_check_partition
        if name == "supports_optimize_partition":
            return dialect.supports_optimize_partition
        if name == "supports_rebuild_partition":
            return dialect.supports_rebuild_partition
        if name == "supports_repair_partition":
            return dialect.supports_repair_partition
        if name == "supports_move_partition":
            return dialect.supports_move_partition
        if name == "supports_add_subpartition":
            return dialect.supports_add_subpartition
        if name == "supports_drop_subpartition":
            return dialect.supports_drop_subpartition
        if name == "supports_drop_partition":
            return dialect.supports_drop_partition
        if name == "supports_remove_partitioning":
            return dialect.supports_remove_partitioning
    except AttributeError:
        return None
    return None


def _run(backend, dialect, steps: Iterable[Step], apply: bool) -> Summary:
    summary = Summary()
    for step in steps:
        method = _suggestion_method(dialect, step.operation)
        if method is None:
            summary.unimplemented += 1
            print(f"\n[{step.operation}] {step.method} -> structurally absent")
            continue
        capable = True
        if step.probe is not None:
            probe = _capability_probe(dialect, step.probe)
            capable = bool(probe()) if probe is not None else False
            print(f"\n[{step.operation}] probe {step.probe} -> {capable}")
        answer = method(step.request)
        state = _print_answer(step, answer)
        if state == SuggestionValueState.VALUED.value:
            summary.valued += 1
        elif answer.status is SuggestionAnswerStatus.REFUSED:
            summary.refused += 1
        else:
            summary.absent += 1
        if not apply or not step.executable or not capable:
            summary.skipped += 1
            continue
        if state != SuggestionValueState.VALUED.value:
            summary.skipped += 1
            continue
        try:
            _apply(backend, step, answer, summary)
        except Exception as error:  # noqa: BLE001 -- the walkthrough reports, not hides
            summary.failures.append(f"{step.operation}: {error}")
            print(f"    FAILED: {error}")
    return summary


def _step_sql(step) -> str:
    """One step's SQL, or the reason it has none."""
    if step.statement is None:
        return "<no statement: the derivation layer materialises it>"
    sql, params = step.statement.to_sql()
    return f"{sql} {tuple(params)}" if params else sql


def _print_table_answer(label: str, answer: Any, *, sequences: bool = False) -> None:
    """Print one CREATE/DROP TABLE plan field by field."""
    print(f"\n  {label} -> {answer.status.value} / {answer.state.value}")
    print(f"    inline={answer.inline} transactional_ddl={answer.transactional_ddl}")
    generated = answer.generated_key if isinstance(answer, CreateTableSuggestion) else None
    if generated is not None:
        sequence = generated.sequence
        print(
            f"    generated key: mechanism={generated.mechanism.value}"
            f" origin={generated.origin.value} action={generated.action.value}"
        )
        if sequence is not None:
            print(
                f"      sequence prelude: create={sequence.create}"
                f" name={sequence.name or '<caller-named>'} owned_by={sequence.owned_by}"
            )
        if generated.alternatives:
            print("      alternatives: " + ", ".join(item.value for item in generated.alternatives))
        if generated.reason:
            print(f"      reason: {generated.reason}")
    partition = answer.partition if isinstance(answer, CreateTableSuggestion) else None
    if partition is not None:
        children = [step for step in answer.steps if step.role is TableStepRole.PARTITION_CHILD]
        print(
            f"    partition: {partition.status.value} / {partition.state.value}"
            f" child_table_steps={len(children)}"
        )
        for operation in partition.operations or ():
            print(f"      clause: {operation.to_sql()[0]}")
    print(f"    steps ({len(answer.steps)}):")
    for position, step in enumerate(answer.steps, 1):
        target = f" target={step.target}" if step.target else ""
        print(f"      {position}. {step.role.value}{target}")
        print(f"         SQL: {_step_sql(step)}")
    if answer.steps:
        print("    order: " + " -> ".join(step.role.value for step in answer.steps))
        constraints = [
            position
            for position, step in enumerate(answer.steps, 1)
            if step.role is TableStepRole.CONSTRAINT
        ]
        if constraints:
            print(f"    constraint steps: {constraints}" " (foreign keys are deferred to the end)")
    print(f"    failure policy: {answer.failure_policy.value}")
    print("    advisories: " + (", ".join(item.value for item in answer.advisories) or "<none>"))
    if sequences:
        dispositions = answer.sequence_dispositions
        print(
            "    sequence dispositions: "
            + (", ".join(f"{name}={state.value}" for name, state in dispositions) or "<none>")
        )
        print(
            f"      owned={answer.owned_sequences or ()}"
            f" external={answer.external_sequences or ()}"
        )
    if answer.alternatives:
        print("    alternatives: " + ", ".join(str(item) for item in answer.alternatives))
    if answer.reason:
        print(f"    reason: {answer.reason}")


def _run_table_lifecycle(backend, dialect, apply: bool) -> None:
    """Show the CREATE TABLE / DROP TABLE suggestion pair, plan and all."""
    print("\n[table lifecycle]")
    index = IndexDefinition(
        dialect, name=f"ix_{LIFECYCLE_TABLE}_payload", columns=["payload"], unique=True
    )
    foreign_key = TableConstraint(
        dialect,
        branch=TableForeignKeyConstraint(
            dialect,
            columns=["parent_id"],
            references=(Table(dialect, SCRATCH_TABLE), ["id", PARTITION_COLUMN]),
        ),
        name=f"fk_{LIFECYCLE_TABLE}_parent",
    )
    partition_plan = PostgresPartitionPlan(
        parent=LIFECYCLE_TABLE,
        method="RANGE",
        columns=(PARTITION_COLUMN,),
        policy=RangePolicy(
            bounds=(
                (date(2026, 1, 1), date(2026, 2, 1)),
                (date(2026, 2, 1), date(2026, 3, 1)),
            )
        ),
    )
    created = dialect.suggest_create_table(
        CreateTableRequest(
            table=Table(dialect, LIFECYCLE_TABLE),
            requested=(PartitionProperty.TABLE,),
            indexes=(
                IndexShape(
                    name=f"ix_{LIFECYCLE_TABLE}_payload",
                    columns=("payload",),
                    unique=True,
                    declaration=index,
                ),
            ),
            constraints=(
                ConstraintShape(
                    kind=ConstraintKind.FOREIGN_KEY,
                    name=f"fk_{LIFECYCLE_TABLE}_parent",
                    declaration=foreign_key,
                ),
            ),
            comments=CommentShape(
                table=True,
                columns=("payload",),
                table_text="lifecycle walkthrough",
                column_texts=("payload walkthrough",),
            ),
            partition=PartitionBuildRequest(
                PartitionStrategy.RANGE,
                keys=(Column(dialect, PARTITION_COLUMN),),
                definitions=(partition_plan,),
            ),
            generated_key=GeneratedKeyRequest(
                default_type=IntegerType(),
                preference=GeneratedKeyPreference.SEQUENCE,
            ),
        )
    )
    _print_table_answer("suggest_create_table", created)

    # A preference PostgreSQL cannot express is refused with alternatives and a
    # reason, never silently replaced.
    refused_key = dialect.suggest_create_table(
        CreateTableRequest(
            table=Table(dialect, LIFECYCLE_TABLE),
            generated_key=GeneratedKeyRequest(
                default_type=IntegerType(),
                preference=GeneratedKeyPreference.AUTO_INCREMENT,
            ),
        )
    )
    _print_table_answer("suggest_create_table (AUTO_INCREMENT)", refused_key)

    dropped = dialect.suggest_drop_table(
        DropTableRequest(
            table=Table(dialect, STAGING_TABLE),
            requested=(PartitionProperty.TABLE,),
            inbound_foreign_keys=(f"{LIFECYCLE_TABLE}_child.fk_parent",),
            owned_sequences=(f"{STAGING_TABLE}_id_seq",),
            external_sequences=(f"{STAGING_TABLE}_audit_seq",),
            if_exists=True,
        )
    )
    _print_table_answer("suggest_drop_table (dependent facts)", dropped, sequences=True)

    # The plans above are printed, not executed: a TABLE step has no statement
    # (the derivation layer creates it), and the dependent objects are
    # illustrative. This plain request is the executable one.
    plain = dialect.suggest_drop_table(
        DropTableRequest(table=Table(dialect, STAGING_TABLE), requested=(PartitionProperty.TABLE,))
    )
    statement = plain.statements[0].to_sql()[0] if plain.statements else "<none>"
    print(
        f"\n  plain suggest_drop_table -> {plain.status.value} / {plain.state.value}:"
        f" {statement}"
    )
    if apply and plain.state is SuggestionValueState.VALUED:
        backend.execute(*plain.statements[0].to_sql())
        print("  applied: staging table dropped")


def _config_from_environment() -> PostgresConnectionConfig:
    return PostgresConnectionConfig(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=os.getenv("POSTGRES_DATABASE", "ar_partition_regression"),
        username=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--apply",
        action="store_true",
        help="create the scratch tables and execute every valued, supported chain",
    )
    args = parser.parse_args(argv)

    config = _config_from_environment()
    backend = PostgresBackend(connection_config=config)
    try:
        backend.connect()
    except Exception as error:  # noqa: BLE001 -- a live database is required
        print(
            f"cannot connect to PostgreSQL at {config.host}:{config.port}: {error}",
            file=sys.stderr,
        )
        print(
            "set POSTGRES_HOST / POSTGRES_PORT / POSTGRES_DATABASE / "
            "POSTGRES_USER / POSTGRES_PASSWORD",
            file=sys.stderr,
        )
        return 2

    backend.introspect_and_adapt()
    dialect = backend.dialect
    print(f"connected: {config.host}:{config.port} database={config.database}")
    print(f"dialect: {dialect.name} version={dialect.version_or_none}")
    print(f"mode: {'apply' if args.apply else 'dry run'}")
    print(f"table partitioning: {dialect.supports_table_partitioning()}")

    try:
        if args.apply:
            _drop_scratch(backend, dialect)
            for statement in SETUP_SQL:
                backend.execute(statement)
            backend.introspector.clear_cache()
        else:
            print(
                "dry run: the scratch table is not created; suggestions are asked "
                "with the planned partition layout"
            )
        names = (
            _live_names(backend) if args.apply else [f"{SCRATCH_TABLE}_p1", f"{SCRATCH_TABLE}_p2"]
        )
        print(f"live partitions: {names or '<none>'}")
        table = Table(dialect, SCRATCH_TABLE)
        summary = _run(backend, dialect, _steps(dialect, table, names), args.apply)
        _run_table_lifecycle(backend, dialect, args.apply)
    finally:
        if args.apply:
            _drop_scratch(backend, dialect)
        backend.disconnect()

    print("\nsummary")
    print(f"  valued={summary.valued} refused={summary.refused} absent={summary.absent}")
    print(
        f"  executed={summary.executed} skipped={summary.skipped} "
        f"unimplemented={summary.unimplemented}"
    )
    for failure in summary.failures:
        print(f"  failure: {failure}")
    return 1 if summary.failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
