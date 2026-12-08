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
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Iterable, List, Optional, Sequence, Tuple

from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import DropTableStatement
from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.impl.postgres.config import PostgresConnectionConfig
from rhosocial.activerecord.backend.impl.postgres.partition.plan import PartitionSpec
from rhosocial.activerecord.backend.suggestion import (
    CreateTableRequest,
    DropTableRequest,
    PartitionMoveTarget,
    PartitionProperty,
    PartitionRequest,
    PartitionStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
)

#: The scratch tables this walkthrough owns; all are dropped at the end.
SCRATCH_TABLE = "ar_partition_regression"
STAGING_TABLE = "ar_partition_regression_stage"
ATTACH_TABLE = "ar_partition_regression_attach"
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
    ("remove_partitioning", "suggest_partition_remove_partitioning", "supports_remove_partitioning"),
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
        "build": PartitionRequest.for_build(
            STRATEGY,
            keys=(PARTITION_COLUMN,),
            requested=(
                PartitionProperty.STRATEGY,
                PartitionProperty.KEYS,
                PartitionProperty.DEFINITIONS,
            ),
        ),
        "add": PartitionRequest.for_add(
            STRATEGY,
            table=table,
            definitions=[_spec(f"{SCRATCH_TABLE}_p3", SCRATCH_TABLE, start=date(2026, 3, 1), end=date(2026, 4, 1))],
        ),
        "attach": PartitionRequest.for_attach(
            STRATEGY,
            table=table,
            names=(ATTACH_TABLE,),
            definitions=[
                _spec(ATTACH_TABLE, SCRATCH_TABLE, start=date(2026, 4, 1), end=date(2026, 5, 1))
            ],
        ),
        "detach": PartitionRequest.for_detach(
            STRATEGY, table=table, names=(ATTACH_TABLE,), concurrently=True
        ),
        "exchange": PartitionRequest.for_exchange(
            STRATEGY, table=table, names=(first,), target=(Table(dialect, STAGING_TABLE),)
        ),
        "truncate": PartitionRequest.for_truncate(STRATEGY, table=table, names=(first,)),
        "split": PartitionRequest.for_split(
            STRATEGY,
            table=table,
            source=f"{SCRATCH_TABLE}_p3",
            target=[
                _spec(f"{SCRATCH_TABLE}_p2a", SCRATCH_TABLE, start=date(2026, 2, 1), end=date(2026, 2, 15)),
                _spec(f"{SCRATCH_TABLE}_p2b", SCRATCH_TABLE, start=date(2026, 2, 15), end=date(2026, 3, 1)),
            ],
        ),
        "merge": PartitionRequest.for_merge(
            STRATEGY,
            table=table,
            source=f"{SCRATCH_TABLE}_p3",
            target=[_spec(f"{SCRATCH_TABLE}_pm", SCRATCH_TABLE, start=date(2026, 2, 1), end=date(2026, 3, 1))],
        ),
        "coalesce": PartitionRequest.for_coalesce(STRATEGY, table=table, count=1),
        "analyze": PartitionRequest.for_analyze(STRATEGY, table=table, names=(first,)),
        "check": PartitionRequest.for_check(STRATEGY, table=table, names=(first,)),
        "optimize": PartitionRequest.for_optimize(STRATEGY, table=table, names=(first,)),
        "rebuild": PartitionRequest.for_rebuild(STRATEGY, table=table, names=(first,)),
        "repair": PartitionRequest.for_repair(STRATEGY, table=table, names=(first,)),
        "move": PartitionRequest.for_move(
            STRATEGY,
            table=table,
            names=(first,),
            destination="pg_default",
            destination_kind=PartitionMoveTarget.TABLESPACE,
        ),
        "sub_add": PartitionRequest.for_sub_add(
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
        "sub_drop": PartitionRequest.for_sub_drop(STRATEGY, table=table, names=(first,)),
        "retention": PartitionRequest.for_retention(
            STRATEGY,
            table=table,
            cutoff=date(2026, 2, 15),
            definitions=[
                _spec(f"{SCRATCH_TABLE}_p1", SCRATCH_TABLE, start=date(2026, 1, 1), end=date(2026, 2, 1))
            ],
        ),
        "drop": PartitionRequest.for_drop(
            STRATEGY, table=table, names=(f"{SCRATCH_TABLE}_p3",)
        ),
        "remove_partitioning": PartitionRequest.for_remove_partitioning(STRATEGY, table=table),
        "table_drop": PartitionRequest.for_table_drop(STRATEGY, table=table),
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


def _run(backend, dialect, steps: Iterable[Step], apply: bool) -> Summary:
    summary = Summary()
    for step in steps:
        method = getattr(dialect, step.method, None)
        if method is None:
            summary.unimplemented += 1
            print(f"\n[{step.operation}] {step.method} -> structurally absent")
            continue
        capable = True
        if step.probe is not None:
            probe = getattr(dialect, step.probe, None)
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


def _run_table_lifecycle(backend, dialect, apply: bool) -> None:
    """Show the CREATE TABLE / DROP TABLE suggestion pair on the staging table."""
    print("\n[table lifecycle]")
    created = dialect.suggest_create_table(
        CreateTableRequest(
            table=Table(dialect, STAGING_TABLE), requested=(PartitionProperty.TABLE,)
        )
    )
    print(
        f"  suggest_create_table -> {created.status.value} / {created.state.value}"
        f" (inline={created.inline}, transactional_ddl={created.transactional_ddl})"
    )
    dropped = dialect.suggest_drop_table(
        DropTableRequest(
            table=Table(dialect, STAGING_TABLE), requested=(PartitionProperty.TABLE,)
        )
    )
    statement = dropped.statements[0].to_sql()[0] if dropped.statements else "<none>"
    print(f"  suggest_drop_table -> {dropped.status.value} / {dropped.state.value}: {statement}")
    if apply and dropped.state is SuggestionValueState.VALUED:
        backend.execute(*dropped.statements[0].to_sql())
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
    print(f"dialect: {dialect.name} version={getattr(dialect, 'version', None)}")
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
        names = _live_names(backend) if args.apply else [f"{SCRATCH_TABLE}_p1", f"{SCRATCH_TABLE}_p2"]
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
