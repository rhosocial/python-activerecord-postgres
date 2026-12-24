# PostgreSQL Partitioning

PostgreSQL supports declarative partitioning from version 10 onward, with significant enhancements in version 11+.

## Partitioning Strategies

| Strategy | Description | Minimum Version |
|----------|-------------|-----------------|
| RANGE | Range partitioning | PG 10 |
| LIST | List partitioning | PG 10 |
| HASH | Hash partitioning | PG 11 |

## Creating Partitions

```python
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresCreatePartitionStatement,
)

partition = PostgresCreatePartitionStatement(
    dialect, parent_table="orders", partition_name="orders_2024_q1",
    partition_type="RANGE",
    partition_values={"from": "2024-01-01", "to": "2024-04-01"},
)
```

## Nested Partitions

PostgreSQL lets a partition be partitioned again, and it lets each branch of a
HASH parent pick its own child strategy. Pass a strategy clause such as
`PartitionByRangeClause` to `PostgresCreatePartitionStatement`; the rendered
order is `FOR VALUES` then `PARTITION BY`.

```python
from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.statements import PartitionByRangeClause

# CREATE TABLE logs_p0 PARTITION OF logs
#   FOR VALUES WITH (MODULUS 4, REMAINDER 0)
#   PARTITION BY RANGE (created_at)
branch = PostgresCreatePartitionStatement(
    dialect, parent_table="logs", partition_name="logs_p0",
    partition_type="HASH", partition_values={"modulus": 4, "remainder": 0},
    partition_clause=PartitionByRangeClause(
        dialect, [Column(dialect, "created_at")],
    ),
)

# CREATE TABLE logs_p0_2026_01 PARTITION OF logs_p0
#   FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('2026-02-01 00:00:00+00')
leaf = PostgresCreatePartitionStatement(
    dialect, parent_table="logs_p0", partition_name="logs_p0_2026_01",
    partition_type="RANGE",
    partition_values={"from": "2026-01-01 00:00:00+00",
                      "to": "2026-02-01 00:00:00+00"},
)
```

There is no `SUBPARTITION BY` word: the nested declaration is a `PARTITION BY`
clause on the child's own statement, which is exactly what
`supports_subpartitioning()` answers True for. The suggestion layer carries the
intent as a typed `PartitionSubpartition` (`strategy`, `keys`, `count`,
`definitions`) on the request, and `suggest_partition_add` renders it as the
child's nested clause:

```python
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.suggestion import (
    PartitionAddRequest, PartitionBuildRequest, PartitionStrategy, PartitionSubpartition,
)

# The parent declaration is the whole of the build answer: the nested clause
# cannot ride the parent, so build reports where it is expressed instead.
build = dialect.suggest_partition_build(
    PartitionBuildRequest(
        strategy=PartitionStrategy.HASH, keys=("tenant_bucket",),
        subpartition=PartitionSubpartition(strategy=PartitionStrategy.RANGE,
                                           keys=("created_at",)),
    )
)

# Each child partition is created already partitioned: the add request carries
# the nested partitioning as the subpartition declaration.
add = dialect.suggest_partition_add(
    PartitionAddRequest(
        strategy=PartitionStrategy.HASH,
        table=Table(dialect, "logs"), definitions=specs,
        subpartition=PartitionSubpartition(strategy=PartitionStrategy.RANGE,
                                           keys=("created_at",)),
    )
)
```

When the requested nested strategy is outside RANGE/LIST/HASH, or the
declaration carries no key, no clause is faked: the answer is an explicit
refusal (`status=refused`, `state=absent`) whose `property_reports` explain the
missing piece and whose `alternatives` are `PartitionOperation` members the
caller can ask for instead.

A parent primary key must contain every level's partition key. With a HASH
parent on `tenant_bucket` and RANGE children on `created_at`, the parent key is
`(id, tenant_bucket, created_at)`; PostgreSQL rejects a child that is itself
partitioned when the inherited key omits `created_at`.

## Creating a DEFAULT Partition

A DEFAULT partition is the catch-all child that accepts the rows no other
partition does. PostgreSQL spells it `PARTITION OF <parent> DEFAULT`, with no
`FOR VALUES` clause at all (`sql-createtable.html`, "Creating a Default
Partition"). It exists for RANGE and LIST parents -- a HASH parent cannot have
one -- and it needs PostgreSQL 11+.

```python
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresCreatePartitionStatement,
)
from rhosocial.activerecord.backend.impl.postgres.named_expressions.partition import (
    create_default_partition,
)

# CREATE TABLE "orders_default" PARTITION OF "orders" DEFAULT
default_partition = PostgresCreatePartitionStatement(
    dialect, parent_table="orders", partition_name="orders_default",
    partition_type="LIST",      # the parent's strategy: RANGE or LIST
    is_default=True,            # no partition_values, hence no FOR VALUES
)

# The named-expression form a CLI resolves: create_default_partition
expr = create_default_partition(dialect, "documents", partition_type="RANGE")
```

* `is_default=True` is the typed spelling; `partition_values={"default": True}`
  is the older one and renders the same SQL. Naming both is refused at
  construction, and so are `is_default=True` together with `FOR VALUES` bounds,
  a HASH parent, and a non-bool flag.
* The named-expression module also exposes `create_next_monthly_partition`,
  `create_range_partition_for_month`, `create_range_partition_for_quarter` and
  `create_range_partitions_for_interval`; a DEFAULT child is reachable the same
  way, so a consumer never writes the statement as SQL text.
* Below PostgreSQL 11 the clause is refused with `UnsupportedFeatureError`
  naming the version rather than rendered.

## Partition Plans, Suggestions and Introspection

`PostgresPartitionPlan` describes a tree as data -- parent, partition keys,
policies and naming -- without hard-coding individual partition names. The
plan grammar (`partition/plan.py` and `partition/bounds.py`) derives bounds and
labels. There is no backend maintenance executor: the "how" of every operation
comes from the backend suggestion protocols on `PostgresDialect`, and the SQL
spelling comes from the DDL expression classes. Live tree state comes from the
introspection layer. The plan is owner-agnostic: table names and retention
decisions stay with the application.

```python
from datetime import datetime, timezone
from rhosocial.activerecord.backend.impl.postgres.partition import (
    HashBranch, PostgresPartitionPlan, RangePolicy,
)
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.suggestion import (
    PartitionAddRequest, PartitionBuildRequest, PartitionRetentionRequest, PartitionStrategy,
)

start = datetime(2026, 1, 1, tzinfo=timezone.utc)
plan = PostgresPartitionPlan(
    parent="logs", method="HASH", columns=("tenant_bucket",), modulus=4,
    branches=(
        HashBranch(0, RangePolicy(columns=("created_at",), start=start,
                                  interval="month", count=12)),
        HashBranch(1, RangePolicy(columns=("created_at",), start=start,
                                  interval="quarter", count=4)),
        HashBranch(2, RangePolicy(columns=("created_at",), start=start,
                                  interval="year", count=2)),
        HashBranch(3, RangePolicy(columns=("created_at",),
                                  bounds=((start, start.replace(day=16)),))),
    ),
)

specs = tuple(plan.iter_specs())                   # derived branch/leaf specs

# Each suggestion takes the request class of its operation: the strategy is a
# vocabulary member (PartitionStrategy), and the plan fields fill its keys /
# table / definitions.
build = dialect.suggest_partition_build(
    PartitionBuildRequest(strategy=PartitionStrategy.HASH, keys=tuple(plan.columns))
)
adds = dialect.suggest_partition_add(
    PartitionAddRequest(
        strategy=PartitionStrategy.HASH, table=Table(dialect, plan.parent), definitions=specs
    )
)
retention = dialect.suggest_partition_retention(
    PartitionRetentionRequest(
        strategy=PartitionStrategy.RANGE, table=Table(dialect, plan.parent), definitions=specs
    )
)
```

* `iter_specs()` materializes the tree into concrete specs; each spec carries
  the parent, method, bounds and level needed to render DDL.
* `suggest_partition_build` / `suggest_partition_add` / `suggest_partition_drop`
  and the other suggestion protocols return DDL expression nodes; execute the
  nodes the same way as any other backend expression.
* `backend.introspector.get_partition_state("logs")` (introspection) reads the
  parent and its children from `pg_inherits` / `pg_class` and returns one
  `PartitionState`: the parent's `scheme` and key columns, plus a
  `PartitionBound` per child whose `lower`/`upper` (RANGE), `values` (LIST),
  `modulus`/`remainder` (HASH) and `is_default` (DEFAULT) carry the structured
  facts. The server's own bound spelling stays verbatim in
  `state.raw["partitions"]` as `{name, text}` rows.
* A flat plan (`policy=RangePolicy(...)` with no `branches`) produces the
  single-level shape used by monthly log tables.


## CREATE TABLE and DROP TABLE plans

The table-lifecycle suggestions answer with an ordered plan, not only a flat
statement list:

```python
from rhosocial.activerecord.backend.suggestion import CreateTableRequest

answer = dialect.suggest_create_table(CreateTableRequest(table=Table(dialect, "orders")))
answer.step_roles        # TableStepRole members, in execution order
answer.step_statements   # only the steps that already carry SQL
answer.failure_policy    # FailurePolicy.ATOMIC on PostgreSQL
```

Each `TableStep` carries a role and, when the answer already knows it, the
statement:

| Role | PostgreSQL meaning |
|------|--------------------|
| `GENERATED_KEY_OBJECT` | a sequence a generated key needs *before* the table (`CREATE SEQUENCE` when the answer names it; otherwise a placeholder the caller names) |
| `TABLE` | the parent declaration; the step carries no statement because the derivation layer builds the CREATE/DROP TABLE statement |
| `PARTITION_CHILD` | one `CREATE TABLE ... PARTITION OF ...` per partition in the carried partition plan -- a PostgreSQL partition is a table |
| `INDEX` / `COMMENT` | standalone statements, only where the layout is split |
| `CONSTRAINT` | foreign keys, deferred to the last step because both tables must exist |
| `SEQUENCE` | a sequence dropped *after* the table |

The create order is `generated_key_object -> table -> partition_child... ->
index -> comment -> constraint`; the drop plan reverses it:
`dependent_constraint -> table -> sequence`.

`transactional_ddl` is `True` on PostgreSQL, so a chain reports
`FailurePolicy.ATOMIC` and no advisories. The advisory vocabulary
(`NON_TRANSACTIONAL_CHAIN`, `EXTERNAL_INTERFERENCE`, `NO_SUCCESS_GUARANTEE`)
exists for backends whose DDL cannot join a transaction; an advisory never
turns an answer into a refusal.

For DROP TABLE, `sequence_dispositions` reports the engine's answer per named
sequence: `dropped_with_table` for a sequence owned by a column (PostgreSQL's
`OWNED BY` drops it with the table), `external_owner` for one owned elsewhere,
and `kept` where ownership is not implemented. Only an external sequence gets
an explicit `DROP SEQUENCE` step.

A refusal keeps `status=refused` / `state=absent` and reports `alternatives`
and `reason` instead of substituting silently -- for example a generated-key
preference PostgreSQL cannot express still names SERIAL or IDENTITY.

## Partition Management

PostgreSQL does not support `ATTACH PARTITION CONCURRENTLY`. PostgreSQL 14+ supports
`DETACH PARTITION CONCURRENTLY`, with `FINALIZE` for completing a pending detach.

```python
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresAttachPartitionStatement, PostgresDetachPartitionStatement,
)

# ATTACH PARTITION
attach = PostgresAttachPartitionStatement(
    dialect, parent_table="orders", partition_name="orders_new",
    partition_type="RANGE",
    partition_values={"from": "2024-07-01", "to": "2024-10-01"},
)

# DETACH PARTITION CONCURRENTLY (PG 14+)
detach = PostgresDetachPartitionStatement(
    dialect, parent_table="orders", partition_name="orders_old",
    concurrently=True,
)
```

## pg_partman Extension

```python
from rhosocial.activerecord.backend.impl.postgres.functions.pg_partman import create_parent, run_maintenance

# Create parent table with monthly partitioning
expr = create_parent(
    dialect, parent_table="public.orders",
    control="created_at", interval="1 month",
    partition_type="range", premake=3,
)

# Run maintenance
expr = run_maintenance(dialect, parent_table="public.orders")
```

## Dialect Feature Detection

```python
if dialect.supports_default_partition():
    # PG 11+: DEFAULT partition
if dialect.supports_concurrent_detach():
    # PG 14+: Non-blocking partition detach
```
