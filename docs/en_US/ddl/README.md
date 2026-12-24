# PostgreSQL DDL Operations

The PostgreSQL backend supports the same type-safe DDL expressions as the core library, with PostgreSQL-specific extensions.

## Supported Operations

| Operation | PostgreSQL Support | Notes |
|----------|-------------------|-------|
| `CreateTableStatement` | ✅ Full | PRIMARY KEY, NOT NULL, UNIQUE, etc. |
| `DropTableStatement` | ✅ Full | IF EXISTS, CASCADE, RESTRICT |
| `AlterTableStatement` | ✅ Full | ADD/DROP COLUMN, ALTER COLUMN |
| `CreateIndexStatement` | ✅ Full | Index types (BTREE, HASH, GIN, GiST, BRIN); `IF NOT EXISTS` (PG 9.5+) |
| `DropIndexStatement` | ✅ Full | `IF EXISTS` |
| `CreateViewStatement` | ✅ Full | |
| `DropViewStatement` | ✅ Full | |
| `PostgresCreateFunctionDdlStatement` | ✅ Full | IMMUTABLE/STABLE/VOLATILE, STRICT, PARALLEL, SECURITY, SET search_path (see [function characteristics](#function-characteristics)) |
| `PostgresCreateTriggerStatement` / `PostgresDropTriggerStatement` | ✅ Full | `OR REPLACE` (PG 14+), `EXECUTE FUNCTION fn(args)`, `DROP … ON … [CASCADE\|RESTRICT]` |
| `PostgresCreatePartitionStatement` | ✅ Full | RANGE, LIST, HASH (PG 10+), `DEFAULT` child (PG 11+, see [partition docs](../postgres_specific_features/partition.md#creating-a-default-partition)) |
| `PostgresCreateMaterializedViewStatement` | ✅ Full | IF NOT EXISTS, TABLESPACE, storage parameters (see [materialized views](./materialized_view.md)) |
| `PostgresRefreshMaterializedViewStatement` | ✅ Full | CONCURRENTLY (PG 9.4+, requires a UNIQUE index) |
| `PostgresAlterMaterializedViewStatement` | ✅ Full | RENAME TO, SET SCHEMA, SET/RESET storage parameters, OWNER TO |
| `PostgresDropMaterializedViewExpression` | ✅ Full | IF EXISTS, CASCADE |
| `CreatePartitionExpression` | ✅ Full | RANGE, LIST, HASH partitioning (PG 10+) |
| `AttachPartitionExpression` | ✅ Full | Standard ATTACH PARTITION; `CONCURRENTLY` is unsupported |
| `DetachPartitionExpression` | ✅ Full | Includes `CONCURRENTLY` and `FINALIZE` (PG 14+) |
| `AlterIndexExpression` | ✅ Full | RENAME TO, SET TABLESPACE, SET/RESET storage params |
| `ReindexExpression` | ✅ Full | INDEX/TABLE/SCHEMA/DATABASE level, with CONCURRENTLY |
| `CreateTableSuggestion` / `DropTableSuggestion` | ✅ Full | Ordered CREATE/DROP plan: step roles, generated-key prelude, partition children, FKs last, failure policy and sequence dispositions |

## Table Lifecycle Plans

`suggest_create_table` / `suggest_drop_table` return an ordered plan beside the
flat statement chain. On PostgreSQL the create order is
`generated_key_object -> table -> partition_child... -> index -> comment ->
constraint` (foreign keys last), and the drop plan reverses it:
`dependent_constraint -> table -> sequence`. Because PostgreSQL DDL is
transactional, `failure_policy` is `ATOMIC` and `advisories` is empty. See
[Partition Documentation](../postgres_specific_features/partition.md#create-table-and-drop-table-plans)
for the role table and the sequence dispositions.

## PostgreSQL-Specific Features

### Partition Support

PostgreSQL 10+ supports declarative partitioning. See [Partition Documentation](../postgres_specific_features/partition.md).

```python
partition = PostgresCreatePartitionStatement(
    dialect, parent_table="orders", partition_name="orders_2024_q1",
    partition_type="RANGE", bounds="FROM ('2024-01-01') TO ('2024-04-01')",
)
```

### pg_partman Extension

See [Partition Documentation](../postgres_specific_features/partition.md) for pg_partman support.

### Index Operation Enhancements

```python
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.index import (
    PostgresAlterIndexStatement, PostgresAlterIndexActionType,
    PostgresReindexStatement,
)

# ALTER INDEX ... RENAME TO
alter = PostgresAlterIndexStatement(
    dialect, index_name="idx_old",
    action=PostgresAlterIndexActionType.RENAME_TO("idx_new"),
)

# REINDEX CONCURRENTLY
reindex = PostgresReindexStatement(
    dialect, target_type="INDEX", target_name="idx_corrupted",
    concurrently=True,
)
```

### Index Types

PostgreSQL supports various index types:

```python
create_idx = CreateIndexStatement(
    dialect,
    index_name="idx_users_name",
    table_name="users",
    columns=["name"],
    index_type="GIN"  # GIN, GiST, BRIN, BTREE, HASH
)
```

### Partial Indexes

PostgreSQL supports partial indexes with WHERE clause:

```python
from rhosocial.activerecord.backend.expression import Column, Parameter

create_idx = CreateIndexStatement(
    dialect,
    index_name="idx_active_users",
    table_name="users",
    columns=["email"],
    where=Column(dialect, "status") == Parameter(dialect, "active")
)
```

### Schema Support

PostgreSQL supports schemas:

```python
create_table = CreateTableStatement(
    dialect,
    table_name="schema_name.users",
    columns=columns
)
```

## Conditional DDL

PostgreSQL DDL is transactional, and every creation statement this backend
renders is a typed node, so a guarded creation is the statement's own qualifier --
never a hand-written block:

```python
from rhosocial.activerecord.backend.expression.objects import Index, Table
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl import (
    PostgresCreateIndexExpression,
)

# CREATE INDEX IF NOT EXISTS "articles_slug_idx" ON "articles" ("slug")
create = PostgresCreateIndexExpression(
    dialect, Index(dialect, "articles_slug_idx"), Table(dialect, "articles"),
    ["slug"], if_not_exists=True,
)
```

| Clause | Rendered spelling | Minimum version |
|---|---|---|
| `CreateIndexStatement(if_not_exists=True)` | `CREATE INDEX IF NOT EXISTS … ON …` | PG 9.5+ |
| `DropIndexStatement(if_exists=True)` | `DROP INDEX IF EXISTS …` | any |
| `DropTableStatement(if_exists=True)` | `DROP TABLE IF EXISTS …` | any |
| `DropFunctionStatement(if_exists=True)` | `DROP FUNCTION IF EXISTS …` | any |
| `DropTriggerStatement` / `PostgresDropTriggerStatement(if_exists=True)` | `DROP TRIGGER IF EXISTS … ON …` | any |

`IF NOT EXISTS` is rendered only after the dialect's own probe answers
(`supports_index_if_not_exists()`, PG 9.5+); a dialect configured below the gate
refuses with `UnsupportedFeatureError` naming the clause and the version instead
of emitting a statement the server would reject. A dialect that has not been
adapted to a version yet keeps rendering, because the gate needs a version to
compare against.

**A guarded multi-statement block is deliberately not expressible.** An anonymous
`DO $$ … $$` block whose body branches on existence is a procedural-language
program of arbitrary statements -- raw SQL under a new name. Compose the guard
from typed statements inside one transaction instead: PostgreSQL rolls DDL back
atomically, and each statement carries its own `IF NOT EXISTS` / `IF EXISTS`.

## Function Characteristics

`CREATE FUNCTION … RETURNS …` takes an attribute block after `RETURNS`. Those
attributes live on the PostgreSQL-owned `PostgresCreateFunctionDdlStatement`, not
on core's portable `CreateFunctionStatement`: no SQL-standard clause spells
volatility or parallel safety, and the backends that come closest use a different
vocabulary, so a core field would be a field every other backend has to refuse.

```python
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl import (
    PostgresCreateFunctionDdlStatement,
    PostgresFunctionNullInput,
    PostgresFunctionParallel,
    PostgresFunctionSecurity,
    PostgresFunctionVolatility,
)

# CREATE FUNCTION "cms"."slugify"(p_input text) RETURNS text IMMUTABLE STRICT
#   SECURITY DEFINER PARALLEL SAFE COST 1.5 ROWS 10
#   SET search_path = "cms", "$user" LANGUAGE plpgsql AS $$ … $$
create = PostgresCreateFunctionDdlStatement(
    dialect, "slugify", "text", "BEGIN RETURN lower(p_input); END;",
    schema="cms",
    args=["p_input text"],
    volatility=PostgresFunctionVolatility.IMMUTABLE,
    null_input=PostgresFunctionNullInput.STRICT,
    security=PostgresFunctionSecurity.DEFINER,
    parallel=PostgresFunctionParallel.SAFE,
    cost=1.5,
    rows=10,
    search_path=["cms", "$user"],
)
```

| Option | Rendered spelling | Accepted values |
|---|---|---|
| `volatility` | `IMMUTABLE` / `STABLE` / `VOLATILE` | the same three keywords, any case |
| `null_input` | `STRICT` or `CALLED ON NULL INPUT` | `STRICT`, `RETURNS NULL ON NULL INPUT` (alias, renders `STRICT`), `CALLED ON NULL INPUT` |
| `security` | `SECURITY DEFINER` / `SECURITY INVOKER` | `DEFINER`, `INVOKER`, `SECURITY DEFINER` / `SECURITY INVOKER` as aliases |
| `parallel` | `PARALLEL SAFE` / `PARALLEL RESTRICTED` / `PARALLEL UNSAFE` | the same three keywords |
| `cost` | `COST <number>` | a number |
| `rows` | `ROWS <number>` | a number |
| `search_path` | `SET search_path = "a", "b"` | a sequence of schema names |
| `strict` | `STRICT` | the older spelling of `null_input=STRICT` |

Every value is a closed vocabulary resolved at construction, so a caller cannot
hand an arbitrary word to the renderer. `strict=True` together with `null_input`
is refused (one clause, one source), as is a `search_path` that is empty, is a
bare string, or carries a comma, quote or `=` inside an entry. `"$user"` is
rendered quoted and keeps its special meaning.

## Trigger Lifecycle

```python
from rhosocial.activerecord.backend.expression.objects import Function, Table, Trigger
from rhosocial.activerecord.backend.expression.statements import (
    TriggerEvent, TriggerTiming,
)
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl import (
    PostgresCreateTriggerStatement, PostgresDropTriggerStatement,
)

# CREATE OR REPLACE TRIGGER "audit_orders" AFTER INSERT OR UPDATE ON "orders"
#   FOR EACH ROW EXECUTE FUNCTION "log_change"('orders', 'cms')
create = PostgresCreateTriggerStatement(
    dialect,
    trigger=Trigger(dialect, "audit_orders"),
    table=Table(dialect, "orders"),
    timing=TriggerTiming.AFTER,
    events=[TriggerEvent.INSERT, TriggerEvent.UPDATE],
    function=Function(dialect, "log_change"),
    or_replace=True,
    execute_arguments=["orders", "cms"],
)

# DROP TRIGGER IF EXISTS "audit_orders" ON "orders" CASCADE
drop = PostgresDropTriggerStatement(
    dialect, trigger=Trigger(dialect, "audit_orders"), table=Table(dialect, "orders"),
    if_exists=True, cascade=True,
)
```

Exact spellings:

- `CREATE [ OR REPLACE ] TRIGGER "name" {BEFORE|AFTER|INSTEAD OF} <events> ON "table" [REFERENCING …] [FOR EACH ROW|FOR EACH STATEMENT] [WHEN ( … )] EXECUTE FUNCTION "fn"(<arguments>)`
- `DROP TRIGGER [ IF EXISTS ] "name" ON "table" [ CASCADE | RESTRICT ]`

`OR REPLACE` needs PostgreSQL 14+ and is gated on `supports_trigger_or_replace()`;
below it the clause is refused by name. `DROP TRIGGER`'s table is **mandatory** in
PostgreSQL's grammar, so both drop nodes refuse a trigger-only spelling instead of
rendering a statement the server rejects. The trigger's arguments are literal
string constants: each is validated as a string at construction and quoted /
escaped at render (`it's` → `'it''s'`). A statement-body trigger is refused with
`UnsupportedFeatureError` -- PostgreSQL triggers execute a function.

## DEFAULT Partitions

The catch-all child is `PARTITION OF <parent> DEFAULT`, with no `FOR VALUES`
clause; `PostgresCreatePartitionStatement(..., is_default=True)` expresses it and
`create_default_partition(dialect, …)` exposes the same node as a named
expression. See [partition docs](../postgres_specific_features/partition.md#creating-a-default-partition)
for the full rules and the construction-time refusals.

## Running the Example

```bash
cd python-activerecord-postgres
source .venv3.8/bin/activate
PYTHONPATH=src python docs/examples/chapter_04_ddl/ddl.py
```

The example tests:
1. Create table with constraints
2. Create table with IF NOT EXISTS
3. Alter table - add column
4. Alter table - drop column
5. Drop table with IF EXISTS
6. Introspection to verify schema changes

> **Note**: PostgreSQL has more powerful DDL support than SQLite. For full PostgreSQL DDL capabilities, refer to [PostgreSQL 16 Documentation](https://www.postgresql.org/docs/16/sql-createtable.html).