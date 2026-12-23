# PostgreSQL DDL Operations

The PostgreSQL backend supports the same type-safe DDL expressions as the core library, with PostgreSQL-specific extensions.

## Supported Operations

| Operation | PostgreSQL Support | Notes |
|----------|-------------------|-------|
| `CreateTableStatement` | ✅ Full | PRIMARY KEY, NOT NULL, UNIQUE, etc. |
| `DropTableStatement` | ✅ Full | IF EXISTS, CASCADE, RESTRICT |
| `AlterTableStatement` | ✅ Full | ADD/DROP COLUMN, ALTER COLUMN |
| `CreateIndexStatement` | ✅ Full | Index types (BTREE, HASH, GIN, GiST, BRIN) |
| `DropIndexStatement` | ✅ Full | |
| `CreateViewStatement` | ✅ Full | |
| `DropViewStatement` | ✅ Full | |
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