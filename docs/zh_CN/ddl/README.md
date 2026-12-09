# PostgreSQL DDL 操作

PostgreSQL 后端支持与核心库相同的类型安全 DDL 表达式，并具有 PostgreSQL 特定扩展。

## 支持的操作

| 操作 | PostgreSQL 支持 | 备注 |
|----------|-------------------|-------|
| `CreateTableStatement` | ✅ 完整 | PRIMARY KEY, NOT NULL, UNIQUE 等 |
| `DropTableStatement` | ✅ 完整 | IF EXISTS, CASCADE, RESTRICT |
| `AlterTableStatement` | ✅ 完整 | ADD/DROP COLUMN, ALTER COLUMN |
| `CreateIndexStatement` | ✅ 完整 | 索引类型 (BTREE, HASH, GIN, GiST, BRIN) |
| `DropIndexStatement` | ✅ 完整 | |
| `CreateViewStatement` | ✅ 完整 | |
| `DropViewStatement` | ✅ 完整 | |
| `PostgresCreateMaterializedViewStatement` | ✅ 完整 | IF NOT EXISTS、TABLESPACE、存储参数（见[物化视图](./materialized_view.md)） |
| `PostgresRefreshMaterializedViewStatement` | ✅ 完整 | CONCURRENTLY（PG 9.4+，要求存在 UNIQUE 索引） |
| `PostgresAlterMaterializedViewStatement` | ✅ 完整 | RENAME TO、SET SCHEMA、SET/RESET 存储参数、OWNER TO |
| `PostgresDropMaterializedViewExpression` | ✅ 完整 | IF EXISTS、CASCADE |
| `CreatePartitionExpression` | ✅ 完整 | RANGE, LIST, HASH 分区（PG 10+） |
| `AttachPartitionExpression` | ✅ 完整 | 支持标准 ATTACH PARTITION；不支持 `CONCURRENTLY` |
| `DetachPartitionExpression` | ✅ 完整 | 含 `CONCURRENTLY` 和 `FINALIZE`（PG 14+） |
| `AlterIndexExpression` | ✅ 完整 | RENAME TO, SET TABLESPACE, SET/RESET 存储参数 |
| `ReindexExpression` | ✅ 完整 | 索引/表/模式/数据库级重建，含 CONCURRENTLY |
| `CreateTableSuggestion` / `DropTableSuggestion` | ✅ 完整 | 有序的 CREATE/DROP 计划：步骤角色、生成键前置步骤、分区子表、外键最后、失败策略与序列处置 |

## 表生命周期计划

`suggest_create_table` / `suggest_drop_table` 在扁平语句链之外返回有序计划。PostgreSQL 的
创建顺序为 `generated_key_object -> table -> partition_child... -> index -> comment ->
constraint`（外键在最后），删除计划是其逆序：
`dependent_constraint -> table -> sequence`。由于 PostgreSQL 的 DDL 可事务化，
`failure_policy` 为 `ATOMIC`、`advisories` 为空。角色表与序列处置详见
[分区文档](../postgres_specific_features/partition.md#create-table--drop-table-计划)。

## PostgreSQL 特性

### 分区支持

PostgreSQL 10+ 支持声明式分区，详见 [分区文档](../postgres_specific_features/partition.md)。

```python
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresCreatePartitionStatement, PostgresAttachPartitionStatement,
)

# 创建子分区
partition = PostgresCreatePartitionStatement(
    dialect, parent_table="orders", partition_name="orders_2024_q1",
    partition_type="RANGE", bounds="FROM ('2024-01-01') TO ('2024-04-01')",
)
```

### pg_partman 扩展

pg_partman 扩展支持自动分区管理，详见 [分区文档](../postgres_specific_features/partition.md)。

### 索引操作增强

PG 后端支持高级索引操作：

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
# sql: 'ALTER INDEX "idx_old" RENAME TO "idx_new"'

# REINDEX
reindex = PostgresReindexStatement(
    dialect, target_type="INDEX", target_name="idx_corrupted",
    concurrently=True,
)
# sql: 'REINDEX INDEX CONCURRENTLY "idx_corrupted"'
```

### 索引类型

PostgreSQL 支持多种索引类型：

```python
create_idx = CreateIndexStatement(
    dialect,
    index_name="idx_users_name",
    table_name="users",
    columns=["name"],
    index_type="GIN"  # GIN, GiST, BRIN, BTREE, HASH
)
```

### 局部索引

PostgreSQL 支持带 WHERE 子句的局部索引：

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

### Schema 支持

PostgreSQL 支持 schema：

```python
create_table = CreateTableStatement(
    dialect,
    table_name="schema_name.users",
    columns=columns
)
```

## 运行示例

```bash
cd python-activerecord-postgres
source .venv3.8/bin/activate
PYTHONPATH=src python docs/examples/chapter_04_ddl/ddl.py
```

示例测试：
1. 创建带约束的表
2. 使用 IF NOT EXISTS 创建表
3. ALTER TABLE - 添加列
4. ALTER TABLE - 删除列
5. 使用 IF EXISTS 删除表
6. 内省验证架构变化

> **注意**：PostgreSQL 具有比 SQLite 更强大的 DDL 支持。完整的 PostgreSQL DDL 功能请参考 [PostgreSQL 16 文档](https://www.postgresql.org/docs/16/sql-createtable.html)。