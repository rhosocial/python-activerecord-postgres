# PostgreSQL DDL 操作

PostgreSQL 后端支持与核心库相同的类型安全 DDL 表达式，并具有 PostgreSQL 特定扩展。

## 支持的操作

| 操作 | PostgreSQL 支持 | 备注 |
|----------|-------------------|-------|
| `CreateTableStatement` | ✅ 完整 | PRIMARY KEY, NOT NULL, UNIQUE 等 |
| `DropTableStatement` | ✅ 完整 | IF EXISTS, CASCADE, RESTRICT |
| `AlterTableStatement` | ✅ 完整 | ADD/DROP COLUMN, ALTER COLUMN |
| `CreateIndexStatement` | ✅ 完整 | 索引类型 (BTREE, HASH, GIN, GiST, BRIN)；`IF NOT EXISTS`（PG 9.5+） |
| `DropIndexStatement` | ✅ 完整 | `IF EXISTS` |
| `CreateViewStatement` | ✅ 完整 | |
| `DropViewStatement` | ✅ 完整 | |
| `PostgresCreateFunctionDdlStatement` | ✅ 完整 | IMMUTABLE/STABLE/VOLATILE、STRICT、PARALLEL、SECURITY、SET search_path（见[函数特性](#函数特性)） |
| `PostgresCreateTriggerStatement` / `PostgresDropTriggerStatement` | ✅ 完整 | `OR REPLACE`（PG 14+）、`EXECUTE FUNCTION fn(args)`、`DROP … ON … [CASCADE\|RESTRICT]` |
| `PostgresCreatePartitionStatement` | ✅ 完整 | RANGE, LIST, HASH（PG 10+）、`DEFAULT` 子表（PG 11+，见[分区文档](../postgres_specific_features/partition.md#创建-default-分区)） |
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

## 条件化 DDL

PostgreSQL 的 DDL 可事务化，且本后端渲染的每条创建语句都是类型化节点，因此“带守卫的
创建”是该语句自身的限定子句，而不是手写代码块：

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

| 子句 | 渲染拼写 | 最低版本 |
|---|---|---|
| `CreateIndexStatement(if_not_exists=True)` | `CREATE INDEX IF NOT EXISTS … ON …` | PG 9.5+ |
| `DropIndexStatement(if_exists=True)` | `DROP INDEX IF EXISTS …` | 任意 |
| `DropTableStatement(if_exists=True)` | `DROP TABLE IF EXISTS …` | 任意 |
| `DropFunctionStatement(if_exists=True)` | `DROP FUNCTION IF EXISTS …` | 任意 |
| `DropTriggerStatement` / `PostgresDropTriggerStatement(if_exists=True)` | `DROP TRIGGER IF EXISTS … ON …` | 任意 |

`IF NOT EXISTS` 只在该方言自身的探测回答之后渲染（`supports_index_if_not_exists()`，
PG 9.5+）；低于该门槛的方言以 `UnsupportedFeatureError` 指明子句与版本，而不是发出
服务器会拒绝的语句。尚未适配版本的方言照常渲染——门槛需要版本才能比较。

**带守卫的多语句块刻意不支持。** 匿名 `DO $$ … $$` 块里按存在性分支的体，是任意语句
构成的程序化语言程序，本质上仍是换了名字的原始 SQL。守卫应由一个事务里的类型化语句
组成：PostgreSQL 会原子性回滚 DDL，每条语句各自携带 `IF NOT EXISTS` / `IF EXISTS`。

## 函数特性

`CREATE FUNCTION … RETURNS …` 在 `RETURNS` 之后接受一组特性子句。这些特性放在
PostgreSQL 自有的 `PostgresCreateFunctionDdlStatement` 上，而不加宽核心可移植的
`CreateFunctionStatement`：SQL 标准没有易变性（volatility）与并行安全子句，最接近的
其它后端又各有不同词汇，把字段加进核心只会让每个其它后端都必须拒绝它。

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

| 选项 | 渲染拼写 | 可接受取值 |
|---|---|---|
| `volatility` | `IMMUTABLE` / `STABLE` / `VOLATILE` | 同上三个关键字，大小写不限 |
| `null_input` | `STRICT` 或 `CALLED ON NULL INPUT` | `STRICT`、`RETURNS NULL ON NULL INPUT`（别名，渲染为 `STRICT`）、`CALLED ON NULL INPUT` |
| `security` | `SECURITY DEFINER` / `SECURITY INVOKER` | `DEFINER`、`INVOKER`，以及 `SECURITY DEFINER` / `SECURITY INVOKER` 别名 |
| `parallel` | `PARALLEL SAFE` / `PARALLEL RESTRICTED` / `PARALLEL UNSAFE` | 同上三个关键字 |
| `cost` | `COST <数值>` | 数值 |
| `rows` | `ROWS <数值>` | 数值 |
| `search_path` | `SET search_path = "a", "b"` | schema 名序列 |
| `strict` | `STRICT` | `null_input=STRICT` 的旧写法 |

每个值都是构造期就归一化的封闭词汇表，调用方无法把任意词交给渲染器。
`strict=True` 与 `null_input` 同时给出会被拒绝（一个子句一个来源）；
`search_path` 为空、是裸字符串、或某项含逗号/引号/`=` 时同样被拒绝。`"$user"` 会被加上
引号渲染，并保留其特殊含义。

## 触发器生命周期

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

精确拼写：

- `CREATE [ OR REPLACE ] TRIGGER "name" {BEFORE|AFTER|INSTEAD OF} <events> ON "table" [REFERENCING …] [FOR EACH ROW|FOR EACH STATEMENT] [WHEN ( … )] EXECUTE FUNCTION "fn"(<arguments>)`
- `DROP TRIGGER [ IF EXISTS ] "name" ON "table" [ CASCADE | RESTRICT ]`

`OR REPLACE` 需要 PostgreSQL 14+，由 `supports_trigger_or_replace()` 把关；低于该版本
时按名字拒绝。`DROP TRIGGER` 的表在 PostgreSQL 语法中是**必需**的，因此两个 drop 节点
都拒绝“只给触发器名”的写法，而不是渲染出服务器会拒绝的语句。触发器的参数是字面字符串
常量：构造期校验为字符串，渲染期加引号并转义（`it's` → `'it''s'`）。携带语句体的触发器
以 `UnsupportedFeatureError` 拒绝——PostgreSQL 的触发器执行函数。

## DEFAULT 分区

兜底子表的拼写是 `PARTITION OF <父表> DEFAULT`，没有 `FOR VALUES` 子句；
`PostgresCreatePartitionStatement(..., is_default=True)` 表达它，
`create_default_partition(dialect, …)` 把同一节点作为命名表达式暴露。
完整规则与构造期拒绝见[分区文档](../postgres_specific_features/partition.md#创建-default-分区)。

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