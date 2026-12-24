# PostgreSQL 分区

PostgreSQL 自 10 版本起支持声明式分区，11+ 版本功能显著增强。

## 分区策略

| 策略 | 说明 | 最低版本 |
|------|------|---------|
| RANGE | 范围分区 | PG 10 |
| LIST | 列表分区 | PG 10 |
| HASH | 哈希分区 | PG 11 |

## 创建分区表

```python
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresCreatePartitionStatement, PostgresPartitionValue,
)

# 创建子分区
partition = PostgresCreatePartitionStatement(
    dialect,
    parent_table="orders",
    partition_name="orders_2024_q1",
    partition_type="RANGE",
    partition_values={"from": "2024-01-01", "to": "2024-04-01"},
)
# sql: 'CREATE TABLE "orders_2024_q1" PARTITION OF "orders" FOR VALUES FROM ('2024-01-01') TO ('2024-04-01')'
```

## 多级（子）分区

PostgreSQL 允许一个分区继续分区，且 HASH 父表的每个一级分支可以各自选择
二级策略。把策略子句（如 `PartitionByRangeClause`）传给
`PostgresCreatePartitionStatement`，渲染顺序为 `FOR VALUES` → `PARTITION BY`。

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

PostgreSQL 没有 `SUBPARTITION BY` 关键字：嵌套声明就是子分区自己语句上的
`PARTITION BY` 子句，这也正是 `supports_subpartitioning()` 回答 True 的含义。
建议层把该意图承载为请求上带类型的 `PartitionSubpartition`（`strategy`、
`keys`、`count`、`definitions`），`suggest_partition_add` 将其渲染为子分区的
嵌套子句：

```python
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.suggestion import (
    PartitionAddRequest, PartitionBuildRequest, PartitionStrategy, PartitionSubpartition,
)

# 父表声明就是 build 答案的全部：嵌套子句挂不上父表，build 只报告它在哪里表达。
build = dialect.suggest_partition_build(
    PartitionBuildRequest(
        strategy=PartitionStrategy.HASH, keys=("tenant_bucket",),
        subpartition=PartitionSubpartition(strategy=PartitionStrategy.RANGE,
                                           keys=("created_at",)),
    )
)

# 每个一级子分区在创建时即带上二级分区：add 请求用 subpartition 声明承载嵌套分区。
add = dialect.suggest_partition_add(
    PartitionAddRequest(
        strategy=PartitionStrategy.HASH,
        table=Table(dialect, "logs"), definitions=specs,
        subpartition=PartitionSubpartition(strategy=PartitionStrategy.RANGE,
                                           keys=("created_at",)),
    )
)
```

当请求的二级策略不在 RANGE/LIST/HASH 之内，或声明未携带任何键时，不会伪造
子句：答案是显式拒绝（`status=refused`、`state=absent`），其 `property_reports`
说明缺少什么，`alternatives` 是调用方可改问的 `PartitionOperation` 成员。

父表主键必须包含**每一级**的分区键。若一级按 `tenant_bucket` HASH、二级按
`created_at` RANGE，父表主键应为 `(id, tenant_bucket, created_at)`；当继承的
唯一键缺少 `created_at` 时，PostgreSQL 会拒绝“本身又分区”的一级子表。

## 创建 DEFAULT 分区

DEFAULT 分区是兜底子表：其余分区都不接收的行由它接住。PostgreSQL 的拼写是
`PARTITION OF <父表> DEFAULT`，**没有** `FOR VALUES` 子句
（`sql-createtable.html` 的“Creating a Default Partition”）。它只存在于 RANGE 与
LIST 父表下——HASH 父表不能有 DEFAULT 分区——并且需要 PostgreSQL 11+。

```python
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresCreatePartitionStatement,
)
from rhosocial.activerecord.backend.impl.postgres.named_expressions.partition import (
    create_default_partition,
)

# 渲染结果: CREATE TABLE "orders_default" PARTITION OF "orders" DEFAULT
default_partition = PostgresCreatePartitionStatement(
    dialect, parent_table="orders", partition_name="orders_default",
    partition_type="LIST",      # 父表策略：RANGE 或 LIST
    is_default=True,            # 不给 partition_values，也就没有 FOR VALUES
)

# 命名表达式形式（CLI 通过 create_default_partition 解析）
expr = create_default_partition(dialect, "documents", partition_type="RANGE")
```

* `is_default=True` 是类型化写法；`partition_values={"default": True}` 是旧写法，
  渲染出同一句 SQL。两者同时给出在构造期即被拒绝；`is_default=True` 与
  `FOR VALUES` 边界同时给出、HASH 父表、以及非 bool 的旗标同样在构造期拒绝。
* 命名表达式模块还提供 `create_next_monthly_partition`、
  `create_range_partition_for_month`、`create_range_partition_for_quarter` 与
  `create_range_partitions_for_interval`；DEFAULT 子表走同一条路径解析，调用方无需
  把语句写死为 SQL 文本。
* 若方言版本低于 PostgreSQL 11，该子句以 `UnsupportedFeatureError` 指明版本，
  而不是照常渲染。

## 分区计划、建议与内省

`PostgresPartitionPlan` 只把树描述为数据（父表、分区键、策略、命名），不写死具体
分区名。边界与标签由计划语法（`partition/plan.py` 与 `partition/bounds.py`）推导。
后端不再有分区维护执行器：所有操作的“怎么做”由 `PostgresDialect` 上的后端建议
协议提供，SQL 拼写由 DDL 表达式类负责；线上树状态由内省层提供。计划不绑定任何
业务表名或保留策略，这些仍由应用决定。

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

specs = tuple(plan.iter_specs())                   # 推导出的分支/叶子 spec

# 每个建议接收其操作对应的请求类：策略是词表成员（PartitionStrategy），
# 计划字段填充请求的 keys / table / definitions。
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

* `iter_specs()` 把树展开为具体 spec；每个 spec 携带渲染 DDL 所需的父表、
  方法、边界与层级。
* `suggest_partition_build` / `suggest_partition_add` / `suggest_partition_drop`
  及其它建议协议返回 DDL 表达式节点，按普通后端表达式的方式执行即可。
* `backend.introspector.get_partition_state("logs")`（内省）从 `pg_inherits` /
  `pg_class` 读取父表及其子分区，返回一个 `PartitionState`：父表的 `scheme`
  与分区键列，以及每个子分区一个 `PartitionBound`，其 `lower`/`upper`（RANGE）、
  `values`（LIST）、`modulus`/`remainder`（HASH）与 `is_default`（DEFAULT）
  承载结构化事实；服务器原始的 bound 拼写保留在 `state.raw["partitions"]` 的
  `{name, text}` 行中。
* 单层计划（只给 `policy=RangePolicy(...)`、不给 `branches`）生成按月日志表
  所需的扁平形态。


## CREATE TABLE / DROP TABLE 计划

表生命周期建议返回的是有序计划，而不仅是扁平的语句列表：

```python
from rhosocial.activerecord.backend.suggestion import CreateTableRequest

answer = dialect.suggest_create_table(CreateTableRequest(table=Table(dialect, "orders")))
answer.step_roles        # 按执行顺序排列的 TableStepRole
answer.step_statements   # 仅包含已携带 SQL 的步骤
answer.failure_policy    # PostgreSQL 上为 FailurePolicy.ATOMIC
```

每个 `TableStep` 带有一个角色，并在答案已知时携带对应语句：

| 角色 | PostgreSQL 含义 |
|------|-----------------|
| `GENERATED_KEY_OBJECT` | 生成键在建表*之前*需要的序列（答案已命名时为 `CREATE SEQUENCE`，否则是占位步骤，由调用方命名） |
| `TABLE` | 父表声明；该步骤不带语句，CREATE/DROP TABLE 语句由派生层构建 |
| `PARTITION_CHILD` | 携带的分区计划中每个分区一条 `CREATE TABLE ... PARTITION OF ...`——PostgreSQL 的分区本身就是一张表 |
| `INDEX` / `COMMENT` | 独立语句，仅在布局为 split 时出现 |
| `CONSTRAINT` | 外键，推迟到最后一步，因为两张表都必须先存在 |
| `SEQUENCE` | 在表*之后*删除的序列 |

创建顺序为 `generated_key_object -> table -> partition_child... -> index ->
comment -> constraint`；删除计划是其逆序：
`dependent_constraint -> table -> sequence`。

PostgreSQL 的 `transactional_ddl` 为 `True`，因此链报告 `FailurePolicy.ATOMIC`，
不带任何 advisory。advisory 词汇（`NON_TRANSACTIONAL_CHAIN`、
`EXTERNAL_INTERFERENCE`、`NO_SUCCESS_GUARANTEE`）面向 DDL 无法加入事务的后端；
advisory 永远不会把答案变成拒绝。

对于 DROP TABLE，`sequence_dispositions` 按序列名报告引擎的答案：
列所拥有的序列为 `dropped_with_table`（PostgreSQL 的 `OWNED BY` 会随表删除），
属主在别处为 `external_owner`，未实现属主语义时为 `kept`。只有外部序列才会
生成显式的 `DROP SEQUENCE` 步骤。

拒绝时答案保持 `status=refused` / `state=absent`，并报告 `alternatives` 与
`reason`，而不是静默替换——例如 PostgreSQL 无法表达的生成键偏好仍会给出
SERIAL 或 IDENTITY 作为替代。

## 分区管理

PostgreSQL 不支持 `ATTACH PARTITION CONCURRENTLY`。PostgreSQL 14+ 支持
`DETACH PARTITION CONCURRENTLY`，并可使用 `FINALIZE` 完成待处理的分离。

### ATTACH / DETACH PARTITION

```python
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.partition import (
    PostgresAttachPartitionStatement, PostgresDetachPartitionStatement,
)

# 附加分区
attach = PostgresAttachPartitionStatement(
    dialect, parent_table="orders", partition_name="orders_new",
    partition_type="RANGE",
    partition_values={"from": "2024-07-01", "to": "2024-10-01"},
)
# sql: 'ALTER TABLE "orders" ATTACH PARTITION "orders_new" FOR VALUES FROM ('2024-07-01') TO ('2024-10-01')'

# 分离分区（PG 14+ 支持 CONCURRENTLY）
detach = PostgresDetachPartitionStatement(
    dialect, parent_table="orders", partition_name="orders_old",
    concurrently=True,
)
# sql: 'ALTER TABLE "orders" DETACH PARTITION "orders_old" CONCURRENTLY'
```

### 方言检查

```python
if dialect.supports_default_partition():
    # PG 11+: DEFAULT 分区

if dialect.supports_concurrent_detach():
    # PG 14+: 非阻塞分区分离

if dialect.supports_partition_key_update():
    # PG 11+: 键更新时自动行移动
```

## pg_partman 扩展

pg_partman 是 PostgreSQL 分区管理扩展，支持自动创建和维护分区。

### 安装

```sql
CREATE EXTENSION pg_partman;
```

### 创建分区父表

```python
from rhosocial.activerecord.backend.impl.postgres.functions.pg_partman import create_parent

# 创建按月分区的父表
expr = create_parent(
    dialect,
    parent_table="public.orders",
    control="created_at",
    interval="1 month",
    partition_type="range",
    premake=3,  # 提前创建 3 个分区
)
# 生成: SELECT partman.create_parent('public.orders', 'created_at', '1 month', 'range', p_premake := 3)
```

### 运行维护

```python
from rhosocial.activerecord.backend.impl.postgres.functions.pg_partman import run_maintenance

expr = run_maintenance(dialect, parent_table="public.orders")
# 生成: SELECT partman.run_maintenance('public.orders')
```

### 分区快照创建辅助

```python
from rhosocial.activerecord.backend.impl.postgres.named_expressions.partition import (
    create_next_monthly_partition, create_range_partition_for_month,
    create_range_partitions_for_interval,
)

# 创建下个月分区
partition_expr = create_next_monthly_partition(dialect, "orders")

# 创建指定月份分区
partition_expr = create_range_partition_for_month(dialect, "orders", 2024, 10)

# 批量创建时间范围内的分区
for expr in create_range_partitions_for_interval(dialect, "orders", "2024-01-01", "2025-01-01", "1 month"):
    # 执行每个 CREATE TABLE partition OF ...
    pass
```
