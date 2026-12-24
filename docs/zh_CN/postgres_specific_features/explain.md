# EXPLAIN 支持

## 概述

PostgreSQL 后端提供对 `EXPLAIN` 语句的完整支持，可用于分析查询性能并查看执行计划。该功能通过统一的 API 与 ActiveRecord 查询构建器集成，同时暴露 PostgreSQL 特有的行为。

主要能力：
- 基础 `EXPLAIN`，用于查看执行计划
- `EXPLAIN ANALYZE`，返回实际运行时统计数据（所有现代版本均支持）
- 多种输出格式：`TEXT`、`XML`、`JSON`、`YAML`
- PostgreSQL 括号式选项语法（`EXPLAIN (ANALYZE, FORMAT JSON)`）
- 结构化结果解析，通过 `PostgresExplainResult` 访问
- 按计划**节点**（而非计划文本）进行索引使用分析
- 同步与异步双模式支持

## 基本用法

查询构建器与后端提供两个不同的入口：

- `Model.query().explain(...).aggregate()` 返回服务器产生的原始计划行
  （字典列表）。`explain()` 启用后不能以 `.all()`、`.one()` 结束——它们返回
  模型实例，会抛出 `ExplainOnModelQueryError`。
- `backend.explain(expression, options)` 执行计划并返回带分析辅助方法的
  类型化 `PostgresExplainResult`。

```python
from rhosocial.activerecord.backend.expression.statements import (
    ExplainFormat,
    ExplainOptions,
)

# 查询构建器：原始计划行，由后端方言自行解释
plan_rows = User.query().where(User.c.email == "alice@example.com").explain().aggregate()

# 后端 API：同一查询的类型化结果
query = User.query().where(User.c.email == "alice@example.com")
result = backend.explain(
    query.to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.TEXT),
)

# 查看生成的 SQL 前缀与执行耗时（秒）
print(result.sql)       # EXPLAIN (ANALYZE, FORMAT TEXT) SELECT ...
print(result.duration)
```

> `FORMAT JSON` 是 PostgreSQL 推荐的格式，调用方未指定格式时 `explain()` 会解析为
> JSON。因此查询构建器返回的是 JSON 文档单元；需要类型化计划树时请使用后端 API。

### 读取结果行

`FORMAT TEXT`（后端 API 的默认，以及显式指定
`ExplainOptions(format=ExplainFormat.TEXT)` 时）每个计划行返回一行：

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(format=ExplainFormat.TEXT),
)

for row in result.rows:
    print(row.line)
```

每行是一个 `PostgresExplainPlanLine`，只有一个字段：

| 字段 | 类型 | 说明 |
|---|---|---|
| `line` | `str` | 一行计划文本（如 `"Seq Scan on users  (cost=0.00..8.27 rows=1 width=...)"`） |

PostgreSQL 将每个计划节点以缩进文本行的形式写入 `"QUERY PLAN"` 列。子节点缩进更深并带有 `->` 标记；`Filter:`、`Heap Fetches:` 等属性行位于其所描述的节点之后。

### 读取解析后的计划（JSON）

`FORMAT JSON` 返回一行，其单元是一个文档。后端将其解析为
`PostgresExplainPlanNode` 树，并通过 `result.plan` 暴露根节点：

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.JSON),
)

root = result.plan
print(root.node_type)          # "Seq Scan"、"Index Only Scan" 等
print(root.index_name)         # 使用的索引（如有）
print(root.relation_name)      # 被扫描的关系（如有）
print(root.heap_fetches)       # 节点级计数器（执行 ANALYZE 时才有）
for child in root.plans:
    print(child.node_type)
```

模型声明了 `node_type`（`"Node Type"`）、`index_name`（`"Index Name"`）、
`relation_name`（`"Relation Name"`）、`alias`（`"Alias"`）、
`heap_fetches`（`"Heap Fetches"`）与 `plans`（`"Plans"`，递归）。服务器输出的
其余键（代价、缓冲区计数、耗时）作为额外字段保留在节点上，分析逻辑从不使用它们。

JSON 计划中 `result.rows` 为空（不会凭空生成文本行），`result.plan` 持有计划树，
`result.raw_rows` 仍是服务器返回的原始行。

## 输出格式

PostgreSQL 支持四种输出格式，所有现代服务器版本均可使用：

### TEXT 格式

计划行按行拆分，并按节点标签分析。这是分析逻辑直接读取的格式。

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(format=ExplainFormat.TEXT),
)
# 生成: EXPLAIN (FORMAT TEXT) SELECT ...
```

### JSON 格式

文档被解析为 `PostgresExplainPlanNode` 并从计划树分析。这是方言推荐的格式。

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(format=ExplainFormat.JSON),
)
# 生成: EXPLAIN (FORMAT JSON) SELECT ...
```

### XML 与 YAML 格式

后端将这些单元按文本行保留，**不**对其建模。其分析结论为 `unknown`，
因为这类文档是节点行分类器不读取的文本。需要 `analyze_index_usage()` 时请使用
`TEXT` 或 `JSON`。

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(format=ExplainFormat.XML),
)
# 生成: EXPLAIN (FORMAT XML) SELECT ...
```

## EXPLAIN ANALYZE

`EXPLAIN ANALYZE` 会实际执行查询，并在代价估算的基础上同时返回真实的运行时统计数据，可用于对比预估行数与实际行数及耗时。

```python
# 基础 ANALYZE
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(analyze=True),
)
# 生成: EXPLAIN (ANALYZE) SELECT ...

# 带 JSON 格式的 ANALYZE
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.JSON),
)
# 生成: EXPLAIN (ANALYZE, FORMAT JSON) SELECT ...

# 带 YAML 格式的 ANALYZE
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.YAML),
)
# 生成: EXPLAIN (ANALYZE, FORMAT YAML) SELECT ...
```

`ANALYZE` 也是让覆盖结论可被证明的关键：没有它，计划不携带 `Heap Fetches`
计数器，`result.heap_fetches` 为 `None`，可见性映射未经验证。

**重要说明：**
- `EXPLAIN ANALYZE` **会真正执行查询**。在生产环境中对写操作使用时请谨慎评估副作用。
- 所有现代 PostgreSQL 版本均支持，在支持的版本范围内无最低版本限制。

## 生成的 SQL 语法

PostgreSQL 使用括号式选项语法，与 MySQL 的平铺式语法不同：

```
EXPLAIN [ ( option [, ...] ) ] 语句
```

多个选项在括号内以逗号分隔：

```python
# 无选项
# → EXPLAIN SELECT ...

# 仅 analyze=True
# → EXPLAIN (ANALYZE) SELECT ...

# 仅指定 format
# → EXPLAIN (FORMAT JSON) SELECT ...

# 同时指定两者
# → EXPLAIN (ANALYZE, FORMAT JSON) SELECT ...
```

`ANALYZE` 选项始终在选项列表中排在 `FORMAT` 之前。

## 索引使用分析

`PostgresExplainResult` 对计划的各个关系访问进行分类。它**不**在拼接后的计划文本中
搜索关键词：只有以已知节点标签开头的行才是节点，只有节点才会产生访问。

```python
result = backend.explain(
    User.query().where(User.c.email == "alice@example.com").to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.TEXT),
)

usage = result.analyze_index_usage()
print(usage)  # IndexUsage.FULL_SCAN | INDEX_WITH_LOOKUP | COVERING_INDEX | UNKNOWN
print(result.heap_fetches)  # 汇总的 "Heap Fetches" 计数，未执行 ANALYZE 时为 None

# 便捷属性（各自委托给上面的枚举成员）
if result.is_full_scan:
    print("警告：检测到顺序扫描")

if result.is_covering_index:
    print("最优：每个索引访问都覆盖其关系")

if result.is_index_used:
    print("索引已被使用")
```

`analyze_index_usage()` 返回 `IndexUsage` 成员（来自共享词汇表
`rhosocial.activerecord.backend.explain`）。它是 `str` 枚举，因此
`usage == "covering_index"` 依然成立。

### 关系访问规则

每个节点至多产生一个关系访问：

| 节点标签 | 关系访问 |
|---|---|
| `Seq Scan`、`Parallel Seq Scan` | 全表扫描 |
| `Index Scan`、`Index Scan Backward`、`Parallel Index Scan` | 需要回表的索引访问 |
| `Bitmap Heap Scan` 及其 `Bitmap Index Scan` 子节点（若显示） | 一次需要回表的索引访问（两个节点合并为一次访问） |
| 上方没有 `Bitmap Heap Scan` 的 `Bitmap Index Scan` | 需要回表的索引访问（位图本身不返回元组） |
| `Index Only Scan`、`Parallel Index Only Scan` | 覆盖访问；若其 `Heap Fetches` 计数大于零，则实际回表，按回表访问计 |
| `Tid Scan`、`Sample Scan`、`Foreign Scan`、`Custom Scan` | 计划无法分类的关系访问 |
| `CTE Scan`、`Subquery Scan`、`Values Scan`、`Function Scan` 等包装节点 | 自身不产生访问，由子节点承载真实访问 |
| 连接、排序、聚合、`Gather`、`Result` 等 | 自身不产生访问 |

属性行（`Filter:`、`Index Cond:`、`Recheck Cond:`、`Rows Removed by Filter:`、
`Heap Fetches:`、`Sort Key:`、`Group Key:`、`Buffers:`、`Planning Time:`、
`Execution Time:`、`Output:`、`Presorted Key:`、`Workers Planned:`、
`Workers Launched:`、`Actual Rows:` 以及所有键不是节点标签的 `Key: value` 行）
属于细节，永远不会被当作节点。`Filter: (note = 'index scan'::text)` 这类过滤
字面量，或名为 `index_only_scan` 的列，都不影响结论。

### 结论优先级

结论是**按计划**给出的，由所有关系访问汇总，并遵循固定优先级：

| 条件 | `analyze_index_usage()` 返回值 |
|---|---|
| 存在任意全表扫描 | `full_scan` |
| 否则存在任意需要回表的访问（包括 `Heap Fetches` 大于零的 `Index Only Scan`） | `index_with_lookup` |
| 否则存在无法分类的关系访问（`Foreign Scan`、`Tid Scan` 等） | `unknown` |
| 否则只有覆盖访问 | `covering_index` |
| 否则（完全没有关系访问，包括空计划） | `unknown` |

需要了解的推论：

- **混合**计划会按优先级排序，而不是报 `unknown`：`Seq Scan` 与
  `Index Only Scan` 连接得到 `full_scan`，因为有一个关系被完整扫描。
- 覆盖结论覆盖**整个计划**：覆盖侧与回表侧连接得到 `index_with_lookup`，
  `is_covering_index` 为 `False`。
- **存在 ANALYZE 计数器时，覆盖必须没有回表。** `EXPLAIN (ANALYZE)` 下
  `Index Only Scan  ... Heap Fetches: 999` 是 `index_with_lookup`；只有
  `Heap Fetches: 0` 支持 `covering_index`。多个 index-only scan 的计数器取
  **求和**（每个节点的计数器是它自己的回表元组数），因此一个可见性映射陈旧的节点
  就会把整个计划降级。
- **未执行 ANALYZE**（无 `Heap Fetches`）时，计划形状仍是覆盖的，结论为
  `covering_index`，但可见性映射未经验证。`result.heap_fetches is None`
  正是这一点的暴露方式。

## 异步 API

异步后端提供相同接口，在终止方法处使用 `await`：

```python
async def analyze_queries():
    # 查询构建器：原始计划行
    plan_rows = await User.query().explain().aggregate()

    # 后端 API：类型化结果
    result = await async_backend.explain(
        User.query().to_query_expression(),
        ExplainOptions(analyze=True, format=ExplainFormat.TEXT),
    )

    print(result.analyze_index_usage())
    print(result.heap_fetches)
```

同步与异步共用一个解析方法（`PostgresBackendMixin._parse_explain_result`），
因此 TEXT 与 JSON 答案的解释完全一致；两者不会互相调用。

## 运行时检查格式支持

使用 `dialect` 方法在调用前检查选项可用性：

```python
dialect = backend.dialect

# 检查 ANALYZE 支持（PostgreSQL 始终为 True）
if dialect.supports_explain_analyze():
    result = backend.explain(
        User.query().to_query_expression(),
        ExplainOptions(analyze=True),
    )

# 检查特定格式（四种格式始终支持）
if dialect.supports_explain_format_json():
    result = backend.explain(
        User.query().to_query_expression(),
        ExplainOptions(format=ExplainFormat.JSON),
    )
```

## 与复杂查询组合使用

查询构建器会把完整链路带入计划；`.aggregate()` 返回原始行，后端 API 则包裹任意表达式：

```python
# JOIN 查询
plan_rows = (
    User.query()
    .join(Order, User.c.id == Order.c.user_id)
    .where(User.c.status == "active")
    .explain(format=ExplainFormat.JSON)
    .aggregate()
)

# GROUP BY / 聚合
plan_rows = (
    Order.query()
    .group_by(Order.c.user_id)
    .explain(analyze=True)
    .count(Order.c.id)
)

# 子查询
result = backend.explain(
    User.query()
    .where(User.c.id.in_(Order.query().select(Order.c.user_id)))
    .to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.TEXT),
)
```

## 与 MySQL EXPLAIN 的对比

两个后端共享相同的查询构建器 API，但在 SQL 语法和结果结构上存在差异：

| 特性 | PostgreSQL | MySQL |
|---|---|---|
| SQL 语法 | `EXPLAIN (ANALYZE, FORMAT JSON)` | `EXPLAIN ANALYZE FORMAT=JSON` |
| 选项分隔符 | 括号内逗号分隔 | 空格分隔，无括号 |
| 支持的格式 | TEXT、XML、JSON、YAML | TEXT、JSON（5.6.5+）、TREE（8.0.16+） |
| ANALYZE 支持 | 所有现代版本 | 8.0.18+ |
| 结果行 | TEXT 为 `PostgresExplainPlanLine`（1 个字段）；JSON 为 `plan`（`PostgresExplainPlanNode`） | `MySQLExplainRow`（12 个字段） |
| 覆盖标志 | 无回表的 `Index Only Scan`（`Heap Fetches: 0`，或无 ANALYZE 计数器） | `extra` 列含 `"Using index"` |

## 版本兼容性

| 功能 | 最低 PostgreSQL 版本 |
|---|---|
| 基础 `EXPLAIN` | 所有支持版本 |
| `EXPLAIN FORMAT=TEXT/XML/JSON/YAML` | 所有支持版本 |
| `EXPLAIN ANALYZE` | 所有支持版本 |
| `EXPLAIN (ANALYZE, FORMAT JSON)` | 所有支持版本 |

PostgreSQL 后端面向 PostgreSQL 9.6 及更高版本；本文档描述的所有 EXPLAIN 功能在 9.6+ 均可使用。

## API 参考

### PostgreSQL 使用的 `ExplainOptions` 字段

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `analyze` | `bool` | `False` | 生成 `ANALYZE` 选项 |
| `format` | `Optional[ExplainFormat]` | `None` | 输出格式（`TEXT`/`XML`/`JSON`/`YAML`） |

其他 `ExplainOptions` 字段（如 `verbose`、`buffers`、`timing`、`settings`）会被接受，但当前 PostgreSQL 方言实现尚未将其写入生成的 SQL。

### `PostgresExplainResult` 方法

| 方法 / 属性 | 说明 |
|---|---|
| `rows` | `List[PostgresExplainPlanLine]`——TEXT 计划行；JSON 时为空 |
| `plan` | `Optional[PostgresExplainPlanNode]`——解析后的 JSON 计划根；TEXT/XML/YAML 为 `None` |
| `heap_fetches` | `Optional[int]`——汇总的 `Heap Fetches` 计数；计划未携带 ANALYZE 计数器时为 `None` |
| `sql` | 被 EXPLAIN 的完整 SQL 字符串 |
| `duration` | 查询执行耗时（秒） |
| `raw_rows` | psycopg 返回的原始行数据（包含 `"QUERY PLAN"` 键的字典列表） |
| `analyze_index_usage()` | 返回 `IndexUsage` 成员：`FULL_SCAN`、`INDEX_WITH_LOOKUP`、`COVERING_INDEX` 或 `UNKNOWN` |
| `access_summary()` | 结论背后的按计划 `PostgresPlanAccessSummary`（各类访问的计数） |
| `is_full_scan` | 计划包含全表扫描时为 `True` |
| `is_index_used` | 计划使用了索引（覆盖或回表）时为 `True` |
| `is_covering_index` | 每个索引访问都覆盖其关系时为 `True` |

### `PostgresDialect` 方法

| 方法 | 返回值 | 说明 |
|---|---|---|
| `supports_explain_analyze()` | `bool` | PostgreSQL 始终为 `True` |
| `supports_explain_format_text()`、`_json()`、`_xml()`、`_yaml()` | `bool` | 均为 `True`；`supports_explain_format_tree()` 与 `_traditional()` 为 `False` |
| `supports_explain_verbose()`、`_costs()`、`_buffers()`、`_timing()`、`_settings()`、`_wal()` | `bool` | PostgreSQL 始终为 `True` |
| `format_explain_statement(expr)` | `str` | 构建 `EXPLAIN [(ANALYZE, FORMAT X)]` 前缀 |

## 最佳实践

- **需要计划树时用 JSON 做程序化分析。** 后端会将其解析为 `PostgresExplainPlanNode`；`TEXT` 适合人工阅读。两者使用同一套分析规则。
- **相信覆盖结论前先执行 `EXPLAIN ANALYZE`。** 没有计数器时可见性映射未经验证；`heap_fetches is None` 就是这一提示，而陈旧的映射会让"index only"计划在运行时回表。
- **`EXPLAIN ANALYZE` 仅用于开发阶段。** 该语句会真正执行查询，仅在需要实际行数和耗时数据时使用。
- **结合索引分析。** 在集成测试中使用 `result.is_full_scan` 作为快速冒烟测试，及时发现意外的顺序扫描；把 `unknown` 视为"计划未给出答案"，而不是失败。

💡 *AI 提示词：说明如何在 rhosocial-activerecord 中使用 PostgreSQL 的 EXPLAIN ANALYZE FORMAT JSON 诊断慢查询。*
