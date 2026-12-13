# 命令行：查看方言支持情况

PostgreSQL 后端自带一个 CLI，用于在不写代码的情况下查看"这个方言答什么、与共有词汇差在哪"，
以及在连上服务器之后读取真实的库结构。

```bash
python -m rhosocial.activerecord.backend.impl.postgres --help
```

子命令：`info`、`query`、`introspect`、`status`、`partition`、`named-expression`、
`named-procedure`、`named-procedure-graph`、`named-migration`、`named-connection`。

## `info`：不需要数据库

`info` 只构造方言类，不连接任何服务器：

```bash
python -m rhosocial.activerecord.backend.impl.postgres info
python -m rhosocial.activerecord.backend.impl.postgres info -v
python -m rhosocial.activerecord.backend.impl.postgres info -vv
python -m rhosocial.activerecord.backend.impl.postgres info -o json
```

这是判断"框架认为这个引擎能做什么"的入口。它回答的是**能力面**，不是"服务器此刻有什么"。

既没有连接、也没有 `--version` 时，它构造的是 PostgreSQL 13.0.0 方言，并明确写出来：

```text
PostgreSQL Version: 13.0.0 (default value - no database connection)
```

`--version 16.0.0` 可以在另一个版本下问同一个问题；给出 `--database` 与下文的连接参数，
则让真实服务器决定版本。

### 读输出

末尾会多出一节（下面是默认 13.0.0 方言类的实测结果）：

```text
Capability Groups (support degree):
  158 groups (48 generic, 110 specific); 1342 members:
  468 reuse, 317 override, 557 proprietary; 874 answers differ from the shared vocabulary

  Shared vocabulary (generic layer)
    constraint                           23 members  (23 reuse)  yes=10 no=3
    ddl_table                            38 members  (38 reuse)  yes=9 no=8
    ...
  This backend's own vocabulary (specific layer)
    data_type_formatting                160 members  (160 proprietary)  yes=74 no=6
    introspection                        86 members  (39 override, 47 proprietary)  yes=23 no=2
    ...
```

四个数字是**来由**，不是开关值：

| 词 | 含义 |
|---|---|
| `reuse` | 通用层的实现在生效 |
| `override` | 本后端替换了通用层的 |
| `proprietary` | 通用层从未声明的词汇，本引擎自有 |
| `absent` | 无人声明 |

开关另有一行统计：`yes=… no=…`。若出现 `unresolved=…`，表示那个探针抛了异常——通常是
服务器版本或编译期扩展不足，**不是**"拒绝"。在本后端的离线能力面上，所有组的
`unresolved` 都是 0：依赖扩展的探针会答 `no` 而不是抛异常，方言本身也按默认的
13.0.0 构造。仍然值得留意这一项，因为由失败探针产生的 `no` 说的是探针的状态，不是引擎的状态。

`-v` 会在末尾展开"差异清单"，逐成员列出。PostgreSQL 的清单里有 110 个 `<backend>:`
组、874 个成员，没有 `generic:` 组：这个方言整体复用共有词汇，不改写通用层自己的任何组，
所以差异全部落在通用层从未声明的词汇里。

### `-vv`：诊断视图

`-vv` 会为每个成员追加一行，给出**答案、来由、以及生效声明的类**：

```text
    explain                              13 members  (13 override)  yes=11 no=2
        supports_explain_analyze                 True         override   <- PostgresExplainMixin
        supports_explain_format_traditional      False        override   <- PostgresExplainMixin
        supports_explain_format_tree             False        override   <- PostgresExplainMixin
    dialect                               3 members  (1 override, 2 proprietary)  yes=3 no=0
        supports_database_assigned_integer_column True         proprietary <- PostgresDialect
        supports_table_function                  True         override   <- PostgresDialect
        supports_transactional_ddl               True         proprietary <- PostgresDialect
```

`<-` 右边那一列最值得看：

- 提供者是某个**域 mixin**（上面的 `PostgresExplainMixin`）→ 正常，答案属于它所在的域。
- 提供者是**方言类自身**（上面的 `PostgresDialect`）→ 答案写在了组合骨架上，而那里不是
  能力域。三成员的 `dialect` 组就是这个形状：组存在，但本该拥有这个问题的 mixin 不存在。
- 开关显示 `unresolved(…)` → 依赖服务器状态，不可当作拒绝。

### `-o json`

JSON 里同一个结构位于 `capability_surface` 键下，含 `target`、`dialect_class`、`groups`、
`generic_groups`、`specific_groups`、`differences`、`totals`：

```text
"capability_surface": {
  "target": "postgres",
  "dialect_class": "PostgresDialect",
  "totals": { "groups": 158, "generic_groups": 48, "specific_groups": 110,
              "members": 1342, "reuse": 468, "override": 317,
              "proprietary": 557, "differences": 874 }
}
```

成员的逐项细节**默认不携带**——它按成员重复一个全限定类名，会占掉绝大部分体积；只有
`-vv` 时才带上。JSON 的其余部分是环境报告（`database`、`server`、
`features.extensions`），较早的协议族视图 `capabilities`，以及 `suggestions`。

## `rich` 是可选依赖

装了就渲染成表格与彩色排版；没装则同一命令输出 JSON。两者都是正常结果，不是降级错误：

```bash
pip install rich          # 想要表格
```

程序化调用时不要依赖输出格式，用 `-o json` 明确请求。

## 连上服务器之后：`status` 与 `introspect`

`info` 说的是**方言类**的答案；要判断**这台服务器**的真实情况，需要先连接。

### `status`：服务器此刻的配置与状态

```bash
python -m rhosocial.activerecord.backend.impl.postgres status all \
  --host 127.0.0.1 --port 5432 --database app --user postgres --password secret
```

必须给出 `--database`（或 `--named-connection`）。位置参数 `type` 可以是 `all`（默认）、
`config`、`performance`、`connections`、`storage`、`databases`、`users`；`-o json` 会把
整份报告序列化。

在一台 PostgreSQL 18.7 服务器上，`status all -o json` 返回 `server_version`、
`server_vendor`、`session`（`user`、`database`、`schema`、`host`、`ssl_enabled`、
`ssl_cipher`）、`configuration`（读自 `pg_settings`）、`performance`、`connections`、
`storage`、`databases`、`users`，以及 PostgreSQL 特有的 `extensions`、`wal`、
`replication`、`archive`、`security`。这些是活值，与 `info` 的静态答案互补。

### `introspect`：库结构

```bash
python -m rhosocial.activerecord.backend.impl.postgres introspect tables -o json
python -m rhosocial.activerecord.backend.impl.postgres introspect columns orders -o json
python -m rhosocial.activerecord.backend.impl.postgres introspect indexes orders -o json
python -m rhosocial.activerecord.backend.impl.postgres introspect foreign-keys orders -o json
```

这一步读的是 catalogue：真实存在哪些表、列、索引、约束、视图、例程、扩展、物化视图、
序列、分区、类型、运算符与运算符族。它与能力面是两个不同的问题——能力面说"我能渲染
什么语句"，内省说"库里实际有什么"。

完整的类型列表是 `tables`、`views`、`columns`、`indexes`、`foreign-keys`、`triggers`、
`database`、`extensions`、`materialized-views`、`sequences`、`partitions`、`routines`、
`types`、`operators`、`operator-classes`、`operator-families`、`table-storage`、
`unused-indexes`、`table-stats`、`runtime`、`index-stats`、`dependencies`、
`column-profiles`、`value-samples`、`join-coverage`。`NAME` 对按表提问的族（`columns`、
`indexes`、`foreign-keys`、`table-storage`、`column-profiles`、`partitions`）是必填的；
对可顺带回答单个对象的目录族（`views`、`triggers`、`extensions`、`materialized-views`、
`sequences`、`routines`、`types` 等）可选；对 `tables`、`database` 和几个计数列表则是
禁止的。`--include-system` 会放宽列表范围；`--column`、`--right-table`、
`--right-column` 提供 `value-samples` 与 `join-coverage` 额外需要的名字。

一行列信息与一行索引信息（节选前几个字段）大致是这样：

```text
{ "name": "status", "table_name": "orders", "schema": "public",
  "ordinal_position": 2, "data_type": "text", "nullable": "NOT_NULL",
  "default_value": null, "is_primary_key": false, "is_unique": false,
  "is_auto_increment": false, ... }
{ "name": "orders_status_idx", "table_name": "orders", "schema": "public",
  "is_unique": false, "is_primary": false, "index_type": "BTREE",
  "columns": [ { "name": "status", "ordinal_position": 1,
                 "is_descending": false, "is_nulls_first": null } ], ... }
```

DDL 提取刻意不提供：`supports_ddl_extraction` 对任何 PostgreSQL 服务器都答 `False`，
所以 `ddl` 类型会宣传一个这个后端永远答不了的问题。

### 版本会改变答案

后端连上服务器后会执行 `introspect_and_adapt()`，把服务器的真实版本写回方言。此后
`supports_*()` 的回答才反映**这台服务器**，而不是类上的默认值。所以同一个后端：

- 在裸 `info` 里答的是"类能做什么"（默认 13.0.0 下的保守答案）；
- 在连接并适配之后，同一个问题的答案可能不同。

CLI 在拿到数据库时会把两步都做完：带 `--database` 的 `info`、`status`、`introspect`
都会先连接再适配。要判断一个版本相关或扩展相关的特性到底能不能用，正确顺序是：
连接、适配、再问。

最清楚的例子是扩展。离线时 `pgroonga` 组答 `yes=0 no=10`；把同一个 `info` 连到安装了
`pgroonga` 的服务器上，同一组答 `yes=10 no=0`，同时 `features.extensions` 报出已安装
版本。这就是依赖服务器的探针在服务器变得可知之后的行为。

未连接时读到 `unresolved(…)` 的探针属于同一种情况，只是抛出异常而不是先答 `no`：
连上之后，原因（服务器版本或已安装扩展）已经可知，答案会变成明确的 `True` 或 `False`。
`no` 与 `unresolved` 都不是方言的拒绝。

## `partition`：维护计划与退出码

partition 组提供共有的 `status`、`list`、`plan`、`apply` 四个动词，以及 PostgreSQL
独有的 `add-default`（创建 DEFAULT 子分区）与 `tree`（递归读取分区树）：

```bash
python -m rhosocial.activerecord.backend.impl.postgres partition status
python -m rhosocial.activerecord.backend.impl.postgres partition status --table orders
python -m rhosocial.activerecord.backend.impl.postgres partition list --table orders
python -m rhosocial.activerecord.backend.impl.postgres partition tree --table orders --no-stats
python -m rhosocial.activerecord.backend.impl.postgres partition plan --table orders --op build --key created_at
python -m rhosocial.activerecord.backend.impl.postgres partition plan --table orders --op table_drop
python -m rhosocial.activerecord.backend.impl.postgres partition apply --table orders --op table_drop --yes
```

`status` 打印操作矩阵：每个操作的能力探针、探针取值，以及方言是否实现对应的建议协议
（`implemented` / `absent`）。`build` 是建表时的分区子句，`table_drop` 是整表删除。
`plan` 只渲染建议、不执行；`apply` 仅在带 `--yes` 时执行 valued 链。

退出码由所有后端共用：

| 退出码 | 含义 |
|--------|------|
| `0` | 有动作：valued 建议，或成功的列表/状态输出 |
| `1` | 拒绝：后端对该请求没有机制；`alternatives` 给出可改用的方向 |
| `2` | 无动作：satisfied 的空操作（例如 retention 没有可淘汰的分区） |
| `3` | 结构上不存在：后端未实现该操作的建议协议 |
| `4` | 用法错误：缺少参数、未知策略，或 `apply` 未带 `--yes` |
| `5` | 执行失败：已应用的链中有语句抛错 |

当能力探针为 `False`、但建议仍为 valued 时，会打印等价支持提示
（`this backend has no direct statement for the operation; the chain uses an equivalent mechanism`）。
`build` 与 `table_drop` 没有自己的探针，因此该提示永不适用于它们；被拒绝时会改为打印 alternatives。

## 与代码里调用同一份实现

CLI 与程序用的是同一套内核：

```python
from rhosocial.activerecord.backend.dialect import describe_dialect
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect

surface = describe_dialect(PostgresDialect())                               # 摘要
detailed = describe_dialect(PostgresDialect(), include_member_detail=True)  # 诊断视图
```

`describe_dialect` 只需要方言类，不需要连接——这与 `info` 离线可用的原因是同一个。

## 相关文档

- **[CLI 用法](cli/README.md)** —— 命令行界面的安装、调用与各子命令
- **[方言](postgres_specific_features/dialect.md)** —— PostgreSQL 方言自身的实现与差异
- **[内省](postgres_specific_features/introspection.md)** —— 后端提供的内省能力
- **[通用层与具体层](https://github.com/Rhosocial/python-activerecord/blob/main/docs/zh_CN/backend/capability-surface.md)** ——
  能力组、来由状态与组合策略
