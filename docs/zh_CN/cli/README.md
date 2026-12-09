# 命令行界面

## 概述

PostgreSQL 后端自带一个命令行界面，让你在不写 Python 代码的情况下查询、内省与查看
PostgreSQL 服务器。每条命令都走后端自己的方言与内省器，因此 CLI 报出的是库看到的东西，
而不是另一份可能与库逐渐脱节的实现。

命令分为两类：

1. **后端自有命令** —— `info`、`query`、`introspect`、`status`，实现于本包的 `cli/` 目录。
2. **核心继承命令** —— `named-expression`、`named-procedure`、`named-procedure-graph`、
   `named-migration`、`named-connection`，是对核心库共享助手的薄适配层。

## 调用方式

安装本包会注册一个脚本：

```bash
pip install rhosocial-activerecord-postgres
rhosocial-activerecord-postgres <命令> [选项]
```

同一套命令也可以用模块方式调用。本页一律使用模块写法，因为它不要求脚本位于 `PATH`：

```bash
python -m rhosocial.activerecord.backend.impl.postgres <命令> [选项]
```

`rhosocial-activerecord-postgres` 声明在 `pyproject.toml` 的 `[project.scripts]` 中，
派发到 `rhosocial.activerecord.backend.impl.postgres.__main__:main`。

对任意命令加 `--help` 可查看完整选项。不带命令调用 CLI 时，它会打印命令列表并以 `1` 退出。

## 输出格式

`query`、`introspect`、`status` 以及四个需要连接的 `named-*` 命令都接受 `-o` / `--output`：

| 格式 | 说明 | 需要 Rich |
|------|------|-----------|
| `table` | 带边框的人类可读表格（默认） | 是 |
| `json` | JSON 对象数组 | 否 |
| `csv` | 逗号分隔值 | 否 |
| `tsv` | 制表符分隔值 | 否 |

未安装 Rich 时，请求 `table` 会自动回退到 `json`（由 `create_provider` 完成替换），
所以命令仍会产出机器可读结果，而不是直接失败。

几处值得知道的细节：

- `info` **只**提供 `table` 与 `json`（`INFO_OUTPUT_CHOICES`）。它打印的是单个对象的事实，
  这种形状用纯文本排版比记录表格更合适；若在这里提供 `csv`/`tsv`，等于为同一行数据宣传
  两种渲染方式。
- `status all` 搭配 `-o csv` 或 `-o tsv` 会回退为嵌套 JSON，因为"全部"报告不是一张平表。
- `--rich-ascii` 把表格边框换成 `+`、`-`、`|`，供不支持 Unicode 制表符的终端使用。
- `named-connection` 不接受 `-o`：它的所有输出都是纯文本。

脚本里请用 `-o json` 取值，不要解析渲染后的表格。

## 连接参数

需要连接的命令接受以下选项。未给出标志时读取环境变量；显式标志总是优先。

| 参数 | 环境变量 | 默认值 | 说明 |
|------|----------|--------|------|
| `--host` | `POSTGRES_HOST` | `localhost` | 服务器主机名 |
| `--port` | `POSTGRES_PORT` | `5432` | 服务器端口 |
| `--database` | `POSTGRES_DATABASE` | 无 | 数据库名；连接所必需。`introspect` 与 `status` 会显式检查它，除非由 `--named-connection` 提供 |
| `--user` | `POSTGRES_USER` | `postgres` | 认证用户名 |
| `--password` | `POSTGRES_PASSWORD` | 空 | 认证密码 |
| `--ssl {auto,require,verify-ca,verify-full,disabled}` | — | `auto` | SSL 模式，映射为 libpq 的 `sslmode`（见下） |
| `--async` | — | 关闭 | 改用 `AsyncPostgresBackend`，而不是 `PostgresBackend` |
| `--named-connection QUALIFIED_NAME` | — | 无 | 从 Python 模块中的命名连接解析连接设置（如 `myapp.connections.prod_db`） |
| `--conn-param KEY=VALUE` | — | 无 | 覆盖命名连接的参数；可重复 |

`--ssl` 映射到配置的 `sslmode` 字段：`auto` → `prefer`、`require` → `require`、
`verify-ca` → `verify-ca`、`verify-full` → `verify-full`、`disabled` → `disable`。
配置本身采用 libpq 形状，因此命名连接也可以携带同名键（`sslmode`、`application_name`、
`connect_timeout` 等），`--conn-param` 按名字覆盖它们。

> `--ssl` 的帮助文本提到了 `POSTGRES_SSL`，但本实现只从标志及其 `auto` 默认值决定模式，
> 不读取该环境变量。

命名连接优先：给出 `--named-connection` 时，显式的 `--host`/`--port`/... 不会与它合并，
`--conn-param` 则作用在解析出的配置上。

## 后端自有命令

| 命令 | 用途 | 是否需要连接 |
|------|------|--------------|
| `info` | 环境与方言能力报告 | 否（可选） |
| `query` | 执行一条 SQL 语句 | 是 |
| `introspect` | 读取目录与运行统计族 | 是 |
| `status` | 服务器配置与实时状态 | 是 |
| `partition` | 分区维护计划、列表与能力矩阵 | 是 |

### info

`info` 构造方言类并报告框架认为这个引擎能做什么。既无连接、也无 `--version` 时，它构造
PostgreSQL 13.0.0 方言并明确写出来；不会从服务器读取任何内容。

```bash
python -m rhosocial.activerecord.backend.impl.postgres info
python -m rhosocial.activerecord.backend.impl.postgres info --version 15.0.0
python -m rhosocial.activerecord.backend.impl.postgres info --database mydb    # 连接、适配、再报告
python -m rhosocial.activerecord.backend.impl.postgres info -v                 # 逐能力组细节
python -m rhosocial.activerecord.backend.impl.postgres info -vv                # 逐成员细节
python -m rhosocial.activerecord.backend.impl.postgres info -o json
```

选项：`-o {table,json}`、`--version VERSION`（模拟某个服务器版本）、`-v`/`--verbose`
（可叠加：`-v` 能力组、`-vv` 成员细节）、`--rich-ascii`，以及连接参数。

给出 `--database` 或 `--named-connection` 时，命令会连接、执行 `introspect_and_adapt()`，
并报告服务器的真实版本。连接失败不会中止报告：它会记录警告，并回退到构造出的方言。

`-o json` 文档的顶层键如下：

| 节 | 内容 |
|----|------|
| `database` | `type`（`postgresql`）、`version`、`version_tuple`、`connected` |
| `server` | `version`、`variables`、`source`、`connected`。`variables` 由既有的 `pg_settings` 状态内省器读取；`source` 写明来源，或说明不可用 |
| `features` | `extensions`，每项含 `installed`、`available`，已知时还有 `version`/`schema`。无连接时为空 |
| `capabilities` | 按协议族分组的能力矩阵：每个协议给出 `supported`、`total`、`percentage`、`origin` |
| `capability_surface` | 能力组级视图：`target`、`dialect_class`、`groups`、`generic_groups`、`specific_groups`、`differences`、`totals`。仅在 `-vv` 时含成员细节 |
| `suggestions` | 方言实现的 `*SuggestionSupport` 协议 |
| `protocols` | `capabilities` 的兼容别名，保留一个发布周期 |

能力的 `origin` 说明"由谁实现"：`reuse`（原样继承核心层）、`override`（核心层声明、本后端替换）、
`proprietary`（本后端自有词汇）、`not-supported`（未实现该协议）。

如何读这份报告，见 [命令行：查看方言支持情况](../cli.md)。

### query

执行一条 SQL 语句，来源可以是位置参数、`-f/--file` 或 stdin（按此顺序取第一个；
同时给出时位置参数优先）。

```bash
python -m rhosocial.activerecord.backend.impl.postgres query \
    --host localhost --port 5432 --database mydb \
    --user postgres --password secret \
    "SELECT * FROM users LIMIT 10"

python -m rhosocial.activerecord.backend.impl.postgres query --database mydb -f query.sql

python -m rhosocial.activerecord.backend.impl.postgres query \
    --named-connection myapp.connections.prod_db "SELECT 1"
```

选项：`-o {table,json,csv,tsv}`、`--log-level`（默认 `INFO`）、`--rich-ascii`、
`-f/--file FILE`，以及连接参数。

命令不接受多条语句：末尾语句之前出现 `;` 即为错误（退出码 `1`）。缺少 SQL、文件不存在、
连接错误与查询错误同样以 `1` 退出。结果会带上受影响行数与耗时，再按所选格式渲染。

### introspect

从活的服务器读取元数据。每个答案都来自后端的内省器，因此 CLI 暴露的就是库所用的对象、
类型与解析方式。

```bash
python -m rhosocial.activerecord.backend.impl.postgres introspect <类型> [NAME] [选项]

# 表、列与围绕它们的约束
python -m rhosocial.activerecord.backend.impl.postgres introspect tables --database mydb
python -m rhosocial.activerecord.backend.impl.postgres introspect columns orders --database mydb
python -m rhosocial.activerecord.backend.impl.postgres introspect indexes orders --database mydb
python -m rhosocial.activerecord.backend.impl.postgres introspect foreign-keys orders --database mydb
```

#### 内省类型

解析器按下面的顺序恰好提供这二十五个类型。`NAME` 表示该类型回答的对象；规则按类型固定，
绝不静默丢弃。

| 类型 | 读取 | `NAME` |
|------|------|--------|
| `tables` | `information_schema.tables` | 禁止；`--include-system` 放宽列表范围 |
| `views` | `information_schema.views` | 可选：一个视图，含其定义 |
| `columns` | `information_schema.columns` | 必需：表名 |
| `indexes` | `pg_index`、`pg_class`、`pg_attribute` | 必需：表名；含主键 |
| `foreign-keys` | `information_schema.*` | 必需：表名；两侧各自引用的列 |
| `triggers` | `information_schema.triggers` | 可选：收窄到一张表 |
| `database` | `information_schema.schemata`、`pg_database` | 禁止：描述所连接的数据库 |
| `extensions` | `pg_extension` | 可选：一个扩展，含版本与注释 |
| `materialized-views` | `pg_matviews`、`pg_class`、`pg_namespace` | 可选：一个视图；含定义，以及是否有唯一索引支撑 `REFRESH … CONCURRENTLY` |
| `sequences` | `information_schema.sequences`、`pg_sequences` | 可选：一个序列。`last_value` 与 `cache_size` 来自 `pg_sequences`（PostgreSQL 10+）；更旧的服务器上两者报为不存在，而不是编造 |
| `partitions` | 分区目录 | 必需：父表；分区方案与每个子分区的边界。非分区表是错误 |
| `routines` | 例程目录 | 可选：给名字会收窄列表，因为函数可以同名而参数列表不同 |
| `types` | 类型目录 | 可选：一个类型 |
| `operators` | 运算符目录 | 可选：一个运算符 |
| `operator-classes` | 运算符类目录 | 可选：一个运算符类 |
| `operator-families` | 运算符族目录 | 可选：一个运算符族 |
| `table-storage` | 表列表投影 | 必需：表名；总大小、数据大小、索引大小与行数估计 |
| `unused-indexes` | 统计收集器 | 禁止：自统计重置以来未被使用的索引 |
| `table-stats` | 统计收集器 | 禁止：按表的使用计数 |
| `runtime` | 统计收集器 | 禁止：实时运行指标 |
| `index-stats` | 统计收集器 | 禁止：按索引的使用计数 |
| `dependencies` | 依赖目录 | 可选：一个对象的依赖边；不给名字则给出整张图 |
| `column-profiles` | `pg_stats` 或行本身 | 必需：要剖析列的表 |
| `value-samples` | 行本身 | 必需：左表；`--column` 指定列 |
| `join-coverage` | 行本身 | 必需：左表；`--column`、`--right-table`、`--right-column` 共同给出这一对 |

`--include-system` 放宽 `tables` 与 `materialized-views`；对其余类型无效。`--column` 只被
`value-samples` 与 `join-coverage` 接受，`--right-table`/`--right-column` 只被
`join-coverage` 接受；用于错误族的标志会被拒绝，而不是忽略。

#### 能力门禁与退出码

后端先连接并适配方言，然后才检查该类型的 `supports_*` 开关。这台服务器答不了的族会在
**发出语句之前**被拒绝：

```text
Error: <type> introspection is not supported by this server
```

DDL 提取刻意不提供：`supports_ddl_extraction` 对任何 PostgreSQL 服务器都答 `False`，
所以 `ddl` 类型会宣传一个这个后端永远答不了的问题。

| 退出码 | 含义 |
|--------|------|
| `0` | 已作答。对族级问题而言，空列表也是成功答案 |
| `1` | 未能完成：连接或查询失败、缺少 `--database`、缺少必需的 `NAME`、指定的对象不存在、表未分区 |
| `2` | 拒绝：不支持的族、未知类型（argparse）、该类型不接受的 NAME、用于错误族的 `--column`/`--right-*` |

连接决定了范围：一次运行只回答它所连接的数据库（连接的默认 schema）；CLI 进程开一个连接、
作答、关闭，因此运行之间不缓存结果。

### status

报告所连服务器的配置与实时状态。

```bash
python -m rhosocial.activerecord.backend.impl.postgres status all --database mydb
python -m rhosocial.activerecord.backend.impl.postgres status config --database mydb
python -m rhosocial.activerecord.backend.impl.postgres status all --database mydb -o json
```

位置参数是 `all`（默认）、`config`、`performance`、`connections`、`storage`、`databases`、
`users` 之一。`all` 会在标准节之外加入 PostgreSQL 特有的 `extensions`、`wal`（预写日志）、
`replication`、`archive`、`security`，并在 `-o json` 下序列化整份报告。

选项：`-o {table,json,csv,tsv}`（`all` 搭配 `csv`/`tsv` 时回退为 JSON）、
`-v/--verbose` 增加列、`--rich-ascii`，以及连接参数。必须提供 `--database` 或
`--named-connection`。

### partition

分区维护：共有的 `status` / `list` / `plan` / `apply` 动词，加上 PostgreSQL 的
`add-default` 与 `tree`。

```bash
python -m rhosocial.activerecord.backend.impl.postgres partition status
python -m rhosocial.activerecord.backend.impl.postgres partition list --table orders
python -m rhosocial.activerecord.backend.impl.postgres partition plan --table orders --op build --key created_at
python -m rhosocial.activerecord.backend.impl.postgres partition plan --table orders --op table_drop
python -m rhosocial.activerecord.backend.impl.postgres partition apply --table orders --op table_drop --yes
python -m rhosocial.activerecord.backend.impl.postgres partition add-default --table orders --yes
python -m rhosocial.activerecord.backend.impl.postgres partition tree --table orders
```

`status` 打印操作矩阵（探针、取值、协议 implemented 或 absent）。`plan` 只渲染建议、
不执行；`apply` 仅在带 `--yes` 时执行 valued 链。退出码共用：`0` 有动作、`1` 拒绝、
`2` 无动作、`3` 结构上不存在、`4` 用法错误（含 `apply` 未带 `--yes`）、`5` 执行失败。
`build`（建表子句）与 `table_drop`（整表删除）没有直接语句探针，等价支持提示永不适用。

现场演练脚本：
`src/rhosocial/activerecord/backend/impl/postgres/examples/partition_cli_regression.ps1`。

## 核心继承命令

这些命令继承自核心 `python-activerecord` 库，在各后端行为一致。本包 `cli/` 下的每个文件
都是薄适配层，把 PostgreSQL 的连接构造与输出提供器交给共享助手。

| 命令 | 共享助手 | 用途 |
|------|----------|------|
| `named-expression` | `backend.named_expression.cli` | 执行用 Python 定义的、类型安全的参数化 SQL 可调用对象 |
| `named-procedure` | `backend.named_expression.cli_procedure` | 执行带事务编排的多查询 Python 过程对象 |
| `named-procedure-graph` | `backend.named_expression.cli_procedure_graph` | 执行或检查过程组成的 DAG |
| `named-migration` | `backend.migration.cli` | 按 up/down 运行命名迁移，可选依赖跟踪 |
| `named-connection` | `backend.named_connection.cli` | 列出、查看与预览命名连接配置 |

共享的表达式、过程与迁移都是按全限定名（FQN）查找的 Python 对象，不是 SQL 存储过程；
PostgreSQL 自身的 `CREATE PROCEDURE`/`CALL` 与此无关。

### named-connection

在不连接数据库的前提下管理命名连接配置。

```bash
# 列出模块导出的全部连接
python -m rhosocial.activerecord.backend.impl.postgres named-connection --list myapp.connections

# 查看单个配置（敏感信息脱敏）
python -m rhosocial.activerecord.backend.impl.postgres named-connection --show myapp.connections.prod_db

# 解析为 JSON 而不连接（dry-run）
python -m rhosocial.activerecord.backend.impl.postgres named-connection --describe myapp.connections.prod_db
```

选项：`--list`、`--show QUALIFIED_NAME`、`--describe QUALIFIED_NAME`、`--param KEY=VALUE`
（可重复）。也接受位置参数 `qualified_name`；`--list` 把它当作要扫描的模块。本命令既不接受
连接参数，也不接受输出参数。

### named-expression

执行定义为 Python 可调用对象的命名表达式。

```bash
python -m rhosocial.activerecord.backend.impl.postgres named-expression \
    myapp.queries.high_value_pending --database mydb --param threshold=5000

python -m rhosocial.activerecord.backend.impl.postgres named-expression \
    myapp.queries.high_value_pending --describe

python -m rhosocial.activerecord.backend.impl.postgres named-expression \
    myapp.queries.high_value_pending --database mydb --dry-run --param threshold=5000

python -m rhosocial.activerecord.backend.impl.postgres named-expression \
    myapp.queries --list
```

选项：`-e/--example NAME`（查看模块中某个表达式的详情）、`--param KEY=VALUE`（可重复）、
`--describe`、`--dry-run`、`--list`、`--force`（允许非 SELECT 语句）、`--explain`
（执行 EXPLAIN 并解释计划）、`--dialect-version VERSION`（按给定 PostgreSQL 版本探测能力），
以及连接参数与 `-o`。

### named-procedure

执行命名过程 —— 编排多条查询的 Python 对象，而不是 SQL 存储过程。

```bash
python -m rhosocial.activerecord.backend.impl.postgres named-procedure \
    myapp.procedures.monthly_report --database mydb --param month=2026-03

python -m rhosocial.activerecord.backend.impl.postgres named-procedure \
    myapp.procedures.monthly_report --database mydb --param month=2026-03 --transaction step
```

选项：`--param KEY=VALUE`（可重复）、`--describe`、`--dry-run`、`--list`、
`--transaction {auto,step,none}`（`auto` 整次运行提交、`step` 每步提交、`none` 不开启事务），
以及连接参数与 `-o`。

### named-procedure-graph

执行或检查过程图（由命名过程组成的 DAG）。

```bash
python -m rhosocial.activerecord.backend.impl.postgres named-procedure-graph \
    myapp.npg.monthly_report --database mydb --params '{"month": "2026-03"}'

python -m rhosocial.activerecord.backend.impl.postgres named-procedure-graph \
    myapp.npg.monthly_report --describe

python -m rhosocial.activerecord.backend.impl.postgres named-procedure-graph \
    myapp.npg.monthly_report --validate

python -m rhosocial.activerecord.backend.impl.postgres named-procedure-graph \
    myapp.npg --list
```

选项：`--params PARAMS_JSON`、`--describe`、`--dry-run`、`--list`、`--validate`
（检查环与未知依赖）、`--waves`（波次分解）、`--format {json,table,text}`、`--trace`
（执行轨迹），以及连接参数与 `-o`。

### named-migration

运行命名迁移。方向是标志 `--direction {up,down}`（默认 `up`），不是位置式子命令；
唯一的位置参数是迁移的全限定名。

```bash
python -m rhosocial.activerecord.backend.impl.postgres named-migration \
    myapp.migrations.v001.CreateUsersTable --database mydb --direction up

python -m rhosocial.activerecord.backend.impl.postgres named-migration \
    myapp.migrations.v001.CreateUsersTable --database mydb --direction down

python -m rhosocial.activerecord.backend.impl.postgres named-migration \
    myapp.migrations.v001.CreateUsersTable --database mydb --direction up --dry-run

python -m rhosocial.activerecord.backend.impl.postgres named-migration \
    myapp.migrations --list
```

选项：

| 选项 | 说明 |
|------|------|
| `--direction {up,down}` | 迁移方向，默认 `up` |
| `--record-store PATH_OR_FQN` | JSON 文件或 `MigrationRecordStore` 类全限定名；启用依赖检查、重复保护与执行记录 |
| `--dry-run` | 渲染计划而不实际应用 |
| `--describe` | 查看迁移详情而不执行 |
| `--list` | 列出给定模块中可发现的迁移 |
| `--param KEY=VALUE` | 迁移参数；可重复 |
| `--all` | 按依赖顺序应用模块中全部待执行迁移；需要 `--record-store`；与 `--list`/`--describe` 互斥 |
| `--single-transaction` | 与 `--all` 同用时，把整批包在一个事务中 |

另有连接参数与 `-o`。可运行的演示脚本位于
`src/rhosocial/activerecord/backend/impl/postgres/examples/named_migrations/`；CLI 自身的
shell 示例位于 `src/rhosocial/activerecord/backend/impl/postgres/examples/cli/bash/`。

## 退出码

| 退出码 | 含义 |
|--------|------|
| `0` | 成功 |
| `1` | 调用不完整或运行失败：未指定命令、缺少必需参数、连接或查询失败、文件不存在、指定的对象不存在 |
| `2` | 命令拒绝的请求：不支持的内省族、所选类型不接受的 NAME 或标志、argparse 层错误 |

## 架构

```
backend/impl/postgres/
├── __main__.py          # 入口：构造解析器，派发到各处理器
└── cli/
    ├── __init__.py      # COMMAND_NAMES、register_commands()
    ├── connection.py    # 连接参数与后端构造
    ├── output.py        # 输出提供器工厂与格式清单
    ├── info.py          # 'info' 处理器
    ├── query.py         # 'query' 处理器
    ├── introspect.py    # 'introspect' 处理器、类型表与 NAME 规则表
    ├── status.py        # 'status' 处理器
    └── named_*.py       # 核心继承命令的薄适配层
```

## 相关文档

- **[命令行：查看方言支持情况](../cli.md)** —— 如何读 `info` 与能力面
- **[安装指南](../installation_and_configuration/installation.md)** —— 安装本包与 `rich` 额外依赖
- **[连接配置](../installation_and_configuration/configuration.md)** —— `PostgresConnectionConfig` 字段
- **[SSL/TLS 配置](../installation_and_configuration/ssl.md)** —— 深入说明 SSL 模式
- **[内省](../postgres_specific_features/introspection.md)** —— 库侧的内省模型
- **[迁移概述](../migration/README.md)** —— 命名迁移与迁移框架
