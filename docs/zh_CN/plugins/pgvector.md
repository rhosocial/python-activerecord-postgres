# pgvector

pgvector 是 PostgreSQL 的向量相似性搜索扩展，面向 AI、RAG、推荐等场景。它提供四种
向量值族、六个距离操作符、函数与聚合，以及 HNSW、IVFFlat 两类近似索引。

本后端的封装分两层：

- **表达式**：`rhosocial.activerecord.backend.impl.postgres.functions.pgvector`
  中的工厂函数全部返回核心表达式节点（`BinaryExpression` / `FunctionCall` /
  `AvgFunction` / `SumFunction` / `CastExpression`），可以像其它节点一样参与查询拼装。
- **能力探测**：`supports_pgvector_*()` 按已安装扩展的版本判断能力。列类
  `PostgresVectorColumn` / `PostgresHalfvecColumn` / `PostgresSparsevecColumn` /
  `PostgresBitStringColumn` 把操作符挂到列上，并使用同一批探测做门禁。

## 安装

```sql
CREATE EXTENSION vector;
```

安装扩展需要超级用户权限。未安装时 `CREATE EXTENSION vector` 会报
`could not open extension control file .../vector.control`。

```bash
# Ubuntu / Debian（PGDG 仓库）
sudo apt-get install postgresql-{version}-pgvector

# 或从源码编译
git clone --branch v1.0.0 https://github.com/pgvector/pgvector.git
cd pgvector
make
sudo make install
```

## 版本支持

| pgvector 版本 | 主要能力 |
|---------------|----------|
| 1.0.x | HNSW 默认启用 iterative scan、IVFFlat 默认 `probes = sqrt(lists)`、索引 vacuum 进度、`vector_dims(sparsevec)` |
| 0.7.x | `halfvec` / `sparsevec` / `bit`、L1 `<+>`、二值量化、子向量、表达式索引 |
| 0.5.x | HNSW、`halfvec` 类型、元素级乘法、向量聚合 |
| 0.1.x | `vector` 类型、IVFFlat、基础距离操作符 |

上表就是 `KNOWN_EXTENSIONS["vector"]["features"]` 背后的版本表。判断能力时不要读表，
直接问方言：

```python
dialect = backend.dialect

if dialect.is_extension_installed("vector"):
    print("pgvector:", dialect.get_extension_version("vector"))

dialect.supports_pgvector_type()                 # 0.1  vector
dialect.supports_pgvector_similarity_search()    # 0.1  <-> / <=> / <#>
dialect.supports_pgvector_ivfflat_index()        # 0.1
dialect.supports_pgvector_hnsw_index()           # 0.5  HNSW
dialect.supports_pgvector_halfvec_type()         # 0.5
dialect.supports_pgvector_vector_elementwise()   # 0.5  元素级 `*`
dialect.supports_pgvector_functions()            # 0.5  norm / normalize / subvector
dialect.supports_pgvector_aggregates()           # 0.5  vector 的 AVG / SUM
dialect.supports_pgvector_sparsevec_type()       # 0.7
dialect.supports_pgvector_halfvec_operators()    # 0.7
dialect.supports_pgvector_sparsevec_operators()  # 0.7
dialect.supports_pgvector_concat()               # 0.7  `||`
dialect.supports_pgvector_binary_vectors()       # 0.7  bit 与 Hamming / Jaccard
dialect.supports_pgvector_l1_distance()          # 0.7
dialect.supports_pgvector_halfvec_aggregates()   # 0.7
dialect.supports_pgvector_binary_quantize()      # 0.7
dialect.supports_pgvector_subvector()            # 0.7
dialect.supports_pgvector_expression_index()     # 0.7
dialect.supports_pgvector_sparsevec_dims()       # 1.0  vector_dims(sparsevec)
dialect.supports_pgvector_iterative_scan()       # 1.0
dialect.supports_pgvector_vacuum_progress()      # 1.0
```

这些探测读取的是缓存的扩展版本，连接后调用一次
`backend.introspect_and_adapt()` 即可。完整的协议表见
[PostgreSQL 协议支持](../postgres_specific_features/protocol_support.md)。

## 数据类型

| pgvector 类型 | Python 值类 | 列类 | 说明 |
|---------------|-------------|------|------|
| `vector(n)` | `PostgresVector` | `PostgresVectorColumn` | 单精度稠密向量 |
| `halfvec(n)` | `PostgresHalfvec` | `PostgresHalfvecColumn` | 半精度稠密向量，索引约为一半大小 |
| `bit(n)` | `PostgresBitString` | `PostgresBitStringColumn` | 二值向量，落在 PostgreSQL 原生 `bit` 类型上 |
| `sparsevec(n)` | `PostgresSparseVector` | `PostgresSparsevecColumn` | 稀疏 `{索引:值,...}/维度`，索引从 1 开始 |

```python
from rhosocial.activerecord.backend.impl.postgres.type_values import (
    PostgresHalfvec,
    PostgresSparseVector,
    PostgresVector,
)
from rhosocial.activerecord.backend.impl.postgres.type_values.bit_string import (
    PostgresBitString,
)

str(PostgresVector([1.0, 2.0, 3.0]))               # '[1.0, 2.0, 3.0]'
PostgresVector([1.0, 2.0, 3.0]).to_sql_literal()   # '[1.0, 2.0, 3.0]'::vector(3)
str(PostgresHalfvec([1.0, 2.0, 3.0]))              # '[1.0, 2.0, 3.0]'
PostgresHalfvec([1.0, 2.0, 3.0]).to_sql_literal()  # '[1.0, 2.0, 3.0]'::halfvec(3)
str(PostgresSparseVector({1: 1.0, 3: 2.0}, 5))     # '{1:1.0,3:2.0}/5'
str(PostgresBitString("101"))                      # '101'
```

稠密值类在构造时校验维度。稀疏值只保存非零分量：索引从 1 开始，重复索引与超出维度的
索引会被拒绝，分量按索引排序，因此相等性不依赖调用方的书写顺序：

```python
PostgresSparseVector.from_dict({1: 1.0, 3: 2.0}, 5)  # '{1:1.0,3:2.0}/5'
```

### 适配器

`PostgresVectorAdapter`、`PostgresHalfvecAdapter`、`PostgresSparsevecAdapter`
默认已注册，各自以自己的包装类型为键，因此声明为该类型的模型属性会被写成扩展的文本
形式，读回时还原为包装对象：

```python
from rhosocial.activerecord.backend.impl.postgres.adapters import (
    PostgresHalfvecAdapter,
    PostgresSparsevecAdapter,
    PostgresVectorAdapter,
)
```

稀疏适配器接受 `PostgresSparseVector`、服务端的 `{i:v,...}/N` 文本，或普通映射。映射
必须同时给出 `options["dimensions"]`，因为索引空间不在映射本身里。

### 列

建表与加列走普通 DDL：

```sql
CREATE TABLE items (
    id bigserial PRIMARY KEY,
    embedding vector(3),
    embedding_half halfvec(3),
    embedding_bit bit(3),
    embedding_sparse sparsevec(5)
);

ALTER TABLE items ADD COLUMN embedding2 vector(3);
```

类型类负责 DDL 拼写：

```python
from rhosocial.activerecord.backend.impl.postgres.expression.types import (
    PostgresHalfvecType,
    PostgresSparsevecType,
    PostgresVectorType,
)
```

## 距离操作符

| 操作符 | 含义 | 适用值族 | 起始版本 |
|--------|------|----------|----------|
| `<->` | L2 / 欧氏距离 | vector / halfvec / sparsevec | 0.1 |
| `<#>` | 负内积（升序索引扫描） | vector / halfvec / sparsevec | 0.1 |
| `<=>` | cosine 距离 | vector / halfvec / sparsevec | 0.1 |
| `<+>` | L1 / 曼哈顿距离 | vector / halfvec / sparsevec | 0.7 |
| `<~>` | Hamming 距离 | bit | 0.7 |
| `<%>` | Jaccard 距离 | bit | 0.7 |

`vector_distance` 按 metric 与值族挑选操作符：

```python
from rhosocial.activerecord.backend.impl.postgres.functions import (
    vector_distance,
)

expr = vector_distance(dialect, "embedding", [1.0, 2.0, 3.0], metric="cosine")
expr = vector_distance(
    dialect, "embedding", "101", metric="hamming", kind="bit", dimensions=3
)
expr = vector_distance(
    dialect, "embedding_sparse",
    PostgresSparseVector({1: 3.0, 3: 1.0, 5: 2.0}, 5), metric="l2",
)
```

metric 会按值族校验：`kind="bit"` 只接受 `hamming` / `jaccard`，其余三种值族接受
`cosine` / `l2` / `ip` / `l1`。非法组合在渲染表达式时抛 `ValueError`。

列对象暴露同一套操作：

```python
from rhosocial.activerecord.backend.impl.postgres.expression.column_types import (
    PostgresVectorColumn,
)

col = PostgresVectorColumn(dialect, "embedding")
col.l2_distance([1.0, 2.0, 3.0])              # "embedding" <-> %s::VECTOR(3)
col.inner_product([1.0, 2.0, 3.0])            # "embedding" <#> %s::VECTOR(3)
col.l1_distance([1.0, 2.0, 3.0])              # "embedding" <+> %s::VECTOR(3)
col.cosine_similarity([1.0, 2.0, 3.0])        # 1 - ("embedding" <=> %s::VECTOR(3))
col.inner_product_similarity([1.0, 2.0, 3.0]) # ("embedding" <#> ...) * -1
```

元素级运算与拼接只对 `vector` / `halfvec` 有效：

```python
vector_add(dialect, col, [1.0, 2.0])        # col + ...
vector_subtract(dialect, col, [1.0, 2.0])   # col - ...
vector_multiply(dialect, col, [1.0, 2.0])   # col * ...（0.5+）
vector_concat(dialect, col, [3.0, 4.0])     # col || ...（0.7+）
```

## 相似性搜索

`vector_search` 只收集最近邻查询的参数，由方言渲染成一条 `SELECT`，包含距离列、可选
的相似性列、`WHERE`、`ORDER BY` 与 `LIMIT`：

```python
from rhosocial.activerecord.backend.impl.postgres.functions import vector_search

query = vector_search(
    dialect, "items", [3.0, 1.0, 2.0],
    metric="l2", top_k=5,
    columns=["id", "content"],
    where=tenant_predicate,
    include_similarity=True,
)
sql, params = query.to_sql()
```

参数：

| 参数 | 含义 |
|------|------|
| `metric` | 距离度量，由 `kind` 收窄 |
| `kind` | `"vector"` / `"halfvec"` / `"sparsevec"` / `"bit"` |
| `dimensions` | 字符串与映射形式的查询值所需的维度 |
| `vector_column` | 向量列名，默认 `"embedding"` |
| `columns` | 选择列表；字符串变列，表达式原样通过 |
| `where` | 可选过滤条件，例如租户或权限范围 |
| `include_distance` / `include_similarity` | 是否投影距离列 / 相似性列 |

距离列的别名是 `cosine_distance` / `l2_distance` / `inner_product` /
`l1_distance` / `hamming_distance` / `jaccard_distance`；相似性列的别名是
`cosine_similarity` / `l2_similarity` / `inner_product_similarity`。其中 L2 相似度
是 `1 - 距离`，内积相似度把 `<#>` 操作符的负值乘以 `-1`。Hamming 与 Jaccard 没有
相似度形式，因此对它们设 `include_similarity=True` 会直接报错，而不是悄悄略过该列。

常见的 SQL 形态：

```sql
-- 最近邻
SELECT * FROM items ORDER BY embedding <-> '[3,1,2]' LIMIT 5;

-- 距离 / 相似性列
SELECT embedding <-> '[3,1,2]' AS distance FROM items;
SELECT (embedding <#> '[3,1,2]') * -1 AS inner_product FROM items;
SELECT 1 - (embedding <=> '[3,1,2]') AS cosine_similarity FROM items;

-- 距离范围内的行（再配合 ORDER BY + LIMIT 才能用索引）
SELECT * FROM items WHERE embedding <-> '[3,1,2]' < 5;

-- 以另一行为查询向量
SELECT * FROM items WHERE id != 1
ORDER BY embedding <-> (SELECT embedding FROM items WHERE id = 1)
LIMIT 5;

-- 二值向量与稀疏向量
SELECT * FROM items ORDER BY embedding <~> '101' LIMIT 5;          -- Hamming
SELECT * FROM items ORDER BY embedding <%> '101' LIMIT 5;          -- Jaccard
SELECT * FROM items ORDER BY embedding <-> '{1:3,3:1,5:2}/5' LIMIT 5;
```

## 函数与聚合

| 函数 | 说明 | 起始版本 |
|------|------|----------|
| `vector_dims(v)` | 维度数（sparsevec 重载 1.0+） | 0.1 |
| `vector_norm(v)` | vector 的欧氏范数 | 0.1 |
| `l2_norm(v)` | halfvec / sparsevec 的欧氏范数 | 0.7 |
| `l2_normalize(v)` | 按欧氏范数归一化 | 0.7 |
| `l2_distance(a,b)` / `cosine_distance(a,b)` / `inner_product(a,b)` / `l1_distance(a,b)` | 函数形式的距离 | 0.1 / 0.7 |
| `hamming_distance(a,b)` / `jaccard_distance(a,b)` | bit 距离 | 0.7 |
| `subvector(v,start,count)` | 取子向量，start 从 1 开始 | 0.7 |
| `binary_quantize(v)` | 二值量化，可再接 `::bit(n)` | 0.7 |

```python
from rhosocial.activerecord.backend.impl.postgres.functions import (
    binary_quantize, l2_normalize, subvector, vector_avg, vector_sum,
)

subvector(dialect, col, 1, 3)
binary_quantize(dialect, col, bit_dimensions=3)   # BINARY_QUANTIZE(...)::BIT(3)
l2_normalize(dialect, col)

vector_avg(dialect, col)   # AVG(col)
vector_sum(dialect, col)   # SUM(col)
```

`AVG` / `SUM` 对 `vector` 与 `halfvec` 有效：

```sql
SELECT AVG(embedding) FROM items;
SELECT category_id, AVG(embedding) FROM items GROUP BY category_id;
```

每种值族还有一个带类型转换的字面量工厂，值以绑定参数形式给出：

```python
from rhosocial.activerecord.backend.impl.postgres.functions import (
    bit_vector_literal, halfvec_literal, sparsevec_literal, vector_literal,
)

vector_literal(dialect, [1.0, 2.0, 3.0])              # %s::VECTOR(3)
halfvec_literal(dialect, [1.0, 2.0, 3.0])            # %s::HALFVEC(3)
sparsevec_literal(dialect, {1: 1.0, 3: 2.0}, 5)      # %s::SPARSEVEC(5)
bit_vector_literal(dialect, "101", 3)                # %s::BIT(3)
```

## 索引

`create_vector_index` 只收集 `CREATE INDEX` 的参数，由方言渲染成完整的
`PostgresCreateIndexExpression`：

```python
from rhosocial.activerecord.backend.impl.postgres.functions import (
    create_vector_index, l2_normalize, binary_quantize,
)
from rhosocial.activerecord.backend.expression import Column

create_vector_index(dialect, "items", "embedding", metric="l2", index_type="hnsw")
create_vector_index(dialect, "items", "embedding",
                    metric="cosine", index_type="ivfflat", lists=100)
create_vector_index(dialect, "items", "embedding", metric="l1",
                    kind="halfvec", m=16, ef_construction=64)
create_vector_index(dialect, "items", "embedding", metric="hamming", kind="bit")
create_vector_index(dialect, "items", "embedding", metric="l2", kind="sparsevec")

# 部分索引 + 并发构建
create_vector_index(dialect, "items", "embedding", metric="l2",
                    where=tenant_predicate, concurrent=True)

# 表达式索引；元素先加括号，再跟操作符类
col = Column(dialect, "embedding")
create_vector_index(dialect, "items",
                    binary_quantize(dialect, col, bit_dimensions=3),
                    metric="hamming", kind="bit")
create_vector_index(dialect, "items",
                    l2_normalize(dialect, col), metric="l2")
```

| 参数 | 含义 |
|------|------|
| `column_name` | 列名；功能索引时传表达式 |
| `metric` | 距离度量，由 `kind` 与 `index_type` 收窄 |
| `index_type` | 访问方法：`"hnsw"` 或 `"ivfflat"` |
| `kind` | 取操作符类时使用的值族 |
| `opclass` | 显式操作符类，覆盖按值族 / metric 推出的默认值 |
| `m` / `ef_construction` | HNSW 构建参数 |
| `lists` | IVFFlat 的列表数 |
| `where` / `concurrent` | 部分索引条件 / `CONCURRENTLY` |

表达式索引的元素不能携带绑定参数——服务端会拒绝索引表达式里的参数。
`binary_quantize(...)` 与 `l2_normalize(...)` 作用在列上时不产生绑定参数；
`subvector(...)` 的起点与长度是绑定参数，这类索引请直接用原生 DDL 建立。

操作符类按值族映射：

| 值族 | cosine | L2 | 内积 | L1 | Hamming | Jaccard |
|------|--------|----|------|----|---------|---------|
| vector | `vector_cosine_ops` | `vector_l2_ops` | `vector_ip_ops` | `vector_l1_ops` | — | — |
| halfvec | `halfvec_cosine_ops` | `halfvec_l2_ops` | `halfvec_ip_ops` | `halfvec_l1_ops` | — | — |
| sparsevec | `sparsevec_cosine_ops` | `sparsevec_l2_ops` | `sparsevec_ip_ops` | `sparsevec_l1_ops` | — | — |
| bit | — | — | — | — | `bit_hamming_ops` | `bit_jaccard_ops` |

索引类型支持范围：

- HNSW：vector、halfvec、sparsevec 支持 cosine、L2、内积与 L1，bit 支持 Hamming
  与 Jaccard。
- IVFFlat：仅 vector / halfvec / bit；不支持 sparsevec，也不支持 L1 / Jaccard。
  IVFFlat 需要在表内已有数据后创建。

其它组合在渲染语句时会抛 `ValueError`。

## 调优参数

这些是会话级参数，用 `SET` / `SET LOCAL` 设置：

```sql
SET hnsw.ef_search = 100;            -- HNSW 查询候选数，默认 40
SET hnsw.max_scan_tuples = 20000;
SET hnsw.scan_mem_multiplier = 2;
SET ivfflat.probes = 10;             -- 1.0 起默认 sqrt(lists)
SET maintenance_work_mem = '8GB';    -- 索引构建
SET max_parallel_maintenance_workers = 7;
```

1.0 起 HNSW 默认启用 iterative scan。带距离过滤的查询建议使用 `MATERIALIZED` CTE，
把距离过滤放到外层；也可以关闭默认行为：

```sql
WITH nearest_items AS MATERIALIZED (
    SELECT id, embedding <-> '[1,2,3]' AS distance
    FROM items ORDER BY distance LIMIT 5
) SELECT * FROM nearest_items WHERE distance < 5 ORDER BY distance;

ALTER DATABASE dbname SET hnsw.iterative_scan = off;
```

IVFFlat 在 1.0 中默认 `probes = sqrt(lists)`；需要旧行为时：

```sql
ALTER DATABASE dbname SET ivfflat.probes = 1;
```

## 注意事项

1. `vector` 最多 16,000 维（HNSW / IVFFlat 索引限 2,000 维）。
2. `halfvec` 索引最多 4,000 维，`bit` 最多 64,000 位，`sparsevec` 最多 1,000 个
   非零元素。
3. 建议先灌数据，再创建索引；生产环境使用 `CONCURRENTLY`。
4. 每个距离各需一个索引；查询的 `ORDER BY` 要匹配索引的操作符类。
5. 升级到 1.0 前先阅读 HNSW iterative scan 与 IVFFlat probes 的行为变化。
6. 普通映射只有在给出 `dimensions` 时才能作为 `sparsevec` 操作数；值本身已知索引空间
   时，直接传 `PostgresSparseVector`。

## 相关主题

- **[PostGIS](./postgis.md)**：空间数据
- **[插件支持](./README.md)**：插件检测机制
- **[PostgreSQL 协议支持](../postgres_specific_features/protocol_support.md)**：
  扩展能力表
