# pgvector

pgvector is PostgreSQL's vector similarity search extension, built for AI, RAG
and recommendation workloads. It provides four value families, six distance
operators, functions and aggregates, plus the HNSW and IVFFlat approximate
index methods.

This backend wraps the extension at two levels:

- **Expressions** — the factories in
  `rhosocial.activerecord.backend.impl.postgres.functions.pgvector` return core
  expression nodes (`BinaryExpression` / `FunctionCall` / `AvgFunction` /
  `SumFunction` / `CastExpression`), so they join a query like any other node.
- **Capabilities** — the `supports_pgvector_*()` probes answer what the
  installed extension version can do. The column classes
  `PostgresVectorColumn` / `PostgresHalfvecColumn` /
  `PostgresSparsevecColumn` / `PostgresBitStringColumn` put the operators on a
  column, gated by the same probes.

## Installation

```sql
CREATE EXTENSION vector;
```

Installing the extension needs superuser rights. Without it,
`CREATE EXTENSION vector` fails with
`could not open extension control file .../vector.control`.

```bash
# Ubuntu / Debian (PGDG repository)
sudo apt-get install postgresql-{version}-pgvector

# Or build from source
git clone --branch v1.0.0 https://github.com/pgvector/pgvector.git
cd pgvector
make
sudo make install
```

## Version support

| pgvector | Main capabilities |
|----------|-------------------|
| 1.0.x | HNSW iterative scans by default, IVFFlat `probes = sqrt(lists)`, index vacuum progress, `vector_dims(sparsevec)` |
| 0.7.x | `halfvec` / `sparsevec` / `bit`, L1 `<+>`, binary quantization, subvectors, expression indexes |
| 0.5.x | HNSW, `halfvec` type, element-wise multiplication, vector aggregates |
| 0.1.x | `vector`, IVFFlat, the base distance operators |

Those rows are the version table behind
`KNOWN_EXTENSIONS["vector"]["features"]`. Ask the dialect rather than the
table:

```python
dialect = backend.dialect

if dialect.is_extension_installed("vector"):
    print("pgvector:", dialect.get_extension_version("vector"))

dialect.supports_pgvector_type()                 # 0.1  vector
dialect.supports_pgvector_similarity_search()    # 0.1  <-> / <=> / <#>
dialect.supports_pgvector_ivfflat_index()        # 0.1
dialect.supports_pgvector_hnsw_index()           # 0.5  HNSW
dialect.supports_pgvector_halfvec_type()         # 0.5
dialect.supports_pgvector_vector_elementwise()   # 0.5  element-wise `*`
dialect.supports_pgvector_functions()            # 0.5  norm / normalize / subvector
dialect.supports_pgvector_aggregates()           # 0.5  AVG / SUM over vector
dialect.supports_pgvector_sparsevec_type()       # 0.7
dialect.supports_pgvector_halfvec_operators()    # 0.7
dialect.supports_pgvector_sparsevec_operators()  # 0.7
dialect.supports_pgvector_concat()               # 0.7  `||`
dialect.supports_pgvector_binary_vectors()       # 0.7  bit + Hamming / Jaccard
dialect.supports_pgvector_l1_distance()          # 0.7
dialect.supports_pgvector_halfvec_aggregates()   # 0.7
dialect.supports_pgvector_binary_quantize()      # 0.7
dialect.supports_pgvector_subvector()            # 0.7
dialect.supports_pgvector_expression_index()     # 0.7
dialect.supports_pgvector_sparsevec_dims()       # 1.0  vector_dims(sparsevec)
dialect.supports_pgvector_iterative_scan()       # 1.0
dialect.supports_pgvector_vacuum_progress()      # 1.0
```

Every probe reads the cached extension version, so run
`backend.introspect_and_adapt()` once after connecting. The full protocol
table lives in
[PostgreSQL protocol support](../postgres_specific_features/protocol_support.md).

## Data types

| pgvector type | Python value | Column class | Notes |
|---------------|--------------|--------------|-------|
| `vector(n)` | `PostgresVector` | `PostgresVectorColumn` | Dense single precision |
| `halfvec(n)` | `PostgresHalfvec` | `PostgresHalfvecColumn` | Dense half precision; roughly half the index size |
| `bit(n)` | `PostgresBitString` | `PostgresBitStringColumn` | Binary vectors on PostgreSQL's own `bit` type |
| `sparsevec(n)` | `PostgresSparseVector` | `PostgresSparsevecColumn` | Sparse `{index:value,...}/dimensions`; indices start at 1 |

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

The dense wrappers check the dimension in their constructor. The sparse value
stores one-based indices, refuses duplicates and a mapping that names an index
beyond its dimension, and sorts the entries so equality does not depend on the
caller's ordering:

```python
PostgresSparseVector.from_dict({1: 1.0, 3: 2.0}, 5)  # '{1:1.0,3:2.0}/5'
```

### Adapters

`PostgresVectorAdapter`, `PostgresHalfvecAdapter` and
`PostgresSparsevecAdapter` are registered by default, each keyed on its own
wrapper type, so a model attribute of that type is written as the extension's
text form and read back as the wrapper:

```python
from rhosocial.activerecord.backend.impl.postgres.adapters import (
    PostgresHalfvecAdapter,
    PostgresSparsevecAdapter,
    PostgresVectorAdapter,
)
```

The sparse adapter accepts a `PostgresSparseVector`, the server's
`{i:v,...}/N` text, or a plain mapping — a mapping needs
`options["dimensions"]`, because the index space is not part of it.

### Columns

Create and alter columns with ordinary DDL:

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

The type classes carry the DDL spelling:

```python
from rhosocial.activerecord.backend.impl.postgres.expression.types import (
    PostgresHalfvecType,
    PostgresSparsevecType,
    PostgresVectorType,
)
```

## Distance operators

| Operator | Meaning | Families | Since |
|----------|---------|----------|-------|
| `<->` | L2 / Euclidean distance | vector / halfvec / sparsevec | 0.1 |
| `<#>` | Negative inner product (ascending scan) | vector / halfvec / sparsevec | 0.1 |
| `<=>` | Cosine distance | vector / halfvec / sparsevec | 0.1 |
| `<+>` | L1 / taxicab distance | vector / halfvec / sparsevec | 0.7 |
| `<~>` | Hamming distance | bit | 0.7 |
| `<%>` | Jaccard distance | bit | 0.7 |

`vector_distance` picks the operator from the metric and the value family:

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

The metric is validated against the family: `kind="bit"` answers only
`hamming` / `jaccard`, the other three families answer `cosine` / `l2` / `ip` /
`l1`. An unknown pair raises `ValueError` when the expression is rendered.

Columns expose the same operations:

```python
from rhosocial.activerecord.backend.impl.postgres.expression.column_types import (
    PostgresVectorColumn,
)

col = PostgresVectorColumn(dialect, "embedding")
col.l2_distance([1.0, 2.0, 3.0])                # "embedding" <-> %s::VECTOR(3)
col.inner_product([1.0, 2.0, 3.0])              # "embedding" <#> %s::VECTOR(3)
col.l1_distance([1.0, 2.0, 3.0])                # "embedding" <+> %s::VECTOR(3)
col.cosine_similarity([1.0, 2.0, 3.0])          # 1 - ("embedding" <=> ...)
col.inner_product_similarity([1.0, 2.0, 3.0])   # ("embedding" <#> ...) * -1
```

Element-wise arithmetic and concatenation are available on `vector` and
`halfvec`:

```python
vector_add(dialect, col, [1.0, 2.0])        # col + ...
vector_subtract(dialect, col, [1.0, 2.0])   # col - ...
vector_multiply(dialect, col, [1.0, 2.0])   # col * ... (0.5+)
vector_concat(dialect, col, [3.0, 4.0])     # col || ... (0.7+)
```

## Similarity search

`vector_search` collects the arguments of a nearest-neighbour query; the
dialect renders it as one `SELECT` with a distance column, an optional
similarity column, `WHERE`, `ORDER BY` and `LIMIT`:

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

Options:

| Argument | Meaning |
|----------|---------|
| `metric` | Distance metric, narrowed by `kind` |
| `kind` | `"vector"` / `"halfvec"` / `"sparsevec"` / `"bit"` |
| `dimensions` | Dimension for string and mapping query values |
| `vector_column` | Vector column name (default `"embedding"`) |
| `columns` | Select list; strings become columns, expressions pass through |
| `where` | Optional filter, such as tenant or permission scoping |
| `include_distance` / `include_similarity` | Project the distance / similarity column |

The projection aliases are `cosine_distance` / `l2_distance` /
`inner_product` / `l1_distance` / `hamming_distance` / `jaccard_distance` for
the distance, and `cosine_similarity` / `l2_similarity` /
`inner_product_similarity` for the similarity. `l2` similarity is
`1 - distance`, inner-product similarity multiplies the `<#>` operator's
negative value by `-1`. Hamming and Jaccard have no similarity form, so
`include_similarity=True` with either of them raises instead of silently
dropping the column.

Common SQL shapes:

```sql
-- Nearest neighbours
SELECT * FROM items ORDER BY embedding <-> '[3,1,2]' LIMIT 5;

-- Distance and similarity columns
SELECT embedding <-> '[3,1,2]' AS distance FROM items;
SELECT (embedding <#> '[3,1,2]') * -1 AS inner_product FROM items;
SELECT 1 - (embedding <=> '[3,1,2]') AS cosine_similarity FROM items;

-- Rows within a distance (add ORDER BY + LIMIT to use an index)
SELECT * FROM items WHERE embedding <-> '[3,1,2]' < 5;

-- Use another row as the query vector
SELECT * FROM items WHERE id != 1
ORDER BY embedding <-> (SELECT embedding FROM items WHERE id = 1)
LIMIT 5;

-- Binary and sparse vectors
SELECT * FROM items ORDER BY embedding <~> '101' LIMIT 5;          -- Hamming
SELECT * FROM items ORDER BY embedding <%> '101' LIMIT 5;          -- Jaccard
SELECT * FROM items ORDER BY embedding <-> '{1:3,3:1,5:2}/5' LIMIT 5;
```

## Functions and aggregates

| Function | Meaning | Since |
|----------|---------|-------|
| `vector_dims(v)` | Dimension count (sparsevec overload in 1.0+) | 0.1 |
| `vector_norm(v)` | Euclidean norm of a vector | 0.1 |
| `l2_norm(v)` | Euclidean norm of a halfvec / sparsevec | 0.7 |
| `l2_normalize(v)` | Normalize by the Euclidean norm | 0.7 |
| `l2_distance(a,b)` / `cosine_distance(a,b)` / `inner_product(a,b)` / `l1_distance(a,b)` | Function forms of the distances | 0.1 / 0.7 |
| `hamming_distance(a,b)` / `jaccard_distance(a,b)` | Bit distances | 0.7 |
| `subvector(v,start,count)` | Subvector window; `start` is one-based | 0.7 |
| `binary_quantize(v)` | Binary quantization, optionally cast to `bit(n)` | 0.7 |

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

`AVG` / `SUM` work over `vector` and `halfvec`:

```sql
SELECT AVG(embedding) FROM items;
SELECT category_id, AVG(embedding) FROM items GROUP BY category_id;
```

Each family has a typed literal factory as well, which renders the value as a
bind parameter with the cast:

```python
from rhosocial.activerecord.backend.impl.postgres.functions import (
    bit_vector_literal, halfvec_literal, sparsevec_literal, vector_literal,
)

vector_literal(dialect, [1.0, 2.0, 3.0])              # %s::VECTOR(3)
halfvec_literal(dialect, [1.0, 2.0, 3.0])            # %s::HALFVEC(3)
sparsevec_literal(dialect, {1: 1.0, 3: 2.0}, 5)      # %s::SPARSEVEC(5)
bit_vector_literal(dialect, "101", 3)                # %s::BIT(3)
```

## Indexing

`create_vector_index` collects the arguments of a `CREATE INDEX`; the dialect
renders a complete `PostgresCreateIndexExpression`:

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

# Partial index and concurrent build
create_vector_index(dialect, "items", "embedding", metric="l2",
                    where=tenant_predicate, concurrent=True)

# Expression index; the element is parenthesized before its operator class
col = Column(dialect, "embedding")
create_vector_index(dialect, "items",
                    binary_quantize(dialect, col, bit_dimensions=3),
                    metric="hamming", kind="bit")
create_vector_index(dialect, "items",
                    l2_normalize(dialect, col), metric="l2")
```

| Argument | Meaning |
|----------|---------|
| `column_name` | Column name, or an expression for a functional index |
| `metric` | Distance metric, narrowed by `kind` and `index_type` |
| `index_type` | Access method: `"hnsw"` or `"ivfflat"` |
| `kind` | Value family the operator class comes from |
| `opclass` | Explicit operator class, overriding the family / metric default |
| `m` / `ef_construction` | HNSW build parameters |
| `lists` | IVFFlat list count |
| `where` / `concurrent` | Partial-index predicate / `CONCURRENTLY` |

An expression index element must not carry bind parameters — PostgreSQL rejects
a parameter in an index expression. `binary_quantize(...)` and
`l2_normalize(...)` over a column are bind-free; `subvector(...)` binds its
window bounds, so build that index as raw DDL.

Operator classes by family:

| Family | cosine | L2 | inner product | L1 | Hamming | Jaccard |
|--------|--------|----|---------------|----|---------|---------|
| vector | `vector_cosine_ops` | `vector_l2_ops` | `vector_ip_ops` | `vector_l1_ops` | — | — |
| halfvec | `halfvec_cosine_ops` | `halfvec_l2_ops` | `halfvec_ip_ops` | `halfvec_l1_ops` | — | — |
| sparsevec | `sparsevec_cosine_ops` | `sparsevec_l2_ops` | `sparsevec_ip_ops` | `sparsevec_l1_ops` | — | — |
| bit | — | — | — | — | `bit_hamming_ops` | `bit_jaccard_ops` |

Supported combinations:

- HNSW: vector, halfvec and sparsevec answer cosine, L2, inner product and
  L1; bit answers Hamming and Jaccard.
- IVFFlat: vector / halfvec / bit only; no sparsevec, no L1 or Jaccard.
  IVFFlat needs rows in the table before the index is created.

Any other combination raises `ValueError` when the statement is rendered.

## Tuning parameters

These are session settings, applied with `SET` / `SET LOCAL`:

```sql
SET hnsw.ef_search = 100;            -- HNSW candidate list, default 40
SET hnsw.max_scan_tuples = 20000;
SET hnsw.scan_mem_multiplier = 2;
SET ivfflat.probes = 10;             -- sqrt(lists) by default in 1.0
SET maintenance_work_mem = '8GB';    -- index build
SET max_parallel_maintenance_workers = 7;
```

pgvector 1.0 enables HNSW iterative scans by default. For queries with a
distance filter, use a `MATERIALIZED` CTE and place the filter outside, or
disable the default:

```sql
WITH nearest_items AS MATERIALIZED (
    SELECT id, embedding <-> '[1,2,3]' AS distance
    FROM items ORDER BY distance LIMIT 5
) SELECT * FROM nearest_items WHERE distance < 5 ORDER BY distance;

ALTER DATABASE dbname SET hnsw.iterative_scan = off;
```

IVFFlat's default is now `probes = sqrt(lists)`; restore the old behaviour
with:

```sql
ALTER DATABASE dbname SET ivfflat.probes = 1;
```

## Notes

1. `vector` holds up to 16,000 dimensions; HNSW / IVFFlat indexes are limited
   to 2,000 dimensions.
2. `halfvec` indexes support up to 4,000 dimensions, `bit` up to 64,000 bits,
   and `sparsevec` up to 1,000 non-zero elements.
3. Load data before creating indexes; use `CONCURRENTLY` in production.
4. One index per distance function is needed; the query's `ORDER BY` must
   match the index's operator class.
5. Read the HNSW iterative scan and IVFFlat probes changes before upgrading
   to 1.0.
6. A plain mapping becomes a `sparsevec` operand only with `dimensions`; pass
   a `PostgresSparseVector` when the value already knows its index space.

## Related topics

- **[PostGIS](./postgis.md)**: spatial data
- **[Plugin support](./README.md)**: plugin detection
- **[PostgreSQL protocol support](../postgres_specific_features/protocol_support.md)**:
  the extension's capability table
