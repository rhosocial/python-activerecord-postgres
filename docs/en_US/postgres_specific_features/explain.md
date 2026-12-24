# EXPLAIN Support

## Overview

The PostgreSQL backend provides comprehensive support for the `EXPLAIN` statement, enabling query performance analysis and execution plan inspection. This feature integrates with the ActiveRecord query builder through a unified API while exposing PostgreSQL-specific behaviors.

Key capabilities:
- Basic `EXPLAIN` for execution plan visualization
- `EXPLAIN ANALYZE` for actual runtime statistics (all modern versions)
- Multiple output formats: `TEXT`, `XML`, `JSON`, `YAML`
- PostgreSQL's bracketed option syntax (`EXPLAIN (ANALYZE, FORMAT JSON)`)
- Structured result parsing with `PostgresExplainResult`
- Index usage analysis over plan **nodes**, not plan text
- Full sync and async support

## Basic Usage

The query builder and the backend expose two different entry points:

- `Model.query().explain(...).aggregate()` returns the plan as the raw rows the
  server produced (a list of dicts). `.all()` and `.one()` must not be used here:
  they return model instances and raise `ExplainOnModelQueryError` once
  `explain()` is enabled.
- `backend.explain(expression, options)` executes the plan and returns the typed
  `PostgresExplainResult` with the analysis helpers described below.

```python
from rhosocial.activerecord.backend.expression.statements import (
    ExplainFormat,
    ExplainOptions,
)

# Query builder: raw plan rows, interpreted by the backend's own dialect
plan_rows = User.query().where(User.c.email == "alice@example.com").explain().aggregate()

# Backend API: typed result for the same query
query = User.query().where(User.c.email == "alice@example.com")
result = backend.explain(
    query.to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.TEXT),
)

# Inspect the generated SQL prefix and the execution time (seconds)
print(result.sql)       # EXPLAIN (ANALYZE, FORMAT TEXT) SELECT ...
print(result.duration)
```

> `FORMAT JSON` is PostgreSQL's recommended format, and `explain()` resolves to
> it when the caller names no format. The query builder therefore returns a
> JSON document cell; use the backend API when you want the typed plan tree.

### Reading the Result Rows

`EXPLAIN` with `FORMAT TEXT` (the default for the backend API and for
`ExplainOptions(format=ExplainFormat.TEXT)`) returns one row per plan line:

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(format=ExplainFormat.TEXT),
)

for row in result.rows:
    print(row.line)
```

Each row is a `PostgresExplainPlanLine` with a single field:

| Field | Type | Description |
|---|---|---|
| `line` | `str` | One line of the query plan text (e.g. `"Seq Scan on users  (cost=0.00..8.27 rows=1 width=...)"`). |

PostgreSQL returns each plan node as an indented text line in the `"QUERY PLAN"` column. Child nodes are indented deeper and carry a `->` marker; attribute lines such as `Filter:` and `Heap Fetches:` follow the node they describe.

### Reading the Parsed Plan (JSON)

`FORMAT JSON` returns one row whose cell is a document. The backend parses it into
a `PostgresExplainPlanNode` tree and exposes the root as `result.plan`:

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.JSON),
)

root = result.plan
print(root.node_type)          # "Seq Scan", "Index Only Scan", ...
print(root.index_name)         # the index used, when there is one
print(root.relation_name)      # the relation scanned, when there is one
print(root.heap_fetches)       # per-node counter, when ANALYZE ran
for child in root.plans:
    print(child.node_type)
```

The model declares `node_type` (`"Node Type"`), `index_name`
(`"Index Name"`), `relation_name` (`"Relation Name"`), `alias` (`"Alias"`),
`heap_fetches` (`"Heap Fetches"`) and `plans` (`"Plans"`, recursive). Every
other key the server emits (costs, buffer counts, timing) is retained as an
extra on the node and is never used by the analysis.

For a JSON plan `result.rows` is empty (no text lines were invented), `result.plan`
holds the tree, and `result.raw_rows` still holds the server's row unchanged.

## Output Formats

PostgreSQL supports four output formats, all available on any modern server version:

### TEXT Format

Rows are split into plan lines and analysed by node label. This is the format
whose lines the analysis reads directly.

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(format=ExplainFormat.TEXT),
)
# Generates: EXPLAIN (FORMAT TEXT) SELECT ...
```

### JSON Format

The document is parsed into `PostgresExplainPlanNode` and analysed from the
tree. This is the dialect's recommended format.

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(format=ExplainFormat.JSON),
)
# Generates: EXPLAIN (FORMAT JSON) SELECT ...
```

### XML and YAML Formats

The backend keeps these cells as text lines and does **not** model them. Their
analysis verdict is `unknown`, because those documents are prose that the
node-line classifier does not read. Use `TEXT` or `JSON` when you need
`analyze_index_usage()`.

```python
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(format=ExplainFormat.XML),
)
# Generates: EXPLAIN (FORMAT XML) SELECT ...
```

## EXPLAIN ANALYZE

`EXPLAIN ANALYZE` executes the query and returns actual runtime statistics alongside cost estimates. Use it to compare estimated vs. actual row counts and timing.

```python
# Basic ANALYZE
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(analyze=True),
)
# Generates: EXPLAIN (ANALYZE) SELECT ...

# ANALYZE with JSON format
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.JSON),
)
# Generates: EXPLAIN (ANALYZE, FORMAT JSON) SELECT ...

# ANALYZE with YAML format
result = backend.explain(
    User.query().to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.YAML),
)
# Generates: EXPLAIN (ANALYZE, FORMAT YAML) SELECT ...
```

`ANALYZE` is also what makes the covering verdict provable: without it the plan
carries no `Heap Fetches` counter, so `result.heap_fetches` is `None` and the
visibility map is unverified.

**Important Notes:**
- `EXPLAIN ANALYZE` **executes the query** against the database. Avoid using it on write statements in production without understanding the side effects.
- Supported on all modern PostgreSQL versions (no minimum version constraint within the supported range).

## SQL Syntax Generated

PostgreSQL uses a parenthesized option syntax, distinct from MySQL's flat syntax:

```
EXPLAIN [ ( option [, ...] ) ] statement
```

Options are comma-separated inside parentheses:

```python
# No options
# → EXPLAIN SELECT ...

# analyze only
# → EXPLAIN (ANALYZE) SELECT ...

# format only
# → EXPLAIN (FORMAT JSON) SELECT ...

# both analyze and format
# → EXPLAIN (ANALYZE, FORMAT JSON) SELECT ...
```

The `ANALYZE` option always appears before `FORMAT` in the option list.

## Index Usage Analysis

`PostgresExplainResult` classifies the plan's relation accesses. It never
searches the joined plan text for keywords: only lines that begin with a known
node label are nodes, and only nodes produce accesses.

```python
result = backend.explain(
    User.query().where(User.c.email == "alice@example.com").to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.TEXT),
)

usage = result.analyze_index_usage()
print(usage)  # IndexUsage.FULL_SCAN | INDEX_WITH_LOOKUP | COVERING_INDEX | UNKNOWN
print(result.heap_fetches)  # summed "Heap Fetches" counter, or None without ANALYZE

# Convenience properties (each delegates to the enum member above)
if result.is_full_scan:
    print("Warning: sequential scan detected")

if result.is_covering_index:
    print("Optimal: every index access covers its relation")

if result.is_index_used:
    print("An index is being used")
```

`analyze_index_usage()` returns an `IndexUsage` member (the shared vocabulary
from `rhosocial.activerecord.backend.explain`). It is a `str` enum, so
`usage == "covering_index"` still holds.

### Relation Access Rules

Each node contributes at most one relation access:

| Node label | Relation access |
|---|---|
| `Seq Scan`, `Parallel Seq Scan` | table scan |
| `Index Scan`, `Index Scan Backward`, `Parallel Index Scan` | index access that fetches heap rows |
| `Bitmap Heap Scan` + its `Bitmap Index Scan` child (if shown) | one index access that fetches heap rows (the pair is absorbed into one access) |
| `Bitmap Index Scan` with no `Bitmap Heap Scan` above it | index access that fetches heap rows (a bitmap never returns tuples alone) |
| `Index Only Scan`, `Parallel Index Only Scan` | covering access, unless its `Heap Fetches` counter is above zero, in which case it fetched heap rows |
| `Tid Scan`, `Sample Scan`, `Foreign Scan`, `Custom Scan` | relation access the plan cannot classify |
| `CTE Scan`, `Subquery Scan`, `Values Scan`, `Function Scan`, wrapper nodes | no access of its own; its children carry the real accesses |
| joins, sorts, aggregation, `Gather`, `Result`, ... | no access of its own |

Attribute lines (`Filter:`, `Index Cond:`, `Recheck Cond:`, `Rows Removed by
Filter:`, `Heap Fetches:`, `Sort Key:`, `Group Key:`, `Buffers:`, `Planning
Time:`, `Execution Time:`, `Output:`, `Presorted Key:`, `Workers Planned:`,
`Workers Launched:`, `Actual Rows:` and every other `Key: value` line whose key
is not a node label) are details, never nodes. A filter literal such as
`Filter: (note = 'index scan'::text)` or a column named `index_only_scan` has no
effect on the verdict.

### Verdict Precedence

The verdict is **per plan**, aggregated from every relation access, with a fixed
precedence:

| Condition | `analyze_index_usage()` returns |
|---|---|
| any table scan | `full_scan` |
| else any access that fetches heap rows (including an `Index Only Scan` with `Heap Fetches` above zero) | `index_with_lookup` |
| else any unclassifiable relation access (`Foreign Scan`, `Tid Scan`, ...) | `unknown` |
| else covering accesses only | `covering_index` |
| else (no relation access at all, including an empty plan) | `unknown` |

Consequences worth knowing:

- A **mixed** plan is ranked, not reported as `unknown`: `Seq Scan` joined with
  an `Index Only Scan` is `full_scan`, because one relation was read in full.
- A covering claim covers the **whole plan**: a covering side joined with a
  lookup side is `index_with_lookup`, and `is_covering_index` is `False`.
- **Covering requires no heap fetch when ANALYZE counters are present.** With
  `EXPLAIN (ANALYZE)`, `Index Only Scan  ... Heap Fetches: 999` is
  `index_with_lookup`; only `Heap Fetches: 0` supports `covering_index`. The
  counters of several index-only scans are **summed** (each node's counter is
  its own heap tuple count), so one stale-visibility node demotes the plan.
- **Without ANALYZE** (`Heap Fetches` absent) the plan shape is still covering
  and the verdict is `covering_index`, but the visibility map is unverified.
  `result.heap_fetches is None` is how that is exposed.

## Async API

The async backend provides the same interface. Use `await` for the terminal method:

```python
async def analyze_queries():
    # Query builder: raw plan rows
    plan_rows = await User.query().explain().aggregate()

    # Backend API: typed result
    result = await async_backend.explain(
        User.query().to_query_expression(),
        ExplainOptions(analyze=True, format=ExplainFormat.TEXT),
    )

    print(result.analyze_index_usage())
    print(result.heap_fetches)
```

Both variants share one parsing method (`PostgresBackendMixin._parse_explain_result`),
so TEXT and JSON answers are interpreted identically. They never call each other.

## Checking Format Support at Runtime

Use `dialect` methods to guard option availability:

```python
dialect = backend.dialect

# Check ANALYZE support (always True for PostgreSQL)
if dialect.supports_explain_analyze():
    result = backend.explain(
        User.query().to_query_expression(),
        ExplainOptions(analyze=True),
    )

# Check a specific format (all four PostgreSQL formats are always supported)
if dialect.supports_explain_format_json():
    result = backend.explain(
        User.query().to_query_expression(),
        ExplainOptions(format=ExplainFormat.JSON),
    )
```

## Combining EXPLAIN with Complex Queries

The query builder carries the full chain into the plan; `.aggregate()` returns
the raw rows, and the backend API wraps an arbitrary expression:

```python
# JOIN query
plan_rows = (
    User.query()
    .join(Order, User.c.id == Order.c.user_id)
    .where(User.c.status == "active")
    .explain(format=ExplainFormat.JSON)
    .aggregate()
)

# GROUP BY / aggregate
plan_rows = (
    Order.query()
    .group_by(Order.c.user_id)
    .explain(analyze=True)
    .count(Order.c.id)
)

# Subquery
result = backend.explain(
    User.query()
    .where(User.c.id.in_(Order.query().select(Order.c.user_id)))
    .to_query_expression(),
    ExplainOptions(analyze=True, format=ExplainFormat.TEXT),
)
```

## Comparison with MySQL EXPLAIN

Both backends share the same query builder API but differ in SQL syntax and result structure:

| Feature | PostgreSQL | MySQL |
|---|---|---|
| SQL syntax | `EXPLAIN (ANALYZE, FORMAT JSON)` | `EXPLAIN ANALYZE FORMAT=JSON` |
| Option delimiter | Comma-separated, parenthesized | Space-separated, no parentheses |
| Supported formats | TEXT, XML, JSON, YAML | TEXT, JSON (5.6.5+), TREE (8.0.16+) |
| ANALYZE support | All modern versions | 8.0.18+ |
| Result rows | `PostgresExplainPlanLine` (1 field) for TEXT; `plan` (`PostgresExplainPlanNode`) for JSON | `MySQLExplainRow` (12 fields) |
| Covering indicator | `Index Only Scan` with no heap fetch (`Heap Fetches: 0`, or no ANALYZE counters) | `"Using index"` in `extra` column |

## Version Compatibility

| Feature | Minimum PostgreSQL Version |
|---|---|
| Basic `EXPLAIN` | All supported versions |
| `EXPLAIN FORMAT=TEXT/XML/JSON/YAML` | All supported versions |
| `EXPLAIN ANALYZE` | All supported versions |
| `EXPLAIN (ANALYZE, FORMAT JSON)` | All supported versions |

The PostgreSQL backend targets PostgreSQL 9.6 and later; all EXPLAIN features described here are available on 9.6+.

## API Reference

### `ExplainOptions` Fields Used by PostgreSQL

| Field | Type | Default | Description |
|---|---|---|---|
| `analyze` | `bool` | `False` | Emit `ANALYZE` option |
| `format` | `Optional[ExplainFormat]` | `None` | Output format (`TEXT`/`XML`/`JSON`/`YAML`) |

Other `ExplainOptions` fields (such as `verbose`, `buffers`, `timing`, `settings`) are accepted but not yet emitted by the current PostgreSQL dialect implementation.

### `PostgresExplainResult` Methods

| Method / Property | Description |
|---|---|
| `rows` | `List[PostgresExplainPlanLine]` — TEXT plan lines; empty for JSON |
| `plan` | `Optional[PostgresExplainPlanNode]` — parsed JSON plan root; `None` for TEXT/XML/YAML |
| `heap_fetches` | `Optional[int]` — summed `Heap Fetches` counter; `None` when the plan carried no ANALYZE counters |
| `sql` | The full SQL string that was explained |
| `duration` | Query execution time in seconds |
| `raw_rows` | Raw rows as returned by psycopg (list of dicts with `"QUERY PLAN"` key) |
| `analyze_index_usage()` | Returns an `IndexUsage` member: `FULL_SCAN`, `INDEX_WITH_LOOKUP`, `COVERING_INDEX` or `UNKNOWN` |
| `access_summary()` | The per-plan `PostgresPlanAccessSummary` (counts of each access kind) behind the verdict |
| `is_full_scan` | `True` if the plan contains a table scan |
| `is_index_used` | `True` if the plan uses an index (covering or with lookup) |
| `is_covering_index` | `True` if every index access covers its relation |

### `PostgresDialect` Methods

| Method | Return | Description |
|---|---|---|
| `supports_explain_analyze()` | `bool` | Always `True` for PostgreSQL |
| `supports_explain_format_text()`, `_json()`, `_xml()`, `_yaml()` | `bool` | `True`; `supports_explain_format_tree()` and `_traditional()` are `False` |
| `supports_explain_verbose()`, `_costs()`, `_buffers()`, `_timing()`, `_settings()`, `_wal()` | `bool` | Always `True` for PostgreSQL |
| `format_explain_statement(expr)` | `str` | Builds `EXPLAIN [(ANALYZE, FORMAT X)]` prefix |

## Best Practices

- **Use JSON for programmatic analysis when you need the tree.** The backend parses it into `PostgresExplainPlanNode`; `TEXT` is for human inspection. Both feed the same analysis rules.
- **Run `EXPLAIN ANALYZE` before trusting a covering verdict.** Without counters the visibility map is unverified; `heap_fetches is None` says so, and a stale map can turn an "index only" plan into heap fetches at run time.
- **Reserve `EXPLAIN ANALYZE` for development.** The statement executes the query, so use it only when you need actual row counts and timing figures.
- **Combine with index analysis.** Use `result.is_full_scan` as a quick smoke test in integration tests to detect inadvertent sequential scans; treat `unknown` as "the plan did not settle the question", not as a failure.

💡 *AI Prompt: Explain how to use EXPLAIN ANALYZE with JSON format on PostgreSQL to diagnose slow queries in rhosocial-activerecord.*
