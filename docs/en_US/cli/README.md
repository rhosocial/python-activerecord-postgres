# Command-Line Interface

## Overview

The PostgreSQL backend ships a command-line interface for querying, introspecting and
inspecting a PostgreSQL server without writing Python code. Every command runs through
the backend's own dialect and introspector, so the CLI reports what the library sees
rather than a second implementation that can drift from it.

The commands fall into two categories:

1. **Backend-specific commands** — `info`, `query`, `introspect`, `status`, implemented
   in this package's `cli/` directory.
2. **Core inherited commands** — `named-expression`, `named-procedure`,
   `named-procedure-graph`, `named-migration`, `named-connection`, thin adapters around
   the shared helpers in the core library.

## Invocation

Installing the package registers a script:

```bash
pip install rhosocial-activerecord-postgres
rhosocial-activerecord-postgres <command> [options]
```

The same surface is reachable as a module, which is the spelling used throughout this
page because it works without the script being on `PATH`:

```bash
python -m rhosocial.activerecord.backend.impl.postgres <command> [options]
```

`rhosocial-activerecord-postgres` is declared in `pyproject.toml` under
`[project.scripts]` and dispatches to
`rhosocial.activerecord.backend.impl.postgres.__main__:main`.

Run any command with `--help` for its full option set. Invoking the CLI with no command
prints the list of commands and exits `1`.

## Output Formats

`query`, `introspect`, `status` and the four connection-taking `named-*` commands accept
`-o` / `--output`:

| Format | Description | Rich required |
|--------|-------------|---------------|
| `table` | Human-readable table with borders (default) | Yes |
| `json` | JSON array of objects | No |
| `csv` | Comma-separated values | No |
| `tsv` | Tab-separated values | No |

When Rich is not installed, a request for `table` falls back to `json` automatically
(`create_provider` does the substitution), so the command still produces machine-readable
output instead of failing.

A few implementation details worth knowing:

- `info` offers **only** `table` and `json` (`INFO_OUTPUT_CHOICES`). It prints a single
  object's facts, a shape plain text lays out better than a record table; offering
  `csv`/`tsv` there would advertise two renderings of one row.
- `status all` with `-o csv` or `-o tsv` falls back to nested JSON, because the
  all-sections report is not a flat table.
- `--rich-ascii` switches table borders to `+`, `-` and `|` for terminals without
  Unicode box-drawing characters.
- `named-connection` does not take `-o`: all of its output is plain text.

For scripts, ask with `-o json` rather than parsing a rendered table.

## Connection Arguments

Commands that connect accept these options. Environment variables are read when the
flag is absent; an explicit flag always wins.

| Argument | Environment variable | Default | Description |
|----------|---------------------|---------|-------------|
| `--host` | `POSTGRES_HOST` | `localhost` | Server hostname |
| `--port` | `POSTGRES_PORT` | `5432` | Server port |
| `--database` | `POSTGRES_DATABASE` | none | Database name; required to connect. `introspect` and `status` check it explicitly unless `--named-connection` supplies one |
| `--user` | `POSTGRES_USER` | `postgres` | Authentication user |
| `--password` | `POSTGRES_PASSWORD` | empty | Authentication password |
| `--ssl {auto,require,verify-ca,verify-full,disabled}` | — | `auto` | SSL mode, translated to libpq `sslmode` (see below) |
| `--async` | — | off | Drive `AsyncPostgresBackend` instead of `PostgresBackend` |
| `--named-connection QUALIFIED_NAME` | — | none | Resolve connection settings from a named connection in a Python module (e.g. `myapp.connections.prod_db`) |
| `--conn-param KEY=VALUE` | — | none | Override a named connection parameter; repeatable |

`--ssl` is mapped onto the configuration's `sslmode` field: `auto` → `prefer`,
`require` → `require`, `verify-ca` → `verify-ca`, `verify-full` → `verify-full`,
`disabled` → `disable`. The configuration itself is libpq-shaped, so a named connection
may carry the same keys (`sslmode`, `application_name`, `connect_timeout`, …) and
`--conn-param` overrides them by name.

> The `--ssl` help string mentions `POSTGRES_SSL`, but this implementation resolves the
> mode from the flag and its `auto` default only; it does not read that variable.

Named connection takes precedence: when `--named-connection` is given, the explicit
`--host`/`--port`/... values are not combined with it, and `--conn-param` is applied to
the resolved configuration.

## Backend-Specific Commands

| Command | Purpose | Connection required |
|---------|---------|---------------------|
| `info` | Environment and dialect capability report | No (optional) |
| `query` | Execute one SQL statement | Yes |
| `introspect` | Read the catalogue and operational families | Yes |
| `status` | Server configuration and live state | Yes |
| `partition` | Partition maintenance plans, listings and the capability matrix | Yes |

### info

`info` builds the dialect class and reports what the framework believes this engine can
do. Without a connection and without `--version` it constructs a PostgreSQL 13.0.0
dialect and says so; nothing is read from a server.

```bash
python -m rhosocial.activerecord.backend.impl.postgres info
python -m rhosocial.activerecord.backend.impl.postgres info --version 15.0.0
python -m rhosocial.activerecord.backend.impl.postgres info --database mydb    # connect, adapt, then report
python -m rhosocial.activerecord.backend.impl.postgres info -v                 # per-family detail
python -m rhosocial.activerecord.backend.impl.postgres info -vv                # per-member detail
python -m rhosocial.activerecord.backend.impl.postgres info -o json
```

Options: `-o {table,json}`, `--version VERSION` (simulate a server version), `-v`/`--verbose`
(repeatable: `-v` families, `-vv` member detail), `--rich-ascii`, plus the connection
arguments.

With `--database` or `--named-connection` the command connects, runs
`introspect_and_adapt()`, and reports the server's actual version. A connection failure
does not abort the report: it logs a warning and falls back to the constructed dialect.

The `-o json` document has these top-level keys:

| Section | Content |
|---------|---------|
| `database` | `type` (`postgresql`), `version`, `version_tuple`, `connected` |
| `server` | `version`, `variables`, `source`, `connected`. `variables` is read from the existing `pg_settings` status introspector; `source` names it, or says it is unavailable |
| `features` | `extensions`, each with `installed`, `available`, and `version`/`schema` when known. Empty without a connection |
| `capabilities` | Capability matrix grouped by protocol family: per protocol `supported`, `total`, `percentage`, `origin` |
| `capability_surface` | The group-level view: `target`, `dialect_class`, `groups`, `generic_groups`, `specific_groups`, `differences`, `totals`. Member detail is included only at `-vv` |
| `suggestions` | The `*SuggestionSupport` protocols the dialect implements |
| `protocols` | Compatibility alias of `capabilities`, kept for one release cycle |

A capability's `origin` says who implements it: `reuse` (inherited from core unchanged),
`override` (core declares it, this backend replaces it), `proprietary` (this backend's
own vocabulary), `not-supported` (the protocol is not implemented).

See [Command Line: Inspecting Dialect Support](../cli.md) for how to read the report.

### query

Execute one SQL statement, read from the positional argument, `-f/--file`, or stdin
(whichever is supplied first; the positional argument wins when both are given).

```bash
python -m rhosocial.activerecord.backend.impl.postgres query \
    --host localhost --port 5432 --database mydb \
    --user postgres --password secret \
    "SELECT * FROM users LIMIT 10"

python -m rhosocial.activerecord.backend.impl.postgres query --database mydb -f query.sql

python -m rhosocial.activerecord.backend.impl.postgres query \
    --named-connection myapp.connections.prod_db "SELECT 1"
```

Options: `-o {table,json,csv,tsv}`, `--log-level` (default `INFO`), `--rich-ascii`,
`-f/--file FILE`, plus the connection arguments.

The command refuses more than one statement: a `;` before the final one is an error
(exit `1`). Missing SQL, a missing file, a connection error and a query error also exit
`1`. Results carry the affected-row count and duration, and are then rendered in the
chosen format.

### introspect

Read metadata from a live server. Every answer comes from the backend's introspector,
so the CLI exposes exactly the objects, types and parsing the library uses.

```bash
python -m rhosocial.activerecord.backend.impl.postgres introspect <TYPE> [NAME] [OPTIONS]

# Tables, columns and the constraints around them
python -m rhosocial.activerecord.backend.impl.postgres introspect tables --database mydb
python -m rhosocial.activerecord.backend.impl.postgres introspect columns orders --database mydb
python -m rhosocial.activerecord.backend.impl.postgres introspect indexes orders --database mydb
python -m rhosocial.activerecord.backend.impl.postgres introspect foreign-keys orders --database mydb
```

#### Introspection types

The parser offers exactly the twenty-five types below, in this order. `NAME` means the
object the type answers for; the rule is fixed per type and never silently dropped.

| Type | Reads | `NAME` |
|------|-------|--------|
| `tables` | `information_schema.tables` | Refused; `--include-system` widens the listing |
| `views` | `information_schema.views` | Optional: one view, with its definition |
| `columns` | `information_schema.columns` | Required: the table |
| `indexes` | `pg_index`, `pg_class`, `pg_attribute` | Required: the table; includes the primary key |
| `foreign-keys` | `information_schema.*` | Required: the table; the columns each side names |
| `triggers` | `information_schema.triggers` | Optional: narrowed to one table |
| `database` | `information_schema.schemata`, `pg_database` | Refused: describes the connected database |
| `extensions` | `pg_extension` | Optional: one extension, with version and comment |
| `materialized-views` | `pg_matviews`, `pg_class`, `pg_namespace` | Optional: one view; definition, plus whether a unique index backs `REFRESH … CONCURRENTLY` |
| `sequences` | `information_schema.sequences`, `pg_sequences` | Optional: one sequence. `last_value` and `cache_size` come from `pg_sequences` (PostgreSQL 10+); on an older server both are reported absent rather than invented |
| `partitions` | partition catalogue | Required: the parent table; the scheme and each child's bound. A non-partitioned table is an error |
| `routines` | routine catalogue | Optional: a name narrows the listing, because functions can share a name and differ by argument list |
| `types` | type catalogue | Optional: one type |
| `operators` | operator catalogue | Optional: one operator |
| `operator-classes` | operator-class catalogue | Optional: one operator class |
| `operator-families` | operator-family catalogue | Optional: one operator family |
| `table-storage` | table listing projection | Required: the table; total, data and index bytes plus the row estimate |
| `unused-indexes` | statistics collector | Refused: indexes unused since the statistics were reset |
| `table-stats` | statistics collector | Refused: per-table usage counters |
| `runtime` | statistics collector | Refused: live runtime measurements |
| `index-stats` | statistics collector | Refused: per-index usage counters |
| `dependencies` | dependency catalogue | Optional: one object's edges; the whole graph without a name |
| `column-profiles` | `pg_stats` or the rows | Required: the table whose columns are profiled |
| `value-samples` | the rows | Required: the left table; `--column` names the column |
| `join-coverage` | the rows | Required: the left table; `--column`, `--right-table` and `--right-column` complete the pair |

`--include-system` widens `tables` and `materialized-views`; on other types it has no
effect. `--column` is accepted only by `value-samples` and `join-coverage`, and
`--right-table`/`--right-column` only by `join-coverage`; a flag outside its family is
refused rather than ignored.

#### Capability gate and exit codes

The backend connects and adapts the dialect before deciding anything, then checks the
type's `supports_*` switch. A family this server cannot answer is refused **before a
statement is sent**:

```text
Error: <type> introspection is not supported by this server
```

DDL extraction is not offered at all: `supports_ddl_extraction` answers `False` for
every PostgreSQL server, so a `ddl` type would advertise a question this backend can
never answer.

| Exit | Meaning |
|------|---------|
| `0` | Answered. An empty listing is a successful answer to a family question |
| `1` | Could not finish: connection or query failure, missing `--database`, missing required `NAME`, a named object not found, a table that is not partitioned |
| `2` | Declined: unsupported family, unknown type (argparse), a name the type does not take, `--column`/`--right-*` outside its family |

The connection fixes the scope: one run answers for the database it connected to (the
connection's default schema), and a CLI process opens one connection, answers and closes
it, so no result is cached between runs.

### status

Report the connected server's configuration and live state.

```bash
python -m rhosocial.activerecord.backend.impl.postgres status all --database mydb
python -m rhosocial.activerecord.backend.impl.postgres status config --database mydb
python -m rhosocial.activerecord.backend.impl.postgres status all --database mydb -o json
```

The positional type is one of `all` (default), `config`, `performance`, `connections`,
`storage`, `databases`, `users`. `all` adds the PostgreSQL-specific sections
`extensions`, `wal` (write-ahead logging), `replication`, `archive` and `security`
alongside the standard ones, and serialises the whole report under `-o json`.

Options: `-o {table,json,csv,tsv}` (with `csv`/`tsv` falling back to JSON for `all`),
`-v/--verbose` for additional columns, `--rich-ascii`, plus the connection arguments. `--database` or `--named-connection` is required.

### partition

Partition maintenance: the shared `status` / `list` / `plan` / `apply` verbs
plus PostgreSQL's `add-default` and `tree`.

```bash
python -m rhosocial.activerecord.backend.impl.postgres partition status
python -m rhosocial.activerecord.backend.impl.postgres partition list --table orders
python -m rhosocial.activerecord.backend.impl.postgres partition plan --table orders --op build --key created_at
python -m rhosocial.activerecord.backend.impl.postgres partition plan --table orders --op table_drop
python -m rhosocial.activerecord.backend.impl.postgres partition apply --table orders --op table_drop --yes
python -m rhosocial.activerecord.backend.impl.postgres partition add-default --table orders --yes
python -m rhosocial.activerecord.backend.impl.postgres partition tree --table orders
```

`status` prints the operation matrix (probe, value, protocol implemented or
absent). `plan` renders the suggestion without executing it; `apply` executes a
valued chain only with `--yes`. The exit codes are shared: `0` action, `1`
refused, `2` no action, `3` structurally absent, `4` usage (including `apply`
without `--yes`), `5` execution failed. `build` (the CREATE-time clause) and
`table_drop` (the whole-table DROP) have no direct-statement probe, so the
equivalent-support note never applies to them.

Live walkthrough:
`src/rhosocial/activerecord/backend/impl/postgres/examples/partition_cli_regression.ps1`.

## Core Inherited Commands

These commands are inherited from the core `python-activerecord` library and behave
identically across backends. Each file in this package's `cli/` is a thin adapter that
passes PostgreSQL connection construction and output providers to the shared helper.

| Command | Shared helper | Purpose |
|---------|---------------|---------|
| `named-expression` | `backend.named_expression.cli` | Execute a type-safe parameterized SQL callable defined in Python |
| `named-procedure` | `backend.named_expression.cli_procedure` | Execute a multi-query Python procedure object with transaction orchestration |
| `named-procedure-graph` | `backend.named_expression.cli_procedure_graph` | Execute or inspect a DAG of procedures |
| `named-migration` | `backend.migration.cli` | Run a named migration up or down, with optional dependency tracking |
| `named-connection` | `backend.named_connection.cli` | List, show and preview named connection configurations |

The shared expressions, procedures and migrations are Python objects looked up by fully
qualified name (FQN); they are not SQL stored procedures, and PostgreSQL's own
`CREATE PROCEDURE`/`CALL` is unrelated.

### named-connection

Manage named connection profiles without connecting to a database.

```bash
# List every connection exported by a module
python -m rhosocial.activerecord.backend.impl.postgres named-connection --list myapp.connections

# Show one profile (secrets masked)
python -m rhosocial.activerecord.backend.impl.postgres named-connection --show myapp.connections.prod_db

# Resolve the configuration to JSON without connecting (dry run)
python -m rhosocial.activerecord.backend.impl.postgres named-connection --describe myapp.connections.prod_db
```

Options: `--list`, `--show QUALIFIED_NAME`, `--describe QUALIFIED_NAME`, `--param KEY=VALUE`
(repeatable). A positional `qualified_name` is also accepted; `--list` uses it as the
module to scan. This command takes neither connection nor output arguments.

### named-expression

Execute a named expression defined as a Python callable.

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

Options: `-e/--example NAME` (detail for one expression in a module),
`--param KEY=VALUE` (repeatable), `--describe`, `--dry-run`, `--list`, `--force` (allow
non-SELECT statements), `--explain` (run EXPLAIN and interpret the plan),
`--dialect-version VERSION` (probe capabilities at a given PostgreSQL version), plus
connection arguments and `-o`.

### named-procedure

Execute a named procedure — a Python object orchestrating several queries, not a SQL
stored procedure.

```bash
python -m rhosocial.activerecord.backend.impl.postgres named-procedure \
    myapp.procedures.monthly_report --database mydb --param month=2026-03

python -m rhosocial.activerecord.backend.impl.postgres named-procedure \
    myapp.procedures.monthly_report --database mydb --param month=2026-03 --transaction step
```

Options: `--param KEY=VALUE` (repeatable), `--describe`, `--dry-run`, `--list`,
`--transaction {auto,step,none}` (`auto` commits the whole run, `step` commits each step,
`none` runs without a transaction), plus connection arguments and `-o`.

### named-procedure-graph

Execute or inspect a procedure graph (a DAG of named procedures).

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

Options: `--params PARAMS_JSON`, `--describe`, `--dry-run`, `--list`, `--validate`
(cycles and unknown dependencies), `--waves` (wave decomposition), `--format {json,table,text}`,
`--trace` (execution trace), plus connection arguments and `-o`.

### named-migration

Run a named migration. The direction is a flag, `--direction {up,down}` (default `up`),
not a positional subcommand; the single positional argument is the migration's
fully qualified name.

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

Options:

| Option | Description |
|--------|-------------|
| `--direction {up,down}` | Migration direction, default `up` |
| `--record-store PATH_OR_FQN` | JSON file or `MigrationRecordStore` class FQN; enables dependency checks, duplicate protection and execution recording |
| `--dry-run` | Render the plan without applying it |
| `--describe` | Show migration details without executing |
| `--list` | List discoverable migrations in the given module |
| `--param KEY=VALUE` | Migration parameter; repeatable |
| `--all` | Apply all pending migrations in the module in dependency order; requires `--record-store`; mutually exclusive with `--list`/`--describe` |
| `--single-transaction` | With `--all`, wrap the whole batch in one transaction |

Plus connection arguments and `-o`. Runnable demo scripts live in
`src/rhosocial/activerecord/backend/impl/postgres/examples/named_migrations/`; shell
examples for the CLI itself are under `src/rhosocial/activerecord/backend/impl/postgres/examples/cli/bash/`.

## Exit Codes

| Code | Meaning |
|------|---------|
| `0` | Success |
| `1` | Incomplete or failed run: no command, missing required argument, connection or query failure, missing file, named object not found |
| `2` | A request the command declines: unsupported introspection family, a name or flag the chosen type does not take, argparse-level error |

## Architecture

```
backend/impl/postgres/
├── __main__.py          # Entry point: builds the parser, dispatches to handlers
└── cli/
    ├── __init__.py      # COMMAND_NAMES, register_commands()
    ├── connection.py    # Connection arguments and backend construction
    ├── output.py        # Output provider factory and format lists
    ├── info.py          # 'info' handler
    ├── query.py         # 'query' handler
    ├── introspect.py    # 'introspect' handler, type and NAME rule tables
    ├── status.py        # 'status' handler
    └── named_*.py       # Thin adapters for the core inherited commands
```

## See Also

- [Command Line: Inspecting Dialect Support](../cli.md) — reading `info` and the capability surface
- [Installation guide](../installation_and_configuration/installation.md) — installing the package and the `rich` extra
- [Connection configuration](../installation_and_configuration/configuration.md) — `PostgresConnectionConfig` fields
- [SSL/TLS configuration](../installation_and_configuration/ssl.md) — SSL modes in depth
- [Introspection](../postgres_specific_features/introspection.md) — the library-side introspection model
- [Migrations overview](../migration/README.md) — named migrations and the migration framework
