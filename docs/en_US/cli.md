# Command Line: Inspecting Dialect Support

The PostgreSQL backend ships a CLI for answering, without writing code, what this
dialect answers and where it differs from the shared vocabulary — and, once
connected, what the server's own catalogue actually holds.

```bash
python -m rhosocial.activerecord.backend.impl.postgres --help
```

Subcommands: `info`, `query`, `introspect`, `status`, `partition`,
`named-expression`, `named-procedure`, `named-procedure-graph`,
`named-migration`, `named-connection`.

## `info`: no database needed

`info` builds the dialect class and connects to nothing:

```bash
python -m rhosocial.activerecord.backend.impl.postgres info
python -m rhosocial.activerecord.backend.impl.postgres info -v
python -m rhosocial.activerecord.backend.impl.postgres info -vv
python -m rhosocial.activerecord.backend.impl.postgres info -o json
```

This is the entry point for "what does the framework believe this engine can do".
It answers the **capability surface**, not "what the server currently has".

With no connection and no `--version`, it builds a PostgreSQL 13.0.0 dialect and
says so:

```text
PostgreSQL Version: 13.0.0 (default value - no database connection)
```

Pass `--version 16.0.0` to ask the same question at another server version, or
pass `--database` with the connection arguments below to let a real server set
the version.

### Reading the output

The command ends with a section like this (measured on the default 13.0.0 class):

```text
Capability Groups (support degree):
  158 groups (48 generic, 110 specific); 1342 members: 468 reuse, 317 override, 557 proprietary; 874 answers differ from the shared vocabulary

  Shared vocabulary (generic layer)
    constraint                           23 members  (23 reuse)  yes=10 no=3
    ddl_table                            38 members  (38 reuse)  yes=9 no=8
    ...
  This backend's own vocabulary (specific layer)
    data_type_formatting                160 members  (160 proprietary)  yes=74 no=6
    introspection                        86 members  (39 override, 47 proprietary)  yes=23 no=2
    ...
```

The four counts are **provenance**, not switch values:

| Word | Means |
|------|-------|
| `reuse` | generic's implementation is in force |
| `override` | this backend replaced generic's |
| `proprietary` | vocabulary generic never declared — this engine's own |
| `absent` | nothing declares it |

Switches get their own tally, `yes=… no=…`. An `unresolved=…` entry means that
probe raised — usually an insufficient server version or a missing compile-time
extension, and **not** a refusal. On this backend's offline surface the
`unresolved` tally is zero for every group: extension-dependent probes answer
`no` rather than raise, and the dialect itself is built at the default 13.0.0. The
entry is still the one to look for, because a `no` that came from a failed probe is
a statement about the probe, not about the engine.

`-v` appends the difference list, member by member. For PostgreSQL it holds 110
`<backend>:` groups and 874 members, and no `generic:` group: this dialect reuses
the shared vocabulary wholesale rather than rewriting any of its groups, so every
difference sits in vocabulary the shared layer never declared.

### `-vv`: the diagnostic view

`-vv` adds a line per member with the **answer, the provenance, and the class
whose declaration is in force**:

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

The column after `<-` is the one worth reading:

- provider is a **domain mixin** (`PostgresExplainMixin` above) → normal; the
  answer belongs to the domain it is about.
- provider is the **dialect class itself** (`PostgresDialect` above) → the answer
  was written in the composition skeleton, which is not a capability domain. The
  three-member `dialect` group is that shape: the group exists, but the mixin
  that should own the question does not.
- a switch shows `unresolved(…)` → it depends on the server, and must not be read
  as a refusal.

### `-o json`

The same structure appears under the `capability_surface` key: `target`,
`dialect_class`, `groups`, `generic_groups`, `specific_groups`, `differences`,
`totals`:

```text
"capability_surface": {
  "target": "postgres",
  "dialect_class": "PostgresDialect",
  "totals": { "groups": 158, "generic_groups": 48, "specific_groups": 110,
              "members": 1342, "reuse": 468, "override": 317,
              "proprietary": 557, "differences": 874 }
}
```

Per-member detail is **not** carried by default — it repeats a fully-qualified
class name per member and dominates the payload — and is present only at `-vv`.
The rest of the JSON is the environment report (`database`, `server`,
`features.extensions`), the older protocol-family `capabilities` view and
`suggestions`.

## `rich` is optional

With it installed the same command renders a table; without it, JSON. Both are
correct outcomes rather than a degradation:

```bash
pip install rich          # if you want the table
```

When calling the CLI from a script, do not depend on the format — ask with
`-o json`.

## After connecting: `status` and `introspect`

`info` reports what the **dialect class** answers. To learn what **this server**
does, connect first.

### `status`: the server's live configuration and state

```bash
python -m rhosocial.activerecord.backend.impl.postgres status all \
  --host 127.0.0.1 --port 5432 --database app --user postgres --password secret
```

`--database` (or `--named-connection`) is required. The positional type is one
of `all` (default), `config`, `performance`, `connections`, `storage`,
`databases`, `users`; `-o json` serialises the whole report.

Against a PostgreSQL 18.7 server, `status all -o json` returns
`server_version`, `server_vendor`, `session` (`user`, `database`, `schema`,
`host`, `ssl_enabled`, `ssl_cipher`), `configuration` (read from `pg_settings`),
`performance`, `connections`, `storage`, `databases`, `users`, and the
PostgreSQL-specific `extensions`, `wal`, `replication`, `archive`, `security`.
These are live values, complementing `info`'s static answers.

### `introspect`: the catalogue

```bash
python -m rhosocial.activerecord.backend.impl.postgres introspect tables -o json
python -m rhosocial.activerecord.backend.impl.postgres introspect columns orders -o json
python -m rhosocial.activerecord.backend.impl.postgres introspect indexes orders -o json
python -m rhosocial.activerecord.backend.impl.postgres introspect foreign-keys orders -o json
```

This reads the catalogue: which tables, columns, indexes, constraints, views,
routines, extensions, materialized views, sequences, partitions, types,
operators and operator families really exist. It is a different question from
the capability surface — the surface says "which statements can I render",
introspection says "what the database actually holds".

The full type list is `tables`, `views`, `columns`, `indexes`, `foreign-keys`,
`triggers`, `database`, `extensions`, `materialized-views`, `sequences`,
`partitions`, `routines`, `types`, `operators`, `operator-classes`,
`operator-families`, `table-storage`, `unused-indexes`, `table-stats`,
`runtime`, `index-stats`, `dependencies`, `column-profiles`, `value-samples`,
`join-coverage`. A `NAME` is required for the per-table families (`columns`,
`indexes`, `foreign-keys`, `table-storage`, `column-profiles`, `partitions`),
optional for the catalogue families that can also answer for one object
(`views`, `triggers`, `extensions`, `materialized-views`, `sequences`,
`routines`, `types`, …), and refused for `tables`, `database` and the counter
listings. `--include-system` widens the listing; `--column`, `--right-table` and
`--right-column` carry the extra names that `value-samples` and `join-coverage`
need.

An abridged column row and index row (first fields shown) look like this:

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

DDL extraction is deliberately not offered: `supports_ddl_extraction` answers
`False` for every PostgreSQL server, so a `ddl` type would advertise a question
this backend can never answer.

### The version changes the answers

After connecting, the backend runs `introspect_and_adapt()`, writing the server's
real version into the dialect. Only then do `supports_*()` answers reflect **that
server** rather than the class's defaults. The same backend therefore:

- answers "what the class can do" in a bare `info` (the conservative answer at
  the default 13.0.0);
- may answer differently for the same question once connected and adapted.

The CLI does both steps whenever it is given a database: `info` with
`--database`, `status`, and `introspect` all connect and then adapt. To decide
whether a version- or extension-gated feature is usable, the order matters:
connect, adapt, then ask.

The clearest case is an extension. Offline, the `pgroonga` group answers
`yes=0 no=10`; connect the same `info` to a server with `pgroonga` installed and
the same group answers `yes=10 no=0`, while `features.extensions` reports the
installed version. That is what a server-dependent probe does when the server
becomes knowable.

A probe that reads `unresolved(…)` offline is the same situation with a raised
exception instead of a provisional `no`: once connected, the reason (server
version or installed extension) is known, and the answer becomes a definite
`True` or `False`. Neither `no` nor `unresolved` is a refusal by the dialect.

## `partition`: maintenance plans and exit codes

The partition group exposes the shared verbs `status`, `list`, `plan` and
`apply`, plus PostgreSQL's own `add-default` (create a DEFAULT child) and
`tree` (recursive catalogue walk):

```bash
python -m rhosocial.activerecord.backend.impl.postgres partition status
python -m rhosocial.activerecord.backend.impl.postgres partition status --table orders
python -m rhosocial.activerecord.backend.impl.postgres partition list --table orders
python -m rhosocial.activerecord.backend.impl.postgres partition tree --table orders --no-stats
python -m rhosocial.activerecord.backend.impl.postgres partition plan --table orders --op build --key created_at
python -m rhosocial.activerecord.backend.impl.postgres partition plan --table orders --op table_drop
python -m rhosocial.activerecord.backend.impl.postgres partition apply --table orders --op table_drop --yes
```

`status` prints the operation matrix: for each operation, its capability probe,
the probe's value, and whether the dialect implements the suggestion protocol
(`implemented` / `absent`). `build` is the CREATE-time partition clause and
`table_drop` is the whole-table DROP. `plan` renders the suggestion and executes
nothing; `apply` executes a valued chain only with `--yes`.

Exit codes are shared by every backend:

| Exit | Meaning |
|------|---------|
| `0` | action: a valued suggestion, or a successful listing/status |
| `1` | refused: no mechanism for the request; `alternatives` names what to try instead |
| `2` | no action: a satisfied no-op (for example retention with nothing to drop) |
| `3` | structurally absent: the backend does not implement the operation's suggestion protocol |
| `4` | usage: a missing argument, an unknown strategy, or `apply` without `--yes` |
| `5` | execution failed: a statement in the applied chain raised |

The equivalent-support note (`this backend has no direct statement for the
operation; the chain uses an equivalent mechanism`) appears when the capability
probe says `False` but the suggestion is still valued. `build` and `table_drop`
have no probe of their own, so the note never applies to them; a refusal prints
its alternatives instead.

## The same implementation, from code

The CLI and your code use one kernel:

```python
from rhosocial.activerecord.backend.dialect import describe_dialect
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect

surface = describe_dialect(PostgresDialect())                               # summary
detailed = describe_dialect(PostgresDialect(), include_member_detail=True)  # diagnostic
```

`describe_dialect` needs only the dialect class, never a connection — the same
reason `info` works offline.

## See also

- **[CLI usage](cli/README.md)** — installing, invoking, and running every subcommand
- **[Dialect](postgres_specific_features/dialect.md)** — this backend's own
  implementation
- **[Introspection](postgres_specific_features/introspection.md)** — the
  capabilities it exposes
- **[The Generic and Specific Layers](https://github.com/Rhosocial/python-activerecord/blob/main/docs/en_US/backend/capability-surface.md)** —
  groups, provenance states and composition strategies
