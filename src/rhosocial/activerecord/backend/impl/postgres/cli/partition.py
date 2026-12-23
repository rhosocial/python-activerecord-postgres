# src/rhosocial/activerecord/backend/impl/postgres/cli/partition.py
"""partition subcommand - PostgreSQL adapter for the shared backend CLI.

``rhosocial.activerecord.backend.cli.partition`` owns the four shared verbs
(``status`` / ``list`` / ``plan`` / ``apply``), the operation vocabulary, the
rendering and the exit codes. This module supplies what only PostgreSQL knows:
its connection flags, backend factory, table resolver and the factories that
turn command-line text into the nodes the suggestion layer reads.

Definition grammar (``--definition`` and ``--target``, repeatable)::

    NAME=RANGE:FROM..TO          # bounds are comma-separated for multi-column keys
    NAME=LIST:VALUE[,VALUE...]
    NAME=HASH:MODULUS:REMAINDER
    NAME=DEFAULT                 # the DEFAULT partition marker

Subpartition grammar (``--subpartition``)::

    STRATEGY:KEY[,KEY...][:COUNT]  # e.g. RANGE:created_at:4

The adapter answers ``make_definition`` with a
:class:`~rhosocial.activerecord.backend.impl.postgres.partition.PartitionSpec`:
that is the concrete partition shape PostgreSQL's partition suggestions read
(``name`` / ``parent`` / ``bounds`` / ``range_end`` / ``is_leaf``), not a
formatter-side SQL fragment.

Two PostgreSQL-only verbs extend the shared group, because they have real
expression classes here and no shared vocabulary word:

* ``add-default`` -- ``CREATE TABLE ... PARTITION OF ... DEFAULT``
  (:class:`PostgresCreatePartitionStatement` with the default marker).
* ``tree`` -- the recursive catalogue walk of a partition subtree
  (:class:`PostgresPartitionTreeQueryStatement`).
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, Optional, Sequence, Tuple

from rhosocial.activerecord.backend.cli import partition as partition_cli
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.suggestion import (
    PartitionStrategy,
    PartitionSubpartition,
)

from ..partition import PartitionSpec
from .connection import add_connection_args as add_postgres_connection_args
from .connection import create_backend

__all__ = ["PostgresPartitionCliAdapter", "create_parser", "handle"]


# ---------------------------------------------------------------------------
# Text -> node factories
# ---------------------------------------------------------------------------


def _parse_bound(text: str) -> Any:
    """Read one bound value: a keyword, a date, a number, or a literal word.

    RANGE keywords (``MINVALUE`` / ``MAXVALUE``) stay words so the PostgreSQL
    value node can render them as keywords. An ISO date stays a ``date`` and a
    datetime a ``datetime``, because retention compares the bound with a cutoff
    and ``PostgresPartitionValue`` formats each type itself. Everything else is
    an ``int``, a ``Decimal`` when numeric, or the original string.
    """
    value = text.strip()
    if not value:
        raise ValueError("partition bound values must not be empty")
    keyword = value.upper()
    if keyword in {"MINVALUE", "MAXVALUE"}:
        return keyword
    if len(value) == 10:
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        pass
    try:
        return int(value)
    except ValueError:
        pass
    try:
        return Decimal(value)
    except InvalidOperation:
        return value


def _bound_values(text: str) -> Tuple[Any, ...]:
    """Split a comma-separated bound list and parse each item."""
    return tuple(_parse_bound(item) for item in text.split(","))


def _bound_payload(values: Tuple[Any, ...]) -> Any:
    """A scalar for a one-column key, a list for a composite one."""
    return values[0] if len(values) == 1 else list(values)


def _parse_definition(text: str) -> PartitionSpec:
    """Turn ``NAME=VALUE`` into the concrete spec the suggestions consume."""
    name, separator, payload = text.partition("=")
    name = name.strip()
    if not separator or not name:
        raise ValueError("partition definition must be NAME=VALUE, got %r" % text)
    strategy, _, rest = payload.strip().partition(":")
    strategy = strategy.upper()

    if strategy == "DEFAULT":
        return PartitionSpec(
            name=name,
            parent="",
            method="RANGE",
            columns=(),
            bounds={"default": True},
            level=1,
            is_leaf=True,
        )

    if strategy == "RANGE":
        from_text, separator, to_text = rest.partition("..")
        if not separator:
            raise ValueError(
                "a RANGE definition is NAME=RANGE:FROM..TO, got %r" % text
            )
        from_values = _bound_values(from_text)
        to_values = _bound_values(to_text)
        if len(from_values) != len(to_values):
            raise ValueError(
                "a RANGE definition needs one TO value per FROM value, got %r" % text
            )
        return PartitionSpec(
            name=name,
            parent="",
            method="RANGE",
            columns=(),
            bounds={
                "from": _bound_payload(from_values),
                "to": _bound_payload(to_values),
            },
            level=1,
            is_leaf=True,
            range_start=from_values[0] if len(from_values) == 1 else None,
            range_end=to_values[0] if len(to_values) == 1 else None,
        )

    if strategy == "LIST":
        values = _bound_values(rest)
        return PartitionSpec(
            name=name,
            parent="",
            method="LIST",
            columns=(),
            bounds={"values": values},
            level=1,
            is_leaf=True,
        )

    if strategy == "HASH":
        modulus_text, separator, remainder_text = rest.partition(":")
        if not separator:
            raise ValueError(
                "a HASH definition is NAME=HASH:MODULUS:REMAINDER, got %r" % text
            )
        modulus, remainder = int(modulus_text), int(remainder_text)
        if modulus <= 0 or not 0 <= remainder < modulus:
            raise ValueError(
                "a HASH definition needs MODULUS > 0 and 0 <= REMAINDER < MODULUS"
            )
        return PartitionSpec(
            name=name,
            parent="",
            method="HASH",
            columns=(),
            bounds={"modulus": modulus, "remainder": remainder},
            level=1,
            is_leaf=True,
        )

    raise ValueError(
        "unknown partition definition strategy %r (expected RANGE, LIST, HASH or DEFAULT)"
        % strategy
    )


def _parse_subpartition(text: str) -> PartitionSubpartition:
    """Turn ``STRATEGY:KEYS:COUNT`` into the typed subpartition declaration."""
    strategy_text, _, rest = text.partition(":")
    if not strategy_text:
        raise ValueError("subpartition must be STRATEGY:KEYS[:COUNT], got %r" % text)
    keys_text, separator, count_text = rest.partition(":")
    keys = tuple(key.strip() for key in keys_text.split(",") if key.strip())
    count = int(count_text) if separator and count_text.strip() else None
    return PartitionSubpartition(
        strategy=PartitionStrategy(strategy_text.upper()),
        keys=keys,
        count=count,
    )


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class PostgresPartitionCliAdapter:
    """PostgreSQL's half of the shared partition command."""

    def add_connection_args(self, parser: argparse.ArgumentParser) -> None:
        """Add the PostgreSQL connection flags to *parser*."""
        add_postgres_connection_args(parser)

    def open_backend(self, args: argparse.Namespace) -> Any:
        """Return a connected PostgreSQL backend (the shared runner closes it)."""
        return create_backend(args)

    def resolve_table(self, backend: Any, args: argparse.Namespace) -> Table:
        """Return the expression table named by ``--table`` (and its overrides)."""
        name = args.table
        schema = args.schema
        try:
            catalog = args.catalog
        except AttributeError:
            # The backend's own parser has no --catalog; the shared runner's
            # does. An absent override is the same as no override.
            catalog = None
        parts = name.split(".")
        if len(parts) == 2:
            schema = schema or parts[0]
            name = parts[1]
        elif len(parts) == 3:
            catalog = catalog or parts[0]
            schema = schema or parts[1]
            name = parts[2]
        elif len(parts) > 3:
            raise ValueError("table name has too many qualifiers: %r" % args.table)
        return Table(
            backend.dialect,
            name,
            catalog_name=catalog,
            schema_name=schema,
        )

    def make_definition(self, dialect: Any, text: str) -> PartitionSpec:
        """Turn ``NAME=VALUE`` into a PostgreSQL ``PartitionSpec``."""
        return _parse_definition(text)

    def make_subpartition(
        self, dialect: Any, text: str
    ) -> Optional[PartitionSubpartition]:
        """Turn ``STRATEGY:KEYS:COUNT`` into a ``PartitionSubpartition``."""
        return _parse_subpartition(text)


_ADAPTER = PostgresPartitionCliAdapter()


# ---------------------------------------------------------------------------
# PostgreSQL-only verbs
# ---------------------------------------------------------------------------


def _live_scheme(backend: Any, table: Table) -> Optional[str]:
    """The live RANGE/LIST/HASH/EXPRESSION word, or ``None`` when unreadable."""
    try:
        backend.introspector.clear_cache()
        state = backend.introspector.get_partition_state(
            table.name, schema=table.schema_name
        )
    except Exception:  # noqa: BLE001 -- a missing table or no metadata support
        return None
    scheme = state.scheme
    if scheme is None:
        return None
    return scheme.value.upper()


def _handle_add_default(args: argparse.Namespace) -> int:
    """Plan (or, with ``--yes``, create) a DEFAULT partition child table."""
    from ..expression.statements.ddl.partition import PostgresCreatePartitionStatement

    backend = _ADAPTER.open_backend(args)
    try:
        table = _ADAPTER.resolve_table(backend, args)
        scheme = _live_scheme(backend, table)
        if scheme is None:
            print(
                "cannot read a partition scheme for %s: the table is missing "
                "or not partitioned" % table.name,
                file=sys.stderr,
            )
            return partition_cli.EXIT_NO_ACTION
        if scheme not in ("RANGE", "LIST"):
            print(
                "a DEFAULT partition is only valid under a RANGE or LIST "
                "parent, not %s" % scheme,
                file=sys.stderr,
            )
            return partition_cli.EXIT_REFUSED
        name = args.name or "%s_default" % table.name
        statement = PostgresCreatePartitionStatement(
            backend.dialect,
            partition_name=name,
            parent_table=table.name,
            partition_type=scheme,
            partition_values={"default": True},
            schema=table.schema_name,
            parent_schema=table.schema_name,
        )
        sql, params = statement.to_sql()
        print(sql)
        if not args.yes:
            print("not applied: pass --yes to execute the DDL")
            return partition_cli.EXIT_USAGE
        backend.execute(sql, params)
        print("applied: created DEFAULT partition %s" % name)
        return partition_cli.EXIT_ACTION
    finally:
        backend.disconnect()


def _render_tree(rows: Sequence[Dict[str, Any]], fmt: str) -> int:
    """Print the recursive catalogue rows as JSON or a compact table."""
    payload = [dict(row) for row in rows]
    if fmt == "json":
        print(json.dumps(payload, indent=2, default=str))
        return partition_cli.EXIT_ACTION
    print("%-32s %3s %-24s %s" % ("name", "lvl", "parent", "bound"))
    for row in payload:
        bound = str(row.get("bound") or "-").replace("\n", " ")
        line = "%-32s %3d %-24s %s" % (
            str(row.get("name") or ""),
            int(row.get("level") or 0),
            str(row.get("parent") or "-"),
            bound,
        )
        if row.get("row_count") is not None or row.get("total_bytes") is not None:
            line += "  rows=%s bytes=%s" % (
                row.get("row_count"),
                row.get("total_bytes"),
            )
        print(line)
    return partition_cli.EXIT_ACTION


def _handle_tree(args: argparse.Namespace) -> int:
    """Walk a table's whole partition subtree through the catalogue query."""
    from ..expression.statements.ddl.partition import PostgresPartitionTreeQueryStatement

    backend = _ADAPTER.open_backend(args)
    try:
        table = _ADAPTER.resolve_table(backend, args)
        statement = PostgresPartitionTreeQueryStatement(
            backend.dialect,
            root_table=table.name,
            schema=table.schema_name,
            include_stats=args.stats,
        )
        rows = backend.fetch_all(*statement.to_sql())
        return _render_tree(rows, args.format)
    finally:
        backend.disconnect()


_EXTRA_HANDLERS = {
    "add-default": _handle_add_default,
    "tree": _handle_tree,
}


def _register_extra(verbs: Any, adapter: Any) -> None:
    """Add PostgreSQL-only verbs under the shared ``partition`` group."""
    default = verbs.add_parser(
        "add-default",
        help="Create a DEFAULT partition (PostgreSQL 11+)",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    default.add_argument("--table", required=True, help="Partitioned parent table")
    default.add_argument("--schema", default=None, help="Schema override")
    default.add_argument(
        "--name",
        default=None,
        help="DEFAULT partition name (default: <table>_default)",
    )
    default.add_argument(
        "--yes", action="store_true", help="Execute the DDL instead of printing it"
    )
    adapter.add_connection_args(default)

    tree = verbs.add_parser(
        "tree",
        help="Walk the whole partition subtree from the catalogue",
        formatter_class=argparse.RawTextHelpFormatter,
    )
    tree.add_argument("--table", required=True, help="Partitioned root table")
    tree.add_argument("--schema", default=None, help="Schema override")
    tree.add_argument(
        "--no-stats",
        dest="stats",
        action="store_false",
        help="Skip row/size estimates",
    )
    tree.add_argument("--format", choices=("table", "json"), default="table")
    adapter.add_connection_args(tree)


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------


def create_parser(subparsers: Any) -> None:
    """Create the partition subcommand parser and its PostgreSQL extensions."""
    partition_cli.register(subparsers, _ADAPTER, extra=_register_extra)


def handle(args: argparse.Namespace) -> None:
    """Handle the partition subcommand; raise ``SystemExit`` on a non-zero code."""
    if args.is_async:
        print(
            "the partition command is synchronous; --async is not supported",
            file=sys.stderr,
        )
        sys.exit(partition_cli.EXIT_USAGE)
    extra = _EXTRA_HANDLERS.get(args.partition_command)
    try:
        code = extra(args) if extra is not None else partition_cli.run(args, _ADAPTER)
    except KeyboardInterrupt:
        raise
    except Exception as error:  # noqa: BLE001 -- a CLI reports instead of tracebacking
        print("Error: %s" % error, file=sys.stderr)
        sys.exit(1)
    if code:
        sys.exit(code)
