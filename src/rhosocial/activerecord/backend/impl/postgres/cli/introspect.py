# src/rhosocial/activerecord/backend/impl/postgres/cli/introspect.py
"""introspect subcommand - Database introspection.

PostgreSQL introspect includes the 'extensions' type in addition to
the standard types, plus the two schema-object families this backend
answers for on its own: materialized views and sequences. The families the
catalog and the statistics collector answer beside the schema structure --
unused indexes, usage counters, runtime metrics, dependencies and the
data profiles -- are offered too: the dialect declares it can answer them,
so the CLI has to be able to ask.

DDL extraction is deliberately not offered here. ``supports_ddl_extraction``
answers False for every PostgreSQL server, so a ``ddl`` type would advertise a
question this backend can never answer. The formatter and expression stay in
place for when a real assembly lands; only the CLI surface omits the type.

A type either lists a family or, when it names a single catalogue object,
answers for that one object; ``NAME`` is required, optional or refused
according to which of the two it is, and never silently dropped. The rule per
type lives in ``_NAME_RULE`` and is applied by one validator, so a family
cannot be added without deciding what its NAME means.
"""

import argparse
import sys
from dataclasses import asdict, is_dataclass
from enum import Enum
from typing import Any, Callable, Dict, List, Optional

from rhosocial.activerecord.backend.dialect.base import SQLDialectBase
from rhosocial.activerecord.backend.impl.postgres.async_support import run_coroutine
from rhosocial.activerecord.backend.impl.postgres.backend.async_backend import AsyncPostgresBackend
from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.errors import ConnectionError, QueryError
from rhosocial.activerecord.backend.introspection.status import ExtensionInfo

from .connection import add_connection_args, resolve_connection_config_from_args
from ._args import CliArgs
from ._protocols import ModelDump
from .output import OUTPUT_CHOICES, create_provider

#: CLI type -> the dialect support switch that answers for it.
#:
#: The advertised list is derived from this mapping, so a type cannot be
#: offered without saying which switch decides whether the connected server
#: can answer it. A type whose switch is False is refused when handled, rather
#: than run and answered with an empty list: "this server cannot report
#: sequences" and "this database has no sequences" are different answers.
#:
#: One entry per family this backend answers independently, whether the answer
#: comes from the catalog, from the statistics collector or from the rows
#: themselves.
_TYPE_CAPABILITIES = {
    "tables": "supports_table_introspection",
    "views": "supports_view_introspection",
    "columns": "supports_column_introspection",
    "indexes": "supports_index_introspection",
    "foreign-keys": "supports_foreign_key_introspection",
    "triggers": "supports_trigger_introspection",
    "database": "supports_database_info",
    "extensions": "supports_extension_introspection",
    "materialized-views": "supports_materialized_view_introspection",
    "sequences": "supports_sequence_introspection",
    # The schema-object families that were previously reachable only through
    # hand-written catalog SQL. Each reads its own pg_catalog relation.
    # Partition metadata is the one family whose switch lives in the partition
    # protocol rather than this introspection mixin: core asks every dialect
    # ``supports_partition_metadata_introspection`` there, PostgreSQL answers
    # PG 10+, and this listing is the question that switch gates. There is no
    # second partition spelling here.
    "partitions": "supports_partition_metadata_introspection",
    "routines": "supports_routine_introspection",
    "types": "supports_type_introspection",
    "operators": "supports_operator_introspection",
    "operator-classes": "supports_operator_class_introspection",
    "operator-families": "supports_operator_family_introspection",
    # The per-table storage family answers for one table: the three size
    # figures ride the listing's projection, and this type asks it for one
    # name rather than making the caller read the whole listing.
    "table-storage": "supports_table_storage_introspection",
    # The operational families, read from the statistics collector rather
    # than the catalog: how the server is behaving, not what it contains.
    # They are listings over the connection's scope, so none takes a name --
    # ``dependencies`` may be narrowed to one object's edges but answers the
    # whole graph without one.
    "unused-indexes": "supports_unused_indexes_detection",
    "table-stats": "supports_table_stats",
    "runtime": "supports_runtime_stats",
    "index-stats": "supports_index_stats",
    "dependencies": "supports_object_dependencies",
    # The one-object data families: the profiles of one table or one column
    # of it. They read pg_stats or the rows themselves, and every answer
    # carries how it was produced so the caller need not assume which.
    "column-profiles": "supports_column_data_profile",
    "value-samples": "supports_column_value_sample",
    "join-coverage": "supports_join_coverage",
}

INTROSPECT_TYPES = list(_TYPE_CAPABILITIES)

#: What the optional NAME positional means for each type.
#:
#: ``required`` -- the type asks about one table and cannot be answered without
#: it. ``optional`` -- a catalogue family that can also answer for one member,
#: so a given name narrows it (and a name that matches nothing is an error, not
#: an empty list). ``forbidden`` -- the family has no single-member question
#: here, so a name would read as a filter that matched everything.
#:
#: The order is the order ``_TYPE_CAPABILITIES`` declares and the parser and
#: ``--help`` print, and the two tables cover the same keys: a type offered
#: without a rule is a type whose NAME decision nobody has made.
#:
#: ``tables`` stays one. Answering for one table would fill in its columns,
#: indexes and foreign keys, which is the aggregate this command deliberately
#: dropped. ``table-storage`` is the opposite case: its three figures are that
#: table's own, so the name *is* the question.
_NAME_RULE = {
    "tables": "forbidden",
    "views": "optional",
    "columns": "required",
    "indexes": "required",
    "foreign-keys": "required",
    "triggers": "optional",
    "database": "forbidden",
    "extensions": "optional",
    "materialized-views": "optional",
    "sequences": "optional",
    # A partition listing asks about one parent table, so the name is the
    # question. The rest are catalogue families that a name narrows.
    "partitions": "required",
    "routines": "optional",
    "types": "optional",
    "operators": "optional",
    "operator-classes": "optional",
    "operator-families": "optional",
    "table-storage": "required",
    # The four listings over the statistics collector's scope describe what the
    # connection can see, not one object in it, so none takes a name -- the way
    # ``tables`` does not. ``dependencies`` is not one of them: one object's
    # edges are a real question, so a name narrows rather than being refused.
    "unused-indexes": "forbidden",
    "table-stats": "forbidden",
    "runtime": "forbidden",
    "index-stats": "forbidden",
    "dependencies": "optional",
    # The one-object data families: the profiles of one table's columns,
    # and the samples of one of them.
    "column-profiles": "required",
    "value-samples": "required",
    # ``join-coverage`` asks about two tables; the left one is NAME, so it is
    # required here the way the right one is required on its own flag.
    "join-coverage": "required",
}


def _capability_of(
    dialect: SQLDialectBase, switch: str
) -> Optional[Callable[[], bool]]:
    """Return the dialect method ``switch`` names.

    Each capability is selected by an explicit branch over a declared
    member; the switch string is never resolved as an attribute.
    """
    if switch == "supports_table_introspection":
        return dialect.supports_table_introspection
    if switch == "supports_view_introspection":
        return dialect.supports_view_introspection
    if switch == "supports_column_introspection":
        return dialect.supports_column_introspection
    if switch == "supports_index_introspection":
        return dialect.supports_index_introspection
    if switch == "supports_foreign_key_introspection":
        return dialect.supports_foreign_key_introspection
    if switch == "supports_trigger_introspection":
        return dialect.supports_trigger_introspection
    if switch == "supports_database_info":
        return dialect.supports_database_info
    if switch == "supports_extension_introspection":
        return dialect.supports_extension_introspection
    if switch == "supports_materialized_view_introspection":
        return dialect.supports_materialized_view_introspection
    if switch == "supports_sequence_introspection":
        return dialect.supports_sequence_introspection
    if switch == "supports_partition_metadata_introspection":
        return dialect.supports_partition_metadata_introspection
    if switch == "supports_routine_introspection":
        return dialect.supports_routine_introspection
    if switch == "supports_type_introspection":
        return dialect.supports_type_introspection
    if switch == "supports_operator_introspection":
        return dialect.supports_operator_introspection
    if switch == "supports_operator_class_introspection":
        return dialect.supports_operator_class_introspection
    if switch == "supports_operator_family_introspection":
        return dialect.supports_operator_family_introspection
    if switch == "supports_table_storage_introspection":
        return dialect.supports_table_storage_introspection
    if switch == "supports_unused_indexes_detection":
        return dialect.supports_unused_indexes_detection
    if switch == "supports_table_stats":
        return dialect.supports_table_stats
    if switch == "supports_runtime_stats":
        return dialect.supports_runtime_stats
    if switch == "supports_index_stats":
        return dialect.supports_index_stats
    if switch == "supports_object_dependencies":
        return dialect.supports_object_dependencies
    if switch == "supports_column_data_profile":
        return dialect.supports_column_data_profile
    if switch == "supports_column_value_sample":
        return dialect.supports_column_value_sample
    if switch == "supports_join_coverage":
        return dialect.supports_join_coverage
    return None


def _require_capability(backend: "PostgresBackend", args: argparse.Namespace) -> None:
    """Refuse a type the connected server cannot answer.

    The dialect is adapted before this runs, so the switches answer for the
    server in front of us rather than for the newest release this backend
    knows. A stub standing in for the backend (the offline CLI tests) may carry
    no dialect, or one that does not declare the switch; an absent answer is
    not a refusal.
    """
    switch = _TYPE_CAPABILITIES.get(args.type)
    if switch is None:
        return
    try:
        supported = _capability_of(backend.dialect, switch)
    except AttributeError:
        return
    if supported is None or supported():
        return
    print(
        f"Error: {args.type} introspection is not supported by this server",
        file=sys.stderr,
    )
    sys.exit(2)


def _validate_name(args: argparse.Namespace) -> None:
    """Apply the NAME rule table, once, instead of leaving it to each branch.

    A silently ignored argument is the worst of the three outcomes: the run
    succeeds, prints a full listing, and reads as though it had been narrowed.
    So the table above is read here, once -- a branch that forgot would answer
    a wider question than the one asked and look successful doing it.

    A *missing* name is an incomplete invocation and leaves with 1, the code a
    missing ``--database`` gets; a name the type has no question for is a
    request this command declines and leaves with 2.
    """
    rule = _NAME_RULE.get(args.type)
    if rule == "required" and not args.name:
        print(
            f"Error: Table name is required for '{args.type}' introspection",
            file=sys.stderr,
        )
        sys.exit(1)
    if rule == "forbidden" and args.name:
        print(
            f"Error: '{args.type}' does not take an object name; "
            "it answers for the whole database",
            file=sys.stderr,
        )
        sys.exit(2)


def _refuse_unused_arguments(args: argparse.Namespace) -> None:
    """Refuse a flag the chosen type has no question for.

    The same defect as a silently dropped name, one flag over: ``--column``
    beside ``introspect tables`` would be ignored and the listing printed as
    if the column had been part of the question. Only the families whose
    probe takes a column read the flag, so only they may be given it.

    The flags are read through :class:`CliArgs` because the handler is also
    driven with hand-built namespaces (the offline tests), which carry no
    flags at all -- an absent flag is "not given", not an error.
    """
    flags = CliArgs.of(args)
    column = flags.column
    right_table = flags.right_table
    right_column = flags.right_column

    if column is not None and args.type not in ("value-samples", "join-coverage"):
        print(
            f"Error: '{args.type}' does not take --column; "
            "use 'value-samples' or 'join-coverage'",
            file=sys.stderr,
        )
        sys.exit(2)
    if (right_table is not None or right_column is not None) and args.type != "join-coverage":
        print(
            f"Error: '{args.type}' does not take --right-table or --right-column; "
            "use 'join-coverage'",
            file=sys.stderr,
        )
        sys.exit(2)


def create_parser(subparsers):
    """Create the introspect subcommand parser."""
    parser = subparsers.add_parser(
        "introspect",
        help="Database introspection",
        epilog="""Examples:
  # List all tables in database
  %(prog)s tables --database mydb

  # List all views, or inspect one by name
  %(prog)s views --database mydb
  %(prog)s views active_users --database mydb

  # Get column details for a table
  %(prog)s columns users --database mydb

  # Get index information
  %(prog)s indexes users --database mydb

  # Get foreign key relationships
  %(prog)s foreign-keys users --database mydb

  # List triggers, optionally narrowed to one table
  %(prog)s triggers --database mydb
  %(prog)s triggers users --database mydb

  # Get database information
  %(prog)s database --database mydb

  # List installed extensions (PostgreSQL specific), or inspect one by name
  %(prog)s extensions --database mydb
  %(prog)s extensions pgcrypto --database mydb

  # List materialized views, or inspect one by name
  %(prog)s materialized-views --database mydb
  %(prog)s materialized-views sales_summary --database mydb

  # List sequences, or inspect one by name
  %(prog)s sequences --database mydb
  %(prog)s sequences order_id_seq --database mydb

  # List a partitioned table's child partitions (and their bounds)
  %(prog)s partitions orders --database mydb

  # List routines, types, operators, operator classes and operator families
  %(prog)s routines --database mydb
  %(prog)s routines app_total --database mydb
  %(prog)s types --database mydb
  %(prog)s types order_status --database mydb
  %(prog)s operators --database mydb
  %(prog)s operator-classes --database mydb
  %(prog)s operator-families --database mydb

  # Get one table's storage split (total, data, index bytes; row estimate)
  %(prog)s table-storage orders --database mydb

  # Indexes no query has used since the statistics were reset, and the
  # per-index counters that say how much the rest are used
  %(prog)s unused-indexes --database mydb
  %(prog)s index-stats --database mydb

  # Per-table usage counters and live runtime measurements
  %(prog)s table-stats --database mydb
  %(prog)s runtime --database mydb

  # The dependency graph, or one object's dependants
  %(prog)s dependencies --database mydb
  %(prog)s dependencies orders --database mydb

  # Profile every column of a table from its data, and sample one column
  %(prog)s column-profiles orders --database mydb
  %(prog)s value-samples orders --column status --database mydb

  # Measure how two columns' value domains overlap
  %(prog)s join-coverage orders --column buyer_id --right-table users --right-column id

  # Output as JSON
  %(prog)s tables --database mydb -o json

  # Using environment variables for connection
  export POSTGRES_HOST=localhost POSTGRES_DATABASE=mydb POSTGRES_USER=postgres POSTGRES_PASSWORD=secret
  %(prog)s tables
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    # Output format
    parser.add_argument(
        "-o",
        "--output",
        choices=OUTPUT_CHOICES,
        default="table",
        help="Output format (default: table)",
    )

    # Connection arguments
    add_connection_args(parser)

    # Rich display options
    parser.add_argument(
        "--rich-ascii",
        action="store_true",
        help="Use ASCII characters for rich table borders.",
    )

    # introspect-specific arguments
    # INTROSPECT_TYPES is this backend's own answer to what families Postgres
    # has; the CLI offers exactly that list.
    parser.add_argument(
        "type",
        choices=INTROSPECT_TYPES,
        help="Introspection type: " + ", ".join(INTROSPECT_TYPES),
    )
    parser.add_argument(
        "name",
        nargs="?",
        default=None,
        help="Object name. Required for columns, indexes, foreign-keys, "
        "table-storage, column-profiles and partitions (the table they "
        "belong to), and for value-samples and join-coverage (the left table); "
        "optional for triggers (a table), dependencies (one object), "
        "views, materialized-views, sequences, extensions, routines, types, "
        "operators, operator-classes and operator-families (one object); "
        "refused for tables, database and the four counter listings "
        "(unused-indexes, table-stats, runtime, index-stats). "
        "The rule per type is _NAME_RULE",
    )
    # The three families that ask about a column or a second table carry the
    # names the probe needs. They stay flags rather than more positionals
    # because ``name`` already means "the table" everywhere else, and
    # ``value-samples orders.email`` would read as a dotted object name.
    parser.add_argument(
        "--column",
        default=None,
        help="Column name: the column to sample for value-samples, and the "
        "left column for join-coverage",
    )
    parser.add_argument(
        "--right-table",
        default=None,
        help="Right-hand table for join-coverage",
    )
    parser.add_argument(
        "--right-column",
        default=None,
        help="Right-hand column for join-coverage",
    )
    parser.add_argument(
        "--include-system",
        action="store_true",
        help="Include system tables in output",
    )

    return parser


def handle(args):
    """Handle the introspect subcommand."""
    provider = create_provider(args.output, ascii_borders=args.rich_ascii)

    named_conn = CliArgs.of(args).named_connection
    if not named_conn and not args.database:
        print("Error: --database is required for introspection", file=sys.stderr)
        sys.exit(1)

    config = resolve_connection_config_from_args(args)

    if args.is_async:
        backend = AsyncPostgresBackend(connection_config=config)
        run_coroutine(_handle_introspect_async(args, backend, provider))
    else:
        backend = PostgresBackend(connection_config=config)
        _handle_introspect_sync(args, backend, provider)


# ---------------------------------------------------------------------------
# Internal helper functions
# ---------------------------------------------------------------------------


def _serialize_for_output(obj: Any) -> Any:
    """Serialize object for JSON output, handling non-serializable types."""
    if obj is None:
        return None
    if isinstance(obj, ModelDump):
        try:
            result = obj.model_dump(mode="json")
            return _serialize_for_output(result)
        except TypeError:
            result = obj.model_dump()
            return _serialize_for_output(result)
    if is_dataclass(obj) and not isinstance(obj, type):
        return {k: _serialize_for_output(v) for k, v in asdict(obj).items()}
    if isinstance(obj, Enum):
        return obj.value
    if isinstance(obj, dict):
        return {k: _serialize_for_output(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_serialize_for_output(item) for item in obj]
    if isinstance(obj, (str, int, float, bool)):
        return obj
    return str(obj)


def _extension_rows(extensions: List[ExtensionInfo]) -> List[Dict[str, Any]]:
    """The installed-extension listing as the CLI reports it.

    The rows come from ``pg_extension`` through the introspector, so the
    answer is what this database has installed. The dialect's ``_extensions``
    registry is a catalogue of every extension the dialect *knows* -- dozens,
    regardless of the server -- and reading it here made the answer grow with
    the code rather than with the database.
    """
    return [
        {
            "name": ext.name,
            "version": ext.version,
            "schema": ext.schema,
            "description": ext.description,
        }
        for ext in extensions
    ]


def _handle_introspect_sync(args, backend: PostgresBackend, provider):
    """Handle introspect subcommand synchronously."""
    try:
        backend.connect()
        # Adapted once, at the entrance: the switch that decides whether the
        # family can be asked must answer for the server in front of us, and so
        # must every formatter downstream. Adapting inside the branches that
        # happened to need it made "can this be asked" depend on where the
        # question was read.
        backend.introspect_and_adapt()
        _require_capability(backend, args)
        _refuse_unused_arguments(args)
        _validate_name(args)

        introspector = backend.introspector

        if args.type == "tables":
            tables = introspector.list_tables(schema=None, include_system=args.include_system)
            data = _serialize_for_output(tables)
            provider.display_results(data, title="Tables")

        elif args.type == "views":
            if args.name:
                info = introspector.get_view_info(args.name, schema=None)
                if info is None:
                    print(f"Error: View '{args.name}' not found", file=sys.stderr)
                    sys.exit(1)
                data = _serialize_for_output([info])
                provider.display_results(data, title=f"View {args.name}")
            else:
                views = introspector.list_views(schema=None)
                data = _serialize_for_output(views)
                provider.display_results(data, title="Views")

        elif args.type == "columns":
            columns = introspector.list_columns(args.name, schema=None)
            data = _serialize_for_output(columns)
            provider.display_results(data, title=f"Columns of {args.name}")

        elif args.type == "indexes":
            indexes = introspector.list_indexes(args.name, schema=None)
            data = _serialize_for_output(indexes)
            provider.display_results(data, title=f"Indexes of {args.name}")

        elif args.type == "foreign-keys":
            fks = introspector.list_foreign_keys(args.name, schema=None)
            data = _serialize_for_output(fks)
            provider.display_results(data, title=f"Foreign Keys of {args.name}")

        elif args.type == "triggers":
            triggers = introspector.list_triggers(table_name=args.name, schema=None)
            data = _serialize_for_output(triggers)
            provider.display_results(data, title="Triggers")

        elif args.type == "database":
            info = introspector.get_database_info()
            data = _serialize_for_output(info)
            provider.display_results([data], title="Database Info")

        elif args.type == "extensions":
            if args.name:
                info = introspector.get_extension_info(args.name)
                if info is None:
                    print(
                        f"Error: Extension '{args.name}' not installed",
                        file=sys.stderr,
                    )
                    sys.exit(1)
                data = _serialize_for_output(_extension_rows([info]))
                provider.display_results(data, title=f"Extension {args.name}")
            else:
                data = _serialize_for_output(_extension_rows(introspector.list_extensions()))
                provider.display_results(data, title="Extensions")

        elif args.type == "materialized-views":
            if args.name:
                info = introspector.get_materialized_view_info(args.name, schema=None)
                if info is None:
                    print(
                        f"Error: Materialized view '{args.name}' not found",
                        file=sys.stderr,
                    )
                    sys.exit(1)
                data = _serialize_for_output([info])
                provider.display_results(data, title=f"Materialized View {args.name}")
            else:
                views = introspector.list_materialized_views(
                    schema=None,
                    include_system=args.include_system,
                )
                data = _serialize_for_output(views)
                provider.display_results(data, title="Materialized Views")

        elif args.type == "sequences":
            if args.name:
                info = introspector.get_sequence_info(args.name, schema=None)
                if info is None:
                    print(f"Error: Sequence '{args.name}' not found", file=sys.stderr)
                    sys.exit(1)
                data = _serialize_for_output([info])
                provider.display_results(data, title=f"Sequence {args.name}")
            else:
                sequences = introspector.list_sequences(schema=None)
                data = _serialize_for_output(sequences)
                provider.display_results(data, title="Sequences")

        elif args.type == "partitions":
            # The parent table is the question, so NAME was already required
            # by _validate_name. The neutral state answers the scheme and every
            # partition's bound; ``scheme=None`` is the table saying it is not
            # partitioned at all, which a listing of children could not say.
            state = introspector.get_partition_state(args.name, schema=None)
            if state.scheme is None:
                print(
                    f"Error: Table '{args.name}' is not partitioned",
                    file=sys.stderr,
                )
                sys.exit(1)
            data = _serialize_for_output([state])
            provider.display_results(data, title=f"Partitions of {args.name}")

        elif args.type == "routines":
            # A name narrows the listing rather than selecting one overload;
            # functions can share a name and differ by argument list.
            routines = introspector.list_routines(schema=None, routine_name=args.name)
            data = _serialize_for_output(routines)
            title = f"Routines named {args.name}" if args.name else "Routines"
            provider.display_results(data, title=title)

        elif args.type == "types":
            types = introspector.list_types(schema=None, type_name=args.name)
            data = _serialize_for_output(types)
            title = f"Types named {args.name}" if args.name else "Types"
            provider.display_results(data, title=title)

        elif args.type == "operators":
            operators = introspector.list_operators(schema=None, operator_name=args.name)
            data = _serialize_for_output(operators)
            title = f"Operators named {args.name}" if args.name else "Operators"
            provider.display_results(data, title=title)

        elif args.type == "operator-classes":
            operator_classes = introspector.list_operator_classes(
                schema=None, operator_class_name=args.name
            )
            data = _serialize_for_output(operator_classes)
            title = (
                f"Operator classes named {args.name}"
                if args.name
                else "Operator Classes"
            )
            provider.display_results(data, title=title)

        elif args.type == "operator-families":
            operator_families = introspector.list_operator_families(
                schema=None, operator_family_name=args.name
            )
            data = _serialize_for_output(operator_families)
            title = (
                f"Operator families named {args.name}"
                if args.name
                else "Operator Families"
            )
            provider.display_results(data, title=title)

        elif args.type == "table-storage":
            # The storage figures ride the listing's projection, so the
            # question asks the listing and picks the row -- one read, and
            # none of the three per-table questions get_table_info would add
            # (columns, indexes, foreign keys) that a storage answer does not
            # need. ``_validate_name`` has already refused a run without one:
            # every figure below is that table's own.
            tables = introspector.list_tables(schema=None, include_system=args.include_system)
            info = next((t for t in tables if t.name == args.name), None)
            if info is None:
                print(f"Error: Table '{args.name}' not found", file=sys.stderr)
                sys.exit(1)
            data = _serialize_for_output([info])
            provider.display_results(data, title=f"Table storage {args.name}")

        # ---- the operational families -------------------------------------
        # These read the statistics collector, not the catalog: each one is a
        # listing of the whole connection's scope, so none takes a name (the
        # dependency graph may be narrowed to one object, and answers the
        # whole graph without it).

        elif args.type == "unused-indexes":
            indexes = introspector.list_unused_indexes(schema=None)
            data = _serialize_for_output(indexes)
            provider.display_results(data, title="Unused Indexes")

        elif args.type == "table-stats":
            stats = introspector.list_table_usage_stats(schema=None)
            data = _serialize_for_output(stats)
            provider.display_results(data, title="Table Usage Stats")

        elif args.type == "runtime":
            metrics = introspector.list_runtime_metrics(schema=None)
            data = _serialize_for_output(metrics)
            provider.display_results(data, title="Runtime Metrics")

        elif args.type == "index-stats":
            stats = introspector.list_index_usage_stats(schema=None)
            data = _serialize_for_output(stats)
            provider.display_results(data, title="Index Usage Stats")

        elif args.type == "dependencies":
            # A name narrows the graph to the edges that object carries --
            # "what breaks if I drop this" -- rather than asking a different
            # family, so it is optional here the way a trigger's table is.
            dependencies = introspector.list_object_dependencies(object_name=args.name, schema=None)
            data = _serialize_for_output(dependencies)
            title = f"Dependencies of {args.name}" if args.name else "Object Dependencies"
            provider.display_results(data, title=title)

        # ---- the one-object data families ---------------------------------
        # The profiles of one table or one column of it: the name is the table
        # and the column is named on its own flag.

        elif args.type == "column-profiles":
            profiles = introspector.list_column_data_profiles(args.name, schema=None)
            data = _serialize_for_output(profiles)
            provider.display_results(data, title=f"Column profiles of {args.name}")

        elif args.type == "value-samples":
            if not args.column:
                print(
                    "Error: --column is required for 'value-samples' introspection",
                    file=sys.stderr,
                )
                sys.exit(1)
            samples = introspector.sample_column_values(args.name, args.column, schema=None)
            data = _serialize_for_output(samples)
            provider.display_results(data, title=f"Values of {args.name}.{args.column}")

        elif args.type == "join-coverage":
            if not args.column:
                print(
                    "Error: --column is required for 'join-coverage' introspection",
                    file=sys.stderr,
                )
                sys.exit(1)
            if not args.right_table or not args.right_column:
                print(
                    "Error: --right-table and --right-column are required for "
                    "'join-coverage' introspection",
                    file=sys.stderr,
                )
                sys.exit(1)
            coverage = introspector.estimate_join_coverage(
                args.name, args.column, args.right_table, args.right_column, schema=None
            )
            if coverage is None:
                # A column with nothing to match answers "no measurement",
                # which is not zero overlap; printing a row of nulls would
                # read as a measured zero.
                print(
                    f"Error: no coverage could be measured for {args.name}.{args.column} "
                    f"and {args.right_table}.{args.right_column}",
                    file=sys.stderr,
                )
                sys.exit(1)
            data = _serialize_for_output([coverage])
            provider.display_results(data, title="Join Coverage")

    except ConnectionError as e:
        provider.display_connection_error(e)
        sys.exit(1)
    except QueryError as e:
        provider.display_query_error(e)
        sys.exit(1)
    except Exception as e:
        print(f"Error during introspection: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        if backend._connection:  # type: ignore
            backend.disconnect()


async def _handle_introspect_async(args, backend: AsyncPostgresBackend, provider):
    """Handle introspect subcommand asynchronously."""
    try:
        await backend.connect()
        # Same reason as the sync handler: the dialect must know the server
        # before a support switch -- or a formatter -- can answer.
        await backend.introspect_and_adapt()
        _require_capability(backend, args)
        _refuse_unused_arguments(args)
        _validate_name(args)

        introspector = backend.introspector

        if args.type == "tables":
            tables = await introspector.list_tables(schema=None, include_system=args.include_system)
            data = _serialize_for_output(tables)
            provider.display_results(data, title="Tables")

        elif args.type == "views":
            if args.name:
                info = await introspector.get_view_info(args.name, schema=None)
                if info is None:
                    print(f"Error: View '{args.name}' not found", file=sys.stderr)
                    sys.exit(1)
                data = _serialize_for_output([info])
                provider.display_results(data, title=f"View {args.name}")
            else:
                views = await introspector.list_views(schema=None)
                data = _serialize_for_output(views)
                provider.display_results(data, title="Views")

        elif args.type == "columns":
            columns = await introspector.list_columns(args.name, schema=None)
            data = _serialize_for_output(columns)
            provider.display_results(data, title=f"Columns of {args.name}")

        elif args.type == "indexes":
            indexes = await introspector.list_indexes(args.name, schema=None)
            data = _serialize_for_output(indexes)
            provider.display_results(data, title=f"Indexes of {args.name}")

        elif args.type == "foreign-keys":
            fks = await introspector.list_foreign_keys(args.name, schema=None)
            data = _serialize_for_output(fks)
            provider.display_results(data, title=f"Foreign Keys of {args.name}")

        elif args.type == "triggers":
            triggers = await introspector.list_triggers(table_name=args.name, schema=None)
            data = _serialize_for_output(triggers)
            provider.display_results(data, title="Triggers")

        elif args.type == "database":
            info = await introspector.get_database_info()
            data = _serialize_for_output(info)
            provider.display_results([data], title="Database Info")

        elif args.type == "extensions":
            if args.name:
                info = await introspector.get_extension_info(args.name)
                if info is None:
                    print(
                        f"Error: Extension '{args.name}' not installed",
                        file=sys.stderr,
                    )
                    sys.exit(1)
                data = _serialize_for_output(_extension_rows([info]))
                provider.display_results(data, title=f"Extension {args.name}")
            else:
                data = _serialize_for_output(_extension_rows(await introspector.list_extensions()))
                provider.display_results(data, title="Extensions")

        elif args.type == "materialized-views":
            if args.name:
                info = await introspector.get_materialized_view_info(args.name, schema=None)
                if info is None:
                    print(
                        f"Error: Materialized view '{args.name}' not found",
                        file=sys.stderr,
                    )
                    sys.exit(1)
                data = _serialize_for_output([info])
                provider.display_results(data, title=f"Materialized View {args.name}")
            else:
                views = await introspector.list_materialized_views(
                    schema=None,
                    include_system=args.include_system,
                )
                data = _serialize_for_output(views)
                provider.display_results(data, title="Materialized Views")

        elif args.type == "sequences":
            if args.name:
                info = await introspector.get_sequence_info(args.name, schema=None)
                if info is None:
                    print(
                        f"Error: Sequence '{args.name}' not found",
                        file=sys.stderr,
                    )
                    sys.exit(1)
                data = _serialize_for_output([info])
                provider.display_results(data, title=f"Sequence {args.name}")
            else:
                sequences = await introspector.list_sequences(schema=None)
                data = _serialize_for_output(sequences)
                provider.display_results(data, title="Sequences")

        elif args.type == "partitions":
            state = await introspector.get_partition_state(args.name, schema=None)
            if state.scheme is None:
                print(
                    f"Error: Table '{args.name}' is not partitioned",
                    file=sys.stderr,
                )
                sys.exit(1)
            data = _serialize_for_output([state])
            provider.display_results(data, title=f"Partitions of {args.name}")

        elif args.type == "routines":
            routines = await introspector.list_routines(
                schema=None, routine_name=args.name
            )
            data = _serialize_for_output(routines)
            title = f"Routines named {args.name}" if args.name else "Routines"
            provider.display_results(data, title=title)

        elif args.type == "types":
            types = await introspector.list_types(schema=None, type_name=args.name)
            data = _serialize_for_output(types)
            title = f"Types named {args.name}" if args.name else "Types"
            provider.display_results(data, title=title)

        elif args.type == "operators":
            operators = await introspector.list_operators(
                schema=None, operator_name=args.name
            )
            data = _serialize_for_output(operators)
            title = f"Operators named {args.name}" if args.name else "Operators"
            provider.display_results(data, title=title)

        elif args.type == "operator-classes":
            operator_classes = await introspector.list_operator_classes(
                schema=None, operator_class_name=args.name
            )
            data = _serialize_for_output(operator_classes)
            title = (
                f"Operator classes named {args.name}"
                if args.name
                else "Operator Classes"
            )
            provider.display_results(data, title=title)

        elif args.type == "operator-families":
            operator_families = await introspector.list_operator_families(
                schema=None, operator_family_name=args.name
            )
            data = _serialize_for_output(operator_families)
            title = (
                f"Operator families named {args.name}"
                if args.name
                else "Operator Families"
            )
            provider.display_results(data, title=title)

        elif args.type == "table-storage":
            # The async twin of the sync branch: the same listing read,
            # awaited, and the same pick.
            tables = await introspector.list_tables(schema=None, include_system=args.include_system)
            info = next((t for t in tables if t.name == args.name), None)
            if info is None:
                print(f"Error: Table '{args.name}' not found", file=sys.stderr)
                sys.exit(1)
            data = _serialize_for_output([info])
            provider.display_results(data, title=f"Table storage {args.name}")

        # The async twins of the nine branches above: same method, same
        # argument and same title, awaited. They are written out rather than
        # shared with the sync chain because the executor is the only thing
        # that differs, and a shared body would have to carry an ``await``
        # flag that reads worse than the duplicate.

        elif args.type == "unused-indexes":
            indexes = await introspector.list_unused_indexes(schema=None)
            data = _serialize_for_output(indexes)
            provider.display_results(data, title="Unused Indexes")

        elif args.type == "table-stats":
            stats = await introspector.list_table_usage_stats(schema=None)
            data = _serialize_for_output(stats)
            provider.display_results(data, title="Table Usage Stats")

        elif args.type == "runtime":
            metrics = await introspector.list_runtime_metrics(schema=None)
            data = _serialize_for_output(metrics)
            provider.display_results(data, title="Runtime Metrics")

        elif args.type == "index-stats":
            stats = await introspector.list_index_usage_stats(schema=None)
            data = _serialize_for_output(stats)
            provider.display_results(data, title="Index Usage Stats")

        elif args.type == "dependencies":
            dependencies = await introspector.list_object_dependencies(
                object_name=args.name, schema=None
            )
            data = _serialize_for_output(dependencies)
            title = f"Dependencies of {args.name}" if args.name else "Object Dependencies"
            provider.display_results(data, title=title)

        elif args.type == "column-profiles":
            profiles = await introspector.list_column_data_profiles(args.name, schema=None)
            data = _serialize_for_output(profiles)
            provider.display_results(data, title=f"Column profiles of {args.name}")

        elif args.type == "value-samples":
            if not args.column:
                print(
                    "Error: --column is required for 'value-samples' introspection",
                    file=sys.stderr,
                )
                sys.exit(1)
            samples = await introspector.sample_column_values(args.name, args.column, schema=None)
            data = _serialize_for_output(samples)
            provider.display_results(data, title=f"Values of {args.name}.{args.column}")

        elif args.type == "join-coverage":
            if not args.column:
                print(
                    "Error: --column is required for 'join-coverage' introspection",
                    file=sys.stderr,
                )
                sys.exit(1)
            if not args.right_table or not args.right_column:
                print(
                    "Error: --right-table and --right-column are required for "
                    "'join-coverage' introspection",
                    file=sys.stderr,
                )
                sys.exit(1)
            coverage = await introspector.estimate_join_coverage(
                args.name, args.column, args.right_table, args.right_column, schema=None
            )
            if coverage is None:
                print(
                    f"Error: no coverage could be measured for {args.name}.{args.column} "
                    f"and {args.right_table}.{args.right_column}",
                    file=sys.stderr,
                )
                sys.exit(1)
            data = _serialize_for_output([coverage])
            provider.display_results(data, title="Join Coverage")

    except ConnectionError as e:
        provider.display_connection_error(e)
        sys.exit(1)
    except QueryError as e:
        provider.display_query_error(e)
        sys.exit(1)
    except Exception as e:
        print(f"Error during introspection: {e}", file=sys.stderr)
        sys.exit(1)
    finally:
        if backend._connection:  # type: ignore
            await backend.disconnect()
