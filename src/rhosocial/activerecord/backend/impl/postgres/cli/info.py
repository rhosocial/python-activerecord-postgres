# src/rhosocial/activerecord/backend/impl/postgres/cli/info.py
"""The PostgreSQL adapter for the shared ``info`` command.

The shared module owns the section vocabulary, the formatting, the JSON
envelope and the grouping; this file supplies only what is PostgreSQL's: its
connection flags, its backend factory, its protocol families and vendor
protocols, and its ``--version`` flag.
"""

from typing import Any, Dict, List, Optional, Tuple

from rhosocial.activerecord.backend.cli import info as info_cli
from rhosocial.activerecord.backend.dialect.protocols import (
    WindowFunctionSupport,
    CTESupport,
    FilterClauseSupport,
    ReturningSupport,
    UpsertSupport,
    LateralJoinSupport,
    JoinSupport,
    JSONSupport,
    ExplainSupport,
    GraphSupport,
    SetOperationSupport,
    ViewObjectSupport,
    TableObjectSupport,
    TruncateSupport,
    GeneratedColumnSupport,
    TriggerObjectSupport,
    RoutineObjectSupport,
    AdvancedGroupingSupport,
    ArraySupport,
    ILIKESupport,
    IndexObjectSupport,
    LockingSupport,
    MergeSupport,
    OrderedSetAggregationSupport,
    QualifyClauseSupport,
    NamespaceSupport,
    SequenceObjectSupport,
    TemporalTableSupport,
    # The introspection surface is four same-stem families; the CLI reports
    # each on its own line so a family whose probes answer False (DDL
    # extraction here) reads as an absent family, not as a missing protocol.
    StructureIntrospectionSupport,
    OperationalStatsIntrospectionSupport,
    DataProfileIntrospectionSupport,
    DdlExtractionIntrospectionSupport,
)
from rhosocial.activerecord.backend.impl.postgres.protocols import (
    PostgresExtensionSupport,
    PostgresMaterializedViewSupport,
    PostgresTableSupport,
    PostgresPgvectorSupport,
    PostgresPostGISSupport,
    PostgresPgTrgmSupport,
    PostgresHstoreSupport,
    PostgresPartitionSupport,
    PostgresIndexSupport,
    PostgresVacuumSupport,
    PostgresQueryOptimizationSupport,
    PostgresDataTypeSupport,
    PostgresLogicalReplicationSupport,
    PostgresLtreeSupport,
    PostgresIntarraySupport,
    PostgresEarthdistanceSupport,
    PostgresTablefuncSupport,
    PostgresPgStatStatementsSupport,
    PostgresTriggerSupport,
    PostgresCommentSupport,
    PostgresTypeSupport,
    PostgresMultirangeSupport,
    PostgresEnumTypeSupport,
    # Per-feature protocol imports replacing PostgresSQLSyntaxSupport
    PostgresCTESupport,
    PostgresWindowSupport,
    PostgresFilterSupport,
    PostgresReturningSupport,
    PostgresGroupingSupport,
    PostgresExplainSupport,
    PostgresMergeSupport,
    PostgresUpsertSupport,
    PostgresLateralJoinSupport,
    PostgresSetOperationSupport,
    PostgresILIKESupport,
    PostgresJoinSupport,
    PostgresTruncateSupport,
    PostgresSchemaSupport,
    PostgresSequenceSupport,
    PostgresTransactionSupport,
    PostgresViewSupport,
    PostgresXMLSupport,
    PostgresCollationSupport,
    PostgresOrderedSetAggSupport,
    PostgresFeaturesSupport,
)

from .connection import add_connection_args, add_version_arg, resolve_connection_config_from_args
from ._args import CliArgs

#: Protocol family groups for display. The two dialect-specific groups are not
#: families here: their protocols go through :meth:`InfoAdapter.vendor_protocols`
#: and the shared command prints them under ``PostgreSQL-specific``.
PROTOCOL_FAMILY_GROUPS: Dict[str, List[type]] = {
    "Query Features": [
        WindowFunctionSupport,
        CTESupport,
        FilterClauseSupport,
        SetOperationSupport,
        AdvancedGroupingSupport,
    ],
    "JOIN Support": [JoinSupport, LateralJoinSupport],
    "Data Types": [JSONSupport, ArraySupport],
    "DML Features": [
        ReturningSupport,
        UpsertSupport,
        MergeSupport,
        OrderedSetAggregationSupport,
    ],
    "Transaction & Locking": [LockingSupport, TemporalTableSupport],
    "Query Analysis": [ExplainSupport, GraphSupport, QualifyClauseSupport],
    "DDL - Table": [TableObjectSupport, TruncateSupport, GeneratedColumnSupport],
    "DDL - View": [ViewObjectSupport, PostgresMaterializedViewSupport],
    "DDL - Schema & Index": [NamespaceSupport, IndexObjectSupport],
    "DDL - Sequence & Trigger": [SequenceObjectSupport, TriggerObjectSupport, RoutineObjectSupport],
    "String Matching": [ILIKESupport],
    # Introspection's four families, one group each: the split is what lets
    # a reader see that PostgreSQL answers structure, behaviour and data
    # while refusing to produce DDL text.
    "Introspection - Structure": [StructureIntrospectionSupport],
    "Introspection - Operational Stats": [OperationalStatsIntrospectionSupport],
    "Introspection - Data Profile": [DataProfileIntrospectionSupport],
    "Introspection - DDL Extraction": [DdlExtractionIntrospectionSupport],
}

#: Protocols this backend defines itself, in the order the old panel showed
#: them: native PostgreSQL features first, then the optional extensions.
VENDOR_PROTOCOLS: List[type] = [
    PostgresPartitionSupport,
    PostgresIndexSupport,
    PostgresVacuumSupport,
    PostgresQueryOptimizationSupport,
    PostgresDataTypeSupport,
    PostgresLogicalReplicationSupport,
    PostgresTriggerSupport,
    PostgresCommentSupport,
    PostgresTypeSupport,
    PostgresMultirangeSupport,
    PostgresEnumTypeSupport,
    PostgresCTESupport,
    PostgresWindowSupport,
    PostgresFilterSupport,
    PostgresReturningSupport,
    PostgresGroupingSupport,
    PostgresExplainSupport,
    PostgresMergeSupport,
    PostgresUpsertSupport,
    PostgresLateralJoinSupport,
    PostgresSetOperationSupport,
    PostgresILIKESupport,
    PostgresJoinSupport,
    PostgresTruncateSupport,
    PostgresSchemaSupport,
    PostgresSequenceSupport,
    PostgresTransactionSupport,
    PostgresViewSupport,
    PostgresXMLSupport,
    PostgresCollationSupport,
    PostgresOrderedSetAggSupport,
    PostgresFeaturesSupport,
    PostgresExtensionSupport,
    PostgresTableSupport,
    PostgresPgvectorSupport,
    PostgresPostGISSupport,
    PostgresPgTrgmSupport,
    PostgresHstoreSupport,
    PostgresLtreeSupport,
    PostgresIntarraySupport,
    PostgresEarthdistanceSupport,
    PostgresTablefuncSupport,
    PostgresPgStatStatementsSupport,
]

#: The version the offline report describes when neither ``--version`` nor a
#: server names one. It is the same default the command used before it was
#: shared, and the report labels it simulated.
OFFLINE_VERSION: Tuple[int, int, int] = (13, 0, 0)


class _ReportOnlyBackend:
    """A backend-shaped report source for an invocation that named no server.

    It carries what can be known without a session -- the dialect and the
    configuration -- and never opens one: the shared command calls
    ``introspect_and_adapt`` and ``get_server_version`` on whatever the adapter
    returns, and both would connect on the real backend.
    """

    def __init__(self, dialect: Any, config: Any) -> None:
        self.dialect = dialect
        self.config = config
        # The report-only path never opens a session; the shared command reads
        # the connection state as a declared member, not a dynamic attribute.
        self._connection = None

    def introspect_and_adapt(self) -> None:
        return None

    def get_server_version(self) -> Optional[Tuple[int, int, int]]:
        return None

    def disconnect(self) -> None:
        return None


def _offline_version(args: Any) -> Tuple[int, int, int]:
    """The version to describe without a server: the stated one, or the default."""
    stated = CliArgs.of(args).version
    return info_cli._parse_version(stated) if stated else OFFLINE_VERSION


def _connection_requested(args: Any) -> bool:
    """Whether the caller named a server, by flag or by environment."""
    flags = CliArgs.of(args)
    return bool(flags.named_connection or flags.database)


def _offline_backend(args: Any) -> _ReportOnlyBackend:
    from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect

    return _ReportOnlyBackend(
        PostgresDialect(version=_offline_version(args)),
        resolve_connection_config_from_args(args),
    )


class InfoAdapter:
    """PostgreSQL's answers to the shared info command's five questions."""

    def add_connection_args(self, parser: Any) -> None:
        add_connection_args(parser)

    def open_backend(self, args: Any) -> Any:
        if not _connection_requested(args):
            return _offline_backend(args)

        from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend

        backend = PostgresBackend(connection_config=resolve_connection_config_from_args(args))
        # A fallback for a server that turns out to be unreachable: the shared
        # command still reports the simulated version instead of failing.
        backend.dialect.version = _offline_version(args)
        try:
            backend.connect()
            backend.introspect_and_adapt()
        except Exception:  # noqa: BLE001 -- an unreachable server is reported, not raised
            backend.disconnect()
            return _offline_backend(args)
        return backend

    def protocol_families(self) -> Dict[str, List[type]]:
        return dict(PROTOCOL_FAMILY_GROUPS)

    def vendor_protocols(self) -> List[type]:
        return list(VENDOR_PROTOCOLS)

    def version_arg(self, parser: Any) -> None:
        add_version_arg(parser)


ADAPTER = InfoAdapter()


def create_parser(subparsers: Any) -> Any:
    """Register the ``info`` command with the shared implementation."""
    return info_cli.register(subparsers, ADAPTER)


def handle(args: Any) -> int:
    """Handle the ``info`` subcommand through the shared implementation."""
    return info_cli.run(args, ADAPTER)
