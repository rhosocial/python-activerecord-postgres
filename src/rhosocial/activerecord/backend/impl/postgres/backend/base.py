# src/rhosocial/activerecord/backend/impl/postgres/backend/base.py
"""PostgreSQL backend shared functionality.

This module provides the base mixin class for PostgreSQL backend implementations,
containing methods that are shared between sync and async backends.
"""

from typing import Dict, List, Optional, Tuple, Type, TYPE_CHECKING
import logging

from psycopg.errors import (
    Error as PsycopgError,
    IntegrityError as PsycopgIntegrityError,
    OperationalError as PsycopgOperationalError,
    ProgrammingError as PsycopgProgrammingError,
    DeadlockDetected as PsycopgDeadlockError,
)
from rhosocial.activerecord.backend.suggestion.definitions import (
    DataAdapterSuggestion,
    ExtraDataAdapterSuggestion,
)
from rhosocial.activerecord.backend.errors import (
    ConnectionError,
    ConcurrencyError,
    DatabaseError,
    DeadlockError,
    IntegrityError,
    LockError,
    OperationalError,
    QueryError,
    attach_diagnostics,
)

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.type_adapter import SQLTypeAdapter
    from rhosocial.activerecord.backend.protocols import ConcurrencyHint


class PostgresBackendMixin:
    """PostgreSQL backend shared methods mixin.

    This mixin provides methods that are shared between sync and async
    PostgreSQL backend implementations. These methods do not involve
    I/O operations and have identical implementations in both backends.

    Classes using this mixin must provide:
    - self._dialect: PostgresDialect instance
    - self.adapter_registry: Type adapter registry
    - self.config: Connection configuration

    Logging is inherited from ``BackendLoggingMixin``: the mixin pins the
    library logger name so the sync and async backends share
    ``rhosocial.activerecord.backend.postgres`` and keeps the canonical
    execution records in one place.
    """

    # Both PostgresBackend and AsyncPostgresBackend report under the same
    # library logger; without this the derived Async* name would produce
    # ``rhosocial.activerecord.backend.asyncpostgres``.
    _logger_name = "rhosocial.activerecord.backend.postgres"

    # PostgreSQL connection error SQLSTATE codes
    # Reference: https://www.postgresql.org/docs/current/errcodes-appendix.html
    CONNECTION_ERROR_SQLSTATES = {
        "08000",  # CONNECTION_EXCEPTION
        "08001",  # SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION
        "08003",  # CONNECTION_DOES_NOT_EXIST
        "08004",  # SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION
        "08006",  # CONNECTION_FAILURE
        "08007",  # TRANSACTION_RESOLUTION_UNKNOWN
        "08P01",  # PROTOCOL_VIOLATION
        "57P01",  # ADMIN_SHUTDOWN
        "57P02",  # CRASH_SHUTDOWN
        "57P03",  # CANNOT_CONNECT_NOW
        "57P04",  # DATABASE_DROPPED
    }

    # Fallback message markers for driver errors that carry no SQLSTATE. Text
    # matching is the last resort after SQLSTATE and driver exception class.
    _CONNECTION_ERROR_MESSAGE_PATTERNS = (
        "connection",
        "connect",
        "closed",
        "terminated",
        "unexpectedly",
        "broken pipe",
        "reset by peer",
        "server closed",
        "server has gone away",
        "consuming input failed",
    )
    _TIMEOUT_ERROR_MESSAGE_PATTERNS = (
        "timeout",
        "timed out",
        "canceling statement",
        "cancelling statement",
        "query canceled",
        "query cancelled",
        "statement canceled",
        "statement cancelled",
    )

    def _map_postgres_error(self, error: Exception) -> Optional[Tuple[DatabaseError, str]]:
        """Translate a psycopg exception into the framework error taxonomy.

        Recognition order is SQLSTATE, driver exception class, then message
        text. The returned tuple is ``(framework_error, log_label)``; the
        error already carries diagnostics (operation, SQLSTATE, driver code,
        backend and transient hint). Non-psycopg exceptions return ``None``
        so the caller can re-raise them unchanged.

        psycopg 3.x: specific SQLSTATE classes (``UniqueViolation``,
        ``DeadlockDetected``, ...) expose ``sqlstate`` on the exception.
        ``pgcode`` is absent from psycopg 3, so the SQLSTATE doubles as the
        driver code when no dedicated numeric code is available.
        """
        error_msg = str(error)
        lower_msg = error_msg.lower()
        sqlstate = getattr(error, "sqlstate", None)
        sqlstate = str(sqlstate).upper() if sqlstate else None
        driver_code = getattr(error, "pgcode", None) or sqlstate

        def mapped(
            framework_error: DatabaseError,
            log_label: str,
            transient: Optional[bool] = None,
        ) -> Tuple[DatabaseError, str]:
            return (
                attach_diagnostics(
                    framework_error,
                    operation="execute",
                    sqlstate=sqlstate,
                    driver_code=driver_code,
                    backend="postgres",
                    transient=transient,
                ),
                log_label,
            )

        if sqlstate == "23505":
            return mapped(
                IntegrityError(f"Unique constraint violation: {error_msg}"),
                "Unique constraint violation",
            )
        if sqlstate == "23503":
            return mapped(
                IntegrityError(f"Foreign key constraint violation: {error_msg}"),
                "Foreign key constraint violation",
            )
        if sqlstate == "23502":
            return mapped(
                IntegrityError(f"Not-null constraint violation: {error_msg}"),
                "Not-null constraint violation",
            )
        if sqlstate == "23514":
            return mapped(
                IntegrityError(f"Check constraint violation: {error_msg}"),
                "Check constraint violation",
            )
        if sqlstate == "40P01":
            return mapped(DeadlockError(error_msg), "Deadlock error", transient=True)
        if sqlstate == "55P03":
            return mapped(LockError(error_msg), "Lock not available", transient=True)
        if sqlstate == "40001":
            return mapped(ConcurrencyError(error_msg), "Serialization failure", transient=True)
        if sqlstate == "25006":
            # A read-only transaction refuses writes by policy, not by
            # transient infrastructure failure: no retry hint.
            return mapped(OperationalError(error_msg), "Read-only transaction", transient=False)
        if sqlstate == "57014":
            return mapped(OperationalError(error_msg), "Query canceled or timeout", transient=True)
        if sqlstate in {"42601", "42P01", "42703", "42883"}:
            return mapped(QueryError(error_msg), "Programming error")
        if sqlstate and sqlstate.startswith("23"):
            return mapped(IntegrityError(error_msg), "Integrity error")
        if sqlstate in self.CONNECTION_ERROR_SQLSTATES:
            return mapped(OperationalError(error_msg), "Operational error", transient=True)
        if sqlstate and sqlstate.startswith("28"):
            # Invalid authorization / password: retrying cannot succeed.
            return mapped(ConnectionError(error_msg), "Connection error", transient=False)
        if sqlstate and sqlstate.startswith("57"):
            # Operator intervention (shutdown, cannot connect now) is
            # transient; the connection may come back.
            return mapped(OperationalError(error_msg), "Operational error", transient=True)

        if isinstance(error, PsycopgDeadlockError):
            return mapped(DeadlockError(error_msg), "Deadlock error", transient=True)
        if isinstance(error, PsycopgIntegrityError):
            if "duplicate key value violates unique constraint" in lower_msg:
                return mapped(
                    IntegrityError(f"Unique constraint violation: {error_msg}"),
                    "Unique constraint violation",
                )
            if "violates foreign key constraint" in lower_msg:
                return mapped(
                    IntegrityError(f"Foreign key constraint violation: {error_msg}"),
                    "Foreign key constraint violation",
                )
            if "null value in column" in lower_msg or "not-null constraint" in lower_msg:
                return mapped(
                    IntegrityError(f"Not-null constraint violation: {error_msg}"),
                    "Not-null constraint violation",
                )
            if "check constraint" in lower_msg:
                return mapped(
                    IntegrityError(f"Check constraint violation: {error_msg}"),
                    "Check constraint violation",
                )
            return mapped(IntegrityError(error_msg), "Integrity error")
        if isinstance(error, PsycopgOperationalError):
            if "deadlock detected" in lower_msg:
                return mapped(DeadlockError(error_msg), "Deadlock error", transient=True)
            if any(marker in lower_msg for marker in self._CONNECTION_ERROR_MESSAGE_PATTERNS):
                return mapped(OperationalError(error_msg), "Operational error", transient=True)
            if any(marker in lower_msg for marker in self._TIMEOUT_ERROR_MESSAGE_PATTERNS):
                return mapped(OperationalError(error_msg), "Operational error", transient=True)
            return mapped(OperationalError(error_msg), "Operational error")
        if isinstance(error, PsycopgProgrammingError):
            return mapped(QueryError(error_msg), "Programming error")
        if isinstance(error, PsycopgError):
            return mapped(DatabaseError(error_msg), "PostgreSQL error")
        return None

    def get_default_schema(self) -> str:
        """Get the default schema name for PostgreSQL.

        Returns the configured default_schema, or 'public' as the
        PostgreSQL standard default if not explicitly set.

        Returns:
            str: Default schema name
        """
        return getattr(self.config, "default_schema", None) or "public"

    def create_expression(self, expression_str: str):
        """Create an expression object for raw SQL expressions."""
        # Caller-supplied escape hatch: library code must build typed nodes.
        from rhosocial.activerecord.backend.expression.operators import RawSQL

        return RawSQL(self.dialect, expression_str)

    @property
    def threadsafety(self) -> int:
        """Return driver threadsafety level.

        PostgreSQL connections can be safely shared across threads when using
        psycopg version 3, which supports thread-safe connection handling.

        Returns:
            2 (connections can be safely shared across threads)
        """
        return 2

    def requires_manual_commit(self) -> bool:
        """Check if manual commit is required for this database."""
        return not self.config.autocommit

    def _register_postgres_adapters(self):
        """Register PostgreSQL-specific type adapters.

        Range and Multirange adapter registration is controlled by configuration:
        - range_adapter_mode: Controls how Range types are handled
          - NATIVE (default): Use psycopg's native Range type (pass-through)
          - CUSTOM: Use PostgresRange custom type
          - BOTH: Register both adapters, with custom taking precedence
        - multirange_adapter_mode: Same for Multirange types (PG 14+ only)

        Note: every backend-named value type this package defines has its
        adapter registered here. Those adapters key on their own wrapper
        types (``PostgresXML``, ``PostgresJsonPath``, ``PostgresBitString``,
        ``PostgresGeometry``, ``PostgresVector``, ``PostgresHstore``) rather
        than on ``str``, so registering them cannot shadow the core string
        handling -- an earlier note here described an older shape of these
        adapters and no longer applies.

        ``PostgresHstoreAdapter`` is registered for its own type only. It also
        accepts a plain ``dict``, but ``(dict, str)`` in this registry would
        take every dict in the backend away from the JSON adapter, and a
        backend covers its own types without displacing the core ones.
        """
        from ..adapters import (
            PostgresListAdapter,
            PostgresJSONBAdapter,
            PostgresNetworkAddressAdapter,
            PostgresEnumAdapter,
            PostgresRangeAdapter,
            PostgresMultirangeAdapter,
            PostgresNeutralBitStringAdapter,
            PostgresNeutralGeometryAdapter,
            PostgresNeutralIPAddressAdapter,
            PostgresNeutralMacAddressAdapter,
            PostgresNeutralRangeAdapter,
            PostgresNeutralVectorAdapter,
        )
        from ..adapters.geometric import PostgresGeometryAdapter
        from ..adapters.monetary import PostgresMoneyAdapter
        from ..adapters.network_address import PostgresMacaddrAdapter, PostgresMacaddr8Adapter
        from ..adapters.object_identifier import PostgresOidAdapter, PostgresXidAdapter, PostgresTidAdapter
        from ..adapters.uuid import PostgresUUIDAdapter
        from ..adapters.pg_lsn import PostgresLsnAdapter
        from ..adapters.text_search import PostgresTsVectorAdapter, PostgresTsQueryAdapter
        from ..adapters.xml import PostgresXMLAdapter
        from ..adapters.json import PostgresJsonPathAdapter
        from ..adapters.bit_string import PostgresBitStringAdapter
        from ..adapters.hstore import PostgresHstoreAdapter
        from ..adapters.postgis import PostgresPostGISAdapter
        from ..adapters.pgvector import PostgresVectorAdapter
        from ..type_values.hstore import PostgresHstore
        from ..config import RangeAdapterMode

        pg_adapters = [
            PostgresListAdapter(),
            PostgresJSONBAdapter(),
            PostgresNetworkAddressAdapter(),
            PostgresGeometryAdapter(),
            PostgresEnumAdapter(),
            PostgresMoneyAdapter(),
            PostgresMacaddrAdapter(),
            PostgresMacaddr8Adapter(),
            PostgresTsVectorAdapter(),
            PostgresTsQueryAdapter(),
            PostgresLsnAdapter(),
            PostgresOidAdapter(),
            PostgresXidAdapter(),
            PostgresTidAdapter(),
            # Same {uuid.UUID: {str}} pair the core UUIDAdapter registers, so
            # this needs allow_override (see the loop below). Unlike
            # PostgresJsonPathAdapter it claims no str->str mapping, so it
            # cannot shadow the default string handling.
            PostgresUUIDAdapter(),
            # The backend's own value types: each keys on its wrapper type,
            # so none of them can shadow a core Python type.
            PostgresXMLAdapter(),
            PostgresJsonPathAdapter(),
            PostgresBitStringAdapter(),
            PostgresPostGISAdapter(),
            PostgresVectorAdapter(),
        ]

        for adapter in pg_adapters:
            for py_type, db_types in adapter.supported_types.items():
                for db_type in db_types:
                    self.adapter_registry.register(
                        adapter, py_type, db_type, allow_override=True
                    )

        # hstore is registered for its own type only: the adapter also accepts
        # a plain ``dict`` as a convenience, and that pair would displace the
        # JSON adapter for every dict in this backend.
        self.adapter_registry.register(
            PostgresHstoreAdapter(), PostgresHstore, str, allow_override=True
        )

        # Neutral value adapters are keyed by the core neutral Python types
        # (Geometry, Vector, ...), so they never collide with the backend
        # wrapper adapters above and are always available to the catalogue.
        neutral_adapters = [
            PostgresNeutralGeometryAdapter(),
            PostgresNeutralVectorAdapter(),
            PostgresNeutralBitStringAdapter(),
            PostgresNeutralRangeAdapter(),
            PostgresNeutralMacAddressAdapter(),
            PostgresNeutralIPAddressAdapter(),
        ]
        for adapter in neutral_adapters:
            for py_type, db_types in adapter.supported_types.items():
                for db_type in db_types:
                    self.adapter_registry.register(adapter, py_type, db_type, allow_override=True)

        # Register Range adapters based on configuration
        range_mode = getattr(self.config, "range_adapter_mode", RangeAdapterMode.NATIVE)
        if range_mode in (RangeAdapterMode.CUSTOM, RangeAdapterMode.BOTH):
            range_adapter = PostgresRangeAdapter()
            for py_type, db_types in range_adapter.supported_types.items():
                for db_type in db_types:
                    self.adapter_registry.register(range_adapter, py_type, db_type)
            self.log(logging.DEBUG, "Registered PostgresRangeAdapter (custom range type)")

        # Register Multirange adapters based on configuration (PG 14+ only)
        # Note: Version check happens in dialect, but at this point we haven't
        # connected yet, so we register if configured. The adapter itself will
        # handle version-specific logic if needed.
        multirange_mode = getattr(self.config, "multirange_adapter_mode", RangeAdapterMode.NATIVE)
        if multirange_mode in (RangeAdapterMode.CUSTOM, RangeAdapterMode.BOTH):
            multirange_adapter = PostgresMultirangeAdapter()
            for py_type, db_types in multirange_adapter.supported_types.items():
                for db_type in db_types:
                    self.adapter_registry.register(multirange_adapter, py_type, db_type)
            self.log(logging.DEBUG, "Registered PostgresMultirangeAdapter (custom multirange type)")

        self.log(logging.DEBUG, "Registered PostgreSQL-specific type adapters")

    def get_type_adapters(self) -> List["SQLTypeAdapter"]:
        """Return the adapter instances this backend provides.

        This is a plain inventory: it says which adapters exist for this backend.
        It carries no suggestion/default/priority semantics; the caller decides.

        The inventory is deduplicated by adapter class (module + qualname) and
        sorted by ``(module, qualname)``, so the order is deterministic and a
        fresh list is returned on every call.
        """
        adapters: List["SQLTypeAdapter"] = list(self.adapter_registry.get_all_adapters().values())

        unique: Dict[Tuple[str, str], "SQLTypeAdapter"] = {}
        for adapter in adapters:
            adapter_class = type(adapter)
            unique.setdefault((adapter_class.__module__, adapter_class.__qualname__), adapter)

        return [unique[key] for key in sorted(unique)]

    def _is_connection_error(self, error: Exception) -> bool:
        """Check if an error indicates a connection loss.

        This method identifies errors that result from lost or invalid connections,
        which should trigger automatic reconnection attempts.

        Args:
            error: The exception to check

        Returns:
            True if the error indicates a connection problem, False otherwise
        """
        from psycopg.errors import OperationalError as PsycopgOperationalError

        if isinstance(error, PsycopgOperationalError):
            # Check SQLSTATE code if available
            sqlstate = getattr(error, 'sqlstate', None)
            if sqlstate and sqlstate in self.CONNECTION_ERROR_SQLSTATES:
                return True

            # Check for common connection error patterns in message
            error_msg = str(error).lower()
            connection_error_patterns = [
                'connection',
                'connect',
                'closed',
                'terminated',
                'unexpectedly',
                'broken pipe',
                'reset by peer',
                'server closed',
                'server has gone away',
            ]
            for pattern in connection_error_patterns:
                if pattern in error_msg:
                    return True

        return False

    def _is_connection_error_message(self, error_msg: str) -> bool:
        """Check if an error message indicates a connection loss.

        This method identifies error messages that result from lost or invalid connections,
        which should trigger automatic reconnection attempts.

        Args:
            error_msg: The error message to check

        Returns:
            True if the message indicates a connection problem, False otherwise
        """
        error_msg_lower = error_msg.lower()
        connection_error_patterns = [
            'connection',
            'connect',
            'closed',
            'terminated',
            'terminating connection due to administrator command',
            'unexpectedly',
            'broken pipe',
            'reset by peer',
            'server closed',
            'server has gone away',
            'ssl connection has been closed',
            'consuming input failed',
        ]
        for pattern in connection_error_patterns:
            if pattern in error_msg_lower:
                return True
        return False

    def _parse_explain_result(self, raw_rows, sql, duration):
        """Return a typed :class:`PostgresExplainResult` for PostgreSQL EXPLAIN output."""
        from ..explain import PostgresExplainResult, PostgresExplainPlanLine
        rows = [PostgresExplainPlanLine(line=r.get("QUERY PLAN", "")) for r in raw_rows]
        return PostgresExplainResult(raw_rows=raw_rows, sql=sql, duration=duration, rows=rows)

    def suggest_data_adapters(self) -> Dict[Type, Tuple["SQLTypeAdapter", Type]]:
        """
        [Backend Implementation] Provides default type adapter suggestions for PostgreSQL.

        This method defines a curated set of type adapter suggestions for common Python
        types, mapping them to their typical PostgreSQL-compatible representations as
        demonstrated in test fixtures. It explicitly retrieves necessary `SQLTypeAdapter`
        instances from the backend's `adapter_registry`. If an adapter for a specific
        (Python type, DB driver type) pair is not registered, no suggestion will be
        made for that Python type.

        Returns:
            Dict[Type, Tuple[SQLTypeAdapter, Type]]: A dictionary where keys are
            original Python types (`TypeRegistry`'s `py_type`), and values are
            tuples containing a `SQLTypeAdapter` instance and the target
            Python type (`TypeRegistry`'s `db_type`) expected by the driver.

        Note:
            PostgreSQL XML and BitString types are NOT included here due to str->str
            mapping conflicts with the base string handling. Users must explicitly
            specify adapters for these types when needed.
        """
        # Core no longer supplies a default table through ``suggest_data_adapters``
        # (the base hook raises); build the portable baseline the same way the
        # other backends do, resolved through this backend's adapter registry.
        from rhosocial.activerecord.backend.adapters.portable import PORTABLE_TYPE_MAPPINGS
        from rhosocial.activerecord.backend.base.type_adaption import (
            merge_adapter_suggestions,
        )
        base = merge_adapter_suggestions({}, PORTABLE_TYPE_MAPPINGS, self.adapter_registry)

        # Define a list of desired Python type to DB driver type mappings.
        # This list reflects types seen in test fixtures and common usage,
        # along with their preferred database-compatible Python types for the driver.
        # Types that are natively compatible with the DB driver (e.g., Python str, int, float)
        # and for which no specific conversion logic is needed are omitted from this list.
        # The consuming layer should assume pass-through behavior for any Python type
        # that does not have an explicit adapter suggestion.
        #
        # Exception: If a user requires specific processing for a natively compatible type
        # (e.g., custom serialization/deserialization for JSON strings beyond basic conversion),
        # they would need to implement and register their own specialized adapter.
        # This backend's default suggestions do not cater to such advanced processing needs.
        from datetime import date, datetime, time
        from decimal import Decimal
        from uuid import UUID
        from enum import Enum

        # Import PostgreSQL-specific types
        from ..type_values.range import PostgresRange, PostgresMultirange
        from ..type_values.geometric import Point, Line, LineSegment, Box, Path, Polygon, Circle
        from rhosocial.activerecord.backend.adapters.bitstring import BitString
        from rhosocial.activerecord.backend.adapters.geometry import Geometry
        from rhosocial.activerecord.backend.adapters.network import IPAddress, MacAddress
        from rhosocial.activerecord.backend.adapters.range import Multirange, Range
        from rhosocial.activerecord.backend.adapters.vector import Vector
        from ..type_values.text_search import PostgresTsVector, PostgresTsQuery
        from ..type_values.monetary import PostgresMoney
        from ..type_values.network_address import PostgresMacaddr, PostgresMacaddr8
        from ..type_values.pg_lsn import PostgresLsn
        from ..type_values.json import PostgresJsonPath
        from ..type_values.object_identifier import (
            OID,
            RegClass,
            RegType,
            RegProc,
            RegProcedure,
            RegOper,
            RegOperator,
            RegConfig,
            RegDictionary,
            RegNamespace,
            RegRole,
            RegCollation,
            XID,
            XID8,
            CID,
            TID,
        )

        type_mappings = [
            # === Standard Python Types ===
            (bool, bool),  # Python bool -> DB driver bool (PostgreSQL BOOLEAN)
            # Why str for date/time?
            # PostgreSQL has native DATE, TIME, TIMESTAMP types but accepts string representations
            (datetime, str),  # Python datetime -> DB driver str (PostgreSQL TIMESTAMP)
            (date, str),  # Python date -> DB driver str (PostgreSQL DATE)
            (time, str),  # Python time -> DB driver str (PostgreSQL TIME)
            (Decimal, Decimal),  # Python Decimal -> DB driver Decimal (PostgreSQL NUMERIC/DECIMAL)
            (UUID, str),  # Python UUID -> DB driver str (PostgreSQL UUID type)
            (dict, str),  # Python dict -> DB driver str (PostgreSQL JSON/JSONB)
            (list, list),  # Python list -> DB driver list (PostgreSQL arrays - psycopg handles natively)
            (Enum, str),  # Python Enum -> DB driver str (PostgreSQL TEXT)
            # === PostgreSQL Range Types ===
            (PostgresRange, str),  # PostgreSQL range types (int4range, daterange, etc.)
            (PostgresMultirange, str),  # PostgreSQL multirange types (PG 14+)
            # === PostgreSQL Geometric Types ===
            # All geometric types map to str representation
            (Point, str),  # 2D point (x, y)
            (Line, str),  # Infinite line {A, B, C}
            (LineSegment, str),  # Line segment [(x1,y1),(x2,y2)]
            (Box, str),  # Rectangular box (x1,y1),(x2,y2)
            (Path, str),  # Sequence of points (open or closed)
            (Polygon, str),  # Closed path
            (Circle, str),  # Circle <(x,y),r>
            # === PostgreSQL Text Search Types ===
            (PostgresTsVector, str),  # Text search vector
            (PostgresTsQuery, str),  # Text search query
            # === PostgreSQL Monetary Type ===
            (PostgresMoney, str),  # MONEY type with locale-aware formatting
            # === PostgreSQL Network Address Types ===
            (PostgresMacaddr, str),  # 6-byte MAC address
            (PostgresMacaddr8, str),  # 8-byte MAC address
            # === PostgreSQL pg_lsn Type ===
            (PostgresLsn, str),  # Log Sequence Number
            # === PostgreSQL JSON Path Type ===
            (PostgresJsonPath, str),  # JSON path expression
            # === PostgreSQL Object Identifier Types ===
            (OID, int),  # Unsigned 4-byte integer for internal object identification
            (RegClass, str),  # Relation (table/view/sequence) name
            (RegType, str),  # Data type name
            (RegProc, str),  # Function name
            (RegProcedure, str),  # Function name with argument types
            (RegOper, str),  # Operator name
            (RegOperator, str),  # Operator name with argument types
            (RegConfig, str),  # Text search configuration name
            (RegDictionary, str),  # Text search dictionary name
            (RegNamespace, str),  # Namespace (schema) name
            (RegRole, str),  # Role (user/group) name
            (RegCollation, str),  # Collation name
            # === PostgreSQL Transaction/Command Identifiers ===
            (XID, int),  # 32-bit transaction identifier
            (XID8, int),  # 64-bit transaction identifier (PG 13+)
            (CID, int),  # Command identifier
            # === PostgreSQL Tuple Identifier ===
            (TID, str),  # Tuple identifier (block number, offset)
            # === Neutral families (text/wire forms in this backend's adapters) ===
            (Geometry, str),  # WKT/EWKT text (covers the seven concrete shapes)
            (Vector, str),  # pgvector text input, e.g. ``[1.0,2.0]``
            (BitString, str),  # ``bit``/``varbit`` binary-digit text
            (Range, str),  # PostgreSQL range literal
            (Multirange, str),  # PostgreSQL multirange literal
            (MacAddress, str),  # canonical lowercase colon text
            (IPAddress, str),  # canonical IPv4/IPv6 text for inet columns
            # Note: PostgresXML and PostgresBitString are NOT included here
            # because they both map to str, which conflicts with base string handling.
            # Users must explicitly specify adapters for these types.
        ]

        suggestions = merge_adapter_suggestions(base, type_mappings, self.adapter_registry)

        # Report any mapping this backend's registry cannot satisfy.
        for py_type, db_type in type_mappings:
            if py_type not in suggestions:
                self.log(
                    logging.DEBUG,
                    f"No adapter found for ({py_type.__name__}, {db_type.__name__}). "
                    "Suggestion will not be provided for this type.",
                )

        return DataAdapterSuggestion(table=suggestions)

    def suggest_extra_data_adapters(self) -> Dict[Type, Tuple["SQLTypeAdapter", Type]]:
        """No backend-owned extra adapter types."""
        return ExtraDataAdapterSuggestion(table={})


class PostgresConcurrencyMixin:
    """Mixin providing PostgreSQL-specific concurrency hint.

    Uses PostgreSQL connection pool for concurrency limit.
    Returns pool.size as the concurrency limit.
    """

    def get_concurrency_hint(self) -> "ConcurrencyHint":
        """Get concurrency hint based on connection pool size."""
        from rhosocial.activerecord.backend.protocols import ConcurrencyHint

        pool = getattr(self, "_pool", None)
        if pool and hasattr(pool, "size"):
            max_concurrency = pool.size
            return ConcurrencyHint(
                max_concurrency=max_concurrency,
                reason=f"connection pool size={max_concurrency}",
            )
        # No pool - return None to indicate no constraint
        return ConcurrencyHint(
            max_concurrency=None,
            reason="no connection pool configured",
        )


__all__ = ["PostgresBackendMixin", "PostgresConcurrencyMixin"]
