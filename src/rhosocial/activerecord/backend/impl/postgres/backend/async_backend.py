# src/rhosocial/activerecord/backend/impl/postgres/backend/async_backend.py
"""PostgreSQL asynchronous backend implementation.

This module provides an asynchronous PostgreSQL implementation:
- PostgreSQL asynchronous backend with connection management and query execution
- PostgreSQL-specific connection configuration
- Type mapping and value conversion
- Transaction management with savepoint support
- PostgreSQL dialect and expression handling
- PostgreSQL-specific type definitions and mappings

Architecture:
- AsyncPostgresBackend: Asynchronous implementation using psycopg
- Independent from ORM frameworks - uses only native drivers
"""

import asyncio
import datetime
import logging
from typing import (
    Any,
    AsyncIterable,
    Dict,
    Iterable,
    List,
    Optional,
    Tuple,
    TYPE_CHECKING,
    Union,
)

from psycopg import AsyncConnection
from psycopg.errors import Error as PsycopgError

from rhosocial.activerecord.backend.base import (
    AsyncStorageBackend,
    ensure_reconnect_allowed,
    retry_allowed,
)
from rhosocial.activerecord.backend.base.execution_logging import (
    log_batch_start,
    log_batch_summary,
    log_execution_error,
)
from rhosocial.activerecord.backend.introspection.backend_mixin import IntrospectorBackendMixin
from rhosocial.activerecord.backend.explain import AsyncExplainBackendMixin
from rhosocial.activerecord.backend.errors import (
    ConnectionError,
    ConnectionLostError,
    DatabaseError,
    OperationalError,
    TransactionError,
)
from rhosocial.activerecord.backend.options import ExecutionOptions, StatementType
from rhosocial.activerecord.backend.result import QueryResult
from rhosocial.activerecord.backend.transaction import TransactionState
from rhosocial.activerecord.logging.redaction import unwrap_sensitive
from .._scan import parse_postgres_version
from ..config import PostgresConnectionConfig
from ..dialect import PostgresDialect
from .base import PostgresBackendMixin, PostgresConcurrencyMixin
from ..protocols import PostgresExtensionInfo
from ..transaction import AsyncPostgresTransactionManager

if TYPE_CHECKING:
    from ..expression import PostgresCopyFromStatement, PostgresCopyToStatement


CopyChunk = Union[str, bytes, bytearray, memoryview]
AsyncCopyInput = Union[
    CopyChunk,
    Iterable[CopyChunk],
    AsyncIterable[CopyChunk],
]


class AsyncPostgresBackend(
    IntrospectorBackendMixin,
    PostgresBackendMixin,
    AsyncExplainBackendMixin,
    PostgresConcurrencyMixin,
    AsyncStorageBackend,
):
    """Asynchronous PostgreSQL-specific backend implementation."""

    #: ``ConnectionConfig.options`` also carries framework policy keys. They
    #: are not libpq/server settings and must not be forwarded as ``-c`` GUCs.
    _NON_SERVER_OPTION_KEYS = frozenset({"retry_on_transient"})

    def __init__(self, **kwargs: Any) -> None:
        """Initialize async PostgreSQL backend with connection configuration.

        Note:
        The dialect is initialized with a default version (9.6.0) and no plugins
        are enabled. Call introspect_and_adapt() after connecting to detect
        the actual server version and installed extensions.
        """
        graph_feature_overrides = kwargs.pop("graph_feature_overrides", None)

        # Ensure we have proper PostgreSQL configuration
        connection_config = kwargs.get("connection_config")

        if connection_config is None:
            # Extract PostgreSQL-specific parameters from kwargs
            config_params = {}
            pg_specific_params = [
                "host",
                "port",
                "database",
                "username",
                "password",
                "charset",
                "collation",
                "timezone",
                "version",
                "pool_size",
                "pool_timeout",
                "pool_name",
                "pool_reset_session",
                "pool_pre_ping",
                "sslmode",
                "sslcert",
                "sslkey",
                "sslrootcert",
                "sslcrl",
                "sslcompression",
                "log_queries",
                "log_level",
                "application_name",
                "fallback_application_name",
                "connect_timeout",
                "options",
                "service",
                "target_session_attrs",
                "gssencmode",
                "channel_binding",
                "replication",
                "assume_role",
                "role",
                "search_path",
                "row_security",
                "datestyle",
                "intervalstyle",
                "timezone_setting",
                "extra_float_digits",
                "client_encoding",
                "tcp_user_timeout",
                "tcp_keepalives_idle",
                "tcp_keepalives_interval",
                "tcp_keepalives_count",
                "load_balance_hosts",
                "replication",
                "keepalives",
                "keepalives_idle",
                "keepalives_interval",
                "keepalives_count",
            ]

            for param in pg_specific_params:
                if param in kwargs:
                    config_params[param] = kwargs[param]

            # Set defaults if not provided
            if "host" not in config_params:
                config_params["host"] = "localhost"
            if "port" not in config_params:
                config_params["port"] = 5432

            kwargs["connection_config"] = PostgresConnectionConfig(**config_params)

        # Initialize the base class first to ensure all base properties are set
        super().__init__(**kwargs)

        # Serialises connect/disconnect/reconnect across tasks. Created
        # lazily: on Python 3.9 an asyncio.Lock() binds to the thread's current
        # event loop, and a backend may be constructed before one exists.
        self._connection_lock: Optional[asyncio.Lock] = None

        # Initialize PostgreSQL-specific components
        # Version is None until introspect_and_adapt() is called
        self._dialect = PostgresDialect(
            graph_feature_overrides=graph_feature_overrides,
        )

        # Register PostgreSQL-specific type adapters (same as sync backend)
        # Note: XML adapter is NOT registered by default due to potential conflicts.
        # See PostgresXMLAdapter documentation for details.
        self._register_postgres_adapters()

        # Initialize transaction manager (will use backend.execute())
        self._transaction_manager = AsyncPostgresTransactionManager(self, self.logger)

        self.log(logging.DEBUG, "AsyncPostgresBackend initialized")

    def _create_introspector(self) -> Any:
        """Create and return an AsyncPostgreSQLIntrospector with an async executor."""
        from rhosocial.activerecord.backend.introspection.executor import AsyncIntrospectorExecutor
        from ..introspection import AsyncPostgreSQLIntrospector

        return AsyncPostgreSQLIntrospector(self, AsyncIntrospectorExecutor(self))

    @property
    def dialect(self) -> PostgresDialect:
        """Get the PostgreSQL dialect instance."""
        return self._dialect

    @property
    def transaction_manager(self) -> AsyncPostgresTransactionManager:
        """Get the async PostgreSQL transaction manager.

        ``disconnect()`` discards the manager together with the connection it
        belonged to, so the next transaction starts from a clean one.
        """
        if self._transaction_manager is None:
            self._transaction_manager = AsyncPostgresTransactionManager(self, self.logger)
        return self._transaction_manager

    def _lock(self) -> asyncio.Lock:
        """The connection lock, created inside the running loop."""
        if self._connection_lock is None:
            self._connection_lock = asyncio.Lock()
        return self._connection_lock

    async def connect(self) -> None:
        """Establish async connection to PostgreSQL database."""
        async with self._lock():
            await self._connect_locked()

    async def _connect_locked(self) -> None:
        """Open the connection; the caller holds ``_connection_lock``."""
        if self._connection is not None:
            # Two tasks that both saw "no connection" must not each open one.
            return
        try:
            # Prepare connection parameters from config
            conn_params = {
                "host": self.config.host,
                "port": self.config.port,
                "dbname": self.config.database,
                "user": self.config.username,
                "password": self.config.password,
            }

            # Add additional parameters if they exist in config
            additional_params = [
                "application_name",
                "fallback_application_name",
                "connect_timeout",
                "options",
                "service",
                "target_session_attrs",
                "gssencmode",
                "channel_binding",
                "replication",
                "assume_role",
                "role",
                "search_path",
                "row_security",
                "datestyle",
                "intervalstyle",
                "timezone",
                "extra_float_digits",
                "client_encoding",
                "tcp_user_timeout",
                "tcp_keepalives_idle",
                "tcp_keepalives_interval",
                "tcp_keepalives_count",
                "load_balance_hosts",
                "keepalives",
                "keepalives_idle",
                "keepalives_interval",
                "keepalives_count",
            ]

            for param in additional_params:
                if hasattr(self.config, param):
                    value = getattr(self.config, param)
                    if value is not None:  # Only add the parameter if it's not None
                        conn_params[param] = value

            # Handle 'options' parameter specially as it should be a string, not a dict
            if hasattr(self.config, "options") and self.config.options is not None:
                options_value = self.config.options
                if isinstance(options_value, dict):
                    # Framework policy keys (retry_on_transient) are not server GUCs.
                    options_str = " ".join(
                        f"-c {k}={v}"
                        for k, v in options_value.items()
                        if k not in self._NON_SERVER_OPTION_KEYS
                    )
                    conn_params["options"] = options_str
                else:
                    conn_params["options"] = options_value

            # Add SSL/TLS parameters. The config exposes libpq keyword names
            # (sslmode/sslcert/sslkey/sslrootcert/sslcrl/sslcompression) so they
            # can be forwarded to psycopg verbatim.
            conn_params.update(self.config.get_ssl_connection_params())

            self._connection = await AsyncConnection.connect(**conn_params)
            await self._connection.set_autocommit(True)  # Disable psycopg auto-transaction management

            self.log(
                logging.INFO,
                f"Connected to PostgreSQL database: {self.config.host}:{self.config.port}/{self.config.database}",
            )
        except PsycopgError as e:
            self.log(logging.DEBUG, f"Failed to connect to PostgreSQL database: {str(e)}")
            raise ConnectionError(f"Failed to connect to PostgreSQL: {str(e)}") from e

    async def disconnect(self) -> None:
        """Close async connection to PostgreSQL database."""
        async with self._lock():
            await self._disconnect_locked()

    async def _disconnect_locked(self) -> None:
        """Close the connection; the caller holds ``_connection_lock``.

        An active transaction is rolled back first. The connection object and
        the transaction manager are cleared in ``finally`` even when that
        rollback fails (the usual case when the session already died): keeping
        a dead connection installed would let the next statement run outside
        the caller's transaction.
        """
        connection = self._connection
        manager = self._transaction_manager
        if connection is None:
            self._connection = None
            self._cursor = None
            self._transaction_manager = None
            self.log(logging.DEBUG, "Disconnect called on already closed connection")
            return

        self.log(logging.INFO, "Disconnecting from PostgreSQL database")
        try:
            # Rollback any active transaction
            if manager is not None and manager.is_active:
                self.log(logging.WARNING, "Active transaction detected during disconnect, rolling back")
                try:
                    await manager.rollback()
                except Exception as exc:  # noqa: BLE001 - the close must still run
                    self.log(
                        logging.WARNING,
                        f"Rollback during disconnect failed; the transaction outcome is "
                        f"unknown and the manager is discarded: {exc}",
                    )
            await connection.close()
            self.log(logging.INFO, "Disconnected from PostgreSQL database")
        except PsycopgError as e:
            self.log(logging.DEBUG, f"Error during disconnection: {str(e)}")
            raise OperationalError(f"Error during PostgreSQL disconnection: {str(e)}") from e
        finally:
            self._connection = None
            self._cursor = None
            self._transaction_manager = None

    def _transaction_owns_connection(self) -> bool:
        """Whether a transaction still owns the connection.

        ``in_transaction`` only reads the manager's level, which a commit or
        rollback temporarily decrements to zero before issuing its statement.
        During that window the session still belongs to the transaction, so
        the manager's own state is consulted as well.
        """
        manager = self._transaction_manager
        if manager is None:
            return False
        if manager.is_active:
            return True
        if getattr(manager, "is_failed", False):
            return True
        return getattr(manager, "state", None) is TransactionState.ACTIVE

    def _ensure_reconnect_allowed(self, action: str) -> None:
        """Refuse to replace a connection that a transaction owns.

        Extends the shared guard with the commit/rollback window described in
        :meth:`_transaction_owns_connection`.

        Raises:
            ConnectionLostError: while a transaction owns the connection.
        """
        ensure_reconnect_allowed(self, action)
        if self._transaction_owns_connection():
            raise ConnectionLostError(
                f"cannot {action}: a transaction is ending on this connection; "
                "let its commit or rollback finish before reconnecting"
            )

    async def _probe_connection(self) -> None:
        """Issue a trivial statement to prove the session still answers.

        psycopg only learns that a session died when an operation fails, so
        ``closed``/``broken`` stay False after the server terminated an idle
        connection. Without this probe the first statement would fail and the
        retry policy (off by default) would refuse to replay it.
        """
        cursor = self._connection.cursor()
        try:
            await cursor.execute("SELECT 1")
        finally:
            await cursor.close()

    async def _get_cursor(self) -> Any:
        """Get a database cursor, ensuring connection is active.

        This method implements automatic connection health checking (Plan A):
        - Checks if connection object exists
        - Probes an idle connection to detect a session the server killed
        - Automatically reconnects if connection was lost -- but never while a
          transaction owns the connection (see ``_ensure_reconnect_allowed``)
        """
        if not self._connection:
            self.log(logging.DEBUG, "No connection, connecting...")
            await self.connect()
        elif not self.in_transaction:
            # A probe inside a transaction would be a statement the caller did
            # not ask for: it breaks statements that must come first (SET
            # TRANSACTION) and reports an aborted transaction as "lost".
            try:
                await self._probe_connection()
            except (PsycopgError, OSError) as error:
                if isinstance(error, PsycopgError) and not self._is_connection_error(error):
                    # The session answered: it is alive and refused the probe
                    # (for example an aborted transaction). The caller's own
                    # statement must report that, not a reconnect.
                    self.log(logging.DEBUG, f"Connection probe was refused: {error}")
                else:
                    self.log(logging.DEBUG, "Connection lost, reconnecting...")
                    self._ensure_reconnect_allowed("reconnect after a lost connection")
                    if not await self._reconnect():
                        raise ConnectionError(
                            "Failed to reconnect to PostgreSQL after the connection was lost"
                        ) from error

        return self._connection.cursor()

    @staticmethod
    def _copy_output_chunk(chunk: Any) -> bytes:
        if isinstance(chunk, bytes):
            return chunk
        if isinstance(chunk, str):
            return chunk.encode("utf-8")
        if isinstance(chunk, (bytearray, memoryview)):
            return bytes(chunk)
        raise TypeError("PostgreSQL COPY stream yielded a non-buffer chunk")

    @staticmethod
    def _validate_copy_input_chunk(
        chunk: Any,
        binary: bool,
        encoding: Optional[str] = None,
    ) -> CopyChunk:
        if not isinstance(chunk, (str, bytes, bytearray, memoryview)):
            raise TypeError("COPY input chunks must be str or bytes-like objects")
        if binary and isinstance(chunk, str):
            raise TypeError("COPY FROM BINARY requires bytes-like input chunks")
        if encoding is not None and isinstance(chunk, str):
            raise TypeError("COPY FROM with ENCODING requires bytes-like input chunks")
        return chunk

    async def copy_to(self, expression: "PostgresCopyToStatement") -> bytes:
        """Execute COPY TO STDOUT and return the complete byte stream."""
        from ..expression import PostgresCopyToStatement

        if not isinstance(expression, PostgresCopyToStatement):
            raise TypeError("expression must be a PostgresCopyToStatement")
        sql, params = expression.to_sql()
        chunks = []
        try:
            async with await self._get_cursor() as cursor:
                async with cursor.copy(sql, params) as copy:
                    async for chunk in copy:
                        chunks.append(self._copy_output_chunk(chunk))
        except BaseException as error:
            if isinstance(error, PsycopgError):
                await self._handle_error(error)
            else:
                await self._try_rollback_transaction()
            raise
        return b"".join(chunks)

    async def copy_from(
        self,
        expression: "PostgresCopyFromStatement",
        data: AsyncCopyInput,
    ) -> int:
        """Stream COPY FROM STDIN data and return the server-reported row count."""
        from ..expression import PostgresCopyFromStatement

        if not isinstance(expression, PostgresCopyFromStatement):
            raise TypeError("expression must be a PostgresCopyFromStatement")
        sql, params = expression.to_sql()
        binary = str(expression.format).lower() == "binary"
        try:
            async with await self._get_cursor() as cursor:
                async with cursor.copy(sql, params) as copy:
                    if isinstance(data, (str, bytes, bytearray, memoryview)):
                        await copy.write(
                            self._validate_copy_input_chunk(data, binary, expression.encoding)
                        )
                    elif hasattr(data, "__aiter__"):
                        async for chunk in data:
                            await copy.write(
                                self._validate_copy_input_chunk(chunk, binary, expression.encoding)
                            )
                    else:
                        try:
                            chunks = iter(data)
                        except TypeError as error:
                            raise TypeError(
                                "COPY input must be bytes, str, or a sync/async iterable of chunks"
                            ) from error
                        for chunk in chunks:
                            await copy.write(
                                self._validate_copy_input_chunk(chunk, binary, expression.encoding)
                            )
                rowcount = int(cursor.rowcount)
            if getattr(self, "_transaction_manager", None) is not None:
                await self._handle_auto_commit_if_needed()
            return rowcount
        except BaseException as error:
            if isinstance(error, PsycopgError):
                await self._handle_error(error)
            else:
                await self._try_rollback_transaction()
            raise

    async def execute_many(
        self,
        sql: str,
        params_list: List[Tuple],
        *,
        options: Optional[ExecutionOptions] = None,
    ) -> QueryResult:
        """Execute the same SQL statement multiple times with different parameters.

        The backend owns the canonical DEBUG batch record and INFO batch
        summary; callers only pass the logging context through ``options``.
        """
        if not self._connection:
            await self.connect()

        if options is None:
            options = ExecutionOptions(stmt_type=StatementType.DML)
        params_list = [unwrap_sensitive(params) for params in params_list]
        log_batch_start(self, sql, params_list, options)

        cursor = None
        start_time = datetime.datetime.now()

        try:
            cursor = await self._get_cursor()

            # Execute multiple statements
            affected_rows = 0
            for params in params_list:
                await cursor.execute(sql, params)
                affected_rows += cursor.rowcount

            duration = (datetime.datetime.now() - start_time).total_seconds()

            result = QueryResult(affected_rows=affected_rows, data=None, duration=duration)

            # Auto-commit before reporting success: a commit failure must surface
            # as TransactionError instead of a silently uncommitted batch.
            await self._handle_auto_commit_if_needed()
            log_batch_summary(self, sql, params_list, affected_rows, duration, options)
            return result

        except Exception as e:
            log_execution_error(self, e, options)
            if isinstance(e, DatabaseError):
                raise
            await self._handle_error(e)
            # _handle_error() is required to raise. Keep a defensive fallback so
            # a backend that returns cannot turn a failure into a None result.
            raise DatabaseError(str(e)) from e
        finally:
            if cursor:
                try:
                    await cursor.close()
                except Exception as close_error:
                    # Closing must never replace the error already propagating.
                    self.log(logging.WARNING, f"Failed to close cursor: {close_error}")

    async def get_server_version(self) -> Optional[Tuple[int, int, int]]:
        """Get PostgreSQL server version asynchronously.

        Returns:
        Tuple of (major, minor, patch) version numbers, or None if version
        cannot be determined.
        """
        if not self._connection:
            await self.connect()

        cursor = None
        try:
            cursor = await self._get_cursor()
            await cursor.execute("SELECT version()")
            version_row = await cursor.fetchone()
            if not version_row or not version_row[0]:
                self.log(logging.WARNING, "PostgreSQL version query returned no result")
                return None

            version_str = version_row[0]

            # Extract version from string like "PostgreSQL 13.2..."
            version = parse_postgres_version(version_str)
            if version is not None:
                return version
            self.log(logging.WARNING, f"Could not parse PostgreSQL version: {version_str}")
            return None
        except Exception as e:
            self.log(logging.WARNING, f"Could not determine PostgreSQL version: {str(e)}")
            return None
        finally:
            if cursor:
                try:
                    await cursor.close()
                except Exception as close_error:
                    self.log(logging.WARNING, f"Failed to close cursor: {close_error}")

    async def introspect_and_adapt(self) -> None:
        """Introspect backend and adapt backend instance to actual server capabilities.

        This method ensures a connection exists, queries the actual PostgreSQL server version
        and installed extensions, and updates the backend's internal state.

        Introspection includes:
        1. Server version: affects version-dependent feature support checks
        2. Installed extensions: queries pg_extension system table to determine plugin availability

        After detection, the dialect instance caches extension information,
        which can be queried via is_extension_installed().

        Note: If version cannot be determined, the default version (9.6.0) is retained.
        """
        # Ensure connection exists
        if not self._connection:
            await self.connect()

        # Get server version
        actual_version = await self.get_server_version()

        # If version cannot be determined, keep the default version
        if actual_version is None:
            self.log(logging.WARNING, "Could not determine server version, retaining default (9.6.0)")
            actual_version = (9, 6, 0)

        cached_version = getattr(self, "_server_version_cache", None)
        version_changed = cached_version != actual_version

        if version_changed:
            self._server_version_cache = actual_version
            self._dialect = PostgresDialect(
                actual_version,
                graph_feature_overrides=getattr(
                    self._dialect, "_graph_feature_overrides", None
                ),
            )

        # Detect installed extensions
        extensions = await self._detect_extensions()
        self._dialect._extensions = extensions

        # Log detected extensions
        installed_exts = [f"{k}={v.version}" for k, v in extensions.items() if v.installed]
        ext_info = ", ".join(installed_exts) if installed_exts else "none"

        if version_changed:
            self.log(logging.INFO, f"Adapted to PostgreSQL {actual_version}, extensions: {ext_info}")
        else:
            self.log(logging.DEBUG, f"Extensions detected: {ext_info}")

    async def _detect_extensions(self) -> Dict[str, PostgresExtensionInfo]:
        """Detect installed and available extensions."""
        async with self._connection.cursor() as cursor:
            await cursor.execute(PostgresDialect.SQL_INSTALLED_EXTENSIONS)
            installed_rows = await cursor.fetchall()

            await cursor.execute(PostgresDialect.SQL_AVAILABLE_EXTENSIONS)
            available_rows = await cursor.fetchall()

            return PostgresDialect.build_extension_map(installed_rows, available_rows)

    async def ping(self, reconnect: bool = True) -> bool:
        """
        Ping the PostgreSQL server to check if the async connection is alive.

        Args:
            reconnect: If True, attempt to reconnect if the connection is dead.
                      If False, just return the current connection status.

        Returns:
            True if the connection is alive (or was successfully reconnected),
            False if the connection is dead and reconnect is False or reconnection failed.

        Raises:
            ConnectionLostError: If a reconnect is needed while a transaction
                owns the connection.
        """
        if not self._connection:
            self.log(logging.DEBUG, "No active connection during ping")
            if not reconnect:
                return False
            ensure_reconnect_allowed(self, "ping")
            try:
                self.log(logging.INFO, "Reconnecting during ping")
                await self.connect()
                return True
            except ConnectionError as e:
                self.log(logging.WARNING, f"Reconnection failed during ping: {str(e)}")
                return False

        cursor = None
        try:
            self.log(logging.DEBUG, "Testing the connection with a liveness probe")
            cursor = self._connection.cursor()
            await cursor.execute("SELECT 1")
            await cursor.fetchone()
            return True
        except (PsycopgError, OSError) as e:
            if isinstance(e, PsycopgError) and not self._is_connection_error(e):
                # The session answered: it is alive, the probe was refused
                # (for example an aborted transaction).
                self.log(logging.DEBUG, f"PostgreSQL connection ping was refused: {str(e)}")
                return True
            self.log(logging.WARNING, f"PostgreSQL async connection ping failed: {str(e)}")
            if not reconnect:
                return False
            # Raises ConnectionLostError instead of returning False when a
            # transaction owns the connection.
            if await self._reconnect():
                return True
            self.log(logging.WARNING, "Failed to reconnect after ping failure")
            return False
        finally:
            if cursor is not None:
                try:
                    await cursor.close()
                except Exception as close_error:
                    self.log(logging.DEBUG, f"Failed to close ping cursor: {close_error}")

    async def _reconnect(self) -> bool:
        """
        Attempt to reconnect to the PostgreSQL server.

        The stale connection is closed, but the transaction manager is kept:
        discarding it here would erase a failed transaction's state and let
        the next statement auto-commit outside the caller's transaction.

        Returns:
            True if reconnection was successful, False otherwise

        Raises:
            ConnectionLostError: If a transaction owns the connection.
        """
        stale = self._connection
        async with self._lock():
            # Another task may have replaced the connection while this one
            # waited for the lock; reconnecting again would kill a healthy one.
            if self._connection is not None and self._connection is not stale:
                return True
            self._ensure_reconnect_allowed("reconnect")
            try:
                self.log(logging.INFO, "Attempting to reconnect...")
                if self._connection is not None:
                    try:
                        await self._connection.close()
                    except Exception as close_error:  # noqa: BLE001 - a dead socket may refuse
                        self.log(logging.DEBUG, f"Error closing the stale connection: {close_error}")
                    self._connection = None
                    self._cursor = None
                await self._connect_locked()
                self.log(logging.INFO, "Reconnection successful")
                return True
            except Exception as e:
                self.log(logging.WARNING, f"Failed to reconnect: {str(e)}")
                return False

    async def execute(
        self,
        sql: str,
        params: Optional[Tuple] = None,
        *,
        options: Optional[ExecutionOptions] = None,
        max_retries: int = 2,
        **kwargs: Any,
    ) -> QueryResult:
        """
        Execute a SQL statement with optional parameters asynchronously.

        This method wraps the base execute method with automatic reconnection
        logic for connection errors (Plan B: Error Retry Mechanism).

        Args:
            sql: SQL statement to execute
            params: Optional parameters for the SQL statement
            options: Execution options
            max_retries: Maximum number of retry attempts for connection errors
            **kwargs: Additional keyword arguments

        Returns:
            QueryResult containing the query results
        """
        # If no options provided, create default options from kwargs
        if options is None:
            # Determine statement type based on SQL
            sql_upper = sql.strip().upper()
            if sql_upper.startswith(("SELECT", "WITH", "SHOW", "DESCRIBE", "EXPLAIN")):
                stmt_type = StatementType.DQL
            elif sql_upper.startswith(("INSERT", "UPDATE", "DELETE", "UPSERT")):
                stmt_type = StatementType.DML
            else:
                stmt_type = StatementType.DDL

            # Extract column_mapping and column_adapters from kwargs if present
            column_mapping = kwargs.get("column_mapping")
            column_adapters = kwargs.get("column_adapters")

            options = ExecutionOptions(
                stmt_type=stmt_type,
                process_result_set=None,
                column_adapters=column_adapters,
                column_mapping=column_mapping,
            )
        else:
            # If options is provided but column_mapping or column_adapters are explicitly passed in kwargs,
            # update the options with these values
            if "column_mapping" in kwargs:
                options.column_mapping = kwargs["column_mapping"]
            if "column_adapters" in kwargs:
                options.column_adapters = kwargs["column_adapters"]

        # Retry loop for connection errors (Plan B)
        # We catch the framework's OperationalError because the original PsycopgOperationalError
        # has already been converted by _handle_error() in the base class.
        for attempt in range(max_retries + 1):
            try:
                return await super().execute(sql, params, options=options)
            except OperationalError as exc:
                error_msg = str(exc)
                # Prefer the framework's transient hint. Only fall back to
                # message matching for errors that carry no hint at all
                # (transient is None); a non-transient error is never retried.
                retryable = exc.transient is True or (
                    exc.transient is None and self._is_connection_error_message(error_msg)
                )
                if retryable and attempt < max_retries:
                    # Replaying may duplicate a statement that already ran on
                    # the server, so it needs an explicit opt-in -- and never
                    # inside a transaction, where reconnecting would abandon
                    # the session's uncommitted work.
                    if not retry_allowed(self) or self.in_transaction:
                        raise
                    self.log(logging.WARNING,
                             f"Connection error on attempt {attempt + 1}, retrying... Error: {error_msg}")
                    if await self._reconnect():
                        continue
                    # Reconnection failed: re-raise instead of leaving the loop
                    # and turning the failure into a None result.
                    self.log(logging.WARNING, "Failed to reconnect after connection error")
                raise

    async def _handle_error(self, error: Exception) -> None:
        """Handle PostgreSQL-specific errors asynchronously."""
        # Framework errors are final: they are never remapped into a driver
        # error. Re-raising here also keeps errors raised before any SQL
        # (TypeConversionError, ValueError, ...) from triggering a rollback.
        if isinstance(error, DatabaseError):
            self.log(logging.DEBUG, f"Framework error passed through: {str(error)}")
            raise error

        await self._try_rollback_transaction(error)

        error_msg = str(error)
        mapped = self._map_postgres_error(error)
        if mapped is not None:
            framework_error, log_label = mapped
            self.log(logging.DEBUG, f"{log_label}: {error_msg}")
            raise framework_error from error
        self.log(logging.DEBUG, f"Unexpected error: {error_msg}")
        raise error

    def _is_rollback_error(self, error: BaseException) -> bool:
        """Return True when the backend must reset the transaction itself.

        Only a lost connection needs that: its transaction no longer exists on
        the server, so the manager's open level has to be cleared before a
        reconnect. A statement error -- a lock timeout, a deadlock, a
        constraint violation, a read-only refusal -- leaves the server
        transaction for its owner. PostgreSQL keeps it aborted until
        ``ROLLBACK``; rolling it back here would silently discard the
        caller's earlier writes and let the next statement run as if the
        transaction had never failed. Framework errors raised before any SQL
        leave the transaction untouched as well.
        """
        if isinstance(error, TransactionError):
            return True
        if isinstance(error, DatabaseError):
            return False
        return self._is_connection_error(error)

    async def _try_rollback_transaction(self, error: Optional[BaseException] = None) -> None:
        """Attempt to rollback transaction to recover from aborted state asynchronously.

        A lost connection's transaction cannot be resumed, so its manager
        level is cleared before a reconnect. Statement errors are not recovered
        here: the server transaction stays aborted until its owner issues
        ROLLBACK. Framework errors raised before SQL must not disturb the
        transaction. Outside a framework transaction the connection runs in
        autocommit mode, so there is nothing to roll back and a direct
        connection rollback is never attempted.

        A failed rollback is logged at ERROR and the original error keeps
        propagating.

        Args:
            error: The error that triggered recovery. ``None`` keeps the
                historical behaviour for callers that recover without one.
        """
        if error is not None and not self._is_rollback_error(error):
            self.log(logging.DEBUG, f"Skipping rollback for non-driver error: {error!r}")
            return

        if not self.in_transaction:
            self.log(logging.DEBUG, "No active transaction to roll back after error")
            return

        try:
            self.log(logging.DEBUG, "Attempting to rollback transaction after error")
            await self._transaction_manager.rollback()
        except Exception:
            # Never let recovery hide the original failure, but do not swallow
            # the recovery failure silently: an aborted transaction left as-is
            # is a real problem for the next statement.
            self.log(
                logging.ERROR,
                "Failed to rollback transaction after error; "
                "the transaction state may be inconsistent",
                exc_info=True,
            )
            return

        # Inside a transaction the manager already issued ROLLBACK. Reset the
        # driver-level transaction as well, because the connection's own state
        # is independent of the manager's bookkeeping.
        if self._connection and not getattr(self._connection, "closed", False):
            try:
                await self._connection.rollback()
                self.log(logging.DEBUG, "Direct connection rollback completed")
            except Exception:
                self.log(
                    logging.ERROR,
                    "Failed to rollback connection after error; "
                    "the connection state may be inconsistent",
                    exc_info=True,
                )

    async def _handle_auto_commit(self) -> None:
        """Handle auto commit based on PostgreSQL connection and transaction state asynchronously.

        This method will commit the current connection if:
        1. The connection exists and is open
        2. There is no active transaction managed by transaction_manager
        3. autocommit is disabled in the connection configuration

        It's used by insert/update/delete operations to ensure changes are
        persisted immediately when auto_commit=True is specified.

        Raises:
            TransactionError: If the commit fails. A DML result must not be
                reported as successful when its commit never reached the server.
        """
        if not self._connection:
            return

        if self.in_transaction:
            return

        # For PostgreSQL, if autocommit is disabled, we need to commit explicitly
        if self.config.autocommit:
            return

        try:
            await self._connection.commit()
        except Exception as exc:
            raise TransactionError("Auto-commit failed") from exc
        self.log(logging.DEBUG, "Auto-committed operation (not in active transaction)")

    # region Advisory Lock Methods

    async def execute_advisory_lock(
        self,
        key,
        shared: bool = False,
        session: bool = True
    ) -> None:
        """
        Acquire an advisory lock asynchronously.

        This method blocks until the lock is acquired.

        Args:
            key: Lock key - either a single 64-bit integer or tuple of two 32-bit integers
            shared: If True, acquire shared lock; otherwise exclusive lock
            session: If True (default), session-level lock; otherwise transaction-level

        Raises:
            DatabaseError: If the lock operation fails
        """
        from rhosocial.activerecord.backend.impl.postgres.expression.functions import (
            PostgresAdvisoryLockExpression,
        )

        expr = PostgresAdvisoryLockExpression(self.dialect, key=key, shared=shared, session=session)
        sql, params = expr.to_sql()
        await self.execute(sql, params)

    async def execute_advisory_unlock(self, key, shared: bool = False) -> bool:
        """
        Release an advisory lock asynchronously.

        Args:
            key: Lock key - either a single 64-bit integer or tuple of two 32-bit integers
            shared: If True, release shared lock; otherwise exclusive lock

        Returns:
            True if the lock was released, False if it was not held
        """
        from rhosocial.activerecord.backend.impl.postgres.expression.functions import (
            PostgresAdvisoryUnlockExpression,
        )

        expr = PostgresAdvisoryUnlockExpression(self.dialect, key=key, shared=shared)
        sql, params = expr.to_sql()
        result = await self.execute(sql, params)
        # pg_advisory_unlock returns boolean in first column
        if result.data and len(result.data) > 0:
            row = result.data[0]
            # Result is a dict with column name as key
            return bool(list(row.values())[0])
        return False

    async def execute_advisory_unlock_all(self) -> None:
        """
        Release all advisory locks held by the current session asynchronously.
        """
        from rhosocial.activerecord.backend.impl.postgres.expression.functions import (
            PostgresAdvisoryUnlockAllExpression,
        )

        expr = PostgresAdvisoryUnlockAllExpression(self.dialect)
        sql, params = expr.to_sql()
        await self.execute(sql, params)

    async def try_advisory_lock(
        self,
        key,
        shared: bool = False,
        session: bool = True
    ) -> bool:
        """
        Non-blocking advisory lock acquisition asynchronously.

        Args:
            key: Lock key - either a single 64-bit integer or tuple of two 32-bit integers
            shared: If True, acquire shared lock; otherwise exclusive lock
            session: If True (default), session-level lock; otherwise transaction-level

        Returns:
            True if the lock was acquired, False if it was not available
        """
        from rhosocial.activerecord.backend.impl.postgres.expression.functions import (
            PostgresTryAdvisoryLockExpression,
        )

        expr = PostgresTryAdvisoryLockExpression(self.dialect, key=key, shared=shared, session=session)
        sql, params = expr.to_sql()
        result = await self.execute(sql, params)
        # pg_try_advisory_lock returns boolean in first column
        if result.data and len(result.data) > 0:
            row = result.data[0]
            # Result is a dict with column name as key
            return bool(list(row.values())[0])
        return False

    def advisory_lock(
        self,
        key,
        shared: bool = False,
        session: bool = True
    ):
        """
        Async context manager for advisory locks.

        Automatically acquires the lock on entry and releases it on exit.

        Args:
            key: Lock key - either a single 64-bit integer or tuple of two 32-bit integers
            shared: If True, acquire shared lock; otherwise exclusive lock
            session: If True (default), session-level lock; otherwise transaction-level

        Returns:
            Async context manager that holds the lock

        Example:
            async with backend.advisory_lock(key=12345):
                # Critical section - lock is held
                await process_data()
            # Lock automatically released

            # Shared lock for read-only access
            async with backend.advisory_lock(key=12345, shared=True):
                await read_data()
        """
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def _advisory_lock_context():
            await self.execute_advisory_lock(key=key, shared=shared, session=session)
            try:
                yield
            finally:
                # Only release session-level locks; transaction-level are auto-released
                if session:
                    await self.execute_advisory_unlock(key=key)

        return _advisory_lock_context()

    # endregion


__all__ = ["AsyncPostgresBackend"]
