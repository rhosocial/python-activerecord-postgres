# src/rhosocial/activerecord/backend/impl/postgres/transaction.py
"""PostgreSQL transaction management with sync and async support.

This module provides simplified transaction management for PostgreSQL.
All SQL generation is delegated to the dialect's format_* methods via
the Expression system, ensuring single SQL statement per format function.
"""
from typing import Dict, Optional, List, TYPE_CHECKING, Tuple
import logging

from rhosocial.activerecord.backend.errors import TransactionError
from rhosocial.activerecord.backend.transaction import (
    TransactionManager,
    AsyncTransactionManager,
    IsolationLevel,
    TransactionMode,
)
from rhosocial.activerecord.backend.impl.postgres.expression.statements import (
    PostgresShowStatement,
)
from rhosocial.activerecord.backend.impl.postgres.expression.statements import (
    PostgresSetConstraintsStatement,
)

if TYPE_CHECKING:
    from .backend import PostgresBackend
    from .backend.async_backend import AsyncPostgresBackend


class PostgresTransactionMixin:
    """PostgreSQL transaction shared methods mixin.

    This mixin provides non-I/O methods that are shared between sync and async
    PostgreSQL transaction manager implementations.

    Classes using this mixin must provide:
    - self._isolation_level: Current isolation level
    - self._transaction_mode: Current transaction mode
    - self._is_deferrable: Deferrable mode flag
    - self._deferred_constraints: List of deferred constraints
    - self._active_savepoints: List of active savepoints
    - self._backend: Backend instance with .dialect attribute
    """

    # PostgreSQL supported isolation level mappings
    _ISOLATION_LEVELS: Dict[IsolationLevel, str] = {
        IsolationLevel.READ_UNCOMMITTED: "READ UNCOMMITTED",
        IsolationLevel.READ_COMMITTED: "READ COMMITTED",  # PostgreSQL default
        IsolationLevel.REPEATABLE_READ: "REPEATABLE READ",
        IsolationLevel.SERIALIZABLE: "SERIALIZABLE",
    }

    def _begin_sql(self) -> Tuple[str, tuple]:
        """Return BEGIN TRANSACTION SQL with PostgreSQL-specific options.

        This method creates a BeginTransactionStatement and delegates
        SQL generation to the backend's dialect. All options including
        DEFERRABLE are handled by the Expression/Dialect system.

        Returns:
            Tuple of (SQL string, parameters tuple).
        """
        from rhosocial.activerecord.backend.expression.statements import BeginTransactionStatement

        # Every option is collected at construction: the node carries all of
        # its parameters, so there is no chained call and no open loop where
        # the caller's state can go missing between the two.
        expr = BeginTransactionStatement(
            self._backend.dialect,
            isolation_level=self._isolation_level,
            # READ WRITE is PostgreSQL's default and was never formatted
            # before, so it stays unset: the mode field can only format what
            # the caller asked for.
            mode=(
                self._transaction_mode
                if self._transaction_mode is TransactionMode.READ_ONLY
                else None
            ),
            deferrable=bool(self._is_deferrable),
            not_deferrable=self._is_deferrable is False,
        )

        # [NOT] DEFERRABLE is an independent transaction mode in the grammar;
        # it is formatted whenever the caller requested it, not only alongside
        # SERIALIZABLE (``BEGIN DEFERRABLE`` alone is accepted by PostgreSQL).
        return expr.to_sql()

    def set_deferrable(self, deferrable: bool = True) -> None:
        """Set transaction deferrable mode.

        ``[NOT] DEFERRABLE`` is an independent transaction mode: ``True``
        requests ``DEFERRABLE``, ``False`` requests ``NOT DEFERRABLE``, and
        leaving it unset formats neither.

        Args:
            deferrable: Whether constraints should be deferrable

        Raises:
            TransactionError: If called on active transaction
        """
        if self.is_active:
            error_msg = "Cannot change deferrable mode of active transaction"
            self.log(logging.ERROR, error_msg)
            raise TransactionError(error_msg)
        self._is_deferrable = deferrable
        self.log(logging.DEBUG, f"Set deferrable mode to {deferrable}")

    def get_deferred_constraints(self) -> List[str]:
        """Get list of currently deferred constraints.

        Returns:
            Names of deferred constraints
        """
        return self._deferred_constraints.copy()

    def get_active_savepoint(self) -> Optional[str]:
        """Get the name of the most recently created active savepoint.

        Returns:
            Name of the most recent savepoint, or None if no savepoints are active.
        """
        if self._active_savepoints:
            return self._active_savepoints[-1]
        return None


class PostgresTransactionManager(PostgresTransactionMixin, TransactionManager):
    """Synchronous PostgreSQL transaction manager implementation.

    All transaction operations are delegated to the base class
    which uses backend.execute() for SQL execution.
    PostgreSQL-specific features like DEFERRABLE are supported.
    """

    def __init__(
        self,
        backend: "PostgresBackend",
        logger: Optional[logging.Logger] = None,
    ) -> None:
        """Initialize PostgreSQL transaction manager.

        Args:
            backend: PostgreSQL backend instance.
            logger: Optional logger instance.
        """
        super().__init__(backend, logger)
        # PostgreSQL default isolation level is READ COMMITTED, but we don't
        # set it here to allow SESSION CHARACTERISTICS to take effect.
        # Users can explicitly set isolation_level property if needed.
        # self._isolation_level = None (inherited from base class)
        # DEFERRABLE mode for SERIALIZABLE transactions
        self._is_deferrable: Optional[bool] = None
        # Deferred constraints list
        self._deferred_constraints: List[str] = []

    def _do_begin(self) -> None:
        """Open the transaction with the PostgreSQL BEGIN options."""
        sql, params = self._begin_sql()
        self._backend.execute(sql, params)

    def defer_constraint(self, constraint_name: str) -> None:
        """Defer constraint checking until transaction commit.

        Args:
            constraint_name: Name of the constraint to defer

        Raises:
            TransactionError: If constraint deferral fails
        """
        try:
            self.log(logging.DEBUG, f"Deferring constraint: {constraint_name}")
            sql, params = PostgresSetConstraintsStatement(
                self._backend.dialect, constraint_name=constraint_name
            ).to_sql()
            self._backend.execute(sql, params)
            self._deferred_constraints.append(constraint_name)
            self.log(logging.DEBUG, f"Deferred constraint: {constraint_name}")
        except Exception as e:
            error_msg = f"Failed to defer constraint {constraint_name}: {str(e)}"
            self.log(logging.DEBUG, error_msg)
            raise TransactionError(error_msg) from e

    def get_current_isolation_level(self) -> IsolationLevel:
        """Get current transaction isolation level.

        Returns:
            Current isolation level

        Raises:
            TransactionError: If getting isolation level fails
        """
        try:
            sql, params = PostgresShowStatement(
                self._backend.dialect, 'transaction_isolation'
            ).to_sql()
            result = self._backend.execute(sql, params)
            if result.data:
                # result.data is a list of dicts with column names as keys
                level_name = result.data[0]['transaction_isolation'].upper().replace(" ", "_")
                for isolation_level, pg_level in self._ISOLATION_LEVELS.items():
                    if pg_level.upper().replace(" ", "_") == level_name:
                        return isolation_level
            return IsolationLevel.READ_COMMITTED
        except Exception as e:
            error_msg = f"Failed to get transaction isolation level: {str(e)}"
            self.log(logging.DEBUG, error_msg)
            raise TransactionError(error_msg) from e

    def commit(self) -> None:
        """Commit the current transaction and clear deferred constraints."""
        super().commit()
        # Clear deferred constraints when outermost transaction commits
        if self._transaction_level == 0:
            self._deferred_constraints.clear()

    def rollback(self) -> None:
        """Rollback the current transaction and clear deferred constraints."""
        super().rollback()
        # Clear deferred constraints when outermost transaction rolls back
        if self._transaction_level == 0:
            self._deferred_constraints.clear()


class AsyncPostgresTransactionManager(PostgresTransactionMixin, AsyncTransactionManager):
    """Asynchronous PostgreSQL transaction manager implementation.

    All transaction operations are delegated to the base class
    which uses backend.execute() for SQL execution.
    PostgreSQL-specific features like DEFERRABLE are supported.
    """

    def __init__(
        self,
        backend: "AsyncPostgresBackend",
        logger: Optional[logging.Logger] = None,
    ) -> None:
        """Initialize async PostgreSQL transaction manager.

        Args:
            backend: Async PostgreSQL backend instance.
            logger: Optional logger instance.
        """
        super().__init__(backend, logger)
        # PostgreSQL default isolation level is READ COMMITTED, but we don't
        # set it here to allow SESSION CHARACTERISTICS to take effect.
        # Users can explicitly set isolation_level property if needed.
        # self._isolation_level = None (inherited from base class)
        # DEFERRABLE mode for SERIALIZABLE transactions
        self._is_deferrable: Optional[bool] = None
        # Deferred constraints list
        self._deferred_constraints: List[str] = []

    async def _do_begin(self) -> None:
        """Open the transaction with the PostgreSQL BEGIN options."""
        sql, params = self._begin_sql()
        await self._backend.execute(sql, params)

    async def defer_constraint(self, constraint_name: str) -> None:
        """Defer constraint checking until transaction commit.

        Args:
            constraint_name: Name of the constraint to defer

        Raises:
            TransactionError: If constraint deferral fails
        """
        try:
            self.log(logging.DEBUG, f"Deferring constraint: {constraint_name}")
            sql, params = PostgresSetConstraintsStatement(
                self._backend.dialect, constraint_name=constraint_name
            ).to_sql()
            await self._backend.execute(sql, params)
            self._deferred_constraints.append(constraint_name)
            self.log(logging.DEBUG, f"Deferred constraint: {constraint_name}")
        except Exception as e:
            error_msg = f"Failed to defer constraint {constraint_name}: {str(e)}"
            self.log(logging.DEBUG, error_msg)
            raise TransactionError(error_msg) from e

    async def get_current_isolation_level(self) -> IsolationLevel:
        """Get current transaction isolation level asynchronously.

        Returns:
            Current isolation level

        Raises:
            TransactionError: If getting isolation level fails
        """
        try:
            sql, params = PostgresShowStatement(
                self._backend.dialect, 'transaction_isolation'
            ).to_sql()
            result = await self._backend.execute(sql, params)
            if result.data:
                # result.data is a list of dicts with column names as keys
                level_name = result.data[0]['transaction_isolation'].upper().replace(" ", "_")
                for isolation_level, pg_level in self._ISOLATION_LEVELS.items():
                    if pg_level.upper().replace(" ", "_") == level_name:
                        return isolation_level
            return IsolationLevel.READ_COMMITTED
        except Exception as e:
            error_msg = f"Failed to get transaction isolation level: {str(e)}"
            self.log(logging.DEBUG, error_msg)
            raise TransactionError(error_msg) from e

    async def commit(self) -> None:
        """Commit the current transaction and clear deferred constraints."""
        await super().commit()
        # Clear deferred constraints when outermost transaction commits
        if self._transaction_level == 0:
            self._deferred_constraints.clear()

    async def rollback(self) -> None:
        """Rollback the current transaction and clear deferred constraints."""
        await super().rollback()
        # Clear deferred constraints when outermost transaction rolls back
        if self._transaction_level == 0:
            self._deferred_constraints.clear()

    async def supports_savepoint(self) -> bool:
        """Async counterpart of the sync capability probe."""
        return self._backend.dialect.supports_savepoint()
