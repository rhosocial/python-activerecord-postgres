# src/rhosocial/activerecord/backend/impl/postgres/protocols/upsert.py
"""PostgreSQL upsert feature support protocol."""

from typing import TYPE_CHECKING, Protocol, runtime_checkable, Tuple

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.statements import OnConflictClause


@runtime_checkable
class PostgresUpsertSupport(Protocol):
    """PostgreSQL upsert feature support protocol."""

    def supports_upsert(self) -> bool: ...

    def supports_on_conflict_clause(self) -> bool: ...

    def supports_on_conflict_target(self) -> bool: ...

    def supports_on_conflict_do_nothing(self) -> bool: ...

    def supports_on_conflict_do_update(self) -> bool: ...

    def supports_on_conflict_update_where(self) -> bool: ...

    def supports_on_conflict_target_where(self) -> bool: ...

    def supports_on_conflict_constraint(self) -> bool: ...

    def supports_multiple_on_conflict_clauses(self) -> bool: ...

    def format_on_conflict_clause(self, expr: "OnConflictClause") -> Tuple[str, tuple]:
        """Format ON CONFLICT clause for PostgreSQL.

        Handles the EXCLUDED pseudo-table without quoting its name.

        Args:
            expr: OnConflictClause expression instance

        Returns:
            Tuple of (SQL string, parameters tuple)
        """
        ...
