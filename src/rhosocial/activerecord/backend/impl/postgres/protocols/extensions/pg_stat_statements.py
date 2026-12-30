# src/rhosocial/activerecord/backend/impl/postgres/protocols/extensions/pg_stat_statements.py
"""pg_stat_statements protocol — probes and the query formatter."""

from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from ...expression.statements.pg_stat import PostgresPgStatStatement


@runtime_checkable
class PostgresPgStatStatementsSupport(Protocol):
    """pg_stat_statements capability protocol."""

    def supports_pg_stat_statements_view(self) -> bool: ...

    def supports_pg_stat_statements_reset(self) -> bool: ...

    def format_postgres_pg_stat_statement(self, expr: "PostgresPgStatStatement") -> tuple: ...
