# src/rhosocial/activerecord/backend/impl/postgres/protocols/extensions/tablefunc.py
"""tablefunc protocol — probes and typed-query formatters."""

from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from ...expression.statements.tablefunc import (
        PostgresCrosstabWithDefinitionStatement,
        PostgresConnectbyFullStatement,
    )


@runtime_checkable
class PostgresTablefuncSupport(Protocol):
    """tablefunc capability protocol."""

    def supports_tablefunc_crosstab(self) -> bool: ...

    def supports_tablefunc_connectby(self) -> bool: ...

    def supports_tablefunc_normal_rand(self) -> bool: ...

    def format_postgres_crosstab_with_definition_statement(
        self, expr: "PostgresCrosstabWithDefinitionStatement"
    ) -> tuple: ...

    def format_postgres_connectby_full_statement(self, expr: "PostgresConnectbyFullStatement") -> tuple: ...
