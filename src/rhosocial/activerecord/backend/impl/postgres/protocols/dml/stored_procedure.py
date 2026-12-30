# src/rhosocial/activerecord/backend/impl/postgres/protocols/dml/stored_procedure.py
"""Stored-procedure protocol — capability probes and node formatters."""

from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from ...expression.statements.ddl import (
        PostgresCreateProcedureStatement,
        PostgresDropProcedureStatement,
        PostgresCallProcedureStatement,
    )


@runtime_checkable
class PostgresStoredProcedureSupport(Protocol):
    """PostgreSQL stored procedure protocol."""

    def supports_call_statement(self) -> bool: ...

    def supports_stored_procedure_transaction_control(self) -> bool: ...

    def supports_sql_body_functions(self) -> bool: ...

    def format_postgres_create_procedure_statement(self, expr: "PostgresCreateProcedureStatement") -> tuple: ...

    def format_postgres_drop_procedure_statement(self, expr: "PostgresDropProcedureStatement") -> tuple: ...

    def format_postgres_call_procedure_statement(self, expr: "PostgresCallProcedureStatement") -> tuple: ...
