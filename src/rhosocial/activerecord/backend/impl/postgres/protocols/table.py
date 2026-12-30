# src/rhosocial/activerecord/backend/impl/postgres/protocols/table.py
"""PostgreSQL table extended features protocol.

This module defines the PostgresTableSupport protocol for features
exclusive to PostgreSQL table management.
"""

from typing import TYPE_CHECKING, Protocol, runtime_checkable

from rhosocial.activerecord.backend.dialect.protocols import (
    AlterTableSupport,
    CreateTableSupport,
    DropTableSupport,
    TableObjectSupport,
)

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.statements import ColumnDefinition
    from rhosocial.activerecord.backend.expression.statements import (
        CreateTableLikeStatement,
    )


@runtime_checkable
class PostgresTableSupport(
    CreateTableSupport,
    DropTableSupport,
    AlterTableSupport,
    TableObjectSupport,
    Protocol,
):
    """PostgreSQL table extended features protocol.

    PostgreSQL's table support includes exclusive features:
    - INHERITS table inheritance
    - TABLESPACE table-level storage
    - ON COMMIT control for temporary tables

    Version requirements:
    - INHERITS: All versions
    - TABLESPACE: All versions
    - ON COMMIT: PostgreSQL 8.0+

    Note: These features don't require additional plugins, they're part of
    PostgreSQL official distribution.
    """

    def supports_create_table_as_bind_parameters(self) -> bool:
        """Whether this statement's body may carry bind parameters.

        Defaults to ``False``: a DDL statement carries no bind parameters
        unless the dialect says it can, so a dialect that does not answer
        refuses rather than emitting a statement the engine may reject. A
        dialect whose engine accepts them returns ``True``.
        """
        ...  # pragma: no cover

    def supports_table_inheritance(self) -> bool:
        """Whether table inheritance (INHERITS) is supported.

        PostgreSQL supports table inheritance, where child tables inherit
        all columns from parent tables.
        Syntax: CREATE TABLE child (...) INHERITS (parent);
        """
        ...

    def supports_unlogged_table(self) -> bool:
        """Whether CREATE UNLOGGED TABLE is supported.

        UNLOGGED tables skip WAL writes (9.6+), trading crash safety for
        speed; callers opt in via ``PostgresCreateTableOptions(unlogged=True)``
        on ``CreateTableStatement``.
        """
        ...

    def supports_create_table_like(self) -> bool:
        """Whether CREATE TABLE (LIKE ...) syntax is supported.

        PostgreSQL supports CREATE TABLE (LIKE other_table) with
        INCLUDING/EXCLUDING options to control what gets copied.
        """
        ...

    def format_create_table_like_statement(self, expr: "CreateTableLikeStatement") -> tuple:
        """Format CREATE TABLE (LIKE ...) statement."""

    def format_column_definition(self, expr: "ColumnDefinition") -> tuple:
        """Format a column definition for PostgreSQL, allowing array types."""
        ...
