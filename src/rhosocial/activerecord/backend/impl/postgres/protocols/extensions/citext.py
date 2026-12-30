# src/rhosocial/activerecord/backend/impl/postgres/protocols/extensions/citext.py
"""citext extension protocol definition.

This module defines the protocol for citext case-insensitive text
functionality in PostgreSQL.

For SQL expression generation, use the function factories in
``functions/citext.py`` instead of the removed format_* methods.
"""

from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from ...expression.statements.ddl import PostgresCitextColumnExpression


@runtime_checkable
class PostgresCitextSupport(Protocol):
    """citext case-insensitive text extension protocol.

    Feature Source: Extension support (requires citext extension)

    citext provides case-insensitive text data type:
    - Automatic case-insensitive comparisons
    - Lowercase normalization

    Extension Information:
    - Extension name: citext
    - Install command: CREATE EXTENSION citext;
    - Minimum version: 1.0
    - Documentation: https://www.postgresql.org/docs/current/citext.html
    """

    def supports_citext_type(self) -> bool:
        """Whether citext type is supported."""
        ...

    def format_postgres_citext_column_expression(self, expr: "PostgresCitextColumnExpression") -> tuple: ...

