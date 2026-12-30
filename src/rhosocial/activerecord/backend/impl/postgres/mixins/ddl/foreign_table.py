# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/foreign_table.py
"""PostgreSQL FOREIGN TABLE DDL implementation.

Implements CREATE/DROP FOREIGN TABLE formatting for the postgres dialect.

Version Requirements:
- CREATE/DROP FOREIGN TABLE: PostgreSQL 9.6+
"""

from typing import List, Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import ForeignTable

if TYPE_CHECKING:
    from ...expression.statements.ddl.foreign_table import (
        PostgresCreateForeignTableStatement,
        PostgresDropForeignTableStatement,
    )


class PostgresForeignTableMixin:
    """PostgreSQL FOREIGN TABLE implementation."""

    # ------------------------------------------------------------------ #
    # Support switches
    # ------------------------------------------------------------------ #
    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "foreign_table_ddl"
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_foreign_table_ddl_gate(self, expr: object) -> bool:
        """One check: FOREIGN TABLE DDL is available. Returns True or raises."""
        if not self.supports_foreign_table_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "FOREIGN TABLE DDL",
                suggestion="requires PostgreSQL 9.6+",
            )
        return True

    def supports_foreign_table_ddl(self) -> bool:
        """CREATE/DROP FOREIGN TABLE require PostgreSQL 9.6+."""
        return self.version_at_least((9, 6, 0))

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    def _format_foreign_table_ref(
        self, schema: Optional[str], name: str
    ) -> str:
        """Format the foreign table a FOREIGN TABLE statement names.

        The name is a :class:`ForeignTable` schema object formatted by the
        dialect, so the qualification and quoting follow the shared rules
        instead of a second copy of them.
        """
        sql, _ = self.format_foreign_table_object(ForeignTable(self, name, schema_name=schema))
        return sql

    # ------------------------------------------------------------------ #
    # CREATE FOREIGN TABLE
    # ------------------------------------------------------------------ #
    def format_create_foreign_table_statement(
        self, expr: "PostgresCreateForeignTableStatement"
    ) -> Tuple[str, tuple]:
        """Format a CREATE FOREIGN TABLE statement (PostgreSQL-specific).

        Args:
            expr: :class:`PostgresCreateForeignTableStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6.

        """
        self.validate_foreign_table_ddl_gate(expr)

        parts: List[str] = ["CREATE FOREIGN TABLE"]
        if expr.if_not_exists:
            parts.append("IF NOT EXISTS")
        parts.append(self._format_foreign_table_ref(expr.schema, expr.name))
        if expr.columns:
            parts.append("(" + ", ".join(expr.columns) + ")")
        parts.append("SERVER")
        parts.append(self.format_identifier(expr.server_name))
        if expr.options:
            parts.append("OPTIONS (" + ", ".join(expr.options) + ")")
        return " ".join(parts), ()

    # ------------------------------------------------------------------ #
    # DROP FOREIGN TABLE
    # ------------------------------------------------------------------ #
    def format_drop_foreign_table_statement(
        self, expr: "PostgresDropForeignTableStatement"
    ) -> Tuple[str, tuple]:
        """Format a DROP FOREIGN TABLE statement (PostgreSQL-specific).

        Args:
            expr: :class:`PostgresDropForeignTableStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6.
            ValueError: if both ``cascade`` and ``restrict`` are True.

        """
        self.validate_foreign_table_ddl_gate(expr)

        if expr.cascade and expr.restrict:
            raise ValueError(
                "DROP FOREIGN TABLE: CASCADE and RESTRICT are mutually "
                "exclusive"
            )
        parts: List[str] = ["DROP FOREIGN TABLE"]
        if expr.if_exists:
            parts.append("IF EXISTS")
        parts.append(self._format_foreign_table_ref(expr.schema, expr.name))
        if expr.cascade:
            parts.append("CASCADE")
        elif expr.restrict:
            parts.append("RESTRICT")
        return " ".join(parts), ()