# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/collation.py
"""PostgreSQL COLLATION object DDL implementation.

Implements CREATE/DROP COLLATION DDL formatting for the postgres dialect.
This is distinct from ``PostgresCollationMixin`` (mixins/collation.py),
which handles the ``COLLATE`` expression and nondeterministic-collation
capability detection.

Version Requirements:
- CREATE/DROP COLLATION: PostgreSQL 9.6+
"""

from typing import List, Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import SchemaObject

if TYPE_CHECKING:
    from ...expression.statements.ddl.collation import (
        PostgresCreateCollationStatement,
        PostgresDropCollationStatement,
        PostgresAlterCollationStatement,
    )


class PostgresCollationDDLMixin:
    """PostgreSQL COLLATION object DDL implementation."""

    # ------------------------------------------------------------------ #
    # Support switches
    # ------------------------------------------------------------------ #
    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_collation_ddl(self) -> bool:
        """CREATE/DROP COLLATION require PostgreSQL 9.6+."""
        return self.version_at_least((9, 6, 0))

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    def _format_collation_ref(self, schema: Optional[str], name: str) -> str:
        """Render a collation name, optionally schema-qualified.

        A collation has no dedicated kind in the schema-object tree, so it is
        carried by the base :class:`SchemaObject`; what the dialect needs
        from it -- the three slots and their quoting -- is exactly what the
        base provides.
        """
        return self._format_schema_object_name(
            SchemaObject(self, name, schema_name=schema)
        )

    # ------------------------------------------------------------------ #
    # CREATE COLLATION
    # ------------------------------------------------------------------ #
    def format_create_collation_statement(
        self, expr: "PostgresCreateCollationStatement"
    ) -> Tuple[str, tuple]:
        """Format a CREATE COLLATION statement (PostgreSQL-specific).

        Args:
            expr: :class:`PostgresCreateCollationStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6.

        """
        if not self.supports_collation_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE COLLATION",
                suggestion="requires PostgreSQL 9.6+",
            )

        parts: List[str] = ["CREATE COLLATION"]
        if expr.if_not_exists:
            parts.append("IF NOT EXISTS")
        parts.append(self._format_collation_ref(expr.schema, expr.name))
        params_list = [
            ("LOCALE", expr.locale),
            ("LC_COLLATE", expr.lc_collate),
            ("LC_CTYPE", expr.lc_ctype),
            ("PROVIDER", expr.provider),
            ("VERSION", expr.version),
        ]
        clauses = []
        for keyword, value in params_list:
            if value is not None:
                clauses.append(f"{keyword} = {value}")
        if clauses:
            parts.append("(" + ", ".join(clauses) + ")")
        return " ".join(parts), ()

    # ------------------------------------------------------------------ #
    # DROP COLLATION
    # ------------------------------------------------------------------ #
    def format_drop_collation_statement(
        self, expr: "PostgresDropCollationStatement"
    ) -> Tuple[str, tuple]:
        """Format a DROP COLLATION statement (PostgreSQL-specific).

        Args:
            expr: :class:`PostgresDropCollationStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6.
            ValueError: if both ``cascade`` and ``restrict`` are True.

        """
        if not self.supports_collation_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "DROP COLLATION",
                suggestion="requires PostgreSQL 9.6+",
            )
        if expr.cascade and expr.restrict:
            raise ValueError(
                "DROP COLLATION: CASCADE and RESTRICT are mutually exclusive"
            )
        parts: List[str] = ["DROP COLLATION"]
        if expr.if_exists:
            parts.append("IF EXISTS")
        parts.append(self._format_collation_ref(expr.schema, expr.name))
        if expr.cascade:
            parts.append("CASCADE")
        elif expr.restrict:
            parts.append("RESTRICT")
        return " ".join(parts), ()

    # ------------------------------------------------------------------ #
    # ALTER COLLATION
    # ------------------------------------------------------------------ #
    def format_alter_collation_statement(
        self, expr: "PostgresAlterCollationStatement"
    ) -> Tuple[str, tuple]:
        """Format an ALTER COLLATION statement (PostgreSQL-specific).

        Args:
            expr: :class:`PostgresAlterCollationStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6,
                or for REFRESH VERSION on a dialect predating PostgreSQL 10.
            ValueError: if the action selection is missing or ambiguous.

        """
        if not self.supports_collation_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "ALTER COLLATION",
                suggestion="requires PostgreSQL 9.6+",
            )

        actions: List[str] = []
        if expr.refresh_version:
            actions.append("refresh_version")
        if expr.new_name is not None:
            actions.append("rename")
        if expr.owner_to is not None:
            actions.append("owner")
        if expr.set_schema is not None:
            actions.append("set_schema")
        if len(actions) != 1:
            raise ValueError(
                "ALTER COLLATION requires exactly one action "
                "(refresh_version, new_name, owner_to, or set_schema)"
            )

        prefix = f"ALTER COLLATION {self._format_collation_ref(expr.schema, expr.name)}"
        if expr.refresh_version:
            if not self.version_at_least((10, 0, 0)):
                raise UnsupportedFeatureError(
                    self.name,
                    "ALTER COLLATION ... REFRESH VERSION",
                    suggestion="requires PostgreSQL 10+",
                )
            return f"{prefix} REFRESH VERSION", ()
        if expr.new_name is not None:
            return f"{prefix} RENAME TO {self.format_identifier(expr.new_name)}", ()
        if expr.owner_to is not None:
            return f"{prefix} OWNER TO {self.format_identifier(expr.owner_to)}", ()
        return f"{prefix} SET SCHEMA {self.format_identifier(expr.set_schema)}", ()