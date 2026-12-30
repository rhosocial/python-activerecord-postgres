# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/rls_config.py
"""PostgreSQL Row-Level Security table configuration DDL implementation.

Implements ``ALTER TABLE ... ENABLE/DISABLE ROW LEVEL SECURITY`` and
``ALTER TABLE ... FORCE / NO FORCE ROW LEVEL SECURITY`` for the postgres
dialect. Together with the ``PostgresPolicyMixin`` (CREATE/ALTER/DROP
POLICY) this forms the complete Row-Level Security ecosystem.

Version Requirements:
- All four forms: PostgreSQL 9.5+
"""

from typing import Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import Table

if TYPE_CHECKING:
    from ...expression.statements.ddl.rls_config import (
        PostgresAlterTableRlsStatement,
        PostgresForceRlsStatement,
    )


class PostgresRlsConfigMixin:
    """PostgreSQL Row-Level Security table configuration implementation."""

    # ------------------------------------------------------------------ #
    # Support switches
    # ------------------------------------------------------------------ #
    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_rls_enable_disable(self) -> bool:
        """``ENABLE/DISABLE ROW LEVEL SECURITY`` requires PostgreSQL 9.5+."""
        return self.version_at_least((9, 5, 0))

    def supports_rls_force(self) -> bool:
        """``FORCE / NO FORCE ROW LEVEL SECURITY`` requires PostgreSQL 9.5+."""
        return self.version_at_least((9, 5, 0))

    def supports_rls_enable_always(self) -> bool:
        """``ENABLE ALWAYS ROW LEVEL SECURITY`` requires PostgreSQL 9.5+."""
        return self.version_at_least((9, 5, 0))

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    def _format_rls_table_ref(
        self, schema: Optional[str], table_name: str
    ) -> str:
        """Format the table whose row-level security is being toggled.

        The name is a :class:`Table` schema object formatted by the dialect, so
        both RLS forms quote and qualify the table identically.
        """
        sql, _ = self.format_table_object(Table(self, table_name, schema_name=schema))
        return sql

    # ------------------------------------------------------------------ #
    # ENABLE / DISABLE
    # ------------------------------------------------------------------ #
    def format_alter_table_rls_statement(
        self, expr: "PostgresAlterTableRlsStatement"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE ... ENABLE/DISABLE ROW LEVEL SECURITY``.

        Args:
            expr: :class:`PostgresAlterTableRlsStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.5.
            ValueError: if ``always`` is combined with ``DISABLE``.

        """
        if not self.supports_rls_enable_disable():
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE ... ENABLE/DISABLE ROW LEVEL SECURITY",
                suggestion="requires PostgreSQL 9.5+",
            )
        # Compare and spell the *word*: an artifact carries it (JSON has no
        # enum) and the constructor keeps what it was handed, so reading
        # ``.value`` raised on a round-tripped node.
        mode_word = str(expr.mode)
        if expr.always and mode_word == "DISABLE":
            raise ValueError(
                "ENABLE ALWAYS is only valid with ENABLE ROW LEVEL SECURITY"
            )

        mode = "ENABLE ALWAYS" if expr.always else mode_word
        parts = [
            "ALTER TABLE",
            self._format_rls_table_ref(expr.schema, expr.table_name),
            f"{mode} ROW LEVEL SECURITY",
        ]
        return " ".join(parts), ()

    # ------------------------------------------------------------------ #
    # FORCE / NO FORCE
    # ------------------------------------------------------------------ #
    def format_force_rls_statement(
        self, expr: "PostgresForceRlsStatement"
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TABLE ... FORCE/NO FORCE ROW LEVEL SECURITY``.

        Args:
            expr: :class:`PostgresForceRlsStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.5.

        """
        if not self.supports_rls_force():
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TABLE ... FORCE/NO FORCE ROW LEVEL SECURITY",
                suggestion="requires PostgreSQL 9.5+",
            )
        mode = "FORCE ROW LEVEL SECURITY" if expr.force else \
            "NO FORCE ROW LEVEL SECURITY"
        parts = [
            "ALTER TABLE",
            self._format_rls_table_ref(expr.schema, expr.table_name),
            mode,
        ]
        return " ".join(parts), ()