# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/cluster.py
"""PostgreSQL CLUSTER DDL implementation.

Implements the CLUSTER statement for the postgres dialect.

Version Requirements:
- CLUSTER table [ USING index ]: PostgreSQL 9.6+
"""

from typing import List, Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import Table

if TYPE_CHECKING:
    from ...expression.statements.ddl.cluster import PostgresClusterStatement


class PostgresClusterMixin:
    """PostgreSQL CLUSTER implementation."""

    # ------------------------------------------------------------------ #
    # Support switches
    # ------------------------------------------------------------------ #
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_cluster_gate(self, expr: object) -> bool:
        """One check: CLUSTER is available. Returns True or raises."""
        if not self.supports_cluster():
            raise UnsupportedFeatureError(
                self.name,
                "CLUSTER",
                suggestion="requires PostgreSQL 9.6+",
            )
        return True

    def supports_cluster(self) -> bool:
        """CLUSTER is supported on all supported PostgreSQL versions."""
        return self.version_at_least((9, 6, 0))

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    def _format_cluster_table_ref(
        self, schema: Optional[str], table_name: str
    ) -> str:
        """Format the table a CLUSTER statement targets.

        The name is a :class:`Table` schema object formatted by the dialect.
        ``CLUSTER`` with no table at all (cluster every table) is handled by
        the caller, which never reaches this helper.
        """
        sql, _ = self.format_table_object(Table(self, table_name, schema_name=schema))
        return sql

    # ------------------------------------------------------------------ #
    # Statement
    # ------------------------------------------------------------------ #
    def format_cluster_statement(
        self, expr: "PostgresClusterStatement"
    ) -> Tuple[str, tuple]:
        """Format a CLUSTER statement (PostgreSQL-specific).

        Args:
            expr: :class:`PostgresClusterStatement`.

        Returns:
            Tuple of (SQL string, empty params tuple).

        Raises:
            UnsupportedFeatureError: on a dialect predating PostgreSQL 9.6.

        """
        self.validate_cluster_gate(expr)

        parts: List[str] = ["CLUSTER"]
        if expr.verbose:
            parts.append("VERBOSE")
        if expr.table_name:
            parts.append(
                self._format_cluster_table_ref(expr.schema, expr.table_name)
            )
            if expr.using_index:
                parts.append("USING")
                parts.append(self.format_identifier(expr.using_index))
        return " ".join(parts), ()