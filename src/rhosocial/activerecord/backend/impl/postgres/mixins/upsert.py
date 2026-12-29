# src/rhosocial/activerecord/backend/impl/postgres/mixins/upsert.py
"""PostgreSQL upsert feature support implementation."""

from typing import Tuple, TYPE_CHECKING

if TYPE_CHECKING:
    from ....expression.statements.dml import OnConflictClause


class PostgresUpsertMixin:
    """PostgreSQL upsert override implementation.

    All features are native, using version number for detection.
    """

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_upsert_gate(self, expr: object) -> bool:
        """One check: upsert is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_upsert():
            raise UnsupportedFeatureError(self.name, "upsert")
        return True

    def supports_upsert(self) -> bool:
        return self.version_at_least((9, 5, 0))

    def supports_on_conflict_clause(self) -> bool:
        return True

    def supports_on_conflict_target(self) -> bool:
        """PostgreSQL's clause names the inference specification or constraint."""
        return True

    def supports_on_conflict_do_nothing(self) -> bool:
        return True

    def supports_on_conflict_do_update(self) -> bool:
        return True

    def supports_on_conflict_update_where(self) -> bool:
        return True

    def supports_on_conflict_target_where(self) -> bool:
        """A partial unique index is inferred through its predicate."""
        return True

    def supports_on_conflict_constraint(self) -> bool:
        """PostgreSQL can name the target as ``ON CONFLICT ON CONSTRAINT``."""
        return True

    def supports_multiple_on_conflict_clauses(self) -> bool:
        """PostgreSQL grammar allows only a single ON CONFLICT clause per INSERT."""
        return False

    def format_on_conflict_clause(self, expr: "OnConflictClause") -> Tuple[str, tuple]:
        """Format ON CONFLICT clause for PostgreSQL.

        Overrides the base implementation to handle EXCLUDED pseudo-table
        references without quoting, as EXCLUDED is a special PostgreSQL
        keyword in ON CONFLICT context and must not be double-quoted.

        - ``expr.conflict_target`` — optional list of column names / expressions.
        - ``expr.do_nothing`` — ``DO NOTHING``.
        - ``expr.update_assignments`` — dict of ``{column: expression}`` for ``DO UPDATE SET``.
        - ``expr.update_where`` — optional WHERE predicate for the update.

        Args:
            expr: OnConflictClause expression instance

        Returns:
            Tuple of (SQL string, params tuple)

        """
        self.validate_upsert_gate(expr)
        self.validate_on_conflict_target(expr)
        self.validate_on_conflict_constraint(expr)
        self.validate_on_conflict_target_where(expr)
        self.validate_on_conflict_do_nothing(expr)
        self.validate_on_conflict_do_update(expr)
        self.validate_on_conflict_update_where(expr)

        from rhosocial.activerecord.backend.expression.bases import BaseExpression
        from rhosocial.activerecord.backend.expression.column_types import ColumnBase

        all_params = []
        parts = ["ON CONFLICT"]

        if expr.conflict_constraint:
            parts.append(f"ON CONSTRAINT {self.format_identifier(expr.conflict_constraint)}")
        elif expr.conflict_target:
            target_parts = []
            for target in expr.conflict_target:
                if isinstance(target, BaseExpression):
                    target_sql, target_params = target.to_sql()
                    target_parts.append(target_sql)
                    all_params.extend(target_params)
                else:
                    target_parts.append(self.format_identifier(str(target)))
            if target_parts:
                parts.append(f"({', '.join(target_parts)})")

            if expr.conflict_target_where:
                predicate_sql, predicate_params = expr.conflict_target_where.to_sql()
                parts.append(f"WHERE {predicate_sql}")
                all_params.extend(predicate_params)

        if expr.do_nothing:
            parts.append("DO NOTHING")
        elif expr.update_assignments:
            update_parts = []
            for col, expr_val in expr.update_assignments.items():
                if isinstance(expr_val, ColumnBase) and expr_val.table == 'EXCLUDED':
                    val_sql = f'EXCLUDED.{self.format_identifier(expr_val.name)}'
                    update_parts.append(f"{self.format_identifier(col)} = {val_sql}")
                elif isinstance(expr_val, BaseExpression):
                    val_sql, val_params = expr_val.to_sql()
                    update_parts.append(f"{self.format_identifier(col)} = {val_sql}")
                    all_params.extend(val_params)
                else:
                    update_parts.append(f"{self.format_identifier(col)} = {self.get_parameter_placeholder()}")
                    all_params.append(expr_val)

            parts.append(f"DO UPDATE SET {', '.join(update_parts)}")

            if expr.update_where:
                where_sql, where_params = expr.update_where.to_sql()
                parts.append(f"WHERE {where_sql}")
                all_params.extend(where_params)
        else:
            parts.append("DO NOTHING")

        return " ".join(parts), tuple(all_params)
