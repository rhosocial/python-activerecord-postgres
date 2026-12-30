# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/citext.py
"""citext capability probe and column formatter."""

from typing import Tuple

from rhosocial.activerecord.backend.expression import ColumnDefinition

from ...expression.statements.ddl import PostgresCitextColumnExpression
from ...expression.types import PostgresCitextType


class PostgresCitextMixin:
    """citext case-insensitive text functionality implementation."""

    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "citext_type"
    #: No group-level master gate: the probe reports whether the extension is
    #: installed on the connected server, while the formatter can spell the
    #: column on any PostgreSQL. Installation state must not refuse formatting.
    __capability_gate__ = False

    def validate_citext_type_gate(self, expr: object) -> bool:
        """One check: citext type is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_citext_type():
            raise UnsupportedFeatureError(self.name, "citext type")
        return True

    def supports_citext_type(self) -> bool:
        return self.check_extension_feature("citext", "type")

    def format_postgres_citext_column_expression(
        self, expr: PostgresCitextColumnExpression
    ) -> Tuple[str, tuple]:
        if expr.length is not None:
            raise ValueError("CITEXT has no length modifier in PostgreSQL")
        return ColumnDefinition(
            self, expr.name, PostgresCitextType(self)
        ).to_sql()
