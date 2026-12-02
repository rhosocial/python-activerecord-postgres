# src/rhosocial/activerecord/backend/impl/postgres/mixins/collation.py
"""PostgreSQL collation feature support implementation."""

from typing import TYPE_CHECKING

from rhosocial.activerecord.backend.expression.objects import SchemaObject

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.functions import CollateFunction


class PostgresCollationMixin:
    """PostgreSQL collation override implementation.

    All features are native, using version number for detection.
    """

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_collate_expression(self) -> bool:
        return True

    def validate_collation_name(self, expr: "CollateFunction") -> bool:
        """One check: a PostgreSQL ``CollateFunction`` has an acceptable name.

        The only option any backend reads is the schema qualifier, and core's
        ``CollateFunction`` declares it as ``schema`` -- there is no options bag
        to inspect. Reading one that never existed is what made every COLLATE
        render raise ``AttributeError``.
        """
        from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
        from ..collation import validate_postgres_collation_name

        schema = expr.schema
        if schema is not None and not isinstance(schema, str):
            raise UnsupportedFeatureError(
                self.name, f"COLLATE schema: {type(schema).__name__}"
            )
        validate_postgres_collation_name(expr.collation_name, self.version)
        return True

    def format_collation_name(self, expr: "CollateFunction") -> str:
        """Spell a validated PostgreSQL collation name, with schema qualifier."""
        return self._format_schema_object_name(
            SchemaObject(self, expr.collation_name, schema_name=expr.schema)
        )
