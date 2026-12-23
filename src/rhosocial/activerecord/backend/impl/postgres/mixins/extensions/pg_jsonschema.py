# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/pg_jsonschema.py
"""Capability mixin for the pg_jsonschema extension."""


class PostgresPgJsonSchemaMixin:
    """JSON Schema validation capability."""

    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_pg_jsonschema_gate(self, expr: object) -> bool:
        """One check: pg jsonschema is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_pg_jsonschema():
            raise UnsupportedFeatureError(self.name, "pg jsonschema")
        return True

    def supports_pg_jsonschema(self) -> bool:
        """Whether ``pg_jsonschema`` validation functions are available."""
        return self.check_extension_feature("pg_jsonschema", "validation")
