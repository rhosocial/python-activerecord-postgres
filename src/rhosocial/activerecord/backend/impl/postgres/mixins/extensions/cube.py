# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/cube.py
"""
PostgreSQL cube multidimensional cube functionality mixin.

This module provides functionality to check cube extension features.

For SQL expression generation, use the function factories in
``functions/cube.py`` instead of the removed format_* methods.
"""


class PostgresCubeMixin:
    """cube multidimensional cube functionality implementation."""

    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "cube_type"
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_cube_type_gate(self, expr: object) -> bool:
        """One check: cube type is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_cube_type():
            raise UnsupportedFeatureError(self.name, "cube type")
        return True

    def supports_cube_type(self) -> bool:
        """Check if cube type is supported."""
        return self.check_extension_feature("cube", "type")
