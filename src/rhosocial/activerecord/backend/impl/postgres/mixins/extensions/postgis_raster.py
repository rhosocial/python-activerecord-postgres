# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/postgis_raster.py
"""
PostgreSQL PostGIS Raster functionality mixin.

This module provides functionality to check postgis_raster extension features.

For SQL expression generation (e.g. ST_Value, ST_Summary, raster literals),
use the function factories in ``functions/postgis_raster.py``
instead of the removed format_* methods.
"""


class PostgresPostgisRasterMixin:
    """PostGIS Raster functionality implementation."""

    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "postgis_raster_type"
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_postgis_raster_type_gate(self, expr: object) -> bool:
        """One check: postgis raster type is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_postgis_raster_type():
            raise UnsupportedFeatureError(self.name, "postgis raster type")
        return True

    def supports_postgis_raster_type(self) -> bool:
        """Check if postgis_raster supports raster type."""
        return self.check_extension_feature("postgis_raster", "raster_type")
