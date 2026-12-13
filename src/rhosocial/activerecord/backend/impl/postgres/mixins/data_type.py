# src/rhosocial/activerecord/backend/impl/postgres/mixins/data_type.py
"""PostgreSQL data type enhancements mixin.

This module contains the PostgresDataTypeMixin class which provides
methods to check support for various PostgreSQL data type features
based on the server version.
"""

from typing import Tuple, TYPE_CHECKING


class PostgresDataTypeMixin:
    """PostgreSQL data type enhancements implementation.

    All features are native, using version number for detection.
    """

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    if TYPE_CHECKING:
        version: Tuple[int, int, int]

    def supports_multirange_type(self) -> bool:
        """Multirange is native feature, PG 14+."""
        return self.version_at_least((14, 0, 0))

    def supports_domain_arrays(self) -> bool:
        """Domain arrays are native feature, PG 11+."""
        return self.version_at_least((11, 0, 0))

    def supports_composite_domains(self) -> bool:
        """Composite domains are native feature, PG 11+."""
        return self.version_at_least((11, 0, 0))

    def supports_numeric_infinity(self) -> bool:
        """Numeric Infinity is native feature, PG 14+."""
        return self.version_at_least((14, 0, 0))

    def supports_nondeterministic_collation(self) -> bool:
        """Nondeterministic ICU collation is native feature, PG 12+."""
        return self.version_at_least((12, 0, 0))

    def supports_xid8_type(self) -> bool:
        """xid8 type is native feature, PG 13+."""
        return self.version_at_least((13, 0, 0))

    # =========================================================================
    # PostgreSQL 17+ Data Type Features
    # =========================================================================

