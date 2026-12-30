# src/rhosocial/activerecord/backend/impl/postgres/mixins/auto_increment.py
"""PostgreSQL auto-increment marker support implementation.

``AUTO_INCREMENT`` is MySQL / MariaDB spelling. PostgreSQL has no such column
marker, so this backend answers the mechanism probe ``False`` and the core
formatter refuses the clause instead of formatting a token the server rejects.

The probe is declared explicitly, the way ``supports_sequence_order`` is:
a ``False`` answer is a decision about the backend's grammar, and it should be
readable here rather than inferred from an inherited default.
"""

from rhosocial.activerecord.backend.dialect.mixins import AutoIncrementColumnMixin


class PostgresAutoIncrementColumnMixin(AutoIncrementColumnMixin):
    """PostgreSQL auto-increment marker override implementation."""

    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "auto_increment_column"
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_auto_increment_column_gate(self, expr: object) -> bool:
        """One check: AUTO_INCREMENT column is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_auto_increment_column():
            raise UnsupportedFeatureError(self.name, "AUTO_INCREMENT column")
        return True

    def supports_auto_increment_column(self) -> bool:
        """Whether a bare ``AUTO_INCREMENT`` column marker can be used.

        Always ``False``: ``AUTO_INCREMENT`` is MySQL / MariaDB syntax and is
        absent from the PostgreSQL grammar. The server-generated-value
        mechanism PostgreSQL does have is the ``SERIAL`` type family; the
        capability-level answer lives on the dialect
        (``PostgresDialect.supports_database_assigned_integer_column``), which
        is what a declaration asks for.
        """
        return False
