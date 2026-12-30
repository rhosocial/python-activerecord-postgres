# src/rhosocial/activerecord/backend/impl/postgres/mixins/merge.py
"""PostgreSQL merge feature support implementation."""


class PostgresMergeMixin:
    """PostgreSQL merge override implementation.

    All features are native, using version number for detection.
    """

    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "merge_statement"
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_merge_statement_gate(self, expr: object) -> bool:
        """One check: merge statement is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_merge_statement():
            raise UnsupportedFeatureError(self.name, "merge statement")
        return True

    def supports_merge_statement(self) -> bool:
        return self.version_at_least((15, 0, 0))

    def supports_merge_do_nothing(self) -> bool:
        """PostgreSQL's MERGE carries DO NOTHING in every branch (15+)."""
        return self.supports_merge_statement()

    def supports_merge_when_not_matched_by_source(self) -> bool:
        """``WHEN NOT MATCHED BY SOURCE`` arrived with PostgreSQL 17."""
        return self.version_at_least((17, 0, 0))
