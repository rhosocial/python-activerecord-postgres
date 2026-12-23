# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_truncate_suggestion.py
"""PostgreSQL's ``truncate`` partition suggestion."""

from __future__ import annotations

from ....suggestion import (
    PartitionProperty,
    PartitionTruncateRequest,
    PartitionTruncateSuggestion,
)
from ._common import (
    PostgresPartitionSuggestionBase,
    _no_action,
    _refused,
    _table_name,
    _table_schema,
    _valued,
)

__all__ = ["PostgresPartitionTruncateSuggestionMixin"]


class PostgresPartitionTruncateSuggestionMixin(PostgresPartitionSuggestionBase):
    """Truncate the partition child table; there is no ALTER TABLE TRUNCATE."""

    def suggest_partition_truncate(
        self, request: PartitionTruncateRequest
    ) -> PartitionTruncateSuggestion:
        from ....expression.objects import Table
        from ....expression.statements import TruncateStatement

        name = request.names[0] if request.names else None
        parent = _table_name(request.table)
        honoured = []
        if parent:
            honoured.append(PartitionProperty.TABLE)
        if name:
            honoured.append(PartitionProperty.NAMES)
        reasons = {
            PartitionProperty.TABLE: "the plan names no partitioned parent table.",
            PartitionProperty.NAMES: "no partition name was supplied to truncate.",
        }
        if not name:
            return _no_action(
                request,
                PartitionTruncateSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        if not parent:
            return _refused(
                request,
                PartitionTruncateSuggestion,
                honoured=tuple(honoured),
                reasons=reasons,
            )
        if not self.supports_truncate_partition():
            return _refused(
                request,
                PartitionTruncateSuggestion,
                honoured=tuple(honoured),
                reasons={PartitionProperty.NAMES: "the server reports no truncate support"},
            )
        return _valued(
            request,
            PartitionTruncateSuggestion,
            (
                TruncateStatement(
                    self,
                    Table(self, name, schema_name=_table_schema(request.table)),
                ),
            ),
            honoured=tuple(honoured),
        )
