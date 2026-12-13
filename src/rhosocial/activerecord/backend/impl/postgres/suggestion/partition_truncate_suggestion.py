# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_truncate_suggestion.py
"""PostgreSQL's ``truncate`` partition suggestion."""

from __future__ import annotations

from ....suggestion import PartitionProperty, PartitionRequest, PartitionTruncateSuggestion
from ._common import (
    PostgresPartitionSuggestionBase,
    _no_action,
    _refused,
    _table_name,
    _table_schema,
    _valued,
)
from ..partition.plan import PartitionSpec

__all__ = ["PostgresPartitionTruncateSuggestionMixin"]


class PostgresPartitionTruncateSuggestionMixin(PostgresPartitionSuggestionBase):
    """Truncate the partition child table; there is no ALTER TABLE TRUNCATE."""

    def suggest_partition_truncate(
        self, request: PartitionRequest
    ) -> PartitionTruncateSuggestion:
        from ....expression.objects import Table
        from ....expression.statements import TruncateStatement

        spec = request.definitions[0] if request.definitions else None
        name = (spec.name if isinstance(spec, PartitionSpec) else None) or (
            request.names[0] if request.names else None
        )
        parent = (spec.parent if isinstance(spec, PartitionSpec) else None) or _table_name(
            request.table
        )
        honoured = []
        if parent:
            honoured.append(PartitionProperty.TABLE)
        if name:
            honoured.append(PartitionProperty.NAMES)
        reasons = {
            PartitionProperty.TABLE: "the plan names no partitioned parent table.",
            PartitionProperty.NAMES: "no concrete partition spec supplies a name to truncate.",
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
