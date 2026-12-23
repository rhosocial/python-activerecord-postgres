# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_add_suggestion.py
"""PostgreSQL's ``add`` partition suggestion."""

from __future__ import annotations

from ....suggestion import PartitionAddRequest, PartitionAddSuggestion
from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionAddSuggestionMixin"]


class PostgresPartitionAddSuggestionMixin(PostgresPartitionSuggestionBase):
    """Add one child table with ``CREATE TABLE ... PARTITION OF ... FOR VALUES``."""

    def suggest_partition_add(self, request: PartitionAddRequest) -> PartitionAddSuggestion:
        return self._add_answer(request, PartitionAddSuggestion, self.supports_add_partition())
