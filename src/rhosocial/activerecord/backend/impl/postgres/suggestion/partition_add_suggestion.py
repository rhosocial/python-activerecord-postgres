# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_add_suggestion.py
"""PostgreSQL's ``add`` partition suggestion."""

from __future__ import annotations

from ....suggestion import PartitionAddSuggestion, PartitionRequest
from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionAddSuggestionMixin"]


class PostgresPartitionAddSuggestionMixin(PostgresPartitionSuggestionBase):
    """Add one child table with ``CREATE TABLE ... PARTITION OF ... FOR VALUES``."""

    def suggest_partition_add(self, request: PartitionRequest) -> PartitionAddSuggestion:
        return self._add_answer(request, PartitionAddSuggestion, self.supports_add_partition())
