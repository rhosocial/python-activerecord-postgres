# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_rebuild_suggestion.py
"""PostgreSQL's ``rebuild`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import PartitionOperation, PartitionRebuildRequest, PartitionRebuildSuggestion
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionRebuildSuggestionMixin"]

_REASON = (
    "PostgreSQL has no REBUILD PARTITION statement; rewriting a "
    "partition means creating a new one and moving its rows."
)
_ALTERNATIVES = (PartitionOperation.ADD, PartitionOperation.DROP)


class PostgresPartitionRebuildSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse REBUILD: create a replacement and move its rows instead."""

    def suggest_partition_rebuild(
        self, request: PartitionRebuildRequest
    ) -> PartitionRebuildSuggestion:
        return _unspellable(request, PartitionRebuildSuggestion, _REASON, _ALTERNATIVES)
