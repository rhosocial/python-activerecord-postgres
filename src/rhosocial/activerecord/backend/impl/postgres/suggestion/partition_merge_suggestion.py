# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_merge_suggestion.py
"""PostgreSQL's ``merge`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import PartitionMergeRequest, PartitionMergeSuggestion, PartitionOperation
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionMergeSuggestionMixin"]

_REASON = (
    "community PostgreSQL has no MERGE PARTITIONS statement on any "
    "version; the ALTER TABLE reference offers only ATTACH PARTITION "
    "and DETACH PARTITION for partition maintenance, so a merge is "
    "performed by detaching the source partitions and attaching one "
    "replacement partition."
)
_ALTERNATIVES = (PartitionOperation.DETACH, PartitionOperation.ATTACH)


class PostgresPartitionMergeSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse MERGE: detach the sources and attach one replacement instead."""

    def suggest_partition_merge(
        self, request: PartitionMergeRequest
    ) -> PartitionMergeSuggestion:
        return _unspellable(request, PartitionMergeSuggestion, _REASON, _ALTERNATIVES)
