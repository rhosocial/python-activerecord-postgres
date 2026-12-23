# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_split_suggestion.py
"""PostgreSQL's ``split`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import PartitionOperation, PartitionSplitRequest, PartitionSplitSuggestion
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionSplitSuggestionMixin"]

_REASON = (
    "community PostgreSQL has no SPLIT PARTITION statement on any "
    "version; the ALTER TABLE reference offers only ATTACH PARTITION "
    "and DETACH PARTITION for partition maintenance, so a split is "
    "performed by detaching the source partition and attaching the "
    "replacement partitions."
)
_ALTERNATIVES = (PartitionOperation.DETACH, PartitionOperation.ATTACH)


class PostgresPartitionSplitSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse SPLIT: detach the source and attach the replacements instead."""

    def suggest_partition_split(
        self, request: PartitionSplitRequest
    ) -> PartitionSplitSuggestion:
        return _unspellable(request, PartitionSplitSuggestion, _REASON, _ALTERNATIVES)
