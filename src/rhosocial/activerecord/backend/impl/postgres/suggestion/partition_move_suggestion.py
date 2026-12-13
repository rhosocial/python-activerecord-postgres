# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_move_suggestion.py
"""PostgreSQL's ``move`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import PartitionMoveRequest, PartitionMoveSuggestion, PartitionOperation
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionMoveSuggestionMixin"]

_REASON = (
    "PostgreSQL has no MOVE PARTITION statement; a partition's "
    "tablespace is changed with ALTER TABLE ... SET TABLESPACE, which "
    "is not a modelled partition-maintenance statement."
)
_ALTERNATIVES = (PartitionOperation.REBUILD,)


class PostgresPartitionMoveSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse MOVE: storage placement is not addressable by partition name."""

    def suggest_partition_move(
        self, request: PartitionMoveRequest
    ) -> PartitionMoveSuggestion:
        return _unspellable(request, PartitionMoveSuggestion, _REASON, _ALTERNATIVES)
