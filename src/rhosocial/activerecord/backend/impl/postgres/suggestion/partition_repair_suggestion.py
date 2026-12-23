# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_repair_suggestion.py
"""PostgreSQL's ``repair`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import PartitionOperation, PartitionRepairRequest, PartitionRepairSuggestion
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionRepairSuggestionMixin"]

_REASON = "PostgreSQL has no per-partition REPAIR; REPAIR is a MySQL concept"
_ALTERNATIVES = (PartitionOperation.REBUILD,)


class PostgresPartitionRepairSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse REPAIR: PostgreSQL has no per-partition repair statement."""

    def suggest_partition_repair(
        self, request: PartitionRepairRequest
    ) -> PartitionRepairSuggestion:
        return _unspellable(request, PartitionRepairSuggestion, _REASON, _ALTERNATIVES)
