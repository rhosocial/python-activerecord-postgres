# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_exchange_suggestion.py
"""PostgreSQL's ``exchange`` partition suggestion: an explicit refusal."""

from __future__ import annotations

from ....suggestion import (
    PartitionExchangeSuggestion,
    PartitionOperation,
    PartitionRequest,
)
from ._common import PostgresPartitionSuggestionBase, _unspellable

__all__ = ["PostgresPartitionExchangeSuggestionMixin"]

_REASON = (
    "PostgreSQL has no EXCHANGE PARTITION statement; swapping a "
    "partition's rows with a standalone table is performed with DML "
    "inside one transaction."
)
_ALTERNATIVES = (PartitionOperation.DETACH, PartitionOperation.ATTACH)


class PostgresPartitionExchangeSuggestionMixin(PostgresPartitionSuggestionBase):
    """Refuse EXCHANGE: community PostgreSQL has no such statement."""

    def suggest_partition_exchange(
        self, request: PartitionRequest
    ) -> PartitionExchangeSuggestion:
        return _unspellable(request, PartitionExchangeSuggestion, _REASON, _ALTERNATIVES)
