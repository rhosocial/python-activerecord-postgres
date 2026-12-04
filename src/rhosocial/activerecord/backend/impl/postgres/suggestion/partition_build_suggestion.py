# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_build_suggestion.py
"""PostgreSQL's partition build suggestion.

The parent's contribution at CREATE TABLE time is the ``PARTITION BY <method>
(<keys>)`` clause. The clause is the real expression node a caller attaches to
its CREATE TABLE, so it is the single operation returned here. Strategies outside
RANGE/LIST/HASH and requests with no key columns have no PostgreSQL mechanism.
"""

from rhosocial.activerecord.backend.suggestion import (
    PartitionBuildSuggestion,
    PartitionRequest,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionBuildSuggestionMixin"]


class PostgresPartitionBuildSuggestionMixin(PostgresPartitionSuggestionBase):
    """Declare the parent as ``PARTITION BY <method> (<keys>)``."""

    def suggest_partition_build(self, request: PartitionRequest) -> PartitionBuildSuggestion:
        """Declare the parent as ``PARTITION BY <method> (<keys>)``.

        PostgreSQL has no inline named partitions: the parent's contribution at
        CREATE TABLE time is the PARTITION BY clause. The clause is the real
        expression node a caller attaches to its CREATE TABLE, so it is the
        single operation returned here. Strategies outside RANGE/LIST/HASH and
        requests with no key columns have no PostgreSQL mechanism.
        """
        from rhosocial.activerecord.backend.expression.column_types import Column

        from ....expression.statements import PartitionClause

        word = self._suggestion_strategy(request.strategy, None)
        columns = tuple(getattr(key, "name", key) for key in request.keys)
        definitions_reason = (
            "build emits only the parent PARTITION BY clause; concrete partition "
            "definitions belong to the add answer."
        )
        if word is None or not columns:
            if word is None:
                reason = (
                    "PostgreSQL forms PARTITION BY only for RANGE, LIST and HASH; "
                    "the requested strategy has no partitioning mechanism."
                )
            else:
                reason = (
                    "the plan carries no partition key columns, so PostgreSQL "
                    "cannot form a PARTITION BY clause."
                )
            honoured = []
            if word is not None:
                honoured.append("strategy")
            if columns:
                honoured.append("keys")
            reasons = {
                "strategy": (
                    "PostgreSQL has no PARTITION BY mechanism for the requested strategy."
                ),
                "keys": "the plan carries no partition key columns.",
                "definitions": definitions_reason,
            }
            reports = partition_property_reports(
                request.requested,
                honoured,
                {prop: reasons.get(prop, reason) for prop in request.requested},
            )
            return PartitionBuildSuggestion(False, reason=reason, property_reports=reports)
        clause = PartitionClause(self, word, [Column(self, name) for name in columns])
        reports = partition_property_reports(
            request.requested,
            ("strategy", "keys"),
            {prop: definitions_reason for prop in request.requested},
        )
        return PartitionBuildSuggestion((clause,), property_reports=reports)
