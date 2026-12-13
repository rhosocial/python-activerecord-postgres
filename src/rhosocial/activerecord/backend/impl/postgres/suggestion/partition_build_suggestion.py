# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_build_suggestion.py
"""PostgreSQL's ``build`` partition suggestion."""

from __future__ import annotations

from ....suggestion import PartitionBuildRequest, PartitionBuildSuggestion, PartitionProperty
from ._common import PostgresPartitionSuggestionBase, _key_name, _refused, _valued

__all__ = ["PostgresPartitionBuildSuggestionMixin"]


class PostgresPartitionBuildSuggestionMixin(PostgresPartitionSuggestionBase):
    """Declare the parent's ``PARTITION BY <method> (<keys>)`` clause."""

    def suggest_partition_build(
        self, request: PartitionBuildRequest
    ) -> PartitionBuildSuggestion:
        from rhosocial.activerecord.backend.expression.column_types import Column

        from ....expression.statements import PartitionClause

        word = self._suggestion_strategy(request.strategy, None)
        columns = tuple(_key_name(key) for key in request.keys)
        definitions_reason = (
            "build emits only the parent PARTITION BY clause; concrete partition "
            "definitions belong to the add answer."
        )
        subpartition_reason = (
            "PostgreSQL has no SUBPARTITION BY word: a nested partition is a "
            "child partition that is itself partitioned, so its nested PARTITION "
            "BY clause belongs to each child's CREATE TABLE ... PARTITION OF "
            "statement, which the add answer renders."
        )
        honoured = []
        if word is not None:
            honoured.append(PartitionProperty.STRATEGY)
        if columns:
            honoured.append(PartitionProperty.KEYS)
        reasons = {
            PartitionProperty.STRATEGY: (
                "PostgreSQL has no PARTITION BY mechanism for the requested strategy."
            ),
            PartitionProperty.KEYS: "the plan carries no partition key columns.",
            PartitionProperty.DEFINITIONS: definitions_reason,
            PartitionProperty.SUBPARTITION: subpartition_reason,
        }
        if word is None or not columns:
            reason = (
                "PostgreSQL forms PARTITION BY only for RANGE, LIST and HASH; "
                "the requested strategy has no partitioning mechanism."
                if word is None
                else (
                    "the plan carries no partition key columns, so PostgreSQL "
                    "cannot form a PARTITION BY clause."
                )
            )
            return _refused(
                request,
                PartitionBuildSuggestion,
                honoured=tuple(honoured),
                reasons={prop: reasons.get(prop, reason) for prop in request.requested},
            )
        clause = PartitionClause(self, word, [Column(self, name) for name in columns])
        child_reasons = dict.fromkeys(request.requested, definitions_reason)
        child_reasons[PartitionProperty.SUBPARTITION] = subpartition_reason
        return _valued(
            request,
            PartitionBuildSuggestion,
            (clause,),
            honoured=(PartitionProperty.STRATEGY, PartitionProperty.KEYS),
            reasons=child_reasons,
        )
