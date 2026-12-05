# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_build_suggestion.py
"""PostgreSQL's partition build suggestion.

The parent's contribution at CREATE TABLE time is the ``PARTITION BY <method>
(<keys>)`` clause. The clause is the real expression node a caller attaches to
its CREATE TABLE, so it is the single operation returned here. Strategies outside
RANGE/LIST/HASH and requests with no key columns have no PostgreSQL mechanism.

A nested partition never rides on the parent: PostgreSQL spells it as a child
partition that is itself partitioned, so the nested ``PARTITION BY`` belongs to
each child's own CREATE TABLE statement (the add answer). This answer therefore
reports the ``subpartition`` property as unhonoured and names that mechanism,
rather than fetching a clause the parent cannot carry.
"""

from rhosocial.activerecord.backend.suggestion import (
    PartitionBuildSuggestion,
    PartitionProperty,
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

        A request may carry a ``subpartition`` declaration. PostgreSQL
        expresses nested partitioning on the child partitions (a child that is
        itself ``PARTITION BY``), not on the parent, so the nested clause is
        never fetched here; the property report says where it lives.
        """
        from rhosocial.activerecord.backend.expression.column_types import Column

        from ....expression.statements import PartitionClause

        word = self._suggestion_strategy(request.strategy, None)
        columns = tuple(getattr(key, "name", key) for key in request.keys)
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
            reports = partition_property_reports(
                request.requested,
                honoured,
                {prop: reasons.get(prop, reason) for prop in request.requested},
            )
            return PartitionBuildSuggestion(False, reason=reason, property_reports=reports)
        clause = PartitionClause(self, word, [Column(self, name) for name in columns])
        # Every unhonoured requested property keeps an explanation; the clause
        # and its keys are the only facts this answer can carry, so the rest
        # are named with the reason they belong to the child-level answers.
        reasons = dict.fromkeys(request.requested, definitions_reason)
        reasons[PartitionProperty.SUBPARTITION] = subpartition_reason
        reports = partition_property_reports(
            request.requested,
            (PartitionProperty.STRATEGY, PartitionProperty.KEYS),
            reasons,
        )
        return PartitionBuildSuggestion((clause,), property_reports=reports)
