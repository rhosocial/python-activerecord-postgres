# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_add_suggestion.py
"""PostgreSQL's partition add suggestion.

A partition is added with ``CREATE TABLE ... PARTITION OF ... FOR VALUES``. A
concrete spec (name, parent, bounds) and a supported strategy are required;
without them the answer is the explicit "unsupported" state.

A request may also declare a ``subpartition``: PostgreSQL expresses nested
partitioning as a child partition that is itself partitioned, so the nested
declaration rides on the same statement as a trailing ``PARTITION BY`` clause
(``PostgresCreatePartitionStatement.partition_clause``). When the declaration
names no spellable strategy or no key, no clause can be built and the answer is
an explicit refusal naming the rebuild alternative -- never a faked clause.
"""

from rhosocial.activerecord.backend.suggestion import (
    PartitionAddSuggestion,
    PartitionFallback,
    PartitionProperty,
    PartitionRequest,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionAddSuggestionMixin"]


class PostgresPartitionAddSuggestionMixin(PostgresPartitionSuggestionBase):
    """Add a partition with ``CREATE TABLE ... PARTITION OF ... FOR VALUES``."""

    def suggest_partition_add(self, request: PartitionRequest) -> PartitionAddSuggestion:
        """Add a partition with ``CREATE TABLE ... PARTITION OF ... FOR VALUES``."""
        from ..expression.statements.ddl.partition import PostgresCreatePartitionStatement

        word = self._suggestion_strategy(request.strategy, None)
        spec = request.definitions[0] if request.definitions else None
        parent = getattr(spec, "parent", None) or getattr(request.table, "name", request.table)
        if spec is None or word is None:
            if spec is None:
                reason = (
                    "the plan yields no concrete partition definition, so there "
                    "is no partition to create."
                )
            else:
                reason = (
                    "PostgreSQL can create partitions only under a RANGE, LIST "
                    "or HASH parent; the requested strategy has no mechanism."
                )
            reasons = {
                PartitionProperty.TABLE: "the plan names no parent table for the new partition.",
                PartitionProperty.DEFINITIONS: (
                    "the plan yields no concrete partition definition to attach."
                ),
            }
            reports = partition_property_reports(
                request.requested,
                (PartitionProperty.TABLE,) if parent else (),
                {name: reasons.get(name, reason) for name in request.requested},
            )
            return PartitionAddSuggestion(False, reason=reason, property_reports=reports)
        name = getattr(spec, "name", None)
        bounds = dict(getattr(spec, "bounds", None) or {})
        if not name or not parent or not bounds:
            if not name:
                reason = "the concrete partition spec carries no name."
            elif not parent:
                reason = "neither the spec nor the plan names a parent table."
            else:
                reason = "the concrete partition spec carries no FOR VALUES bounds."
            honoured = []
            if parent:
                honoured.append(PartitionProperty.TABLE)
            if name and bounds:
                honoured.append(PartitionProperty.DEFINITIONS)
            reasons = {
                PartitionProperty.TABLE: "either the spec or the plan must name the parent table.",
                PartitionProperty.DEFINITIONS: (
                    "a concrete definition needs both a name and FOR VALUES bounds."
                ),
            }
            reports = partition_property_reports(
                request.requested,
                honoured,
                {name: reasons.get(name, reason) for name in request.requested},
            )
            return PartitionAddSuggestion(False, reason=reason, property_reports=reports)
        clause = self._suggestion_subpartition_clause(request)
        if clause is None and getattr(request, "subpartition", None) is not None:
            # The declaration is present but no clause can be built from it:
            # refusing is the honest answer, and the fallback names what can.
            sub_word = self._suggestion_strategy(request.subpartition.strategy, None)
            if sub_word is None:
                reason = (
                    "PostgreSQL forms a nested PARTITION BY only for RANGE, LIST "
                    "and HASH; the requested sub-partition strategy has no "
                    "partitioning mechanism."
                )
                alternatives = (PartitionFallback.REBUILD,)
            else:
                reason = (
                    "the subpartition declaration carries no partition key "
                    "columns, so PostgreSQL cannot form the nested PARTITION BY "
                    "clause."
                )
                alternatives = (PartitionFallback.SUPPLY_FIELD,)
            reasons = {
                PartitionProperty.SUBPARTITION: reason,
            }
            reports = partition_property_reports(
                request.requested,
                (PartitionProperty.TABLE, PartitionProperty.DEFINITIONS),
                {name: reasons.get(name, reason) for name in request.requested},
            )
            return PartitionAddSuggestion(
                False, alternatives=alternatives, reason=reason, property_reports=reports
            )
        if clause is None:
            # No typed declaration: the plan spec's own child facts stay the
            # plan-driven source of the nested clause.
            clause = self._suggestion_child_clause(spec)
        statement = PostgresCreatePartitionStatement(
            self,
            partition_name=name,
            parent_table=parent,
            partition_type=word,
            partition_values=bounds,
            schema=getattr(request.table, "schema_name", None),
            parent_schema=getattr(request.table, "schema_name", None),
            partition_clause=clause,
        )
        return PartitionAddSuggestion(
            (statement,),
            property_reports=partition_property_reports(
                request.requested,
                (PartitionProperty.TABLE, PartitionProperty.DEFINITIONS),
            ),
        )
