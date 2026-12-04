# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_add_suggestion.py
"""PostgreSQL's partition add suggestion.

A partition is added with ``CREATE TABLE ... PARTITION OF ... FOR VALUES``. A
concrete spec (name, parent, bounds) and a supported strategy are required;
without them the answer is the explicit "unsupported" state.
"""

from typing import TYPE_CHECKING

from rhosocial.activerecord.backend.suggestion import (
    PartitionAddSuggestion,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

if TYPE_CHECKING:  # pragma: no cover
    from ....expression.statements import PartitionByClause

__all__ = ["PostgresPartitionAddSuggestionMixin"]


class PostgresPartitionAddSuggestionMixin(PostgresPartitionSuggestionBase):
    """Add a partition with ``CREATE TABLE ... PARTITION OF ... FOR VALUES``."""

    def suggest_partition_add(
        self, strategy: "PartitionByClause", plan: object
    ) -> PartitionAddSuggestion:
        """Add a partition with ``CREATE TABLE ... PARTITION OF ... FOR VALUES``."""
        from ..expression.statements.ddl.partition import PostgresCreatePartitionStatement

        word = self._suggestion_strategy(strategy, plan)
        spec = self._suggestion_spec(plan)
        if spec is None or word is None:
            parent = self._suggestion_parent(plan)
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
            return PartitionAddSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    ("table", "definitions"),
                    ("table",) if parent else (),
                    {
                        "table": "the plan names no parent table for the new partition.",
                        "definitions": (
                            "the plan yields no concrete partition definition to attach."
                        ),
                    },
                ),
            )
        name = getattr(spec, "name", None)
        parent = getattr(spec, "parent", None) or self._suggestion_parent(plan)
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
                honoured.append("table")
            if name and bounds:
                honoured.append("definitions")
            return PartitionAddSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    ("table", "definitions"),
                    honoured,
                    {
                        "table": "either the spec or the plan must name the parent table.",
                        "definitions": (
                            "a concrete definition needs both a name and FOR VALUES bounds."
                        ),
                    },
                ),
            )
        statement = PostgresCreatePartitionStatement(
            self,
            partition_name=name,
            parent_table=parent,
            partition_type=word,
            partition_values=bounds,
            schema=self._suggestion_schema(plan),
            parent_schema=self._suggestion_schema(plan),
            partition_clause=self._suggestion_child_clause(spec),
        )
        return PartitionAddSuggestion(
            (statement,),
            property_reports=partition_property_reports(
                ("table", "definitions"),
                ("table", "definitions"),
            ),
        )
