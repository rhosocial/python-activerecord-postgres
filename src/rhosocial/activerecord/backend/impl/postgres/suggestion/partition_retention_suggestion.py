# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_retention_suggestion.py
"""PostgreSQL's partition-retention suggestion.

Retire a dated RANGE partition by detaching then dropping it. Retention is a
date-bound notion, so only RANGE partitions with a concrete date/datetime bound
have a mechanism here; LIST and HASH partitions are explicitly unsupported.
"""

from datetime import date, datetime
from typing import TYPE_CHECKING

from rhosocial.activerecord.backend.suggestion import (
    PartitionRetentionSuggestion,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

if TYPE_CHECKING:  # pragma: no cover
    from ....expression.statements import PartitionByClause

__all__ = ["PostgresPartitionRetentionSuggestionMixin"]


class PostgresPartitionRetentionSuggestionMixin(PostgresPartitionSuggestionBase):
    """Retire a dated RANGE partition by detaching then dropping it."""

    def suggest_partition_retention(
        self, strategy: "PartitionByClause", plan: object
    ) -> PartitionRetentionSuggestion:
        """Retire a dated RANGE partition by detaching then dropping it.

        Retention is a date-bound notion, so only RANGE partitions with a
        concrete date/datetime bound have a mechanism here; LIST and HASH
        partitions are explicitly unsupported.
        """
        word = self._suggestion_strategy(strategy, plan)
        requested = ("strategy", "cutoff", "definitions", "table")
        if word != "RANGE":
            parent = self._suggestion_parent(plan)
            return PartitionRetentionSuggestion(
                False,
                reason=(
                    "retention is date-bound and implemented only for RANGE "
                    "partitions; LIST and HASH partitions carry no dated cutoff."
                ),
                property_reports=partition_property_reports(
                    requested,
                    ("table",) if parent else (),
                    {
                        "strategy": ("retention has a mechanism only for RANGE partitioning."),
                        "cutoff": ("no date cutoff can be evaluated without a RANGE partition."),
                        "definitions": (
                            "retention does not consume concrete definitions outside "
                            "a RANGE strategy."
                        ),
                        "table": "the plan names no partitioned parent table.",
                    },
                ),
            )
        spec = self._suggestion_spec(plan)
        if spec is None:
            parent = self._suggestion_parent(plan)
            return PartitionRetentionSuggestion(
                False,
                reason=(
                    "the plan yields no concrete partition spec, so there is no "
                    "dated partition to retire."
                ),
                property_reports=partition_property_reports(
                    requested,
                    ("strategy", "table") if parent else ("strategy",),
                    {
                        "cutoff": "no concrete partition spec supplies a date bound.",
                        "definitions": "the plan yields no concrete partition definition.",
                        "table": "the plan names no partitioned parent table.",
                    },
                ),
            )
        bound = getattr(spec, "range_end", None)
        if bound is None:
            bound = (getattr(spec, "bounds", None) or {}).get("to")
        if not isinstance(bound, (date, datetime)):
            parent = getattr(spec, "parent", None) or self._suggestion_parent(plan)
            honoured = ["strategy", "definitions"]
            if parent:
                honoured.append("table")
            return PartitionRetentionSuggestion(
                False,
                reason=(
                    "the concrete partition carries no date/datetime upper bound, "
                    "so it cannot be compared against a retention cutoff."
                ),
                property_reports=partition_property_reports(
                    requested,
                    honoured,
                    {
                        "cutoff": "the concrete partition's upper bound is not a date.",
                        "table": "neither the spec nor the plan names a parent table.",
                    },
                ),
            )
        name = getattr(spec, "name", None)
        parent = getattr(spec, "parent", None) or self._suggestion_parent(plan)
        if not name or not parent:
            if not name:
                reason = "the concrete partition spec carries no name."
            else:
                reason = "neither the spec nor the plan names a parent table."
            honoured = ["strategy", "cutoff", "definitions"]
            if parent:
                honoured.append("table")
            return PartitionRetentionSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    requested,
                    honoured,
                    {
                        "table": "either the spec or the plan must name the parent table.",
                    },
                ),
            )
        return PartitionRetentionSuggestion(
            self._suggestion_drop_chain(name, parent, self._suggestion_schema(plan)),
            property_reports=partition_property_reports(
                requested,
                ("strategy", "cutoff", "definitions", "table"),
            ),
        )
