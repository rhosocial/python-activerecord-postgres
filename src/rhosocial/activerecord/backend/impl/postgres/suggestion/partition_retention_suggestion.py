# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_retention_suggestion.py
"""PostgreSQL's partition-retention suggestion.

Retire a dated RANGE partition by detaching then dropping it. Retention is a
date-bound notion, so only RANGE partitions with a concrete date/datetime bound
have a mechanism here; LIST and HASH partitions are explicitly unsupported.
"""

from datetime import date, datetime

from rhosocial.activerecord.backend.suggestion import (
    PartitionProperty,
    PartitionRequest,
    PartitionRetentionSuggestion,
    PartitionStrategy,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionRetentionSuggestionMixin"]


class PostgresPartitionRetentionSuggestionMixin(PostgresPartitionSuggestionBase):
    """Retire a dated RANGE partition by detaching then dropping it."""

    def suggest_partition_retention(
        self, request: PartitionRequest
    ) -> PartitionRetentionSuggestion:
        """Retire a dated RANGE partition by detaching then dropping it.

        Retention is a date-bound notion, so only RANGE partitions with a
        concrete date/datetime bound have a mechanism here; LIST and HASH
        partitions are explicitly unsupported.
        """
        word = self._suggestion_strategy(request.strategy, None)
        if word != PartitionStrategy.RANGE.value:
            parent = getattr(request.table, "name", request.table)
            reason = (
                "retention is date-bound and implemented only for RANGE "
                "partitions; LIST and HASH partitions carry no dated cutoff."
            )
            reasons = {
                PartitionProperty.STRATEGY: "retention has a mechanism only for RANGE partitioning.",
                PartitionProperty.CUTOFF: "no date cutoff can be evaluated without a RANGE partition.",
                PartitionProperty.DEFINITIONS: (
                    "retention does not consume concrete definitions outside a RANGE strategy."
                ),
                PartitionProperty.TABLE: "the plan names no partitioned parent table.",
            }
            return PartitionRetentionSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested,
                    (PartitionProperty.TABLE,) if parent else (),
                    {prop: reasons.get(prop, reason) for prop in request.requested},
                ),
            )
        spec = request.definitions[0] if request.definitions else None
        if spec is None:
            parent = getattr(request.table, "name", request.table)
            reason = (
                "the plan yields no concrete partition spec, so there is no "
                "dated partition to retire."
            )
            reasons = {
                PartitionProperty.CUTOFF: "no concrete partition spec supplies a date bound.",
                PartitionProperty.DEFINITIONS: "the plan yields no concrete partition definition.",
                PartitionProperty.TABLE: "the plan names no partitioned parent table.",
            }
            return PartitionRetentionSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested,
                    (PartitionProperty.STRATEGY, PartitionProperty.TABLE) if parent
                    else (PartitionProperty.STRATEGY,),
                    {prop: reasons.get(prop, reason) for prop in request.requested},
                ),
            )
        bound = getattr(spec, "range_end", None)
        if bound is None:
            bound = (getattr(spec, "bounds", None) or {}).get("to")
        if not isinstance(bound, (date, datetime)):
            parent = getattr(spec, "parent", None) or getattr(request.table, "name", request.table)
            honoured = [PartitionProperty.STRATEGY, PartitionProperty.DEFINITIONS]
            if parent:
                honoured.append(PartitionProperty.TABLE)
            reason = (
                "the concrete partition carries no date/datetime upper bound, "
                "so it cannot be compared against a retention cutoff."
            )
            reasons = {
                PartitionProperty.CUTOFF: "the concrete partition's upper bound is not a date.",
                PartitionProperty.TABLE: "neither the spec nor the plan names a parent table.",
            }
            return PartitionRetentionSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested,
                    honoured,
                    {prop: reasons.get(prop, reason) for prop in request.requested},
                ),
            )
        name = getattr(spec, "name", None)
        parent = getattr(spec, "parent", None) or getattr(request.table, "name", request.table)
        if not name or not parent:
            if not name:
                reason = "the concrete partition spec carries no name."
            else:
                reason = "neither the spec nor the plan names a parent table."
            honoured = [
                PartitionProperty.STRATEGY,
                PartitionProperty.CUTOFF,
                PartitionProperty.DEFINITIONS,
            ]
            if parent:
                honoured.append(PartitionProperty.TABLE)
            reasons = {
                PartitionProperty.TABLE: "either the spec or the plan must name the parent table.",
            }
            return PartitionRetentionSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested,
                    honoured,
                    {prop: reasons.get(prop, reason) for prop in request.requested},
                ),
            )
        return PartitionRetentionSuggestion(
            self._suggestion_drop_chain(name, parent, getattr(request.table, "schema_name", None)),
            property_reports=partition_property_reports(
                request.requested,
                (
                    PartitionProperty.STRATEGY,
                    PartitionProperty.CUTOFF,
                    PartitionProperty.DEFINITIONS,
                    PartitionProperty.TABLE,
                ),
            ),
        )
