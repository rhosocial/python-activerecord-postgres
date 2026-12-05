# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_drop_suggestion.py
"""PostgreSQL's partition drop suggestion.

A leaf goes through an ordered detach-then-drop chain; a whole branch goes
through a single cascading ``DROP TABLE``. A request that names no concrete
partition has no PostgreSQL mechanism, so the answer is the explicit
"unsupported" state.
"""

from rhosocial.activerecord.backend.suggestion import (
    PartitionDropSuggestion,
    PartitionProperty,
    PartitionRequest,
    partition_property_reports,
)

from ._common import PostgresPartitionSuggestionBase

__all__ = ["PostgresPartitionDropSuggestionMixin"]


class PostgresPartitionDropSuggestionMixin(PostgresPartitionSuggestionBase):
    """Drop one partition; a whole branch goes through a cascading DROP."""

    def suggest_partition_drop(self, request: PartitionRequest) -> PartitionDropSuggestion:
        """Drop one partition; a whole branch goes through a cascading DROP."""
        from ....expression.objects import Table
        from ....expression.statements import DropTableStatement

        spec = request.definitions[0] if request.definitions else None
        name = getattr(spec, "name", None) or (request.names[0] if request.names else None)
        if spec is None and not name:
            parent = getattr(request.table, "name", request.table)
            reasons = {
                PartitionProperty.TABLE: "the plan names no partitioned parent table.",
                PartitionProperty.NAMES: "no concrete partition spec supplies a name to drop.",
            }
            reason = (
                "the plan yields no concrete partition spec, so there is no "
                "partition name to detach or drop."
            )
            return PartitionDropSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested,
                    (PartitionProperty.TABLE,) if parent else (),
                    {prop: reasons.get(prop, reason) for prop in request.requested},
                ),
            )
        parent = getattr(spec, "parent", None) or getattr(request.table, "name", request.table)
        if not name or not parent:
            if not name:
                reason = "the concrete partition spec carries no name."
            else:
                reason = "neither the spec nor the plan names a parent table."
            honoured = []
            if parent:
                honoured.append(PartitionProperty.TABLE)
            if name:
                honoured.append(PartitionProperty.NAMES)
            reasons = {
                PartitionProperty.TABLE: "either the spec or the plan must name the parent table.",
                PartitionProperty.NAMES: "the concrete partition spec must carry a name.",
            }
            return PartitionDropSuggestion(
                False,
                reason=reason,
                property_reports=partition_property_reports(
                    request.requested,
                    honoured,
                    {name: reasons.get(name, reason) for name in request.requested},
                ),
            )
        reports = partition_property_reports(
            request.requested, (PartitionProperty.TABLE, PartitionProperty.NAMES)
        )
        if not getattr(spec, "is_leaf", True):
            # A branch carries subpartitions: drop the subtree in one statement
            # (the maintenance executor's drop_branch), not a leaf detach.
            cascade = DropTableStatement(
                self,
                Table(self, name, schema_name=getattr(request.table, "schema_name", None)),
                if_exists=True,
                cascade=True,
            )
            return PartitionDropSuggestion((cascade,), property_reports=reports)
        return PartitionDropSuggestion(
            self._suggestion_drop_chain(name, parent, getattr(request.table, "schema_name", None)),
            property_reports=reports,
        )
