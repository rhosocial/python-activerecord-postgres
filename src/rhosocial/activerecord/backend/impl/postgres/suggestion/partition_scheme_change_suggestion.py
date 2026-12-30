# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_scheme_change_suggestion.py
"""PostgreSQL's partition-scheme change answer.

A frozen ``PartitionClause`` projection carries the method and the key columns,
nothing about a concrete partition: so ``add`` / ``drop`` / ``retention`` cannot
name a partition and ``split`` / ``merge`` have no community PostgreSQL
statement at all.

None of the three scheme transitions yields a safe, standalone executable
statement here. Adopting a scheme would only produce the ``PARTITION BY`` clause
from ``create`` -- a CREATE TABLE fragment, not a statement that could be
appended to an executable chain. Abandoning a scheme would produce the
``DROP TABLE`` from ``table_drop``, which destroys the table's data. Switching
between two schemes is a rebuild and PostgreSQL cannot ALTER a parent's scheme
in place. All three therefore refuse explicitly; no change is an absent answer.
"""

from typing import Any, Optional, Tuple

from rhosocial.activerecord.backend.suggestion.definitions import (
    ChangePointFallback,
    PartitionSchemeChangeRequest,
    PartitionSchemeChangeSuggestion,
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion.definitions.change_plan import (
    change_point_reports,
)

from ._change_points import declaration_params, frozen_params, projection

__all__ = ["PostgresPartitionSchemeChangeSuggestionMixin"]

# A partition was declared but its projection lost a fact a real clause needs.
# That is an explicit "unsupported", not the "no partitioning declared" None.
_UNUSABLE = object()


def _refuse(
    request: PartitionSchemeChangeRequest,
    reason: str,
    alternatives: Tuple[ChangePointFallback, ...] = (),
) -> PartitionSchemeChangeSuggestion:
    """Explain why no chain is produced; a refusal always names a way out."""
    return PartitionSchemeChangeSuggestion(
        SuggestionAnswerStatus.REFUSED,
        SuggestionValueState.ABSENT,
        alternatives=alternatives,
        reason=reason,
        property_reports=change_point_reports(
            request.requested, (), {name: reason for name in request.requested}
        ),
    )


def _absent(request: PartitionSchemeChangeRequest) -> PartitionSchemeChangeSuggestion:
    """No change: every requested fact was read and none needs an operation."""
    return PartitionSchemeChangeSuggestion(
        SuggestionAnswerStatus.SATISFIED,
        SuggestionValueState.ABSENT,
        property_reports=change_point_reports(request.requested, request.requested),
    )


def _partition_projection(value: Any) -> Optional[Tuple[Any, ...]]:
    """The single frozen partition clause in a request field, if one is present."""
    if value is None:
        return None
    if isinstance(value, tuple):
        if value and value[0] in ("params", "repr"):
            return value
        for item in value:
            if isinstance(item, tuple) and item and item[0] == "params":
                return item
        return None
    params = declaration_params(value)
    if params is None:
        return None
    return (
        "params",
        tuple(sorted((str(key), projection(item)) for key, item in params.items())),
    )


def _strategy_of(value: Any) -> Any:
    """Read the declared strategy, or return ``_UNUSABLE`` when it is lost."""
    if value is None:
        return None
    frozen = _partition_projection(value)
    params = frozen_params(frozen) if frozen is not None else None
    if params is None:
        return _UNUSABLE
    word = params.get("method")
    if not isinstance(word, str) or not word.strip():
        return _UNUSABLE
    keys = params.get("keys") or ()
    columns = []
    for key in keys:
        key_params = declaration_params(key)
        name = key_params.get("name") if key_params else None
        if not isinstance(name, str) or not name:
            return _UNUSABLE
        columns.append(name)
    if not columns:
        return _UNUSABLE
    return word


class PostgresPartitionSchemeChangeSuggestionMixin:
    """Answer a partition-scheme change without offering destructive or fragmentary DDL."""

    def suggest_partition_scheme_change(
        self, request: PartitionSchemeChangeRequest
    ) -> PartitionSchemeChangeSuggestion:
        """Return an absent answer for no change and an explicit refusal otherwise.

        Adopting a partitioning scheme yields only a CREATE TABLE ``PARTITION
        BY`` fragment, not a standalone executable statement. Removing it would
        yield a destructive ``DROP TABLE``; a data-preserving rebuild -- CREATE
        TABLE new, copy the rows, swap the table, drop the old one -- is an
        explicitly authorized plan. Switching schemes cannot be done by ALTER
        on PostgreSQL, so it is a rebuild too.
        """
        old = _strategy_of(request.old_partition)
        new = _strategy_of(request.new_partition)
        if old is _UNUSABLE or new is _UNUSABLE:
            return _refuse(
                request,
                "the frozen partition projection lost the strategy or key "
                "facts a real clause needs, so no strategy or key is invented; "
                "pass the live PartitionClause in "
                "old_partition_declaration / new_partition_declaration.",
                (ChangePointFallback.SUPPLY_DECLARATION,),
            )
        if old is None and new is None:
            return _absent(request)

        if old is None:
            return _refuse(
                request,
                "adopting a partitioning scheme yields only a CREATE TABLE "
                "PARTITION BY fragment, not a standalone executable "
                "statement; create the table with partitioning at CREATE "
                "TABLE time.",
                (ChangePointFallback.MIGRATION,),
            )
        if new is None:
            return _refuse(
                request,
                "removing partitioning would yield a destructive DROP TABLE; "
                "a data-preserving rebuild is an explicitly authorized plan, "
                "not a suggestion chain; rebuild the table without "
                "partitioning and copy its rows.",
                (ChangePointFallback.REBUILD,),
            )
        if projection(request.old_partition) == projection(request.new_partition):
            return _absent(request)
        return _refuse(
            request,
            "PostgreSQL cannot change a parent's partitioning scheme in place; "
            "switching schemes is a data-preserving rebuild -- rebuild the "
            "table as a new partitioned table and copy its data.",
            (ChangePointFallback.REBUILD,),
        )
