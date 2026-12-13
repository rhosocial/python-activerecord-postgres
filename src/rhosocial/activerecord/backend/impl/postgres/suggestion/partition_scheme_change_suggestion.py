# src/rhosocial/activerecord/backend/impl/postgres/suggestion/partition_scheme_change_suggestion.py
"""PostgreSQL's partition-scheme change answer.

A frozen ``PartitionClause`` projection carries the method and the key columns,
nothing about a concrete partition: so ``add`` / ``drop`` / ``retention`` cannot
name a partition and ``split`` / ``merge`` have no community PostgreSQL
statement at all.

None of the three scheme transitions yields a safe, standalone executable
statement here. Adopting a scheme would only produce the ``PARTITION BY`` clause
from ``build`` -- a CREATE TABLE fragment, not a statement that could be
appended to an executable chain. Abandoning a scheme would produce the
``DROP TABLE`` from ``table_drop``, which destroys the table's data. Switching
between two schemes is a rebuild and PostgreSQL cannot ALTER a parent's scheme
in place. All three therefore refuse explicitly; ``None`` is reserved for no
change.
"""

from dataclasses import replace
from typing import Any, Optional, Tuple

from rhosocial.activerecord.backend.suggestion import (
    ChangePointFallback,
    PartitionSchemeChangeSuggestion,
    suggestion_property_reports,
)

from ._change_points import declaration_params, frozen_params, projection

__all__ = ["PostgresPartitionSchemeChangeSuggestionMixin"]

# A partition was declared but its projection lost a fact a real clause needs.
# That is an explicit "unsupported", not the "no partitioning declared" None.
_UNUSABLE = object()

#: The point fields this answer reads when it decides the change.
_PROPERTIES = (
    "table_name",
    "old_partition_declaration",
    "new_partition_declaration",
)


def _refuse(
    point: PartitionSchemeChangeSuggestion,
    reason: str,
    alternatives: Tuple[ChangePointFallback, ...] = (),
) -> PartitionSchemeChangeSuggestion:
    """Keep the asked-for point and explain why no chain is produced."""
    return replace(
        point,
        operations=False,
        alternatives=alternatives,
        reason=reason,
        property_reports=suggestion_property_reports(
            _PROPERTIES, (), {name: reason for name in _PROPERTIES}
        ),
    )


def _partition_projection(value: Any) -> Optional[Tuple[Any, ...]]:
    """The single frozen partition clause in a point field, if one is present."""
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
    if word is None and hasattr(word, "word"):
        word = word.word
    elif word is None and hasattr(word, "method"):
        word = word.method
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
        self, point: PartitionSchemeChangeSuggestion
    ) -> PartitionSchemeChangeSuggestion:
        """Return ``None`` for no change and an explicit refusal otherwise.

        Adopting a partitioning scheme yields only a CREATE TABLE ``PARTITION
        BY`` fragment, not a standalone executable statement. Removing it would
        yield a destructive ``DROP TABLE``; a data-preserving rebuild -- CREATE
        TABLE new, copy the rows, swap the table, drop the old one -- is an
        explicitly authorized plan. Switching schemes cannot be done by ALTER
        on PostgreSQL, so it is a rebuild too.
        """
        old = _strategy_of(point.old_partition)
        new = _strategy_of(point.new_partition)
        if old is _UNUSABLE or new is _UNUSABLE:
            return _refuse(
                point,
                "the frozen partition projection lost the strategy or key "
                "facts a real clause needs, so no strategy or key is invented; "
                "pass the live PartitionClause in "
                "old_partition_declaration / new_partition_declaration.",
                (ChangePointFallback.SUPPLY_DECLARATION,),
            )
        if old is None and new is None:
            return PartitionSchemeChangeSuggestion(operations=None)

        if old is None:
            return _refuse(
                point,
                "adopting a partitioning scheme yields only a CREATE TABLE "
                "PARTITION BY fragment, not a standalone executable "
                "statement; create the table with partitioning at CREATE "
                "TABLE time.",
                (ChangePointFallback.MIGRATION,),
            )
        if new is None:
            return _refuse(
                point,
                "removing partitioning would yield a destructive DROP TABLE; "
                "a data-preserving rebuild is an explicitly authorized plan, "
                "not a suggestion chain; rebuild the table without "
                "partitioning and copy its rows.",
                (ChangePointFallback.REBUILD,),
            )
        if projection(point.old_partition) == projection(point.new_partition):
            return PartitionSchemeChangeSuggestion(operations=None)
        return _refuse(
            point,
            "PostgreSQL cannot change a parent's partitioning scheme in place; "
            "switching schemes is a data-preserving rebuild -- rebuild the "
            "table as a new partitioned table and copy its data.",
            (ChangePointFallback.REBUILD,),
        )
