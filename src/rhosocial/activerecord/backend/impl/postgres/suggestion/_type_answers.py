# src/rhosocial/activerecord/backend/impl/postgres/suggestion/_type_answers.py
"""Construction helpers shared by PostgreSQL's type-suggestion answers.

The four type families answer different questions but produce their answers the
same way: a raw key -> payload table becomes a table of typed entries, and a
request's property list becomes one report per property. Only the conversion is
shared here -- each family still has its own protocol, method and value class.
"""

from __future__ import annotations

from typing import Any, Mapping, Tuple

from rhosocial.activerecord.backend.suggestion.definitions.type_suggestion import (
    TypeSuggestionProperty,
    type_property_reports,
)

__all__ = ["entry_table", "table_reports"]


def entry_table(
    table: Mapping[Any, Any],
    entry_cls: Any,
    alternatives: Tuple[Any, ...],
    reason: str,
) -> dict:
    """Convert a raw key -> payload table into typed entries.

    A ``None`` payload is a real decision point with no value, so it becomes an
    explicit refusal that names the alternatives and the reason -- never the
    same silence as a key that is simply absent.
    """
    entries = {}
    for key, value in table.items():
        if value is None:
            entries[key] = entry_cls.refused(alternatives, reason)
        else:
            entries[key] = entry_cls.valued(value)
    return entries


def table_reports(request: Any, table: Mapping[Any, Any]) -> tuple:
    """One report per requested property for a key -> entry table.

    ``coverage`` is honoured when every answered key carries a value,
    ``freshness`` because each call creates a new dict, ``round_trip`` when no
    entry is refused, and ``renderable`` when every entry has a declaration to
    format. A property this answer cannot speak to is reported unhonoured with
    a reason instead of being silently dropped.
    """
    honoured = []
    reasons = {}
    refused = [key for key, entry in table.items() if entry.value is None]
    for property_ in request.requested:
        if property_ is TypeSuggestionProperty.FRESHNESS:
            honoured.append(property_)
        elif property_ is TypeSuggestionProperty.COVERAGE:
            if refused:
                reasons[property_] = f"{len(refused)} key(s) have no answer: {refused!r}"
            else:
                honoured.append(property_)
        elif property_ is TypeSuggestionProperty.ROUND_TRIP:
            if refused:
                reasons[property_] = f"no value round-trips for {len(refused)} refused key(s)"
            else:
                honoured.append(property_)
        elif property_ is TypeSuggestionProperty.RENDERABLE:
            if refused:
                reasons[property_] = f"{len(refused)} key(s) carry no declaration to render"
            else:
                honoured.append(property_)
        else:
            reasons[property_] = "this answer does not report that property"
    return type_property_reports(request.requested, tuple(honoured), reasons)
