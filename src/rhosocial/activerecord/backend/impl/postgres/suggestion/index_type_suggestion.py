# src/rhosocial/activerecord/backend/impl/postgres/suggestion/index_type_suggestion.py
"""PostgreSQL's ``USING`` access methods, gated by server version.

Core PostgreSQL ships six native index access methods. ``btree``, ``hash``,
``gist`` and ``gin`` predate every server this backend supports; ``spgist``
arrived in PostgreSQL 9.2 and ``brin`` in 9.5. Both are named only when the
adapted server version reaches them, so a caller never recommends a method the
server would reject with ``access method "spgist" does not exist``.

An unadapted dialect has no version to compare, so ``version_at_least`` answers
False and the two gated methods stay absent: a capability nobody has confirmed
is not claimed.
"""

from typing import List

from rhosocial.activerecord.backend.suggestion.definitions import (
    IndexTypeSuggestion,
)

__all__ = ["PostgresIndexTypeSuggestionMixin"]

#: Access methods that predate this backend's supported PostgreSQL floor.
_BASE_TYPES = ("BTREE", "HASH", "GIN", "GIST")

#: (method, minimum server version) for methods added after the floor.
_VERSIONED_TYPES = (
    ("SPGIST", (9, 2, 0)),
    ("BRIN", (9, 5, 0)),
)


class PostgresIndexTypeSuggestionMixin:
    """Report the ``USING`` methods this server version accepts."""

    def suggest_index_types(self) -> IndexTypeSuggestion:
        """Return the native access methods, minus those this version lacks."""
        types: List[str] = list(_BASE_TYPES)
        for name, floor in _VERSIONED_TYPES:
            if self.version_at_least(floor):
                types.append(name)
        return IndexTypeSuggestion(types=tuple(types))
