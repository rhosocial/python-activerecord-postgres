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
    IndexTypeProperty,
    IndexTypeRequest,
    IndexTypeSuggestion,
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion.definitions.property import (
    suggestion_property_reports,
)

__all__ = ["PostgresIndexTypeSuggestionMixin"]

_DEFAULT_REQUEST = IndexTypeRequest()

#: Access methods that predate this backend's supported PostgreSQL floor.
_BASE_TYPES = ("BTREE", "HASH", "GIN", "GIST")

#: (method, minimum server version) for methods added after the floor.
_VERSIONED_TYPES = (
    ("SPGIST", (9, 2, 0)),
    ("BRIN", (9, 5, 0)),
)


class PostgresIndexTypeSuggestionMixin:
    """Report the ``USING`` methods this server version accepts."""

    def suggest_index_types(
        self, request: IndexTypeRequest = _DEFAULT_REQUEST
    ) -> IndexTypeSuggestion:
        """Return the native access methods, minus those this version lacks."""
        types: List[str] = list(_BASE_TYPES)
        for name, floor in _VERSIONED_TYPES:
            if self.version_at_least(floor):
                types.append(name)
        catalogue = tuple(types)

        preferred = request.preferred
        wanted = preferred.strip().upper() if preferred is not None else None
        chosen = wanted if wanted in catalogue else None

        honoured = []
        reasons = {}
        for property_ in request.requested:
            if property_ is IndexTypeProperty.TYPES:
                if wanted is None or chosen is not None:
                    honoured.append(property_)
                else:
                    reasons[property_.value] = (
                        f"{preferred!r} is not an access method on this server"
                    )
            elif property_ is IndexTypeProperty.USING_CLAUSE:
                if catalogue and (chosen is not None or wanted is None):
                    honoured.append(property_)
                else:
                    reasons[property_.value] = f"no USING clause can be spelled for {preferred!r}"
            else:  # pragma: no cover - the request rejects unknown properties
                reasons[property_.value] = "this answer does not report that property"
        reports = suggestion_property_reports(
            [property_.value for property_ in request.requested],
            [property_.value for property_ in honoured],
            reasons,
        )

        if wanted is not None and chosen is None:
            if request.strict:
                return IndexTypeSuggestion(
                    SuggestionAnswerStatus.REFUSED,
                    SuggestionValueState.ABSENT,
                    catalogue,
                    alternatives=catalogue,
                    reason=(
                        f"PostgreSQL has no {preferred!r} index access method; "
                        f"use one of {list(catalogue)!r}"
                    ),
                    property_reports=reports,
                )
            return IndexTypeSuggestion(
                SuggestionAnswerStatus.SATISFIED,
                SuggestionValueState.ABSENT,
                catalogue,
                reason=(
                    f"{preferred!r} is not an access method on this server; " "the catalogue stands"
                ),
                property_reports=reports,
            )
        if chosen is not None:
            return IndexTypeSuggestion(
                SuggestionAnswerStatus.SATISFIED,
                SuggestionValueState.VALUED,
                catalogue,
                type=chosen,
                property_reports=reports,
            )
        return IndexTypeSuggestion(
            SuggestionAnswerStatus.SATISFIED,
            SuggestionValueState.ABSENT,
            catalogue,
            property_reports=reports,
        )
