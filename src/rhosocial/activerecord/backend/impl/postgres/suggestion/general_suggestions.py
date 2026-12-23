# src/rhosocial/activerecord/backend/impl/postgres/suggestion/general_suggestions.py
"""PostgreSQL's non-type production suggestions."""

from rhosocial.activerecord.backend.suggestion.definitions import (
    ConcatenationMechanism,
    ConcatenationProperty,
    CreateTableLayoutProperty,
    CreateTableLayoutRequest,
    CreateTableLayoutStrategy,
    CreateTableLayoutSuggestion,
    StringConcatenationRequest,
    StringConcatenationSuggestion,
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion.definitions.property import (
    suggestion_property_reports,
)

_DEFAULT_LAYOUT_REQUEST = CreateTableLayoutRequest()
_DEFAULT_CONCATENATION_REQUEST = StringConcatenationRequest()


class PostgresCreateTableLayoutSuggestionMixin:
    """PostgreSQL renders indexes and comments as standalone statements."""

    def suggest_create_table_layout(
        self, request: CreateTableLayoutRequest = _DEFAULT_LAYOUT_REQUEST
    ) -> CreateTableLayoutSuggestion:
        """Answer whether this dialect can inline indexes and comments."""
        inline_index = self.supports_inline_index()
        inline_comment = self.supports_table_comment()
        strategy = (
            CreateTableLayoutStrategy.SINGLE
            if inline_index and inline_comment
            else CreateTableLayoutStrategy.SPLIT
        )

        honoured = []
        reasons = {}
        for property_ in request.requested:
            if property_ is CreateTableLayoutProperty.INLINE_INDEX:
                if inline_index:
                    honoured.append(property_)
                else:
                    reasons[property_.value] = (
                        "PostgreSQL renders indexes as standalone CREATE INDEX statements"
                    )
            elif property_ is CreateTableLayoutProperty.INLINE_COMMENT:
                if inline_comment:
                    honoured.append(property_)
                else:
                    reasons[property_.value] = (
                        "PostgreSQL renders comments as standalone COMMENT ON statements"
                    )
            else:  # pragma: no cover - the request rejects unknown properties
                reasons[property_.value] = "this answer does not report that property"
        reports = suggestion_property_reports(
            [property_.value for property_ in request.requested],
            [property_.value for property_ in honoured],
            reasons,
        )
        return CreateTableLayoutSuggestion(
            SuggestionAnswerStatus.SATISFIED,
            SuggestionValueState.VALUED,
            strategy=strategy,
            inline_index=inline_index,
            inline_comment=inline_comment,
            property_reports=reports,
        )


class PostgresStringConcatenationSuggestionMixin:
    """PostgreSQL spells string concatenation with ``||``.

    The ``concat`` function is also in its catalogue, so a caller that prefers
    the function spelling gets it by name; the operator is the default because
    it is the one the expression layer renders for a plain concatenation.
    """

    def suggest_string_concatenation(
        self, request: StringConcatenationRequest = _DEFAULT_CONCATENATION_REQUEST
    ) -> StringConcatenationSuggestion:
        """Answer with the operator, the named function, or an explicit refusal."""
        function = "concat" if self._supports_concat_function() else None
        mechanisms = [ConcatenationMechanism.OPERATOR]
        if function is not None:
            mechanisms.append(ConcatenationMechanism.FUNCTION)

        preferred = request.preferred
        if preferred is None or preferred is ConcatenationMechanism.OPERATOR:
            chosen = ConcatenationMechanism.OPERATOR
        elif preferred is ConcatenationMechanism.FUNCTION and function is not None:
            chosen = ConcatenationMechanism.FUNCTION
        else:
            chosen = None

        honoured = []
        reasons = {}
        for property_ in request.requested:
            if property_ is ConcatenationProperty.MECHANISM:
                if chosen is not None:
                    honoured.append(property_)
                else:
                    reasons[property_.value] = (
                        f"PostgreSQL cannot concatenate with {preferred.value}"
                    )
            elif property_ is ConcatenationProperty.FUNCTION_NAME:
                if chosen is not None:
                    honoured.append(property_)
                else:
                    reasons[property_.value] = "no mechanism was chosen"
            elif property_ is ConcatenationProperty.CATALOGUE_MEMBERSHIP:
                if function is not None:
                    honoured.append(property_)
                else:
                    reasons[property_.value] = "PostgreSQL renders no concatenation function"
            else:  # OPERAND_COUNT
                honoured.append(property_)
        reports = suggestion_property_reports(
            [property_.value for property_ in request.requested],
            [property_.value for property_ in honoured],
            reasons,
        )

        if chosen is not None:
            return StringConcatenationSuggestion(
                SuggestionAnswerStatus.SATISFIED,
                SuggestionValueState.VALUED,
                mechanism=chosen,
                function=function if chosen is ConcatenationMechanism.FUNCTION else None,
                property_reports=reports,
            )
        if request.strict:
            return StringConcatenationSuggestion(
                SuggestionAnswerStatus.REFUSED,
                SuggestionValueState.ABSENT,
                alternatives=(ConcatenationMechanism.OPERATOR,),
                reason=(
                    f"PostgreSQL cannot concatenate with {preferred.value}; " "use the || operator"
                ),
                property_reports=reports,
            )
        return StringConcatenationSuggestion(
            SuggestionAnswerStatus.SATISFIED,
            SuggestionValueState.ABSENT,
            reason=(
                f"PostgreSQL cannot concatenate with {preferred.value}; "
                "its operator default stands"
            ),
            property_reports=reports,
        )

    def _supports_concat_function(self) -> bool:
        """Whether ``concat`` survives this server's function window.

        The support record answers without needing a server version when the
        function is ungated (as ``concat`` is), so an unadapted dialect can
        still spell a plain concatenation.
        """
        return self._check_function_support("concat").supported


__all__ = [
    "PostgresCreateTableLayoutSuggestionMixin",
    "PostgresStringConcatenationSuggestionMixin",
]
