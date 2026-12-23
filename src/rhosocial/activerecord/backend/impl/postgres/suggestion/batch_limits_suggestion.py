# src/rhosocial/activerecord/backend/impl/postgres/suggestion/batch_limits_suggestion.py
"""PostgreSQL's static batch dimensions.

Every bound parameter occupies a 16-bit slot in the frontend/backend protocol,
so one statement can carry at most 65535 of them (``PG_MAX_PARAMS``). The
ceiling is a protocol constant, not a server setting: a ``postgres:17`` server
ran a statement with 65535 placeholders and libpq refused one with 65536 before
sending it -- ``number of parameters must be between 0 and 65535``. The
statement fails at the client, so no SQLSTATE is reported.

There is no row limit to state: ``max_rows`` stays ``None`` and the parameter
budget alone decides the batch. A planned statement that would exceed the
budget is refused here, with the way out named, instead of failing later at the
driver.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    BatchLimitProperty,
    BatchLimitStrategy,
    BatchLimitsRequest,
    BatchLimitsSuggestion,
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion.definitions.property import (
    suggestion_property_reports,
)

PG_MAX_PARAMS = 65535

_DEFAULT_REQUEST = BatchLimitsRequest()

__all__ = ["PG_MAX_PARAMS", "PostgresBatchLimitsSuggestionMixin"]


class PostgresBatchLimitsSuggestionMixin:
    """Answer the parameter budget one PostgreSQL statement has."""

    def suggest_batch_limits(
        self, request: BatchLimitsRequest = _DEFAULT_REQUEST
    ) -> BatchLimitsSuggestion:
        """State the parameter budget, and refuse a statement that exceeds it."""
        planned = (
            request.row_count * request.parameters_per_row
            if request.row_count is not None
            else None
        )
        if planned is not None and planned > PG_MAX_PARAMS:
            return BatchLimitsSuggestion(
                status=SuggestionAnswerStatus.REFUSED,
                state=SuggestionValueState.ABSENT,
                alternatives=(BatchLimitStrategy.SMALLER_BATCH,),
                reason=(
                    f"the planned statement needs {planned} parameters; "
                    f"PostgreSQL accepts at most {PG_MAX_PARAMS} per statement -- "
                    "send fewer rows per statement."
                ),
                property_reports=self._reports(request, refused=True),
            )

        rows_per_statement = None
        if request.row_count is not None:
            if request.parameters_per_row > 0:
                rows_per_statement = min(
                    PG_MAX_PARAMS // request.parameters_per_row, request.row_count
                )
            else:
                rows_per_statement = request.row_count
        return BatchLimitsSuggestion(
            max_parameters=PG_MAX_PARAMS,
            rows_per_statement=rows_per_statement,
            property_reports=self._reports(request, refused=False),
        )

    @staticmethod
    def _reports(request: BatchLimitsRequest, refused: bool) -> tuple:
        """One report per requested dimension, with the reason it is silent."""
        honoured = []
        reasons = {}
        for property_ in request.requested:
            if property_ is BatchLimitProperty.MAX_PARAMETERS:
                honoured.append(property_)
            elif property_ is BatchLimitProperty.ROWS_PER_STATEMENT:
                if refused:
                    reasons[property_.value] = "the planned statement exceeds the parameter budget"
                elif request.row_count is None:
                    reasons[property_.value] = "the request names no planned row count"
                else:
                    honoured.append(property_)
            else:
                reasons[property_.value] = "PostgreSQL declares no static limit for this dimension"
        return suggestion_property_reports(
            [property_.value for property_ in request.requested],
            [property_.value for property_ in honoured],
            reasons,
        )
