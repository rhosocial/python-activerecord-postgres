# src/rhosocial/activerecord/backend/impl/postgres/suggestion/batch_limits_suggestion.py
"""PostgreSQL's static batch dimensions.

Every bound parameter occupies a 16-bit slot in the frontend/backend protocol,
so one statement can carry at most 65535 of them (``PG_MAX_PARAMS``). The
ceiling is a protocol constant, not a server setting: a ``postgres:17`` server
ran a statement with 65535 placeholders and libpq refused one with 65536 before
sending it -- ``number of parameters must be between 0 and 65535``. The
statement fails at the client, so no SQLSTATE is reported.

There is no row limit to state: ``max_rows`` stays ``None`` and the parameter
budget alone decides the batch.
"""

from ....suggestion import BatchLimitsSuggestion

PG_MAX_PARAMS = 65535


class PostgresBatchLimitsSuggestionMixin:
    """Answer the parameter budget one PostgreSQL statement has."""

    def suggest_batch_limits(self) -> BatchLimitsSuggestion:
        return BatchLimitsSuggestion(max_parameters=PG_MAX_PARAMS)


__all__ = ["PG_MAX_PARAMS", "PostgresBatchLimitsSuggestionMixin"]
