# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_batch_limits_suggestion.py
"""PostgreSQL's parameter budget, pinned to what the server accepts.

The number is not the server's memory or a runtime setting: PostgreSQL bounds
one statement to 65535 bound parameters through the frontend/backend protocol
(``PG_MAX_PARAMS``). A ``postgres:17`` server ran a statement with 65535
placeholders; libpq refused 65536 with ``number of parameters must be between
0 and 65535``. This file pins that boundary and the row arithmetic built on it.
"""

from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.suggestion import PG_MAX_PARAMS
from rhosocial.activerecord.backend.suggestion import BatchLimitsSuggestion


class TestPostgresBatchLimits:
    def test_the_parameter_budget_is_the_protocol_boundary(self):
        dialect = PostgresDialect()
        assert dialect.suggest_batch_limits().max_parameters == 65535

    def test_the_module_constant_is_the_verified_number(self):
        assert PG_MAX_PARAMS == 65535

    def test_no_row_limit_is_declared(self):
        limits = PostgresDialect().suggest_batch_limits()
        assert limits.max_rows is None
        assert limits.default_rows is None

    def test_rows_per_batch_divides_the_parameter_budget(self):
        limits = PostgresDialect().suggest_batch_limits()
        assert limits.rows_per_batch(1) == 65535
        assert limits.rows_per_batch(2) == 32767  # 65535 // 2
        assert limits.rows_per_batch(3) == 21845  # 65535 // 3
        assert limits.rows_per_batch(7) == 9362  # 65535 // 7

    def test_a_row_without_parameters_is_bounded_by_nothing(self):
        assert PostgresDialect().suggest_batch_limits().rows_per_batch(0) is None

    def test_a_row_wider_than_the_budget_answers_zero(self):
        assert PostgresDialect().suggest_batch_limits().rows_per_batch(65536) == 0
        assert BatchLimitsSuggestion(max_parameters=65535).rows_per_batch(65536) == 0
