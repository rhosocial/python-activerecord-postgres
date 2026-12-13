# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_explain_format_suggestion.py
"""PostgreSQL recommends the JSON EXPLAIN format.

``EXPLAIN (FORMAT JSON)`` arrived in PostgreSQL 9.0. This backend's supported
floor is the 9.6 adaptation fallback, so the recommendation is unconditional;
what this file pins is that the dialect makes it, that the per-format switch
agrees, and that ``ExplainOptions.resolve`` reads it only when the caller named
no format of their own.
"""

from rhosocial.activerecord.backend.expression.statements import (
    ExplainFormat,
    ExplainOptions,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.suggestion import ExplainFormatSuggestion
from rhosocial.activerecord.backend.suggestion.protocols import (
    ExplainFormatSuggestionSupport,
)


class TestPostgresExplainFormatSuggestion:
    def test_the_recommended_format_is_json(self):
        suggestion = PostgresDialect((15, 0, 0)).suggest_explain_format()
        assert isinstance(suggestion, ExplainFormatSuggestion)
        assert suggestion.format == "JSON"

    def test_the_reason_names_the_version_gate(self):
        suggestion = PostgresDialect((15, 0, 0)).suggest_explain_format()
        assert "9.0" in suggestion.reason

    def test_the_answer_is_unconditional_across_supported_versions(self):
        """9.0 is below the 9.6 floor, so every adapted version answers JSON."""
        for version in ((9, 0, 0), (9, 6, 0), (12, 0, 0), (19, 0, 0)):
            assert PostgresDialect(version).suggest_explain_format().format == "JSON"

    def test_the_per_format_switch_is_on(self):
        assert PostgresDialect((15, 0, 0)).supports_explain_format_json() is True

    def test_the_dialect_satisfies_the_protocol(self):
        assert isinstance(PostgresDialect((15, 0, 0)), ExplainFormatSuggestionSupport)


class TestExplainOptionsResolve:
    def test_no_named_format_resolves_to_json(self):
        options = ExplainOptions.resolve(PostgresDialect((15, 0, 0)))
        assert options.format is ExplainFormat.JSON

    def test_an_explicit_format_wins(self):
        options = ExplainOptions.resolve(PostgresDialect((15, 0, 0)), format=ExplainFormat.TEXT)
        assert options.format is ExplainFormat.TEXT

    def test_an_explicit_format_name_wins(self):
        options = ExplainOptions.resolve(PostgresDialect((15, 0, 0)), format_name="TEXT")
        assert options.format is None
        assert options.format_name == "TEXT"

    def test_a_switched_off_json_is_not_used(self, monkeypatch):
        dialect = PostgresDialect((15, 0, 0))
        monkeypatch.setattr(dialect, "supports_explain_format_json", lambda: False)
        assert ExplainOptions.resolve(dialect).format is None
