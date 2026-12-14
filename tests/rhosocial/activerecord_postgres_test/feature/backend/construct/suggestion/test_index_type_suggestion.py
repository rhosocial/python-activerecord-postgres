# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/suggestion/test_index_type_suggestion.py
"""PostgreSQL's ``USING`` methods, version-gated.

Four access methods predate every server this backend supports; SP-GiST and
BRIN arrived in 9.2 and 9.5 and are named only when the adapted version has
them. An unadapted dialect has no confirmed version, so it claims neither.
"""

import pytest

from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.suggestion import IndexTypeSuggestion, IndexTypeVerdict
from rhosocial.activerecord.backend.suggestion.protocols import (
    IndexTypeSuggestionSupport,
)


class TestPostgresIndexTypeSuggestion:
    def test_every_native_method_is_listed_on_a_current_server(self):
        suggestion = PostgresDialect((19, 0, 0)).suggest_index_types()
        assert isinstance(suggestion, IndexTypeSuggestion)
        assert suggestion.types == (
            "BTREE",
            "HASH",
            "GIN",
            "GIST",
            "SPGIST",
            "BRIN",
        )

    def test_verdicts_distinguish_listed_from_unlisted(self):
        suggestion = PostgresDialect((19, 0, 0)).suggest_index_types()
        assert suggestion.verdict("btree") is IndexTypeVerdict.LISTED
        assert suggestion.verdict("BRIN") is IndexTypeVerdict.LISTED
        assert suggestion.verdict("hnsw") is IndexTypeVerdict.UNLISTED

    def test_the_dialect_satisfies_the_protocol(self):
        assert isinstance(PostgresDialect((19, 0, 0)), IndexTypeSuggestionSupport)


class TestPostgresIndexTypeVersionGates:
    @pytest.mark.parametrize("version", [(9, 2, 0), (9, 3, 0)])
    def test_spgist_is_listed_from_9_2(self, version):
        suggestion = PostgresDialect(version).suggest_index_types()
        assert suggestion.verdict("spgist") is IndexTypeVerdict.LISTED

    def test_spgist_is_absent_on_9_1(self):
        suggestion = PostgresDialect((9, 1, 0)).suggest_index_types()
        assert suggestion.verdict("spgist") is IndexTypeVerdict.UNLISTED
        assert suggestion.types == ("BTREE", "HASH", "GIN", "GIST")

    def test_brin_is_absent_before_9_5(self):
        for version in ((9, 1, 0), (9, 2, 0), (9, 3, 0), (9, 4, 0)):
            suggestion = PostgresDialect(version).suggest_index_types()
            assert suggestion.verdict("brin") is IndexTypeVerdict.UNLISTED

    def test_brin_is_listed_from_9_5(self):
        suggestion = PostgresDialect((9, 5, 0)).suggest_index_types()
        assert suggestion.verdict("brin") is IndexTypeVerdict.LISTED
        assert suggestion.verdict("spgist") is IndexTypeVerdict.LISTED

    def test_an_unadapted_dialect_claims_no_gated_method(self):
        suggestion = PostgresDialect().suggest_index_types()
        assert suggestion.types == ("BTREE", "HASH", "GIN", "GIST")
        assert suggestion.verdict("spgist") is IndexTypeVerdict.UNLISTED
        assert suggestion.verdict("brin") is IndexTypeVerdict.UNLISTED
