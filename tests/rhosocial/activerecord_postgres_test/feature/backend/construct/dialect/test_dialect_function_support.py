# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_dialect_function_support.py
"""
Test the FunctionSuggestionSupport protocol implementation for PostgreSQL dialect.

This module tests the suggest_functions() suggestion and version-dependent
function availability detection in PostgresDialect. The suggestion returns the
supported set of names, so an available function is asserted by membership and
the reason a name is absent by asking ``_check_function_support`` directly.
"""
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect


class TestPostgreSQLFunctionSupportBasic:
    """Basic tests for PostgreSQL function support detection."""

    def test_suggest_functions_returns_catalogue(self):
        """The suggestion carries the supported names as a frozenset."""
        dialect = PostgresDialect((13, 0, 0))
        result = dialect.suggest_functions().functions
        assert isinstance(result, frozenset)
        assert len(result) > 0

    def test_suggest_functions_all_values_are_names(self):
        """Every catalogue entry is a function name, not a support record."""
        dialect = PostgresDialect((13, 0, 0))
        result = dialect.suggest_functions().functions
        for func_name in result:
            assert isinstance(func_name, str), f"{func_name!r} is not a function name"

    def test_core_functions_always_supported(self):
        """Test that core functions are reported as supported."""
        dialect = PostgresDialect((13, 0, 0))
        result = dialect.suggest_functions().functions
        core_functions = ["count", "sum_", "avg", "min_", "max_", "coalesce", "nullif"]
        for func in core_functions:
            assert func in result, f"Core function {func} not in result"


class TestPostgreSQLFunctionSupportVersionDependent:
    """Tests for version-dependent function support."""

    def test_json_path_functions_require_pg_12(self):
        """Test that JSONPath functions require PostgreSQL 12+."""
        json_path_functions = ["jsonb_path_query", "jsonb_path_query_first",
                              "jsonb_path_exists", "jsonb_path_match",
                              "json_path_root", "json_path_key", "json_path_index",
                              "json_path_wildcard", "json_path_filter"]

        dialect_old = PostgresDialect(version=(11, 99, 99))
        result_old = dialect_old.suggest_functions().functions
        for func in json_path_functions:
            assert func not in result_old

        dialect_new = PostgresDialect(version=(12, 0, 0))
        result_new = dialect_new.suggest_functions().functions
        for func in json_path_functions:
            assert func in result_new

    def test_range_functions_require_pg_9_2(self):
        """Test that range functions require PostgreSQL 9.2+."""
        range_functions = ["range_contains", "range_contained_by", "range_overlaps",
                          "range_adjacent", "range_union", "range_intersection",
                          "range_lower", "range_upper", "range_is_empty"]

        dialect_old = PostgresDialect(version=(9, 1, 99))
        result_old = dialect_old.suggest_functions().functions
        for func in range_functions:
            assert func not in result_old

        dialect_new = PostgresDialect(version=(9, 2, 0))
        result_new = dialect_new.suggest_functions().functions
        for func in range_functions:
            assert func in result_new

    def test_range_constructors_require_pg_9_2(self):
        """Test that range constructors require PostgreSQL 9.2+."""
        range_constructors = ["int4range", "int8range", "numrange",
                             "tsrange", "tstzrange", "daterange"]

        dialect_old = PostgresDialect(version=(9, 1, 99))
        result_old = dialect_old.suggest_functions().functions
        for func in range_constructors:
            assert func not in result_old

        dialect_new = PostgresDialect(version=(9, 2, 0))
        result_new = dialect_new.suggest_functions().functions
        for func in range_constructors:
            assert func in result_new

    def test_enum_functions_require_pg_8_3(self):
        """Test that enum functions require PostgreSQL 8.3+."""
        enum_functions = ["enum_range", "enum_first", "enum_last",
                         "enum_lt", "enum_le", "enum_gt", "enum_ge"]

        dialect_old = PostgresDialect(version=(8, 2, 99))
        result_old = dialect_old.suggest_functions().functions
        for func in enum_functions:
            assert func not in result_old

        dialect_new = PostgresDialect(version=(8, 3, 0))
        result_new = dialect_new.suggest_functions().functions
        for func in enum_functions:
            assert func in result_new

    def test_text_search_functions_require_pg_8_3(self):
        """Test that text search functions require PostgreSQL 8.3+."""
        ts_functions = ["to_tsvector", "to_tsquery", "plainto_tsquery",
                       "ts_matches", "ts_headline", "tsvector_concat"]

        dialect_old = PostgresDialect(version=(8, 2, 99))
        result_old = dialect_old.suggest_functions().functions
        for func in ts_functions:
            assert func not in result_old

        dialect_new = PostgresDialect(version=(8, 3, 0))
        result_new = dialect_new.suggest_functions().functions
        for func in ts_functions:
            assert func in result_new

    def test_phraseto_tsquery_requires_pg_9_6(self):
        """Test that phraseto_tsquery requires PostgreSQL 9.6+."""
        dialect_old = PostgresDialect(version=(9, 5, 99))
        result_old = dialect_old.suggest_functions().functions
        assert "phraseto_tsquery" not in result_old

        dialect_new = PostgresDialect(version=(9, 6, 0))
        result_new = dialect_new.suggest_functions().functions
        assert "phraseto_tsquery" in result_new

    def test_websearch_to_tsquery_requires_pg_11(self):
        """Test that websearch_to_tsquery requires PostgreSQL 11+."""
        dialect_old = PostgresDialect(version=(10, 99, 99))
        result_old = dialect_old.suggest_functions().functions
        assert "websearch_to_tsquery" not in result_old

        dialect_new = PostgresDialect(version=(11, 0, 0))
        result_new = dialect_new.suggest_functions().functions
        assert "websearch_to_tsquery" in result_new

    def test_array_functions_require_various_versions(self):
        """Test that array functions have various version requirements."""
        dialect_83 = PostgresDialect(version=(8, 3, 0))
        dialect_84 = PostgresDialect(version=(8, 4, 0))
        dialect_95 = PostgresDialect(version=(9, 5, 0))

        result_83 = dialect_83.suggest_functions().functions
        result_84 = dialect_84.suggest_functions().functions
        result_95 = dialect_95.suggest_functions().functions

        assert "array_fill" not in result_83
        assert "array_fill" in result_84

        assert "array_ndims" not in result_83
        assert "array_ndims" in result_84

        assert "array_position" not in result_84
        assert "array_position" in result_95

    def test_bit_count_requires_pg_9_5(self):
        """Test that bit_count requires PostgreSQL 9.5+."""
        dialect_old = PostgresDialect(version=(9, 4, 99))
        result_old = dialect_old.suggest_functions().functions
        assert "bit_count" not in result_old

        dialect_new = PostgresDialect(version=(9, 5, 0))
        result_new = dialect_new.suggest_functions().functions
        assert "bit_count" in result_new

    def test_xml_functions_require_pg_8_3(self):
        """Test that XML functions require PostgreSQL 8.3+."""
        xml_functions = ["xpath_query", "xpath_exists"]

        dialect_old = PostgresDialect(version=(8, 2, 99))
        result_old = dialect_old.suggest_functions().functions
        for func in xml_functions:
            assert func not in result_old

        dialect_new = PostgresDialect(version=(8, 3, 0))
        result_new = dialect_new.suggest_functions().functions
        for func in xml_functions:
            assert func in result_new

    def test_sqlxml_expression_constructors_are_capabilities(self):
        """Test that SQL/XML constructors are exposed as capabilities."""
        constructors = {
            "xmlagg",
            "xmlattributes",
            "xmlcomment",
            "xmlconcat",
            "xmlelement",
            "xmlexists",
            "xmlforest",
            "xmlparse",
            "xmlpi",
            "xmlquery",
            "xmlroot",
            "xmlserialize",
            "xmltable",
        }

        dialect_old = PostgresDialect(version=(8, 2, 99))
        result_old = dialect_old.suggest_functions().functions
        assert constructors.isdisjoint(result_old)
        assert dialect_old.supports_xmlparse() is False
        assert dialect_old.supports_xmlserialize() is False
        assert dialect_old.supports_xmlelement() is False
        assert dialect_old.supports_xmlagg() is False
        assert dialect_old.supports_xmlexists() is False
        assert dialect_old.supports_xmltable() is False

        dialect_new = PostgresDialect(version=(10, 0, 0))
        result_new = dialect_new.suggest_functions().functions
        assert constructors.isdisjoint(result_new)
        assert dialect_new.supports_xmlparse() is True
        assert dialect_new.supports_xmlserialize() is True
        assert dialect_new.supports_xmlelement() is True
        assert dialect_new.supports_xmlattributes() is True
        assert dialect_new.supports_xmlforest() is True
        assert dialect_new.supports_xmlconcat() is True
        assert dialect_new.supports_xmlcomment() is True
        assert dialect_new.supports_xmlpi() is True
        assert dialect_new.supports_xmlroot() is True
        assert dialect_new.supports_xmlagg() is True
        assert dialect_new.supports_xmlquery() is False
        assert dialect_new.supports_xmlexists() is True
        assert dialect_new.supports_xmltable() is True

    def test_xml_is_well_formed_requires_pg_9_1(self):
        """Test that xml_is_well_formed requires PostgreSQL 9.1+."""
        dialect_old = PostgresDialect(version=(9, 0, 99))
        result_old = dialect_old.suggest_functions().functions
        assert "xml_is_well_formed" not in result_old

        dialect_new = PostgresDialect(version=(9, 1, 0))
        result_new = dialect_new.suggest_functions().functions
        assert "xml_is_well_formed" in result_new

    def test_hstore_to_json_functions_require_pg_9_3(self):
        """Test that hstore_to_json functions require PostgreSQL 9.3+ and hstore extension."""
        dialect_old = PostgresDialect(version=(9, 2, 99))
        result_old = dialect_old.suggest_functions().functions
        # Below PG version threshold -> pg_version_too_low
        assert "hstore_to_json" not in result_old
        assert dialect_old._check_function_support("hstore_to_json").reason == "pg_version_too_low"

        dialect_new = PostgresDialect(version=(9, 3, 0))
        result_new = dialect_new.suggest_functions().functions
        # PG version sufficient but extension not probed -> extension_not_probed
        assert "hstore_to_json" not in result_new
        assert dialect_new._check_function_support("hstore_to_json").reason == "extension_not_probed"

    def test_hstore_to_jsonb_requires_pg_9_4(self):
        """Test that hstore_to_jsonb requires PostgreSQL 9.4+ and hstore extension."""
        dialect_old = PostgresDialect(version=(9, 3, 99))
        result_old = dialect_old.suggest_functions().functions
        # Below PG version threshold -> pg_version_too_low
        assert "hstore_to_jsonb" not in result_old
        assert dialect_old._check_function_support("hstore_to_jsonb").reason == "pg_version_too_low"

        dialect_new = PostgresDialect(version=(9, 4, 0))
        result_new = dialect_new.suggest_functions().functions
        # PG version sufficient but extension not probed -> extension_not_probed
        assert "hstore_to_jsonb" not in result_new
        assert dialect_new._check_function_support("hstore_to_jsonb").reason == "extension_not_probed"

    def test_macaddr8_set7bit_requires_pg_10(self):
        """Test that macaddr8_set7bit requires PostgreSQL 10+."""
        dialect_old = PostgresDialect(version=(9, 99, 99))
        result_old = dialect_old.suggest_functions().functions
        assert "macaddr8_set7bit" not in result_old

        dialect_new = PostgresDialect(version=(10, 0, 0))
        result_new = dialect_new.suggest_functions().functions
        assert "macaddr8_set7bit" in result_new

    def test_always_available_functions(self):
        """Test functions that are available in all PostgreSQL versions."""
        dialect = PostgresDialect((13, 0, 0))
        result = dialect.suggest_functions().functions

        always_available = [
            "geometry_distance", "geometry_contains", "geometry_area",
            "bit_concat", "bit_and", "bit_or", "bit_xor", "bit_shift_left",
            "round_", "pow", "power", "sqrt", "mod", "ceil", "floor",
            "array_agg", "array_append", "array_cat", "array_length",
        ]
        for func in always_available:
            assert func in result, f"{func} should be always available"


class TestPostgreSQLCheckFunctionSupport:
    """Tests for the private _check_function_support method.

    This replaces the tests for ``_is_postgres_function_supported``, which was a
    boolean fork of this method with no production caller -- it duplicated the
    version and extension checks and answered with a bare True/False. The
    assertions below pin the *reason* as well as the verdict, so a check that
    starts failing for a different cause fails here rather than reading as the
    same answer.
    """

    def test_unknown_function_defaults_to_supported(self):
        """An unregistered function has no restriction to fail."""
        dialect = PostgresDialect((13, 0, 0))
        info = dialect._check_function_support("unknown_function_xyz")
        assert info.supported is True
        assert info.reason is None

    def test_version_restricted_function_below_minimum(self):
        """A version-gated function is refused, and says why."""
        dialect = PostgresDialect(version=(11, 0, 0))
        info = dialect._check_function_support("jsonb_path_query")
        assert info.supported is False
        assert info.reason == "pg_version_too_low"

    def test_version_restricted_function_at_minimum(self):
        """At the minimum version the gate opens with no reason attached."""
        dialect = PostgresDialect(version=(12, 0, 0))
        info = dialect._check_function_support("jsonb_path_query")
        assert info.supported is True
        assert info.reason is None

    def test_version_restricted_function_above_minimum(self):
        """The gate stays open above the minimum too."""
        dialect = PostgresDialect(version=(15, 0, 0))
        info = dialect._check_function_support("jsonb_path_query")
        assert info.supported is True


class TestPostgreSQLFunctionSupportIntegration:
    """Integration tests for function support detection."""

    def test_function_catalogue_contains_both_core_and_backend_functions(self):
        """Test that the result contains both core and PostgreSQL-specific functions."""
        dialect = PostgresDialect((13, 0, 0))
        result = dialect.suggest_functions().functions

        assert any(func in result for func in ["count", "sum", "avg"])
        assert any(func in result for func in ["range_contains", "geometry_distance", "enum_range"])

    def test_function_support_changes_with_version(self):
        """Test that function support changes across different versions."""
        old_dialect = PostgresDialect(version=(8, 2, 0))
        new_dialect = PostgresDialect(version=(15, 0, 0))

        old_result = old_dialect.suggest_functions().functions
        new_result = new_dialect.suggest_functions().functions

        assert "enum_range" not in old_result
        assert "enum_range" in new_result

        assert "jsonb_path_query" not in old_result
        assert "jsonb_path_query" in new_result
