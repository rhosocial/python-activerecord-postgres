# src/rhosocial/activerecord/backend/impl/postgres/mixins/features.py
"""PostgreSQL features feature support implementation."""


class PostgresFeaturesMixin:
    """PostgreSQL features override implementation.

    All features are native, using version number for detection.
    """

    #: This module aggregates independent members; it answers no single question.
    __capability_kind__ = "container"

    def _ddl_bind_parameter_reason(self, feature: str) -> str:
        """Why PostgreSQL refuses bind parameters in a DDL body.

        A view's and a materialized view's definition is *stored and run
        again later*, where a bound value has no meaning, and PostgreSQL
        says so in its own words (measured on 19beta4).
        """
        if "MATERIALIZED VIEW" in feature:
            return (
                'PostgreSQL refuses a materialized view whose definition binds '
                '-- "materialized views may not be defined using bound '
                'parameters" -- because the definition is stored and run again '
                "later, where a bound value has no meaning."
            )
        return (
            'PostgreSQL refuses a view whose definition binds -- "there is no '
            'parameter $1" -- because the definition is stored and run again '
            "later, where a bound value has no meaning."
        )

    def supports_generated_columns(self) -> bool:
        return self.version_at_least((12, 0, 0))

    def supports_cte_search_cycle(self) -> bool:
        return self.version_at_least((14, 0, 0))

    def supports_call_statement(self) -> bool:
        return self.version_at_least((11, 0, 0))

    def supports_stored_procedure_transaction_control(self) -> bool:
        return self.version_at_least((11, 0, 0))

    def supports_sql_body_functions(self) -> bool:
        return self.version_at_least((14, 0, 0))

    def supports_nulls_not_distinct_unique(self) -> bool:
        return self.version_at_least((15, 0, 0))

    def supports_regexp_like(self) -> bool:
        return self.version_at_least((16, 0, 0))

    def supports_random_normal(self) -> bool:
        return self.version_at_least((16, 0, 0))

    def supports_json_table_nested_path(self) -> bool:
        return self.version_at_least((17, 0, 0))

    def supports_merge_with_cte(self) -> bool:
        return self.version_at_least((17, 0, 0))

    def supports_update_returning_old(self) -> bool:
        return self.version_at_least((17, 0, 0))
