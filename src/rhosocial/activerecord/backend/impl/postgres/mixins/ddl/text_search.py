# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/text_search.py
"""PostgreSQL TEXT SEARCH DICTIONARY DDL implementation."""

from typing import List, Mapping, Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import SchemaObject

if TYPE_CHECKING:
    from ...expression.statements.ddl.text_search import (
        PostgresCreateTextSearchDictionaryStatement,
        PostgresAlterTextSearchDictionaryStatement,
        PostgresDropTextSearchDictionaryStatement,
    )


class PostgresTextSearchMixin:
    """PostgreSQL TEXT SEARCH DICTIONARY DDL implementation."""

    __capability_gate__ = False

    def supports_text_search_dictionary_ddl(self) -> bool:
        """CREATE/ALTER/DROP TEXT SEARCH DICTIONARY require PostgreSQL 9.6+."""
        return self.version_at_least((9, 6, 0))

    def _format_text_search_dictionary_ref(self, schema: Optional[str], name: str) -> str:
        return self._format_schema_object_name(
            SchemaObject(self, name, schema_name=schema)
        )

    def _format_text_search_template(self, template_parts: Tuple[str, ...]) -> str:
        return ".".join(self.format_identifier(part) for part in template_parts)

    def _format_text_search_option_value(self, value: object) -> str:
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, int):
            return str(value)
        if isinstance(value, float):
            return str(value)
        if isinstance(value, str):
            escaped = value.replace("'", "''")
            return f"'{escaped}'"
        raise TypeError(
            f"TEXT SEARCH DICTIONARY option value must be str/int/float/bool, got {type(value)!r}"
        )

    def _format_text_search_options(self, options: Mapping[str, object]) -> str:
        if not options:
            raise ValueError("TEXT SEARCH DICTIONARY options must not be empty")
        parts = []
        for key, value in options.items():
            parts.append(f"{key} = {self._format_text_search_option_value(value)}")
        return ", ".join(parts)

    def format_create_text_search_dictionary_statement(
        self, expr: "PostgresCreateTextSearchDictionaryStatement"
    ) -> Tuple[str, tuple]:
        if not self.supports_text_search_dictionary_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "CREATE TEXT SEARCH DICTIONARY",
                suggestion="requires PostgreSQL 9.6+",
            )
        parts: List[str] = [
            "CREATE TEXT SEARCH DICTIONARY",
            self._format_text_search_dictionary_ref(expr.schema, expr.name),
            "(",
        ]
        option_parts = [
            f"TEMPLATE = {self._format_text_search_template(expr.template_parts)}"
        ]
        if expr.options:
            option_parts.append(self._format_text_search_options(expr.options))
        parts.append(", ".join(option_parts))
        parts.append(")")
        return " ".join(parts), ()

    def format_alter_text_search_dictionary_statement(
        self, expr: "PostgresAlterTextSearchDictionaryStatement"
    ) -> Tuple[str, tuple]:
        if not self.supports_text_search_dictionary_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TEXT SEARCH DICTIONARY",
                suggestion="requires PostgreSQL 9.6+",
            )
        actions: List[str] = []
        if expr.options is not None:
            actions.append("options")
        if expr.new_name is not None:
            actions.append("rename")
        if expr.owner_to is not None:
            actions.append("owner")
        if expr.set_schema is not None:
            actions.append("set_schema")
        if len(actions) != 1:
            raise ValueError(
                "ALTER TEXT SEARCH DICTIONARY requires exactly one action "
                "(options, new_name, owner_to, or set_schema)"
            )
        prefix = (
            "ALTER TEXT SEARCH DICTIONARY "
            f"{self._format_text_search_dictionary_ref(expr.schema, expr.name)}"
        )
        if expr.options is not None:
            return f"{prefix} ({self._format_text_search_options(expr.options)})", ()
        if expr.new_name is not None:
            return f"{prefix} RENAME TO {self.format_identifier(expr.new_name)}", ()
        if expr.owner_to is not None:
            return f"{prefix} OWNER TO {self.format_identifier(expr.owner_to)}", ()
        return f"{prefix} SET SCHEMA {self.format_identifier(expr.set_schema)}", ()

    def format_drop_text_search_dictionary_statement(
        self, expr: "PostgresDropTextSearchDictionaryStatement"
    ) -> Tuple[str, tuple]:
        if not self.supports_text_search_dictionary_ddl():
            raise UnsupportedFeatureError(
                self.name,
                "DROP TEXT SEARCH DICTIONARY",
                suggestion="requires PostgreSQL 9.6+",
            )
        if expr.cascade and expr.restrict:
            raise ValueError(
                "DROP TEXT SEARCH DICTIONARY: CASCADE and RESTRICT are mutually exclusive"
            )
        parts: List[str] = ["DROP TEXT SEARCH DICTIONARY"]
        if expr.if_exists:
            parts.append("IF EXISTS")
        parts.append(self._format_text_search_dictionary_ref(expr.schema, expr.name))
        if expr.cascade:
            parts.append("CASCADE")
        elif expr.restrict:
            parts.append("RESTRICT")
        return " ".join(parts), ()
