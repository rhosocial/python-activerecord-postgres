# src/rhosocial/activerecord/backend/impl/postgres/expression/statements/ddl/text_search.py
"""
PostgreSQL DDL expressions: TEXT SEARCH objects.

PostgreSQL Documentation:
- CREATE TEXT SEARCH DICTIONARY: https://www.postgresql.org/docs/current/sql-createtsdictionary.html
- ALTER TEXT SEARCH DICTIONARY:  https://www.postgresql.org/docs/current/sql-altertsdictionary.html
- DROP TEXT SEARCH DICTIONARY:   https://www.postgresql.org/docs/current/sql-droptsdictionary.html

Version Requirements:
- CREATE/ALTER/DROP TEXT SEARCH DICTIONARY: PostgreSQL 9.6+ (all supported versions)
"""

from typing import Mapping, Optional, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


__all__ = [
    "PostgresCreateTextSearchDictionaryStatement",
    "PostgresAlterTextSearchDictionaryStatement",
    "PostgresDropTextSearchDictionaryStatement",
]


class PostgresCreateTextSearchDictionaryStatement(BaseExpression):
    """PostgreSQL CREATE TEXT SEARCH DICTIONARY statement expression."""

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        template: str,
        schema: Optional[str] = None,
        options: Optional[Mapping[str, object]] = None,
    ):
        super().__init__(dialect)
        self.name = name
        self.template = template
        self.template_parts = tuple(template.split("."))
        self.schema = schema
        self.options = dict(options) if options is not None else None

    @property
    def format_method(self) -> str:
        return "format_create_text_search_dictionary_statement"


class PostgresAlterTextSearchDictionaryStatement(BaseExpression):
    """PostgreSQL ALTER TEXT SEARCH DICTIONARY statement expression."""

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        schema: Optional[str] = None,
        *,
        options: Optional[Mapping[str, object]] = None,
        new_name: Optional[str] = None,
        owner_to: Optional[str] = None,
        set_schema: Optional[str] = None,
    ):
        super().__init__(dialect)
        self.name = name
        self.schema = schema
        self.options = dict(options) if options is not None else None
        self.new_name = new_name
        self.owner_to = owner_to
        self.set_schema = set_schema

    @property
    def format_method(self) -> str:
        return "format_alter_text_search_dictionary_statement"


class PostgresDropTextSearchDictionaryStatement(BaseExpression):
    """PostgreSQL DROP TEXT SEARCH DICTIONARY statement expression."""

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        schema: Optional[str] = None,
        if_exists: bool = False,
        cascade: bool = False,
        restrict: bool = False,
    ):
        super().__init__(dialect)
        self.name = name
        self.schema = schema
        self.if_exists = if_exists
        self.cascade = cascade
        self.restrict = restrict

    @property
    def format_method(self) -> str:
        return "format_drop_text_search_dictionary_statement"
