# src/rhosocial/activerecord/backend/impl/postgres/expression/statements/ddl/collation.py
"""
PostgreSQL DDL expressions: COLLATION objects.

PostgreSQL Documentation:
- CREATE COLLATION: https://www.postgresql.org/docs/current/sql-createcollation.html
- ALTER COLLATION:  https://www.postgresql.org/docs/current/sql-altercollation.html
- DROP COLLATION:   https://www.postgresql.org/docs/current/sql-dropcollation.html

Version Requirements:
- CREATE/DROP COLLATION: PostgreSQL 9.6+ (all supported versions)
"""

from typing import Optional, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


__all__ = [
    "PostgresCreateCollationStatement",
    "PostgresDropCollationStatement",
    "PostgresAlterCollationStatement",
]


class PostgresCreateCollationStatement(BaseExpression):
    """PostgreSQL CREATE COLLATION statement expression.

    Defines a new collation object, typically from an OS locale.

    Attributes:
        name: Name of the collation.
        schema: Optional schema for the collation.
        locale: Optional ``LOCALE`` (provider-agnostic shorthand).
        lc_collate: Optional ``LC_COLLATE``.
        lc_ctype: Optional ``LC_CTYPE``.
        provider: Optional ``PROVIDER`` (e.g. ``libc`` or ``icu``).
        version: Optional ``VERSION``.
        if_not_exists: When True, add ``IF NOT EXISTS``.

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        schema: Optional[str] = None,
        locale: Optional[str] = None,
        lc_collate: Optional[str] = None,
        lc_ctype: Optional[str] = None,
        provider: Optional[str] = None,
        version: Optional[str] = None,
        if_not_exists: bool = False,
    ):
        super().__init__(dialect)
        self.name = name
        self.schema = schema
        self.locale = locale
        self.lc_collate = lc_collate
        self.lc_ctype = lc_ctype
        self.provider = provider
        self.version = version
        self.if_not_exists = if_not_exists

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_create_collation_statement"


class PostgresDropCollationStatement(BaseExpression):
    """PostgreSQL DROP COLLATION statement expression.

    Attributes:
        name: Name of the collation to drop.
        schema: Optional schema for the collation.
        if_exists: When True, add ``IF EXISTS``.
        cascade: When True, add ``CASCADE``.
        restrict: When True, add ``RESTRICT``. Mutually exclusive with
            ``cascade``.

    """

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
        """The dialect formatting method that renders this expression."""
        return "format_drop_collation_statement"


class PostgresAlterCollationStatement(BaseExpression):
    """PostgreSQL ALTER COLLATION statement expression.

    Exactly one action must be specified.

    Attributes:
        name: Name of the collation.
        schema: Optional schema for the collation.
        refresh_version: When True, emit ``REFRESH VERSION``.
        new_name: When set, emit ``RENAME TO <new_name>``.
        owner_to: When set, emit ``OWNER TO <owner_to>``.
        set_schema: When set, emit ``SET SCHEMA <set_schema>``.

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        schema: Optional[str] = None,
        *,
        refresh_version: bool = False,
        new_name: Optional[str] = None,
        owner_to: Optional[str] = None,
        set_schema: Optional[str] = None,
    ):
        super().__init__(dialect)
        self.name = name
        self.schema = schema
        self.refresh_version = refresh_version
        self.new_name = new_name
        self.owner_to = owner_to
        self.set_schema = set_schema

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_alter_collation_statement"