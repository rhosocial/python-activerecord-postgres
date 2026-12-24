# src/rhosocial/activerecord/backend/impl/postgres/expression/statements/ddl/extension.py
"""
PostgreSQL DDL expressions: Extension operations.

PostgreSQL Documentation:
- CREATE EXTENSION: https://www.postgresql.org/docs/current/sql-createextension.html
- DROP EXTENSION: https://www.postgresql.org/docs/current/sql-dropextension.html

Version Requirements:
- CREATE EXTENSION: PostgreSQL 9.1+
- DROP EXTENSION: PostgreSQL 9.1+
"""

from typing import Optional, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.statements.executable import DDLStatement

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


__all__ = [
    "PostgresCreateExtensionStatement",
    "PostgresDropExtensionStatement",
]


class PostgresCreateExtensionStatement(DDLStatement):
    """PostgreSQL CREATE EXTENSION statement expression.

    Installs a PostgreSQL extension into the database.

    Attributes:
        name: Name of the extension to create.
        schema: Schema to install extension into (default: public).
        version: Specific version to install.
        if_not_exists: Add IF NOT EXISTS clause.
        cascade: Cascade to dependent extensions.

    Example:
        >>> from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
        >>> dialect = PostgresDialect()
        >>> create_ext = PostgresCreateExtensionStatement(
        ...     dialect=dialect,
        ...     name="uuid-ossp",
        ... )
        >>> sql, params = create_ext.to_sql()
        >>> sql
        'CREATE EXTENSION IF NOT EXISTS "uuid-ossp"'

        >>> # With schema and version
        >>> create_ext = PostgresCreateExtensionStatement(
        ...     dialect=dialect,
        ...     name="postgis",
        ...     schema="public",
        ...     version="3.4.0",
        ...     if_not_exists=True,
        ... )

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        schema: Optional[str] = None,
        version: Optional[str] = None,
        if_not_exists: bool = True,
        cascade: bool = False,
    ):
        super().__init__(dialect)
        self.name = name
        self.schema = schema
        self.version = version
        self.if_not_exists = if_not_exists
        self.cascade = cascade

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this expression."""
        return "format_create_extension_statement"


class PostgresDropExtensionStatement(DDLStatement):
    """PostgreSQL DROP EXTENSION statement expression.

    Removes an extension from the database.

    Attributes:
        name: Name of the extension to drop.
        schema: Schema containing the extension.
        if_exists: Add IF EXISTS clause (prevent error if not exists).
        cascade: Drop dependent objects (CASCADE).
        restrict: Drop only if no dependent objects (RESTRICT).

    Example:
        >>> from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
        >>> dialect = PostgresDialect()
        >>> drop_ext = PostgresDropExtensionStatement(
        ...     dialect=dialect,
        ...     name="uuid-ossp",
        ...     if_exists=True,
        ...     cascade=True,
        ... )
        >>> sql, params = drop_ext.to_sql()
        >>> sql
        'DROP EXTENSION IF EXISTS "uuid-ossp" CASCADE'

    """

    def __init__(
        self,
        dialect: "SQLDialectBase",
        name: str,
        schema: Optional[str] = None,
        if_exists: bool = True,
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
        return "format_drop_extension_statement"
