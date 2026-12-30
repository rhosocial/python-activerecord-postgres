# src/rhosocial/activerecord/backend/impl/postgres/protocols/materialized_view.py
"""PostgreSQL materialized view protocol definitions.

This module defines protocols for PostgreSQL-specific materialized view features
that extend beyond the SQL standard.
"""

from typing import Protocol, runtime_checkable, Tuple, TYPE_CHECKING

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.statements import (
        CreateMaterializedViewStatement,
        DropMaterializedViewStatement,
        RefreshMaterializedViewStatement,
    )
    from ..expression.statements.ddl import PostgresMaterializedViewAlterAction
    from ..expression.statements.ddl import (
        PostgresAlterMaterializedViewStatement,
        PostgresRefreshMaterializedViewStatement,
    )


@runtime_checkable
class PostgresMaterializedViewSupport(Protocol):
    """PostgreSQL materialized view extended features protocol.

    PostgreSQL's materialized view support extends beyond SQL standard, including:
    - CONCURRENTLY refresh (requires unique index)
    - IF NOT EXISTS on CREATE
    - TABLESPACE storage
    - WITH (storage_options) storage parameters
    - ALTER MATERIALIZED VIEW actions

    Version requirements:
    - Basic materialized view: PostgreSQL 9.3+
    - CONCURRENTLY refresh / IF NOT EXISTS: PostgreSQL 9.4+
    - TABLESPACE: PostgreSQL 9.3+

    Note: These features don't require additional plugins, they're part of
    PostgreSQL official distribution.

    Documentation: https://www.postgresql.org/docs/current/sql-creatematerializedview.html
    """

    def supports_materialized_view_bind_parameters(self) -> bool:
        """Whether this statement's body may carry bind parameters.

        Defaults to ``False``: a DDL statement carries no bind parameters
        unless the dialect says it can, so a dialect that does not answer
        refuses rather than emitting a statement the engine may reject. A
        dialect whose engine accepts them returns ``True``.
        """
        ...  # pragma: no cover

    def supports_materialized_view_introspection(self) -> bool:
        """Whether materialized views can be read back from ``pg_matviews``.

        The ``introspect materialized-views`` family, declared beside the
        statements that render the REFRESH path.
        """
        ...  # pragma: no cover

    def supports_materialized_view(self) -> bool:
        """Whether materialized views are supported (PostgreSQL 9.3+)."""
        ...

    def supports_refresh_materialized_view(self) -> bool:
        """Whether REFRESH MATERIALIZED VIEW is supported (PostgreSQL 9.3+)."""
        ...

    def supports_materialized_view_concurrent_refresh(self) -> bool:
        """Whether CONCURRENTLY refresh for materialized views is supported.

        PostgreSQL 9.4+ supports the CONCURRENTLY option.
        When using CONCURRENTLY, the materialized view must have at least one UNIQUE index.
        """
        ...

    def supports_materialized_view_if_not_exists(self) -> bool:
        """Whether CREATE MATERIALIZED VIEW IF NOT EXISTS is supported (PG 9.4+)."""
        ...

    def supports_materialized_view_tablespace(self) -> bool:
        """Whether TABLESPACE can be specified for materialized views (PG 9.3+)."""
        ...

    def supports_materialized_view_storage_options(self) -> bool:
        """Whether WITH (storage_parameter) is supported for materialized views (PG 9.3+)."""
        ...

    def supports_alter_materialized_view(self) -> bool:
        """Whether ALTER MATERIALIZED VIEW is supported (PG 9.3+)."""
        ...

    def supports_materialized_view_restrict(self) -> bool:
        """Whether ``DROP MATERIALIZED VIEW ... RESTRICT`` can be expressed.

        PostgreSQL accepts the token in the drop synopsis; it is the default
        behavior but is legal to spell.
        """
        ...

    def supports_with_data_clause(self) -> bool:
        """Whether the ``WITH [NO] DATA`` population clause can be used.

        Shared by ``CREATE TABLE ... AS``, ``CREATE MATERIALIZED VIEW`` and
        ``REFRESH MATERIALIZED VIEW``; PostgreSQL accepts every form on all
        versions this backend supports (measured on 9.6 through 19beta4).
        """
        ...

    def format_create_materialized_view_statement(self, expr: "CreateMaterializedViewStatement") -> Tuple[str, tuple]:
        """Format CREATE MATERIALIZED VIEW statement for PostgreSQL.

        Supports column aliases, schema qualification, IF NOT EXISTS,
        WITH (storage_options), TABLESPACE, and WITH DATA / WITH NO DATA.

        Args:
            expr: CreateMaterializedViewStatement instance

        Returns:
            Tuple of (SQL statement, parameters tuple)
        """
        ...

    def format_drop_materialized_view_statement(self, expr: "DropMaterializedViewStatement") -> Tuple[str, tuple]:
        """Format DROP MATERIALIZED VIEW statement for PostgreSQL.

        Supports schema qualification, IF EXISTS and CASCADE.

        Args:
            expr: DropMaterializedViewStatement instance

        Returns:
            Tuple of (SQL statement, parameters tuple)
        """
        ...

    def format_refresh_materialized_view_statement(self, expr: "RefreshMaterializedViewStatement") -> Tuple[str, tuple]:
        """Format REFRESH MATERIALIZED VIEW statement, gating CONCURRENTLY on PG 9.4+.

        Args:
            expr: RefreshMaterializedViewStatement instance

        Returns:
            Tuple of (SQL statement, parameters tuple)
        """
        ...

    def format_refresh_materialized_view_pg_statement(
        self, expr: "PostgresRefreshMaterializedViewStatement"
    ) -> Tuple[str, tuple]:
        """Format REFRESH MATERIALIZED VIEW statement with PG-specific options.

        Args:
            expr: PostgresRefreshMaterializedViewStatement containing all options

        Returns:
            Tuple of (SQL statement, parameters tuple)
        """
        ...

    def format_alter_materialized_view_statement(
        self, expr: "PostgresAlterMaterializedViewStatement"
    ) -> Tuple[str, tuple]:
        """Format ALTER MATERIALIZED VIEW statement.

        Supports RENAME TO, SET SCHEMA, SET (), RESET () and OWNER TO actions;
        one action per statement.

        Args:
            expr: PostgresAlterMaterializedViewStatement with the action to apply

        Returns:
            Tuple of (SQL statement, parameters tuple)
        """
        ...

    def format_postgres_materialized_view_alter_action(
        self, expr: "PostgresMaterializedViewAlterAction"
    ) -> Tuple[str, tuple]:
        """Render one ALTER MATERIALIZED VIEW action body.

        Storage parameter names must come from
        :class:`~....storage_parameters.PostgresStorageParameter`.

        Args:
            expr: A ``PostgresMaterializedViewAlterAction`` subclass instance.

        Returns:
            A ``(sql, params)`` tuple whose ``sql`` is the action body without the
            leading ``ALTER MATERIALIZED VIEW <name>``. Each action class names
            this method as its ``format_method``, so the return value is what
            ``to_sql()`` hands back -- it is a tuple even though the SQL is a
            fragment.
        """
        ...
