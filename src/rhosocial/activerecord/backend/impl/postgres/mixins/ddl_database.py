# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl_database.py
"""PostgreSQL database DDL mixin."""
from __future__ import annotations

from typing import Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.objects import Database

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.statements import (
        AlterDatabaseAction,
        AlterDatabaseStatement,
        CreateDatabaseStatement,
        DropDatabaseStatement,
    )


class PostgresDatabaseMixin:
    """PostgreSQL database DDL support.

    PostgreSQL has rich database support including OWNER, ENCODING,
    TABLESPACE, TEMPLATE, CONNECTION LIMIT, and WITH (FORCE) drop.
    """

    #: This module aggregates independent members; it answers no single question.
    __capability_kind__ = "container"

    def supports_database(self) -> bool:
        return True

    def supports_create_database(self) -> bool:
        return True

    def supports_drop_database(self) -> bool:
        return True

    def supports_alter_database(self) -> bool:
        return True

    # One-check validator mirroring core's AlterDatabaseMixin: returns True or
    # raises the same UnsupportedFeatureError as core.

    def validate_alter_database_supported(self, expr: "AlterDatabaseStatement") -> bool:
        """One check: ALTER DATABASE is supported. Returns True or raises."""
        if not self.supports_alter_database():
            raise UnsupportedFeatureError(
                self.name, "ALTER DATABASE",
                f"{self.name} does not support ALTER DATABASE."
            )
        return True

    def supports_database_if_not_exists(self) -> bool:
        """PostgreSQL has no ``CREATE DATABASE IF NOT EXISTS`` clause.

        The ``CREATE DATABASE`` synopsis has no such qualifier in the
        PostgreSQL 13 documentation, where the probe used to claim it, nor in
        the current documentation. ``CREATE DATABASE`` is not idempotent.
        """
        return False

    def supports_database_if_exists(self) -> bool:
        """``DROP DATABASE IF EXISTS`` is supported on every supported version.

        The synopsis is ``DROP DATABASE [ IF EXISTS ] name`` in the
        PostgreSQL 9.6 documentation (this backend's baseline) and in the
        current documentation. The earlier ``13+`` floor was wrong and made
        every supported server below 13 drop the qualifier silently.
        """
        return True

    def supports_database_owner(self) -> bool:
        """PostgreSQL supports OWNER TO."""
        return True

    def supports_database_encoding(self) -> bool:
        """PostgreSQL supports ENCODING (immutable after creation)."""
        return True

    def supports_database_collation(self) -> bool:
        """PostgreSQL supports LC_COLLATE."""
        return True

    def supports_database_template(self) -> bool:
        """PostgreSQL supports TEMPLATE."""
        return True

    def supports_database_tablespace(self) -> bool:
        """PostgreSQL supports TABLESPACE."""
        return True

    def supports_database_connection_limit(self) -> bool:
        """PostgreSQL supports CONNECTION LIMIT."""
        return True

    def supports_database_force_drop(self) -> bool:
        """``DROP DATABASE ... WITH (FORCE)`` arrived in PostgreSQL 13.

        The PostgreSQL 9.6 synopsis is ``DROP DATABASE [ IF EXISTS ] name``;
        the ``[ [ WITH ] ( option [, ...] ) ]`` tail with ``FORCE`` appears
        from 13 on. Versions 9.6 through 12 are supported by this backend and
        do not have it, so this answer must be version-gated rather than
        unconditional.
        """
        return self.version_at_least((13, 0, 0))

    def format_create_database_statement(
        self, expr: CreateDatabaseStatement
    ) -> Tuple[str, tuple]:
        """Format ``CREATE DATABASE``, with the PostgreSQL-only options.

        Overrides core's version to add ENCODING / LC_COLLATE / TEMPLATE /
        OWNER / CONNECTION LIMIT / TABLESPACE. Overriding means overriding the
        kind check too: this body is the one that runs, so the check core's body
        carries is not reached. Without it, a statement handed a ``Table`` formats
        ``CREATE DATABASE users`` -- well-formed, and naming a table.

        Raises:
            TypeError: ``expr.database`` is not a :class:`Database`.
            UnsupportedFeatureError: ``expr.if_not_exists`` is set. PostgreSQL
                has no ``CREATE DATABASE IF NOT EXISTS`` clause, so the
                qualifier is refused by name rather than silently dropped.
        """
        if not isinstance(expr.database, Database):
            raise TypeError(
                f"CreateDatabaseStatement.database must be a Database, "
                f"got {type(expr.database).__name__}"
            )
        if expr.if_not_exists:
            raise UnsupportedFeatureError(
                self.name,
                "CREATE DATABASE IF NOT EXISTS",
                f"{self.name} has no CREATE DATABASE IF NOT EXISTS clause.",
            )
        parts = ["CREATE DATABASE"]
        parts.append(expr.database.to_sql()[0])
        if expr.encoding:
            parts.append(f"ENCODING = '{expr.encoding}'")
        if expr.collation:
            parts.append(f"LC_COLLATE = '{expr.collation}'")
        if expr.template:
            parts.append(f"TEMPLATE = {self.format_identifier(expr.template)}")
        if expr.owner:
            parts.append(f"OWNER = {self.format_identifier(expr.owner)}")
        if expr.connection_limit is not None:
            parts.append(f"CONNECTION LIMIT = {expr.connection_limit}")
        if expr.tablespace:
            parts.append(f"TABLESPACE = {self.format_identifier(expr.tablespace)}")
        return " ".join(parts), ()

    def format_drop_database_statement(
        self, expr: DropDatabaseStatement
    ) -> Tuple[str, tuple]:
        """Format ``DROP DATABASE``, with the PostgreSQL-only options.

        Raises:
            TypeError: ``expr.database`` is not a :class:`Database`.
            UnsupportedFeatureError: ``expr.if_exists`` is set and the probe
                says the dialect has no ``DROP DATABASE IF EXISTS`` clause;
                or ``expr.force`` is set on a version below 13, which has no
                ``WITH (FORCE)`` tail.
        """
        if not isinstance(expr.database, Database):
            raise TypeError(
                f"DropDatabaseStatement.database must be a Database, "
                f"got {type(expr.database).__name__}"
            )
        parts = ["DROP DATABASE"]
        if expr.if_exists:
            if not self.supports_database_if_exists():
                raise UnsupportedFeatureError(
                    self.name,
                    "DROP DATABASE IF EXISTS",
                    f"{self.name} does not support DROP DATABASE IF EXISTS.",
                )
            parts.append("IF EXISTS")
        parts.append(expr.database.to_sql()[0])
        if expr.force:
            if not self.supports_database_force_drop():
                raise UnsupportedFeatureError(
                    self.name,
                    "DROP DATABASE WITH (FORCE)",
                    f"{self.name} has no WITH (FORCE) tail before PostgreSQL 13.",
                )
            parts.append("WITH (FORCE)")
        return " ".join(parts), ()

    def format_alter_database_statement(
        self, expr: AlterDatabaseStatement
    ) -> Tuple[str, tuple]:
        """Format ``ALTER DATABASE``.

        PostgreSQL has two actions core's vocabulary does not name:
        ``CONNECTION LIMIT`` and ``SET TABLESPACE``. They are recognised by the
        word the caller passes, because there is no member to compare against --
        the override used to compare against ``AlterDatabaseAction.CONNECTION_LIMIT``
        and ``.TABLESPACE``, neither of which core declares, so every ALTER
        DATABASE that was not a rename or an owner change died with
        ``AttributeError`` before formatting anything.

        Everything else is core's: RENAME TO, OWNER TO, SET, UNSET, CHARACTER
        SET, COLLATION, SWAP WITH and the replication/failover switches all have
        members and a formatter, and PostgreSQL spells them the standard way.

        Raises:
            TypeError: ``expr.database`` is not a :class:`Database`.
            UnsupportedFeatureError: the action is one neither core nor this
                backend knows how to spell. Formatting ``ALTER DATABASE db`` with
                nothing after it would be a statement the server rejects while
                looking like success.
        """
        if not isinstance(expr.database, Database):
            raise TypeError(
                f"AlterDatabaseStatement.database must be a Database, "
                f"got {type(expr.database).__name__}"
            )
        action = str(expr.action)
        if action == "CONNECTION LIMIT":
            return (
                f"ALTER DATABASE {expr.database.to_sql()[0]} "
                f"CONNECTION LIMIT = {expr.target}",
                (),
            )
        if action == "SET TABLESPACE":
            return (
                f"ALTER DATABASE {expr.database.to_sql()[0]} "
                f"SET TABLESPACE {self.format_identifier(expr.target)}",
                (),
            )
        from rhosocial.activerecord.backend.expression.statements import (
            AlterDatabaseAction,
        )

        resolved: AlterDatabaseAction
        try:
            resolved = AlterDatabaseAction(action)
        except ValueError:
            resolved = self._resolve_alter_database_member(action)
        if resolved is not expr.action:
            expr = type(expr)(
                expr.dialect,
                expr.database,
                resolved,
                expr.target,
                expr.properties,
                expr.if_exists,
            )
        # Named explicitly rather than through ``super()``: the next class in
        # this dialect's MRO is the ``AlterDatabaseSupport`` protocol, whose
        # ``...`` body would answer ``None`` and turn a real format into
        # ``ProtocolNotImplementedError``.
        from rhosocial.activerecord.backend.dialect.mixins.ddl_database import (
            DatabaseMixin,
        )

        return DatabaseMixin.format_alter_database_statement(self, expr)

    def _resolve_alter_database_member(self, action: str) -> "AlterDatabaseAction":
        """The core member that *action* names by one of its exact spellings.

        A read artifact carries the word, not the member, and the XML codec
        writes the member's *name* with its class in front
        (``AlterDatabaseAction.OWNER_TO``). Each member therefore has three
        spellings -- its value, its name, and the class-qualified name -- and
        the comparison is against those whole words and nothing else: which
        member a word means is never read out of its punctuation.

        Raises:
            UnsupportedFeatureError: *action* is none of the enumerated
                spellings.
        """
        from rhosocial.activerecord.backend.expression.statements import (
            AlterDatabaseAction,
        )

        for member in AlterDatabaseAction:
            spellings = (
                str(member),
                member.name,
                f"{type(member).__name__}.{member.name}",
            )
            if action in spellings:
                return member
        raise UnsupportedFeatureError(
            self.name,
            f"ALTER DATABASE action {action!r}",
            "this action is neither a core ALTER DATABASE action nor one "
            "of PostgreSQL's CONNECTION LIMIT / SET TABLESPACE",
        )


__all__ = ['PostgresDatabaseMixin']
