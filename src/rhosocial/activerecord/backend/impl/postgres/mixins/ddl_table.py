# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl_table.py
from typing import TYPE_CHECKING, Any, Dict, List, Tuple

from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    ColumnDefinition,
    CreateTableOptions,
)
from rhosocial.activerecord.backend.expression.types import (
    BigIntType,
    IntegerType,
    SmallIntType,
)

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.statements import CreateTableStatement, CreateTableLikeStatement

#: An auto-increment column is a SERIAL pseudo-type, not a clause.
#:
#: PostgreSQL spells "the database assigns this integer" as a *type* whose
#: backing sequence does the work. SERIAL has existed far longer than the
#: SQL-standard identity clause, and its observable behaviour -- an omitted
#: value is supplied and returned -- is what the declaration asks for, so it
#: is the one spelling this dialect uses. The mapping covers exactly the three
#: integer widths SERIAL has; anything else is refused rather than approximated.
SERIAL_TYPES: Dict[type, str] = {
    SmallIntType: "SMALLSERIAL",
    IntegerType: "SERIAL",
    BigIntType: "BIGSERIAL",
}


def _is_column_type_sql(text: str) -> bool:
    """Return whether ``text`` may be interpolated as a column type.

    The accepted alphabet is the one a ``to_sql()`` type spelling uses: ASCII
    letters and digits, underscore, whitespace, parentheses, comma and
    square brackets. Anything else would let a type spelling change the
    statement's shape, so it is refused rather than escaped.
    """
    if not text:
        return False
    return all(
        (char.isascii() and char.isalnum()) or char == "_" or char.isspace() or char in "(),[]"
        for char in text
    )


class PostgresTableMixin:
    """PostgreSQL table extended features implementation."""

    #: This module aggregates independent members; it answers no single question.
    __capability_kind__ = "container"

    def _serial_type_sql(self, data_type: Any) -> str:
        """The SERIAL pseudo-type for an auto-increment integer column.

        Refuses a column outside the three widths SERIAL has rather than
        approximating one: an auto-increment text column has no PostgreSQL
        spelling, and silently choosing a type would decide for the caller.
        """
        for core_type, spelling in SERIAL_TYPES.items():
            if isinstance(data_type, core_type):
                return spelling
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        raise UnsupportedFeatureError(
            self.name,
            "AUTO_INCREMENT column",
            "SERIAL covers smallint, integer and bigint; "
            f"{type(data_type).__name__} is none of them",
        )

    def supports_if_not_exists_table(self) -> bool:
        """``CREATE TABLE IF NOT EXISTS`` arrived in PostgreSQL 9.1.

        Every supported version has it: the baseline is 9.6, and 9.0 is below
        it. The answer therefore does not depend on the version -- gating it
        here made a dialect that had not bound its server version yet refuse a
        clause its eventual server accepts, and offline plan formatting cannot
        bind a version by definition.
        """
        return True

    def supports_if_exists_table(self) -> bool:
        """DROP TABLE IF EXISTS is supported in all versions."""
        return True

    def supports_temporary_table(self) -> bool:
        """TEMPORARY tables are supported in all versions."""
        return True

    def supports_create_table_as_bind_parameters(self) -> bool:
        """PostgreSQL accepts bind parameters in a CTAS body.

        Measured on 19beta4: ``CREATE TABLE t AS SELECT $1 FROM s`` is
        accepted and the table is created. The body is executed once, so a
        bound value is meaningful there -- unlike a view's or a materialized
        view's body, which is stored and run again later.
        """
        return True

    def supports_unlogged_table(self) -> bool:
        """CREATE UNLOGGED TABLE is supported since PostgreSQL 9.5.

        UNLOGGED tables write no WAL; they are faster for staging data but are
        not crash-safe and are truncated on crash recovery. PostgreSQL 14 added
        the ``UNLOGGED`` / ``LOGGED`` table as a distribution. The bare
        ``UNLOGGED`` qualifier on CREATE TABLE exists since 9.5, matching the
        §0 baseline.
        """
        return self.version_at_least((9, 5, 0))

    def supports_table_inheritance(self) -> bool:
        """PostgreSQL supports table inheritance."""
        return True

    def supports_table_tablespace(self) -> bool:
        """TABLESPACE specification is supported in all versions."""
        return True

    def supports_alter_column_default(self) -> bool:
        """PostgreSQL supports ALTER COLUMN SET/DROP DEFAULT."""
        return True

    def supports_alter_column_nullability(self) -> bool:
        """PostgreSQL supports ALTER COLUMN SET/DROP NOT NULL."""
        return True

    def supports_create_table_like(self) -> bool:
        """PostgreSQL supports CREATE TABLE (LIKE ...) with INCLUDING/EXCLUDING options."""
        return True

    def format_create_table_options(self, expr: "CreateTableOptions") -> Tuple[str, tuple]:
        """Format the CREATE header modifiers for PostgreSQL.

        Accepts both the generic ``CreateTableOptions`` (formats ``OR REPLACE``)
        and the PostgreSQL ``PostgresCreateTableOptions`` (adds ``UNLOGGED``).
        """
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )
        from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.table_options import (
            PostgresCreateTableOptions,
        )

        base_sql, params = super().format_create_table_options(expr)
        parts = [base_sql] if base_sql else []
        if isinstance(expr, PostgresCreateTableOptions) and expr.unlogged:
            if not self.supports_unlogged_table():
                raise UnsupportedFeatureError(self.name, "CREATE UNLOGGED TABLE")
            parts.append("UNLOGGED")
        return " ".join(parts), params

    def format_create_table_statement(self, expr: "CreateTableStatement") -> Tuple[str, tuple]:
        """Format CREATE TABLE for PostgreSQL.

        Handles PostgreSQL-specific CREATE TABLE behavior:
        * Declarative partitioning validation for ``partition`` expressions.

        ``UNLOGGED`` is carried by :class:`CreateTableOptions` (``unlogged=True``)
        and formatted by the generic core formatter, gated on
        :meth:`supports_unlogged_table`.

        Partition validation follows PostgreSQL declarative partitioning rules:
        - RANGE and LIST require PostgreSQL 10+.
        - HASH requires PostgreSQL 11+.
        - MySQL-specific methods (KEY, RANGE COLUMNS) are rejected.
        """
        if expr.partition is not None:
            # Validate through the PartitionClause -> format_partition_clause chain.
            expr.partition.to_sql()

        from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.table_options import (
            PostgresCreateTableOptions,
        )

        if (
            isinstance(expr.table_options, PostgresCreateTableOptions)
            and expr.table_options.unlogged
            and expr.temporary
        ):
            from rhosocial.activerecord.backend.dialect.exceptions import (
                UnsupportedFeatureError,
            )

            raise UnsupportedFeatureError(
                self.name,
                "CREATE UNLOGGED TEMPORARY TABLE",
                suggestion="UNLOGGED and TEMPORARY are mutually exclusive in PostgreSQL",
            )

        # Delegate to base implementation (TableMixin)
        return super().format_create_table_statement(expr)

    def format_create_table_like_statement(self, expr: "CreateTableLikeStatement") -> Tuple[str, tuple]:
        """Format CREATE TABLE (LIKE ...) for PostgreSQL.

        PostgreSQL uses a column-list clause rather than the generic
        ``LIKE <source>`` form::

            CREATE [TEMPORARY] TABLE [IF NOT EXISTS] <target>
                (LIKE <source> [INCLUDING <feature>]... [EXCLUDING <feature>]...)

        ``expr.like_options`` accepts:

        * ``dict`` with ``"including"`` / ``"excluding"`` lists;
        * ``list`` of feature strings (treated as ``INCLUDING``);
        * ``list`` of ``(action, feature)`` tuples (``ACTION FEATURE``).

        Raises:
            TypeError: ``expr.table`` is not a :class:`Table`, or
                ``expr.like_table`` is not a :class:`Table`. Two ``Table`` slots
                that read alike are exactly where a wrong kind hides: both would
                format their own name and the statement would still be
                well-formed.
        """
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not isinstance(expr.table, Table):
            raise TypeError(
                f"CreateTableLikeStatement.table must be a Table, "
                f"got {type(expr.table).__name__}"
            )
        if not isinstance(expr.like_table, Table):
            raise TypeError(
                f"CreateTableLikeStatement.like_table must be a Table, "
                f"got {type(expr.like_table).__name__}"
            )
        if not self.supports_create_table_like():
            raise UnsupportedFeatureError(self.name, "CREATE TABLE ... (LIKE ...)")

        parts = ["CREATE"]
        if expr.temporary:
            parts.append("TEMPORARY")
        parts.append("TABLE")
        if expr.if_not_exists:
            parts.append("IF NOT EXISTS")

        table_sql, table_params = expr.table.to_sql()
        parts.append(table_sql)

        source_sql, source_params = expr.like_table.to_sql()

        like_parts = [f"LIKE {source_sql}"]

        like_options = expr.like_options or []
        if isinstance(like_options, dict):
            including = like_options.get("including", [])
            excluding = like_options.get("excluding", [])
            for option in including:
                like_parts.append(f"INCLUDING {option.upper()}")
            for option in excluding:
                like_parts.append(f"EXCLUDING {option.upper()}")
        elif isinstance(like_options, list):
            for option in like_options:
                if isinstance(option, tuple):
                    action, feature = option
                    like_parts.append(f"{action.upper()} {feature.upper()}")
                else:
                    like_parts.append(f"INCLUDING {option.upper()}")

        parts.append(f"({' '.join(like_parts)})")

        return " ".join(parts), tuple(table_params) + tuple(source_params)

    def format_column_definition(self, expr: "ColumnDefinition") -> Tuple[str, tuple]:
        """Format a single column definition with PostgreSQL-specific syntax.

        Accepts both the generic ``ColumnDefinition`` and the PostgreSQL
        ``PostgresColumnDefinition``; the latter's PostgreSQL-only attributes
        (``compression`` / ``storage`` / ``statistics``) are formatted here.
        """
        from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.column import (
            PostgresColumnDefinition,
        )

        all_params: List[Any] = []
        type_sql, _ = expr.data_type.to_sql()
        if not _is_column_type_sql(type_sql):
            raise ValueError(
                f"Invalid data type '{type_sql}': "
                "must contain only alphanumeric characters, underscores, spaces, "
                "parentheses, commas, and brackets."
            )
        col_sql = f"{self.format_identifier(expr.name)} {type_sql}"

        attr_sql, attr_params = self.format_column_attributes(expr)
        col_sql += attr_sql
        all_params.extend(attr_params)
        for constraint in expr.constraints:
            suffix, params = self.format_column_constraint(constraint)
            col_sql += suffix
            all_params.extend(params)
        if expr.comment is not None:
            # PostgreSQL has no inline COMMENT syntax (the de-facto
            # vendor form is the standalone COMMENT ON statement); a comment
            # on a column definition is never silently dropped.
            from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

            raise UnsupportedFeatureError(
                self.name,
                "COLUMN COMMENT",
                "PostgreSQL has no inline column comment; use a standalone "
                "COMMENT ON COLUMN statement.",
            )
        if expr.generated_expression is not None:
            gen_sql, gen_params = expr.generated_expression.to_sql()
            col_sql += gen_sql
            all_params.extend(gen_params)
        if isinstance(expr, PostgresColumnDefinition):
            if expr.compression:
                col_sql += f" COMPRESSION {expr.compression}"
            if expr.storage is not None:
                col_sql += f" STORAGE {expr.storage}"
            if expr.statistics is not None:
                col_sql += f" STATISTICS {expr.statistics}"
        return col_sql, tuple(all_params)
