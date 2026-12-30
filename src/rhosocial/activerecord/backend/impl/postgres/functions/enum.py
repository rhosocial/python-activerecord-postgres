# src/rhosocial/activerecord/backend/impl/postgres/functions/enum.py
"""
PostgreSQL Enum Functions and Operators.

This module provides SQL expression generators for PostgreSQL enum
functions and comparison operators. All functions return Expression
objects that integrate with the Expression/Dialect architecture.

PostgreSQL Documentation: https://www.postgresql.org/docs/current/functions-enum.html

Supported functions:
- enum_range(enum_type): Returns all values of the enum type
- enum_range(enum_value): Returns range of values up to the given value
- enum_range(start, end): Returns range of values between two enum values
- enum_first(enum_type_or_value): Returns the first value of the enum
- enum_last(enum_type_or_value): Returns the last value of the enum

Supported comparison operators:
- enum_lt(e1, e2): Less than (<)
- enum_le(e1, e2): Less than or equal (<=)
- enum_gt(e1, e2): Greater than (>)
- enum_ge(e1, e2): Greater than or equal (>=)
"""

from typing import Optional, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.functions import CastExpression
from rhosocial.activerecord.backend.expression.functions import FunctionCall
from rhosocial.activerecord.backend.expression.value_types import Parameter
from rhosocial.activerecord.backend.expression.bases import BaseExpression
from rhosocial.activerecord.backend.expression.operators import BinaryExpression
from rhosocial.activerecord.backend.impl.postgres.expression.types import (
    PostgresRegTypeType,
)

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase


# ============== Functions ==============


def enum_range(
    dialect: "SQLDialectBase",
    enum_type: Optional[str] = None,
    enum_value: Optional[str] = None,
    start_value: Optional[str] = None,
    end_value: Optional[str] = None,
) -> FunctionCall:
    """Generate SQL expression for PostgreSQL enum_range function.

    Supports three calling conventions:
    1. enum_range(enum_type) - Returns all values of the enum type,
       with the type cast to regtype.
    2. enum_range(enum_value) - Returns range of values up to the
       given enum value.
    3. enum_range(start_value, end_value) - Returns range of values
       between two enum values.

    Args:
        dialect: The SQL dialect instance
        enum_type: Enum type name (generates enum_type::regtype cast)
        enum_value: Enum value (generates enum_range(enum_value))
        start_value: Start value when using two-argument form
        end_value: End value when using two-argument form

    Returns:
        FunctionCall expression for enum_range

    Examples:
        >>> func = enum_range(dialect, enum_type='status')
        >>> func.to_sql()
        ("enum_range(CAST(%s AS regtype))", ('status',))

        >>> func = enum_range(dialect, enum_value='pending')
        >>> func.to_sql()
        ('enum_range(%s)', ('pending',))

        >>> func = enum_range(dialect, start_value='pending', end_value='ready')
        >>> func.to_sql()
        ('enum_range(%s, %s)', ('pending', 'ready'))
    """
    if start_value is not None and end_value is not None:
        start_expr = start_value if isinstance(start_value, BaseExpression) \
            else Parameter(dialect, start_value)
        end_expr = end_value if isinstance(end_value, BaseExpression) \
            else Parameter(dialect, end_value)
        return FunctionCall(dialect, "enum_range", start_expr, end_expr)
    if enum_type is not None:
        type_expr = enum_type if isinstance(enum_type, BaseExpression) \
            else Parameter(dialect, enum_type)
        return FunctionCall(
            dialect, "enum_range",
            CastExpression(dialect, type_expr, PostgresRegTypeType(dialect)),
        )
    if enum_value is not None:
        value_expr = enum_value if isinstance(enum_value, BaseExpression) \
            else Parameter(dialect, enum_value)
        return FunctionCall(dialect, "enum_range", value_expr)
    raise ValueError("Must provide enum_type, enum_value, or both start_value and end_value")


def enum_first(
    dialect: "SQLDialectBase",
    enum_type_or_value: str,
) -> FunctionCall:
    """Generate SQL expression for PostgreSQL enum_first function.

    Returns the first value of the enum type. The argument is
    cast to regtype.

    Args:
        dialect: The SQL dialect instance
        enum_type_or_value: Enum type name or an enum value

    Returns:
        FunctionCall expression for enum_first

    Examples:
        >>> func = enum_first(dialect, 'status')
        >>> func.to_sql()
        ("enum_first(CAST(%s AS regtype))", ('status',))
    """
    type_expr = enum_type_or_value if isinstance(enum_type_or_value, BaseExpression) \
        else Parameter(dialect, enum_type_or_value)
    return FunctionCall(
        dialect, "enum_first",
        CastExpression(dialect, type_expr, PostgresRegTypeType(dialect)),
    )


def enum_last(
    dialect: "SQLDialectBase",
    enum_type_or_value: str,
) -> FunctionCall:
    """Generate SQL expression for PostgreSQL enum_last function.

    Returns the last value of the enum type. The argument is
    cast to regtype.

    Args:
        dialect: The SQL dialect instance
        enum_type_or_value: Enum type name or an enum value

    Returns:
        FunctionCall expression for enum_last

    Examples:
        >>> func = enum_last(dialect, 'status')
        >>> func.to_sql()
        ("enum_last(CAST(%s AS regtype))", ('status',))
    """
    type_expr = enum_type_or_value if isinstance(enum_type_or_value, BaseExpression) \
        else Parameter(dialect, enum_type_or_value)
    return FunctionCall(
        dialect, "enum_last",
        CastExpression(dialect, type_expr, PostgresRegTypeType(dialect)),
    )


# ============== Comparison Operators ==============


def enum_lt(
    dialect: "SQLDialectBase",
    e1: BaseExpression,
    e2: BaseExpression,
) -> BinaryExpression:
    """Generate SQL expression for enum less-than comparison.

    Args:
        dialect: The SQL dialect instance
        e1: First enum value
        e2: Second enum value

    Returns:
        BinaryExpression for e1 < e2

    Examples:
        >>> expr = enum_lt(dialect, 'pending', 'active')
        >>> expr.to_sql()
        ('%s < %s', ('pending', 'active'))
    """
    left = e1 if isinstance(e1, BaseExpression) else Parameter(dialect, e1)
    right = e2 if isinstance(e2, BaseExpression) else Parameter(dialect, e2)
    return BinaryExpression(dialect, "<", left, right)


def enum_le(
    dialect: "SQLDialectBase",
    e1: BaseExpression,
    e2: BaseExpression,
) -> BinaryExpression:
    """Generate SQL expression for enum less-than-or-equal comparison.

    Args:
        dialect: The SQL dialect instance
        e1: First enum value
        e2: Second enum value

    Returns:
        BinaryExpression for e1 <= e2

    Examples:
        >>> expr = enum_le(dialect, 'pending', 'active')
        >>> expr.to_sql()
        ('%s <= %s', ('pending', 'active'))
    """
    left = e1 if isinstance(e1, BaseExpression) else Parameter(dialect, e1)
    right = e2 if isinstance(e2, BaseExpression) else Parameter(dialect, e2)
    return BinaryExpression(dialect, "<=", left, right)


def enum_gt(
    dialect: "SQLDialectBase",
    e1: BaseExpression,
    e2: BaseExpression,
) -> BinaryExpression:
    """Generate SQL expression for enum greater-than comparison.

    Args:
        dialect: The SQL dialect instance
        e1: First enum value
        e2: Second enum value

    Returns:
        BinaryExpression for e1 > e2

    Examples:
        >>> expr = enum_gt(dialect, 'pending', 'active')
        >>> expr.to_sql()
        ('%s > %s', ('pending', 'active'))
    """
    left = e1 if isinstance(e1, BaseExpression) else Parameter(dialect, e1)
    right = e2 if isinstance(e2, BaseExpression) else Parameter(dialect, e2)
    return BinaryExpression(dialect, ">", left, right)


def enum_ge(
    dialect: "SQLDialectBase",
    e1: BaseExpression,
    e2: BaseExpression,
) -> BinaryExpression:
    """Generate SQL expression for enum greater-than-or-equal comparison.

    Args:
        dialect: The SQL dialect instance
        e1: First enum value
        e2: Second enum value

    Returns:
        BinaryExpression for e1 >= e2

    Examples:
        >>> expr = enum_ge(dialect, 'pending', 'active')
        >>> expr.to_sql()
        ('%s >= %s', ('pending', 'active'))
    """
    left = e1 if isinstance(e1, BaseExpression) else Parameter(dialect, e1)
    right = e2 if isinstance(e2, BaseExpression) else Parameter(dialect, e2)
    return BinaryExpression(dialect, ">=", left, right)


def enum_type_name(dialect, name: str, schema: str = None):
    """Create a quoted (optionally schema-qualified) enum type-name expression."""
    from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.type import (
        PostgresEnumTypeNameExpression,
    )

    return PostgresEnumTypeNameExpression(dialect, name, schema=schema)


def create_enum_type(
    dialect,
    name: str,
    values,
    schema: str = None,
    *,
    if_not_exists: bool = False,
):
    """Create a CREATE TYPE ... AS ENUM expression."""
    from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.type import (
        PostgresCreateEnumTypeExpression,
    )

    return PostgresCreateEnumTypeExpression(
        dialect, name, values, schema=schema, if_not_exists=if_not_exists
    )


def drop_enum_type(
    dialect,
    name: str,
    schema: str = None,
    *,
    if_exists: bool = False,
    cascade: bool = False,
    restrict: bool = False,
):
    """Create a DROP TYPE expression for an enum type."""
    from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.type import (
        PostgresDropEnumTypeExpression,
    )

    return PostgresDropEnumTypeExpression(
        dialect, name, schema=schema, if_exists=if_exists,
        cascade=cascade, restrict=restrict,
    )


def add_enum_value(
    dialect,
    type_name: str,
    new_value: str,
    schema: str = None,
    *,
    before: str = None,
    after: str = None,
    if_not_exists: bool = False,
):
    """Create an ALTER TYPE ... ADD VALUE expression."""
    from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl.type import (
        PostgresAlterEnumAddValueExpression,
    )

    return PostgresAlterEnumAddValueExpression(
        dialect, type_name, new_value, schema=schema,
        before=before, after=after, if_not_exists=if_not_exists,
    )


__all__ = [
    "enum_type_name",
    "create_enum_type",
    "drop_enum_type",
    "add_enum_value",
    "enum_range",
    "enum_first",
    "enum_last",
    "enum_lt",
    "enum_le",
    "enum_gt",
    "enum_ge",
]
