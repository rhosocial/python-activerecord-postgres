# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/type.py
"""PostgreSQL user-defined TYPE DDL capabilities and formatting."""

from __future__ import annotations

from typing import List, Tuple, cast, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.dialect.mixins.user_defined_type import UserDefinedTypeMixin
from rhosocial.activerecord.backend.expression.statements import (
    AlterTypeStatement,
    CreateTypeStatement,
    DropTypeStatement,
    TypeAlterAction,
    TypeDefinition,
)
from rhosocial.activerecord.backend.expression.objects import Type
from rhosocial.activerecord.backend.expression.types import DataType
from ...expression.statements.ddl.type import (
    PostgresAddEnumValueAction,
    PostgresAddTypeAttributeAction,
    PostgresAlterTypeAttributeAction,
    PostgresBaseTypeDefinition,
    PostgresChangeTypeOwnerAction,
    PostgresCompositeTypeDefinition,
    PostgresDropTypeAttributeAction,
    PostgresDropTypeExpression,
    PostgresEnumTypeDefinition,
    PostgresRangeTypeDefinition,
    PostgresRenameEnumValueAction,
    PostgresRenameTypeAction,
    PostgresRenameTypeAttributeAction,
    PostgresSetTypePropertiesAction,
    PostgresSetTypeSchemaAction,
    PostgresShellTypeDefinition,
)

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.dialect import SQLDialectBase
    from ...expression.statements.ddl.extension_index import PostgresDropTypeNameExpression
    from ...expression.statements.ddl.type import PostgresCompositeTypeAttribute


__all__ = ["PostgresTypeMixin"]


class PostgresTypeMixin(UserDefinedTypeMixin):
    """PostgreSQL user-defined TYPE DDL support."""

    #: This module aggregates independent members; it answers no single question.
    __capability_kind__ = "container"

    if TYPE_CHECKING:
        name: str
        version: Tuple[int, int, int]

        def format_identifier(self, identifier: str, need_quote: bool = True) -> str: ...

        def inline_sql_literal(self, value: object) -> str: ...

    def _as_dialect(self) -> "SQLDialectBase":
        return cast("SQLDialectBase", self)

    _POSTGRES_TYPE_DEFINITIONS = (
        PostgresCompositeTypeDefinition,
        PostgresEnumTypeDefinition,
        PostgresRangeTypeDefinition,
        PostgresBaseTypeDefinition,
        PostgresShellTypeDefinition,
    )
    _POSTGRES_TYPE_ACTIONS = (
        PostgresRenameTypeAction,
        PostgresSetTypeSchemaAction,
        PostgresChangeTypeOwnerAction,
        PostgresRenameTypeAttributeAction,
        PostgresAddTypeAttributeAction,
        PostgresDropTypeAttributeAction,
        PostgresAlterTypeAttributeAction,
        PostgresAddEnumValueAction,
        PostgresRenameEnumValueAction,
        PostgresSetTypePropertiesAction,
    )
    _COMBINABLE_TYPE_ACTIONS = (
        PostgresAddTypeAttributeAction,
        PostgresDropTypeAttributeAction,
        PostgresAlterTypeAttributeAction,
    )

    def _format_qualified_identifier(self, parts: Tuple[str, ...]) -> str:
        """Format a possibly schema-qualified identifier, each part quoted.

        The segments were read where the name arrived -- the expression class's
        constructor splits the spelling and keeps the parts -- so this joins
        what the carrier already holds. It never reads a dotted spelling
        itself: how many segments a name has is decided at construction.

        Args:
            parts: The identifier segments, outermost namespace first.

        Returns:
            The dotted, per-part-quoted spelling.
        """
        return ".".join(self.format_identifier(part) for part in parts)

    def _format_type_data_type(self, data_type: DataType) -> str:
        if not isinstance(data_type, DataType):
            raise TypeError(
                f"data_type must be a DataType instance, got {type(data_type).__name__}"
            )
        sql, params = data_type.to_sql()
        if params:
            raise ValueError("TYPE data types must render without bind parameters")
        return sql

    def _format_type_behavior(self, cascade: bool, restrict: bool) -> str:
        if cascade and restrict:
            raise ValueError("CASCADE and RESTRICT are mutually exclusive")
        if cascade:
            return "CASCADE"
        if restrict:
            return "RESTRICT"
        return ""

    def _format_postgres_composite_attribute(
        self,
        expr: "PostgresCompositeTypeAttribute",
    ) -> str:
        parts = [
            self.format_identifier(expr.name),
            self._format_type_data_type(expr.data_type),
        ]
        if expr.collation_parts is not None:
            parts.append(f"COLLATE {self._format_qualified_identifier(expr.collation_parts)}")
        return " ".join(parts)

    def _format_postgres_enum_value(self, value: str) -> str:
        if not isinstance(value, str):
            raise TypeError("ENUM labels must be strings")
        return self.inline_sql_literal(value)

    def _format_postgres_base_type_definition(
        self,
        expr: PostgresBaseTypeDefinition,
    ) -> str:
        if expr.subscript_function is not None and self.version < (14, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "CREATE TYPE base SUBSCRIPT property",
                suggestion="requires PostgreSQL 14+",
            )
        clauses: List[str] = []
        function_fields = (
            ("INPUT", "input_function"),
            ("OUTPUT", "output_function"),
            ("RECEIVE", "receive_function"),
            ("SEND", "send_function"),
            ("TYPMOD_IN", "type_modifier_input_function"),
            ("TYPMOD_OUT", "type_modifier_output_function"),
            ("ANALYZE", "analyze_function"),
            ("SUBSCRIPT", "subscript_function"),
        )
        for keyword, field_name in function_fields:
            function_parts = expr.function_parts[field_name]
            if function_parts is not None:
                clauses.append(f"{keyword} = {self._format_qualified_identifier(function_parts)}")
        if expr.internallength is not None:
            value = "VARIABLE" if isinstance(expr.internallength, str) else str(expr.internallength)
            clauses.append(f"INTERNALLENGTH = {value}")
        if expr.passedbyvalue:
            clauses.append("PASSEDBYVALUE")
        if expr.alignment is not None:
            clauses.append(f"ALIGNMENT = {self.format_identifier(expr.alignment)}")
        if expr.storage is not None:
            clauses.append(f"STORAGE = {self.format_identifier(expr.storage)}")
        if expr.like_type is not None:
            clauses.append(f"LIKE = {self._format_type_data_type(expr.like_type)}")
        if expr.category is not None:
            clauses.append(f"CATEGORY = {self.format_identifier(expr.category)}")
        if expr.preferred is not None:
            clauses.append(f"PREFERRED = {'TRUE' if expr.preferred else 'FALSE'}")
        if expr.has_default:
            clauses.append(f"DEFAULT = {self.inline_sql_literal(expr.default)}")
        if expr.element is not None:
            clauses.append(f"ELEMENT = {self._format_type_data_type(expr.element)}")
        if expr.delimiter is not None:
            clauses.append(f"DELIMITER = {self.inline_sql_literal(expr.delimiter)}")
        if expr.collatable is not None:
            clauses.append(f"COLLATABLE = {'TRUE' if expr.collatable else 'FALSE'}")
        return f"({', '.join(clauses)})"

    def supports_type_objects(self) -> bool:
        return self.version_at_least((9, 6, 0))

    def supports_create_type(self) -> bool:
        return self.supports_type_objects()

    def supports_alter_type(self) -> bool:
        return self.supports_type_objects()

    def supports_drop_type(self) -> bool:
        return self.supports_type_objects()

    def supported_type_definitions(self) -> Tuple[Type[TypeDefinition], ...]:
        if not self.supports_type_objects():
            return ()
        return self._POSTGRES_TYPE_DEFINITIONS

    def supports_create_type_if_not_exists(self) -> bool:
        return False

    def supports_create_type_or_replace(self) -> bool:
        return False

    def supports_alter_type_if_exists(self) -> bool:
        return False

    def supports_drop_type_if_exists(self) -> bool:
        return self.supports_type_objects()

    def supports_drop_type_cascade(self) -> bool:
        return self.supports_type_objects()

    def supports_drop_type_restrict(self) -> bool:
        return self.supports_type_objects()

    def supports_type_if_not_exists(self) -> bool:
        return False

    def supports_type_if_exists(self) -> bool:
        return self.supports_drop_type_if_exists()

    def supports_type_cascade(self) -> bool:
        return self.supports_drop_type_cascade()

    def format_create_type_statement(
        self,
        expr: CreateTypeStatement,
    ) -> Tuple[str, tuple]:
        """Format ``CREATE TYPE`` for a PostgreSQL type definition.

        Raises:
            TypeError: ``expr.type`` is not a :class:`Type`. Another object kind
                would have had its own name formatted as the type's.
        """
        if not isinstance(expr.type, Type):
            raise TypeError(
                f"CreateTypeStatement.type must be a Type, " f"got {type(expr.type).__name__}"
            )
        if not self.supports_type_objects() or not self.supports_create_type():
            raise UnsupportedFeatureError(self.name, "CREATE TYPE")
        if expr.if_not_exists and not self.supports_create_type_if_not_exists():
            raise UnsupportedFeatureError(self.name, "CREATE TYPE IF NOT EXISTS")
        if expr.or_replace and not self.supports_create_type_or_replace():
            raise UnsupportedFeatureError(self.name, "CREATE OR REPLACE TYPE")
        if not issubclass(type(expr.definition), self.supported_type_definitions()):
            raise UnsupportedFeatureError(
                self.name,
                f"TYPE definition {expr.definition.definition_kind}",
            )
        definition_sql, definition_params = expr.definition.to_sql()
        parts = ["CREATE"]
        if expr.or_replace:
            parts.append("OR REPLACE")
        parts.append("TYPE")
        if expr.if_not_exists:
            parts.append("IF NOT EXISTS")
        parts.append(expr.type.to_sql()[0])
        if definition_sql:
            parts.append(definition_sql)
        return " ".join(parts), tuple(definition_params)

    def _validate_type_action_version(self, expr: TypeAlterAction) -> None:
        if isinstance(expr, PostgresRenameEnumValueAction) and self.version < (10, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TYPE RENAME VALUE",
                suggestion="requires PostgreSQL 10+",
            )
        if isinstance(expr, PostgresSetTypePropertiesAction) and self.version < (13, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "ALTER TYPE SET properties",
                suggestion="requires PostgreSQL 13+",
            )

    def format_alter_type_statement(
        self,
        expr: AlterTypeStatement,
    ) -> Tuple[str, tuple]:
        """Format ``ALTER TYPE`` for the PostgreSQL type-alter actions.

        Raises:
            TypeError: ``expr.type`` is not a :class:`Type`.
        """
        if not isinstance(expr.type, Type):
            raise TypeError(
                f"AlterTypeStatement.type must be a Type, " f"got {type(expr.type).__name__}"
            )
        if not self.supports_type_objects() or not self.supports_alter_type():
            raise UnsupportedFeatureError(self.name, "ALTER TYPE")
        if expr.if_exists and not self.supports_alter_type_if_exists():
            raise UnsupportedFeatureError(self.name, "ALTER TYPE IF EXISTS")
        action = expr.action
        if not isinstance(action, TypeAlterAction):
            raise TypeError(
                f"AlterTypeStatement.action must be a TypeAlterAction implementation, "
                f"got {type(action).__name__}"
            )
        self._validate_type_action_version(action)
        if not isinstance(action, self._POSTGRES_TYPE_ACTIONS):
            raise UnsupportedFeatureError(
                self.name,
                f"ALTER TYPE action {action.action_kind}",
            )
        action_sql, action_params = action.to_sql()
        parts = ["ALTER TYPE"]
        if expr.if_exists:
            parts.append("IF EXISTS")
        parts.append(expr.type.to_sql()[0])
        parts.append(action_sql)
        return " ".join(parts), tuple(action_params)

    def format_postgres_drop_type_name_expression(
        self, expr: "PostgresDropTypeNameExpression"
    ) -> Tuple[str, tuple]:
        """Validate schema arguments and format a name-addressed DROP TYPE."""
        if (
            expr.schema is not None
            and expr.schema_name is not None
            and expr.schema != expr.schema_name
        ):
            raise ValueError("schema and schema_name must match when both are provided")
        resolved = expr.schema if expr.schema is not None else expr.schema_name
        node = PostgresDropTypeExpression(
            self._as_dialect(),
            Type(self._as_dialect(), expr.name, schema_name=resolved),
            if_exists=expr.if_exists,
            cascade=expr.cascade,
            restrict=expr.restrict,
        )
        return self.format_drop_type_statement(node)

    def format_drop_type_statement(self, expr: DropTypeStatement) -> Tuple[str, tuple]:
        """Format a DROP TYPE expression node.

        Scalar argument handling belongs to ``functions.ddl_type.drop_type``.
        """
        if not self.supports_type_objects() or not self.supports_drop_type():
            raise UnsupportedFeatureError(self.name, "DROP TYPE")
        if not isinstance(expr.type, Type):
            raise TypeError(
                f"{type(expr).__name__}.type must be a Type, " f"got {type(expr.type).__name__}"
            )
        if expr.if_exists and not self.supports_drop_type_if_exists():
            raise UnsupportedFeatureError(self.name, "DROP TYPE IF EXISTS")
        if isinstance(expr, PostgresDropTypeExpression):
            # The PostgreSQL-only options exist only on the PostgreSQL
            # subclass; the core node has no such fields and asks for none
            # of them.
            cascade = expr.cascade
            restrict = expr.restrict
        else:
            cascade = False
            restrict = False
        behavior = self._format_type_behavior(
            cascade,
            restrict,
        )
        if cascade and not self.supports_drop_type_cascade():
            raise UnsupportedFeatureError(self.name, "DROP TYPE CASCADE")
        if restrict and not self.supports_drop_type_restrict():
            raise UnsupportedFeatureError(self.name, "DROP TYPE RESTRICT")
        parts = ["DROP TYPE"]
        if expr.if_exists:
            parts.append("IF EXISTS")
        parts.append(expr.type.to_sql()[0])
        if behavior:
            parts.append(behavior)
        return " ".join(parts), ()

    def format_type_definition(
        self,
        expr: TypeDefinition,
    ) -> Tuple[str, tuple]:
        if not issubclass(type(expr), self.supported_type_definitions()):
            raise UnsupportedFeatureError(
                self.name,
                f"TYPE definition {expr.definition_kind}",
            )
        if isinstance(expr, PostgresCompositeTypeDefinition):
            attributes = ", ".join(
                self._format_postgres_composite_attribute(attribute)
                for attribute in expr.attributes
            )
            return f"AS ({attributes})", ()
        if isinstance(expr, PostgresEnumTypeDefinition):
            labels = ", ".join(self._format_postgres_enum_value(label) for label in expr.labels)
            return f"AS ENUM ({labels})", ()
        if isinstance(expr, PostgresRangeTypeDefinition):
            if expr.multirange_type_name is not None and self.version < (14, 0, 0):
                raise UnsupportedFeatureError(
                    self.name,
                    "CREATE TYPE MULTIRANGE_TYPE_NAME",
                    suggestion="requires PostgreSQL 14+",
                )
            clauses = [f"SUBTYPE = {self._format_type_data_type(expr.subtype)}"]
            optional_fields = (
                ("SUBTYPE_OPCLASS", "subtype_operator_class"),
                ("COLLATION", "collation"),
                ("CANONICAL", "canonical_function"),
                ("SUBTYPE_DIFF", "subtype_diff_function"),
                ("MULTIRANGE_TYPE_NAME", "multirange_type_name"),
            )
            for keyword, field_name in optional_fields:
                value_parts = expr.name_parts[field_name]
                if value_parts is not None:
                    clauses.append(f"{keyword} = {self._format_qualified_identifier(value_parts)}")
            return f"AS RANGE ({', '.join(clauses)})", ()
        if isinstance(expr, PostgresBaseTypeDefinition):
            return self._format_postgres_base_type_definition(expr), ()
        if isinstance(expr, PostgresShellTypeDefinition):
            return "", ()
        raise UnsupportedFeatureError(
            self.name,
            f"TYPE definition {expr.definition_kind}",
        )

    def format_type_alter_action(
        self,
        expr: TypeAlterAction,
    ) -> Tuple[str, tuple]:
        self._validate_type_action_version(expr)
        if not isinstance(expr, self._POSTGRES_TYPE_ACTIONS):
            raise UnsupportedFeatureError(
                self.name,
                f"ALTER TYPE action {expr.action_kind}",
            )
        if isinstance(expr, PostgresRenameTypeAction):
            return f"RENAME TO {self.format_identifier(expr.new_name)}", ()
        if isinstance(expr, PostgresSetTypeSchemaAction):
            return f"SET SCHEMA {self.format_identifier(expr.new_schema)}", ()
        if isinstance(expr, PostgresChangeTypeOwnerAction):
            return f"OWNER TO {self.format_identifier(expr.new_owner)}", ()
        if isinstance(expr, PostgresRenameTypeAttributeAction):
            behavior = self._format_type_behavior(expr.cascade, expr.restrict)
            sql = (
                f"RENAME ATTRIBUTE {self.format_identifier(expr.attribute_name)} "
                f"TO {self.format_identifier(expr.new_name)}"
            )
            return (f"{sql} {behavior}" if behavior else sql), ()
        if isinstance(expr, PostgresAddTypeAttributeAction):
            parts = [
                "ADD ATTRIBUTE",
                self.format_identifier(expr.attribute_name),
                self._format_type_data_type(expr.data_type),
            ]
            if expr.collation_parts is not None:
                parts.append(f"COLLATE {self._format_qualified_identifier(expr.collation_parts)}")
            behavior = self._format_type_behavior(expr.cascade, expr.restrict)
            if behavior:
                parts.append(behavior)
            return " ".join(parts), ()
        if isinstance(expr, PostgresDropTypeAttributeAction):
            parts = ["DROP ATTRIBUTE"]
            if expr.if_exists:
                parts.append("IF EXISTS")
            parts.append(self.format_identifier(expr.attribute_name))
            behavior = self._format_type_behavior(expr.cascade, expr.restrict)
            if behavior:
                parts.append(behavior)
            return " ".join(parts), ()
        if isinstance(expr, PostgresAlterTypeAttributeAction):
            type_keyword = "SET DATA TYPE" if expr.set_data else "TYPE"
            parts = [
                "ALTER ATTRIBUTE",
                self.format_identifier(expr.attribute_name),
                type_keyword,
                self._format_type_data_type(expr.data_type),
            ]
            if expr.collation_parts is not None:
                parts.append(f"COLLATE {self._format_qualified_identifier(expr.collation_parts)}")
            behavior = self._format_type_behavior(expr.cascade, expr.restrict)
            if behavior:
                parts.append(behavior)
            return " ".join(parts), ()
        if isinstance(expr, PostgresAddEnumValueAction):
            if expr.if_not_exists and self.version < (9, 3, 0):
                raise UnsupportedFeatureError(
                    self.name,
                    "ALTER TYPE ADD VALUE IF NOT EXISTS",
                    suggestion="requires PostgreSQL 9.3+",
                )
            parts = ["ADD VALUE"]
            if expr.if_not_exists:
                parts.append("IF NOT EXISTS")
            parts.append(self._format_postgres_enum_value(expr.new_value))
            if expr.before is not None:
                parts.extend(("BEFORE", self._format_postgres_enum_value(expr.before)))
            elif expr.after is not None:
                parts.extend(("AFTER", self._format_postgres_enum_value(expr.after)))
            return " ".join(parts), ()
        if isinstance(expr, PostgresRenameEnumValueAction):
            return (
                "RENAME VALUE "
                f"{self._format_postgres_enum_value(expr.old_value)} "
                f"TO {self._format_postgres_enum_value(expr.new_value)}"
            ), ()
        if isinstance(expr, PostgresSetTypePropertiesAction):
            if self.version < (13, 0, 0):
                raise UnsupportedFeatureError(
                    self.name,
                    "ALTER TYPE SET properties",
                    suggestion="requires PostgreSQL 13+",
                )
            if expr.has_subscript and self.version < (14, 0, 0):
                raise UnsupportedFeatureError(
                    self.name,
                    "ALTER TYPE SET SUBSCRIPT",
                    suggestion="requires PostgreSQL 14+",
                )
            clauses: List[str] = []
            for name, value in expr.properties.items():
                if name == "STORAGE":
                    if value is None:
                        raise ValueError("STORAGE property cannot be None")
                    # STORAGE is a bare property keyword, not a qualified name.
                    formatted_value = self.format_identifier(value)
                else:
                    value_parts = expr.property_parts[name]
                    formatted_value = (
                        "NONE"
                        if value_parts is None
                        else self._format_qualified_identifier(value_parts)
                    )
                clauses.append(f"{name} = {formatted_value}")
            return f"SET ({', '.join(clauses)})", ()
        raise UnsupportedFeatureError(
            self.name,
            f"ALTER TYPE action {expr.action_kind}",
        )
