# src/rhosocial/activerecord/backend/impl/postgres/mixins/types/data_type.py
"""PostgreSQL data type support mixin implementation.

This module provides the DataTypeMixin class for handling PostgreSQL-specific
data type operations.

For SQL expression generation of data type literals (multirange, xid8, array),
use the function factories in ``functions/range.py`` and ``functions/data_type.py``
instead of the removed format_* methods.

Methods retained in this mixin:
- supports_*: Capability detection
- render_create_range_type: DDL statement
"""

from typing import Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.statements import CreateTypeStatement


class PostgresDataTypeMixin:
    """Mixin providing PostgreSQL data type support methods.

    This mixin implements the PostgresDataTypeSupport protocol.
    Designed for multiple inheritance with SQLDialectBase.
    """

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    if TYPE_CHECKING:
        version: Tuple[int, int, int]

        def format_create_type_statement(
            self,
            expr: CreateTypeStatement,
        ) -> Tuple[str, tuple]: ...

    def supports_multirange_type(self) -> bool:
        """Whether multirange data types are supported.

        Native feature, PostgreSQL 14+.
        """
        return self.version_at_least((14, 0, 0))

    def supports_domain_arrays(self) -> bool:
        """Whether arrays of domain types are supported.

        Native feature, PostgreSQL 11+.
        """
        return self.version_at_least((11, 0, 0))

    def supports_composite_domains(self) -> bool:
        """Whether domains over composite types are supported.

        Native feature, PostgreSQL 11+.
        """
        return self.version_at_least((11, 0, 0))

    def supports_jsonb_subscript(self) -> bool:
        """Always False: PostgreSQL has no ``jsonb['key']`` subscript.

        SQL subscripting covers arrays and composites; jsonb values are read
        with ``->`` / ``->>`` or the SQL/JSON path language. This probe used to
        claim 14.0+, dating a capability the server does not have.

        Declared in PostgresDataTypeSupport, so this mixin must define it even
        though PostgresJSONBEnhancedMixin is where JSONB concerns live. Both
        return False, so the MRO cannot produce two different answers.
        """
        return False

    def supports_numeric_infinity(self) -> bool:
        """Whether NUMERIC type supports Infinity values.

        Native feature, PostgreSQL 14+.
        """
        return self.version_at_least((14, 0, 0))

    def supports_nondeterministic_collation(self) -> bool:
        """Whether nondeterministic ICU collations are supported.

        Native feature, PostgreSQL 12+.
        """
        return self.version_at_least((12, 0, 0))

    def supports_xid8_type(self) -> bool:
        """Whether xid8 (64-bit transaction ID) type is supported.

        Native feature, PostgreSQL 13+.
        """
        return self.version_at_least((13, 0, 0))

    def supports_pg_lsn_addition(self) -> bool:
        """Whether a pg_lsn value can be added to a numeric byte count.

        Native feature, PostgreSQL 14+. The pg_lsn subtraction operator
        predates it; only 14 introduced ``pg_lsn + numeric``.
        https://www.postgresql.org/docs/current/datatype-pg-lsn.html#DATATYPE-PG-LSN
        """
        return self.version_at_least((14, 0, 0))

    def render_create_range_type(
        self,
        expr: CreateTypeStatement,
    ) -> Tuple[str, tuple]:
        return self.format_create_type_statement(expr)
