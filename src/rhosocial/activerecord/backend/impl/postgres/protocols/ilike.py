# src/rhosocial/activerecord/backend/impl/postgres/protocols/ilike.py
"""PostgreSQL ilike feature support protocol."""

from typing import TYPE_CHECKING, Protocol, runtime_checkable, Tuple

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.predicates import ILikePredicate


@runtime_checkable
class PostgresILIKESupport(Protocol):
    """PostgreSQL ilike feature support protocol."""

    def supports_ilike(self) -> bool: ...

    def format_ilike_predicate(self, expr: "ILikePredicate") -> Tuple[str, tuple]: ...
