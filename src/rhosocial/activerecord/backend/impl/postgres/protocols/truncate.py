# src/rhosocial/activerecord/backend/impl/postgres/protocols/truncate.py
"""PostgreSQL truncate feature support protocol."""

from typing import TYPE_CHECKING, Protocol, runtime_checkable, Tuple

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.statements import TruncateStatement


@runtime_checkable
class PostgresTruncateSupport(Protocol):
    """PostgreSQL truncate feature support protocol."""

    def supports_truncate(self) -> bool: ...

    def supports_truncate_restart_identity(self)-> bool: ...

    def supports_truncate_cascade(self)-> bool: ...

    def supports_truncate_restrict(self)-> bool: ...

    def format_truncate_statement(self, expr: "TruncateStatement") -> Tuple[str, tuple]: ...
