# src/rhosocial/activerecord/backend/impl/postgres/suggestion/generated_key_suggestion.py
"""PostgreSQL's generated-key answer.

PostgreSQL carries a database-generated integer key in three ways: the SERIAL
pseudo-type (the type itself installs the sequence and the column default), the
SQL-standard ``GENERATED {ALWAYS|BY DEFAULT} AS IDENTITY`` column clause
(PostgreSQL 10+), and an explicit sequence object. ``AUTO_INCREMENT`` is not a
PostgreSQL spelling at all, so asking for it is refused with the mechanisms
that do exist rather than silently replaced by one of them.

``ANY`` answers with SERIAL: it is PostgreSQL's traditional, always-available
spelling, and the rendered DDL already uses it. A caller who asks for IDENTITY
or SEQUENCE by name gets that mechanism, and one whose preference this dialect
cannot express gets ``UNSUPPORTED`` with the alternatives rather than a silent
substitution.

This is a plain mixin, not a subclass of ``GeneratedKeySuggestionSupport``: the
protocol is runtime-checkable, and inheriting it ahead of the dialect bases
would intercept ``__init__`` and leave the dialect half-built.
"""

from typing import Dict, Optional, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.statements import IdentityClause
from rhosocial.activerecord.backend.expression.types import (
    BigIntType,
    IntegerType,
    SmallIntType,
)
from rhosocial.activerecord.backend.suggestion.definitions import (
    GeneratedKeyAction,
    GeneratedKeyOrigin,
    GeneratedKeyPreference,
    GeneratedKeyRequest,
    GeneratedKeySequencePlan,
    GeneratedKeySuggestion,
    GeneratedMechanism,
    accepted_option_values,
    option_reports,
)

from ..expression.types import (
    PostgresBigSerialType,
    PostgresSerialType,
    PostgresSmallSerialType,
)

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.types import DataType

__all__ = ["PostgresGeneratedKeySuggestionMixin"]

#: The declared integer width and the serial type that carries the sequence.
_SERIAL_TYPES = (
    (SmallIntType, PostgresSmallSerialType),
    (IntegerType, PostgresSerialType),
    (BigIntType, PostgresBigSerialType),
)


def _serial_storage_type(
    dialect: object, default_type: "DataType"
) -> Optional["DataType"]:
    """Return the serial type matching *default_type*, or ``None``.

    Precision travels in ``default_type``: the caller's integer width picks the
    matching serial width rather than defaulting to IDENTITY.
    """
    for core_type, serial_type in _SERIAL_TYPES:
        if isinstance(default_type, core_type):
            return serial_type(dialect)
    return None


class PostgresGeneratedKeySuggestionMixin:
    """Answer how PostgreSQL should declare and supply a generated key."""

    def suggest_generated_key(
        self, request: GeneratedKeyRequest
    ) -> GeneratedKeySuggestion:
        """Answer with the asked-for mechanism or name the alternatives."""
        preference = request.preference
        if preference in (
            GeneratedKeyPreference.ANY,
            GeneratedKeyPreference.SERIAL,
        ):
            return self._suggest_serial_key(request)
        if preference is GeneratedKeyPreference.IDENTITY:
            return self._suggest_identity_key(request)
        if preference is GeneratedKeyPreference.SEQUENCE:
            return self._suggest_sequence_key(request)
        return self._refuse_auto_increment(request)

    # -- SERIAL ----------------------------------------------------------

    def _suggest_serial_key(
        self, request: GeneratedKeyRequest
    ) -> GeneratedKeySuggestion:
        """Answer with the SERIAL pseudo-type, which embeds the sequence."""
        storage_type = _serial_storage_type(self, request.default_type)
        if storage_type is None:
            from rhosocial.activerecord.backend.dialect.exceptions import (
                UnsupportedFeatureError,
            )

            raise UnsupportedFeatureError(
                self.name,
                "AUTO_INCREMENT column",
                "SERIAL covers smallint, integer and bigint; "
                f"{type(request.default_type).__name__} is none of them",
            )
        return GeneratedKeySuggestion(
            mechanism=GeneratedMechanism.SERIAL,
            origin=GeneratedKeyOrigin.NATIVE,
            action=GeneratedKeyAction.EMBED_IN_TYPE,
            storage_type=storage_type,
            options=option_reports(request.options, {}, "SERIAL"),
        )

    # -- IDENTITY --------------------------------------------------------

    def _identity_option_probes(self) -> Dict[str, bool]:
        """The identity synopsis's option probes, one per requested option."""
        return {
            "generation": self.supports_identity_generation_always(),
            "start": self.supports_identity_start(),
            "increment": self.supports_identity_increment(),
            "minvalue": self.supports_identity_minvalue(),
            "maxvalue": self.supports_identity_maxvalue(),
            "cycle": self.supports_identity_cycle(),
        }

    def _suggest_identity_key(
        self, request: GeneratedKeyRequest
    ) -> GeneratedKeySuggestion:
        """Answer with the SQL-standard identity clause (PostgreSQL 10+)."""
        accepted = self._identity_option_probes()
        if not self.supports_identity_column():
            return GeneratedKeySuggestion(
                mechanism=GeneratedMechanism.NONE,
                origin=GeneratedKeyOrigin.ABSENT,
                action=GeneratedKeyAction.UNSUPPORTED,
                options=option_reports(request.options, accepted, "IDENTITY"),
                alternatives=(GeneratedMechanism.SERIAL,),
                reason=(
                    f"{self.name} has no IDENTITY column before PostgreSQL 10; "
                    "declare the column as SERIAL or raise the server version."
                ),
            )
        return GeneratedKeySuggestion(
            mechanism=GeneratedMechanism.IDENTITY,
            origin=GeneratedKeyOrigin.NATIVE,
            action=GeneratedKeyAction.GENERATE,
            clause=IdentityClause(self, **accepted_option_values(request.options, accepted)),
            options=option_reports(request.options, accepted, "IDENTITY"),
        )

    # -- SEQUENCE --------------------------------------------------------

    def _sequence_option_probes(self) -> Dict[str, bool]:
        """The ``CREATE SEQUENCE`` option probes, one per requested option."""
        return {
            "start": self.supports_sequence_start(),
            "increment": self.supports_sequence_increment(),
            "minvalue": self.supports_sequence_minvalue(),
            "maxvalue": self.supports_sequence_maxvalue(),
            "cycle": self.supports_sequence_cycle(),
        }

    def _suggest_sequence_key(
        self, request: GeneratedKeyRequest
    ) -> GeneratedKeySuggestion:
        """Answer with a sequence plan; the column itself carries no clause."""
        accepted = self._sequence_option_probes()
        if not (self.supports_sequence() and self.supports_create_sequence()):
            return GeneratedKeySuggestion(
                mechanism=GeneratedMechanism.NONE,
                origin=GeneratedKeyOrigin.ABSENT,
                action=GeneratedKeyAction.UNSUPPORTED,
                options=option_reports(request.options, accepted, "SEQUENCE"),
                alternatives=(GeneratedMechanism.SERIAL, GeneratedMechanism.IDENTITY),
                reason=(
                    f"{self.name} cannot create the sequence a SEQUENCE key needs; "
                    "declare the column as SERIAL or GENERATED ... AS IDENTITY."
                ),
            )
        reports = option_reports(request.options, accepted, "SEQUENCE")
        return GeneratedKeySuggestion(
            mechanism=GeneratedMechanism.SEQUENCE,
            origin=GeneratedKeyOrigin.NATIVE,
            action=GeneratedKeyAction.NO_ACTION,
            sequence=GeneratedKeySequencePlan(
                create=True,
                name=None,
                owned_by=request.owner,
                options=reports,
            ),
            options=reports,
        )

    # -- AUTO_INCREMENT --------------------------------------------------

    def _refuse_auto_increment(
        self, request: GeneratedKeyRequest
    ) -> GeneratedKeySuggestion:
        """Refuse the MySQL marker; PostgreSQL has no such column spelling."""
        return GeneratedKeySuggestion(
            mechanism=GeneratedMechanism.NONE,
            origin=GeneratedKeyOrigin.ABSENT,
            action=GeneratedKeyAction.UNSUPPORTED,
            options=option_reports(request.options, {}, "AUTO_INCREMENT"),
            alternatives=(GeneratedMechanism.SERIAL, GeneratedMechanism.IDENTITY),
            reason=(
                "PostgreSQL has no AUTO_INCREMENT column marker; declare the "
                "column as SERIAL or GENERATED ... AS IDENTITY."
            ),
        )
