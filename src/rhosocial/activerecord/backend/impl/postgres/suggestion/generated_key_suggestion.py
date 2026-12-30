# src/rhosocial/activerecord/backend/impl/postgres/suggestion/generated_key_suggestion.py
"""PostgreSQL's generated-key answer.

PostgreSQL carries a database-generated integer key in three ways: the SERIAL
pseudo-type (the type itself installs the sequence and the column default), the
SQL-standard ``GENERATED {ALWAYS|BY DEFAULT} AS IDENTITY`` column clause
(PostgreSQL 10+), and an explicit sequence object. ``AUTO_INCREMENT`` is not a
PostgreSQL spelling at all, so asking for it is refused with the mechanisms
that do exist rather than silently replaced by one of them.

``ANY`` answers with SERIAL: it is PostgreSQL's traditional, always-available
spelling, and the formatted DDL already uses it. A caller who asks for IDENTITY
or SEQUENCE by name gets that mechanism, and one whose preference this dialect
cannot express gets a refusal naming the available mechanisms rather than a
silent substitution.

This is a plain mixin, not a subclass of ``GeneratedKeySuggestionSupport``: the
protocol is runtime-checkable, and inheriting it ahead of the dialect bases
would intercept ``__init__`` and leave the dialect half-initialised.
"""

from dataclasses import replace
from typing import Dict, Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.expression.statements import IdentityClause
from rhosocial.activerecord.backend.expression.types import (
    BigIntType,
    IntegerType,
    SmallIntType,
)
from rhosocial.activerecord.backend.suggestion.definitions import (
    GeneratedKeyAction,
    GeneratedKeyOption,
    GeneratedKeyOrigin,
    GeneratedKeyPreference,
    GeneratedKeyProperty,
    GeneratedKeyRequest,
    GeneratedKeySequencePlan,
    GeneratedKeySuggestion,
    GeneratedMechanism,
    accepted_option_values,
    option_reports,
)
from rhosocial.activerecord.backend.suggestion.definitions.property import (
    suggestion_property_reports,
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


def _serial_storage_type(dialect: object, default_type: "DataType") -> Optional["DataType"]:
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

    def suggest_generated_key(self, request: GeneratedKeyRequest) -> GeneratedKeySuggestion:
        """Answer with the asked-for mechanism or name the alternatives."""
        preference = request.preference
        if preference in (
            GeneratedKeyPreference.ANY,
            GeneratedKeyPreference.SERIAL,
        ):
            answer = self._suggest_serial_key(request)
        elif preference is GeneratedKeyPreference.IDENTITY:
            answer = self._suggest_identity_key(request)
        elif preference is GeneratedKeyPreference.SEQUENCE:
            answer = self._suggest_sequence_key(request)
        else:
            answer = self._refuse_auto_increment(request)
        return self._with_reports(request, answer)

    # -- shared facts ----------------------------------------------------

    def _available_mechanisms(self) -> Tuple[GeneratedMechanism, ...]:
        """The mechanisms this server version can actually express."""
        mechanisms = [GeneratedMechanism.SERIAL]
        if self.supports_identity_column():
            mechanisms.append(GeneratedMechanism.IDENTITY)
        if self.supports_sequence() and self.supports_create_sequence():
            mechanisms.append(GeneratedMechanism.SEQUENCE)
        return tuple(mechanisms)

    def _alternatives_except(self, mechanism: GeneratedMechanism) -> Tuple[GeneratedMechanism, ...]:
        """The available mechanisms other than *mechanism*."""
        return tuple(item for item in self._available_mechanisms() if item is not mechanism)

    def _with_reports(
        self, request: GeneratedKeyRequest, answer: GeneratedKeySuggestion
    ) -> GeneratedKeySuggestion:
        """Attach one report per requested property to *answer*."""
        honoured = []
        reasons = {}
        for property_ in request.requested:
            if property_ is GeneratedKeyProperty.PREFERENCE:
                if request.preference is GeneratedKeyPreference.ANY or (
                    answer.mechanism is not GeneratedMechanism.NONE
                    and answer.mechanism.value == request.preference.value
                ):
                    honoured.append(property_)
                else:
                    reasons[property_.value] = (
                        answer.reason or "the requested mechanism was not used"
                    )
            elif property_ is GeneratedKeyProperty.OPTIONS:
                unhonoured = [report for report in answer.options if not report.honoured]
                if unhonoured:
                    reasons[property_.value] = (
                        f"{len(unhonoured)} requested option(s) could not be expressed"
                    )
                else:
                    honoured.append(property_)
            elif property_ is GeneratedKeyProperty.SEQUENCE:
                if answer.sequence is not None:
                    honoured.append(property_)
                else:
                    reasons[property_.value] = "this answer creates no sequence"
            elif property_ is GeneratedKeyProperty.STORAGE_TYPE:
                if answer.storage_type is not None:
                    honoured.append(property_)
                else:
                    reasons[property_.value] = (
                        "this answer does not embed the key in the column type"
                    )
        reports = suggestion_property_reports(
            [property_.value for property_ in request.requested],
            [property_.value for property_ in honoured],
            reasons,
        )
        return replace(answer, property_reports=reports)

    # -- SERIAL ----------------------------------------------------------

    def _suggest_serial_key(self, request: GeneratedKeyRequest) -> GeneratedKeySuggestion:
        """Answer with the SERIAL pseudo-type, which embeds the sequence."""
        storage_type = _serial_storage_type(self, request.default_type)
        options = option_reports(request.options, {}, "SERIAL")
        if storage_type is None:
            alternatives = self._alternatives_except(GeneratedMechanism.SERIAL)
            return GeneratedKeySuggestion.refused(
                alternatives=alternatives or (GeneratedMechanism.SEQUENCE,),
                reason=(
                    "SERIAL covers smallint, integer and bigint; "
                    f"{type(request.default_type).__name__} is none of them -- "
                    "back the column with an explicit sequence instead."
                ),
                options=options,
            )
        return GeneratedKeySuggestion.valued(
            GeneratedMechanism.SERIAL,
            GeneratedKeyOrigin.NATIVE,
            GeneratedKeyAction.EMBED_IN_TYPE,
            storage_type=storage_type,
            options=options,
        )

    # -- IDENTITY --------------------------------------------------------

    def _identity_option_probes(self) -> Dict[GeneratedKeyOption, bool]:
        """The identity synopsis's option probes, one per requested option."""
        return {
            GeneratedKeyOption.GENERATION: self.supports_identity_generation_always(),
            GeneratedKeyOption.START: self.supports_identity_start(),
            GeneratedKeyOption.INCREMENT: self.supports_identity_increment(),
            GeneratedKeyOption.MINVALUE: self.supports_identity_minvalue(),
            GeneratedKeyOption.MAXVALUE: self.supports_identity_maxvalue(),
            GeneratedKeyOption.CYCLE: self.supports_identity_cycle(),
        }

    def _suggest_identity_key(self, request: GeneratedKeyRequest) -> GeneratedKeySuggestion:
        """Answer with the SQL-standard identity clause (PostgreSQL 10+)."""
        accepted = self._identity_option_probes()
        options = option_reports(request.options, accepted, "IDENTITY")
        if not self.supports_identity_column():
            return GeneratedKeySuggestion.refused(
                alternatives=self._alternatives_except(GeneratedMechanism.IDENTITY),
                reason=(
                    f"{self.name} has no IDENTITY column before PostgreSQL 10; "
                    "declare the column as SERIAL or raise the server version."
                ),
                options=options,
            )
        return GeneratedKeySuggestion.valued(
            GeneratedMechanism.IDENTITY,
            GeneratedKeyOrigin.NATIVE,
            GeneratedKeyAction.GENERATE,
            clause=IdentityClause(self, **accepted_option_values(request.options, accepted)),
            options=options,
        )

    # -- SEQUENCE --------------------------------------------------------

    def _sequence_option_probes(self) -> Dict[GeneratedKeyOption, bool]:
        """The ``CREATE SEQUENCE`` option probes, one per requested option."""
        return {
            GeneratedKeyOption.START: self.supports_sequence_start(),
            GeneratedKeyOption.INCREMENT: self.supports_sequence_increment(),
            GeneratedKeyOption.MINVALUE: self.supports_sequence_minvalue(),
            GeneratedKeyOption.MAXVALUE: self.supports_sequence_maxvalue(),
            GeneratedKeyOption.CYCLE: self.supports_sequence_cycle(),
        }

    def _suggest_sequence_key(self, request: GeneratedKeyRequest) -> GeneratedKeySuggestion:
        """Answer with a sequence plan; the column itself carries no clause."""
        accepted = self._sequence_option_probes()
        options = option_reports(request.options, accepted, "SEQUENCE")
        if not (self.supports_sequence() and self.supports_create_sequence()):
            return GeneratedKeySuggestion.refused(
                alternatives=self._alternatives_except(GeneratedMechanism.SEQUENCE),
                reason=(
                    f"{self.name} cannot create the sequence a SEQUENCE key needs; "
                    "declare the column as SERIAL or GENERATED ... AS IDENTITY."
                ),
                options=options,
            )
        return GeneratedKeySuggestion.valued(
            GeneratedMechanism.SEQUENCE,
            GeneratedKeyOrigin.NATIVE,
            GeneratedKeyAction.NO_ACTION,
            sequence=GeneratedKeySequencePlan(
                create=True,
                name=None,
                schema=request.namespace,
                owned_by=request.owner,
                options=options,
            ),
            options=options,
        )

    # -- AUTO_INCREMENT --------------------------------------------------

    def _refuse_auto_increment(self, request: GeneratedKeyRequest) -> GeneratedKeySuggestion:
        """Refuse the MySQL marker; PostgreSQL has no such column spelling."""
        return GeneratedKeySuggestion.refused(
            alternatives=self._available_mechanisms(),
            reason=(
                "PostgreSQL has no AUTO_INCREMENT column marker; declare the "
                "column as SERIAL or GENERATED ... AS IDENTITY."
            ),
            options=option_reports(request.options, {}, "AUTO_INCREMENT"),
        )
