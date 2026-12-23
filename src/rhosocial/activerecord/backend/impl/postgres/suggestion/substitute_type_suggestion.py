# src/rhosocial/activerecord/backend/impl/postgres/suggestion/substitute_type_suggestion.py
"""PostgreSQL's cross-backend type-substitution answers.

A concept this backend cannot render is answered with the ``DataType`` class it
stores instead. The three answers below are the only concepts PostgreSQL
substitutes: byte strings have no fixed or varying spelling here, and a generic
enum carries no name to render.
"""

from rhosocial.activerecord.backend.suggestion.definitions import (
    SubstituteTypeEntry,
    SubstituteTypeRequest,
    SubstituteTypeSuggestion,
    substitute_type_answer,
)

from ._type_answers import table_reports

__all__ = ["PostgresSubstituteTypeSuggestionMixin"]

_DEFAULT_REQUEST = SubstituteTypeRequest()


class PostgresSubstituteTypeSuggestionMixin:
    """Map unrenderable core concepts to the classes PostgreSQL stores."""

    def suggest_substitute_types(
        self, request: SubstituteTypeRequest = _DEFAULT_REQUEST
    ) -> SubstituteTypeSuggestion:
        """Cross-backend type-consistency suggestion map.

        PostgreSQL renders every core type it supports through its own
        ``format_data_type_<name>`` formatters -- including ``blob`` (as
        ``BYTEA``) and ``xml`` (natively). What it cannot spell, it names here:

        ``binary`` / ``varbinary``
            PostgreSQL has **no** fixed-length or variable-length byte-string
            type. ``BYTEA`` is the only byte storage it has, and it is
            unbounded, so a ``BINARY(16)`` on this backend is a ``BYTEA`` with
            the length enforced by a CHECK constraint -- a fact about the
            column, not a type. The substitute is therefore the byte-string
            concept this backend does have.

        ``enum``
            PostgreSQL does have enums, but a *named* type created once by
            ``CREATE TYPE ... AS ENUM`` and referred to by name, which is what
            lets two columns share one set of labels. The generic ``EnumType``
            carries labels and no name, so there is nothing to render. The
            suggestion is the DataType-shaped door into that machinery -- it
            needs a ``type_name``, and constructing one without it is an error
            rather than a guess.
        """
        from rhosocial.activerecord.backend.expression.types import BlobType
        from ..expression.types import PostgresEnumColumnType

        mapping = {
            concept: SubstituteTypeEntry.for_concept(concept, value)
            for concept, value in (
                ("binary", BlobType),
                ("varbinary", BlobType),
                ("enum", PostgresEnumColumnType),
            )
        }
        return substitute_type_answer(mapping, request, table_reports(request, mapping))
