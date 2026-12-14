# src/rhosocial/activerecord/backend/impl/postgres/suggestion/function_suggestion.py
"""PostgreSQL's function-catalogue suggestion.

The support records live in :mod:`..mixins.function` (and
:mod:`..function_versions`); this module holds only the protocol method that
reports the catalogue. The per-name lookup stays on the mixed-in class and is
reached through ``self``.
"""

from typing import Dict, List

from rhosocial.activerecord.backend.suggestion.definitions import (
    FunctionEntry,
    FunctionRequest,
    FunctionSuggestion,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TypeSuggestionProperty,
    function_answer,
)
from rhosocial.activerecord.backend.suggestion.definitions.type_suggestion import (
    type_property_reports,
)

__all__ = ["PostgresFunctionSuggestionMixin"]

_DEFAULT_REQUEST = FunctionRequest()

#: Human wording for the support record's machine-readable reason codes.
_REASON_TEXT = {
    "pg_version_too_low": "this PostgreSQL version does not provide the function",
    "pg_version_too_high": "this PostgreSQL version no longer provides the function",
    "extension_not_installed": "the function's extension is not installed",
    "extension_not_probed": "the function's extension has not been probed",
    "extension_version_insufficient": "the installed extension version is too old",
}


class PostgresFunctionSuggestionMixin:
    """Return the SQL function catalogue this dialect renders."""

    def suggest_functions(self, request: FunctionRequest = _DEFAULT_REQUEST) -> FunctionSuggestion:
        """Return the supported SQL function names this dialect renders.

        This suggestion combines:

        1. Core functions from rhosocial.activerecord.backend.expression.functions
        2. PostgreSQL-specific functions from rhosocial.activerecord.backend.impl.postgres.functions

        Each name is checked against the version and extension records in
        :mod:`..function_versions`; only the ones reported as supported are kept.
        ``entries`` explains every name the request named: a name outside the
        support window is absent with the reason, not silently dropped.

        """
        from ..function_versions import FunctionSupportInfo
        from rhosocial.activerecord.backend.expression.functions import (
            __all__ as core_functions,
        )
        from rhosocial.activerecord.backend.impl.postgres import functions as postgres_functions

        expression_constructors = {
            "xmlagg",
            "xmlattributes",
            "xmlcomment",
            "xmlconcat",
            "xmlelement",
            "xmlexists",
            "xmlforest",
            "xmlparse",
            "xmlpi",
            "xmlquery",
            "xmlroot",
            "xmlserialize",
            "xmltable",
        }
        result: Dict[str, FunctionSupportInfo] = {}
        for func_name in core_functions:
            if func_name not in expression_constructors:
                result[func_name] = self._check_function_support(func_name)

        postgres_funcs = postgres_functions.__all__
        for func_name in postgres_funcs:
            if func_name not in result:
                result[func_name] = self._check_function_support(func_name)

        supported = frozenset(name for name, info in result.items() if info.supported)

        entries = {}
        outside_window: List[str] = []
        for name in request.functions:
            info = result.get(name)
            if info is None:
                entries[name] = FunctionEntry(
                    SuggestionAnswerStatus.SATISFIED,
                    SuggestionValueState.ABSENT,
                    reason="not part of this dialect's function catalogue",
                )
            elif info.supported:
                entries[name] = FunctionEntry(
                    SuggestionAnswerStatus.SATISFIED,
                    SuggestionValueState.VALUED,
                )
            else:
                outside_window.append(name)
                entries[name] = FunctionEntry(
                    SuggestionAnswerStatus.SATISFIED,
                    SuggestionValueState.ABSENT,
                    reason=_REASON_TEXT.get(
                        info.reason, info.reason or "not available on this server"
                    ),
                )

        honoured = [TypeSuggestionProperty.CATALOGUE]
        reasons = {}
        if outside_window:
            reasons[TypeSuggestionProperty.VERSION_WINDOW] = (
                f"{outside_window!r} are outside this server's version or extension window"
            )
        else:
            honoured.append(TypeSuggestionProperty.VERSION_WINDOW)
        reports = type_property_reports(request.requested, tuple(honoured), reasons)
        return function_answer(supported, entries, request, reports)
