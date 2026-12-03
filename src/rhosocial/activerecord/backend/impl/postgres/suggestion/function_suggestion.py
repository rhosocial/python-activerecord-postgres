# src/rhosocial/activerecord/backend/impl/postgres/suggestion/function_suggestion.py
"""PostgreSQL's function-catalogue suggestion.

The support records live in :mod:`..mixins.function` (and
:mod:`..function_versions`); this module holds only the protocol method that
reports the catalogue. The per-name lookup stays on the mixed-in class and is
reached through ``self``.
"""

from typing import Dict

from rhosocial.activerecord.backend.suggestion.definitions import FunctionSuggestion


class PostgresFunctionSuggestionMixin:
    """Return the SQL function catalogue this dialect renders."""

    def suggest_functions(self) -> FunctionSuggestion:
        """Return the supported SQL function names this dialect renders.

        This suggestion combines:
        1. Core functions from rhosocial.activerecord.backend.expression.functions
        2. PostgreSQL-specific functions from rhosocial.activerecord.backend.impl.postgres.functions

        Each name is checked against the version and extension records in
        :mod:`..function_versions`; only the ones reported as supported are kept.
        The reason a name is absent is answered by ``_check_function_support``,
        not carried in the catalogue: the suggestion value holds the supported
        set, not per-name availability flags.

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

        postgres_funcs = getattr(postgres_functions, "__all__", [])
        for func_name in postgres_funcs:
            if func_name not in result:
                result[func_name] = self._check_function_support(func_name)

        supported = frozenset(
            name for name, info in result.items() if info.supported
        )
        return FunctionSuggestion(supported)


__all__ = ["PostgresFunctionSuggestionMixin"]
