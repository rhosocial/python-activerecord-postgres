# src/rhosocial/activerecord/backend/impl/postgres/mixins/function.py
"""PostgreSQL function support detection mixin."""

from typing import TYPE_CHECKING

from ..suggestion.function_suggestion import PostgresFunctionSuggestionMixin

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.impl.postgres.function_versions import (
        FunctionSupportInfo,
    )


class PostgresFunctionMixin(PostgresFunctionSuggestionMixin):
    """PostgreSQL function support detection."""

    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "bit_count"
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_bit_count_gate(self, expr: object) -> bool:
        """One check: bit count is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_bit_count():
            raise UnsupportedFeatureError(self.name, "bit count")
        return True

    def _check_function_support(self, func_name: str) -> "FunctionSupportInfo":
        """Check function support status and return detailed information.

        Args:
            func_name: Name of the function to check

        Returns:
            FunctionSupportInfo with support status and reason if unsupported

        """
        from ..function_versions import FunctionSupportInfo

        requirement = self._POSTGRES_FUNCTION_VERSIONS.get(func_name)
        if requirement is None:
            return FunctionSupportInfo(supported=True)

        # Check PostgreSQL server version
        if requirement.min_pg_version is not None and self.version < requirement.min_pg_version:
            return FunctionSupportInfo(supported=False, reason="pg_version_too_low")
        if requirement.max_pg_version is not None and self.version > requirement.max_pg_version:
            return FunctionSupportInfo(supported=False, reason="pg_version_too_high")

        # Check extension requirements
        if requirement.extension is not None:
            if not hasattr(self, "_extensions"):
                return FunctionSupportInfo(supported=False, reason="extension_not_probed")

            if requirement.ext_feature is not None:
                if not self.check_extension_feature(requirement.extension, requirement.ext_feature):
                    if not self.is_extension_installed(requirement.extension):
                        return FunctionSupportInfo(supported=False, reason="extension_not_installed")
                    return FunctionSupportInfo(supported=False, reason="extension_version_insufficient")
            else:
                if not self.is_extension_installed(requirement.extension):
                    return FunctionSupportInfo(supported=False, reason="extension_not_installed")
                if requirement.min_ext_version is not None:
                    installed = self.get_extension_version(requirement.extension)
                    if installed is None or self._compare_versions(installed, requirement.min_ext_version) < 0:
                        return FunctionSupportInfo(supported=False, reason="extension_version_insufficient")

        return FunctionSupportInfo(supported=True)

    def supports_bit_count(self) -> bool:
        """Whether bit_count(bit) is supported.

        Native function, PostgreSQL 14+. The bit-string function tables of
        the 9.5 through 13 documentation carry no bit_count entry; it first
        appears in 14.
        https://www.postgresql.org/docs/current/functions-bitstring.html
        """
        return self.version_at_least((14, 0, 0))
