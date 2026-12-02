# src/rhosocial/activerecord/backend/impl/postgres/mixins/extensions/uuid_ossp.py
"""PostgreSQL uuid-ossp extension mixin.

Exposes whether the extension is installed. It used to define
``supports_uuid_generation`` as well, which meant two probes shared one name
and two questions — "is uuid-ossp installed" here and "can this server
generate a UUID" in ``PostgresUUIDMixin`` — and the MRO decided which answer a
caller got. The merged answer now lives in ``PostgresUUIDMixin``; the narrower
question is answerable here, under its own name.
"""


class PostgresUuidOssMixin:
    """uuid-ossp UUID generation functionality implementation."""

    #: The group is addressed by the capability the probe names, not by the module spelling.
    __capability_group__ = "uuid_ossp_extension"
    #: The group's master gate is the probe whose name spells the group.
    __capability_gate__ = True

    def validate_uuid_ossp_extension_gate(self, expr: object) -> bool:
        """One check: uuid ossp extension is available. Returns True or raises."""
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )

        if not self.supports_uuid_ossp_extension():
            raise UnsupportedFeatureError(self.name, "uuid ossp extension")
        return True

    def supports_uuid_ossp_extension(self) -> bool:
        """Whether the uuid-ossp extension is installed on this database."""
        return self.check_extension_feature("uuid_ossp", "generation")
