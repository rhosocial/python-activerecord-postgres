# src/rhosocial/activerecord/backend/impl/postgres/mixins/ddl/__init__.py
"""DDL-related PostgreSQL mixins."""

from .partition import PostgresPartitionMixin
from .partition_maintenance import PostgresPartitionMaintenanceMixin
from .subpartition_maintenance import PostgresSubpartitionMaintenanceMixin
from .index import PostgresIndexMixin
from .trigger import PostgresTriggerMixin
from .comment import PostgresCommentMixin
from .type import PostgresTypeMixin
from .constraint import PostgresConstraintMixin
from .column import PostgresAlterColumnModifierMixin
from .policy import PostgresPolicyMixin
from .rls_config import PostgresRlsConfigMixin
from .table_settings import PostgresAlterTableSettingsMixin
from .cluster import PostgresClusterMixin
from .repack import PostgresRepackMixin
from .domain import PostgresDomainMixin
from .collation import PostgresCollationDDLMixin
from .foreign_table import PostgresForeignTableMixin
from .routine import PostgresRoutineMixin
from .rule import PostgresRuleMixin
from .text_search import PostgresTextSearchMixin
from .publication import PostgresPublicationMixin

__all__ = [
    "PostgresPartitionMixin",
    "PostgresPartitionMaintenanceMixin",
    "PostgresSubpartitionMaintenanceMixin",
    "PostgresIndexMixin",
    "PostgresTriggerMixin",
    "PostgresCommentMixin",
    "PostgresTypeMixin",
    "PostgresConstraintMixin",
    "PostgresAlterColumnModifierMixin",
    "PostgresPolicyMixin",
    "PostgresRlsConfigMixin",
    "PostgresAlterTableSettingsMixin",
    "PostgresClusterMixin",
    "PostgresRepackMixin",
    "PostgresDomainMixin",
    "PostgresCollationDDLMixin",
    "PostgresForeignTableMixin",
    "PostgresRoutineMixin",
    "PostgresRuleMixin",
    "PostgresTextSearchMixin",
    "PostgresPublicationMixin",
]
