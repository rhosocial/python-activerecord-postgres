# src/rhosocial/activerecord/backend/impl/postgres/mixins/__init__.py
"""PostgreSQL mixin implementations.

This package organizes PostgreSQL-specific mixins by category:
- extension: Extension detection and management
- materialized_view: Materialized view features
- table: Table features
- ddl: DDL-related mixins (partition, index, trigger, etc.)
- dml: DML-related mixins (vacuum, stored procedure, etc.)
- types: Data type mixins (enum, multirange, etc.)
- extensions: Extension mixins (pgvector, postgis, hstore, etc.)
"""

from .object_name import PostgresObjectNameMixin
from .extension import PostgresExtensionMixin
from .materialized_view import PostgresMaterializedViewMixin
from .ddl_table import PostgresTableMixin
from .datetime import PostgresDateTimeMixin
from .dql import PostgresDQLMixin
from .json import PostgresJSONMixin
from .generated_column import PostgresGeneratedColumnMixin
from .identity_column import PostgresIdentityColumnMixin
from .auto_increment import PostgresAutoIncrementColumnMixin
from .expression import PostgresExpressionMixin
from .function import PostgresFunctionMixin
from .literal import PostgresLiteralValueMixin

# DDL mixins
from .ddl.partition import PostgresPartitionMixin
from .ddl.partition_maintenance import PostgresPartitionMaintenanceMixin
from .ddl.subpartition_maintenance import PostgresSubpartitionMaintenanceMixin
from .ddl.index import PostgresIndexMixin
from .ddl.trigger import PostgresTriggerMixin
from .ddl.comment import PostgresCommentMixin
from .ddl.type import PostgresTypeMixin
from .ddl.constraint import PostgresConstraintMixin
from .ddl.column import PostgresAlterColumnModifierMixin
from .ddl.policy import PostgresPolicyMixin
from .ddl.rls_config import PostgresRlsConfigMixin
from .ddl.table_settings import PostgresAlterTableSettingsMixin
from .ddl.cluster import PostgresClusterMixin
from .ddl.repack import PostgresRepackMixin
from .ddl.domain import PostgresDomainMixin
from .ddl.collation import PostgresCollationDDLMixin
from .ddl.foreign_table import PostgresForeignTableMixin
from .ddl.routine import PostgresRoutineMixin
from .ddl.rule import PostgresRuleMixin
from .ddl.text_search import PostgresTextSearchMixin
from .ddl.publication import PostgresPublicationMixin

# DML mixins
from .dml.vacuum import PostgresVacuumMixin
from .dml.copy import PostgresCopyMixin
from .dml.stored_procedure import PostgresStoredProcedureMixin
from .dml.extended_statistics import PostgresExtendedStatisticsMixin
from .dml.advisory_lock import PostgresAdvisoryLockMixin
from .dml.locking import PostgresLockingMixin

# Type mixins
from .types.enum import EnumTypeMixin
from .types.data_type import PostgresDataTypeMixin as TypesDataTypeMixin
from .types.multirange import MultirangeMixin
from .types.full_text_search import PostgresFullTextSearchMixin
from .types.range_type import PostgresRangeTypeMixin
from .types.jsonb_enhanced import PostgresJSONBEnhancedMixin
from .types.array_enhanced import PostgresArrayEnhancedMixin
from .types.data_type_formatting import PostgresTypeFormatSupportMixin

# Extension mixins
from .extensions.pgvector import PostgresPgvectorMixin
from .extensions.postgis import PostgresPostGISMixin
from .extensions.postgis_raster import PostgresPostgisRasterMixin
from .extensions.pgrouting import PostgresPgroutingMixin
from .extensions.hstore import PostgresHstoreMixin
from .extensions.ltree import PostgresLtreeMixin
from .extensions.intarray import PostgresIntarrayMixin
from .extensions.pg_trgm import PostgresPgTrgmMixin
from .extensions.pgroonga import PostgresPgroongaMixin
from .extensions.pg_hint_plan import PostgresHintedStatementsMixin, PostgresPgHintPlanMixin
from .extensions.unaccent import PostgresUnaccentMixin
from .extensions.amcheck import PostgresAmcheckMixin
from .extensions.pageinspect import PostgresPageinspectMixin
from .extensions.pgstattuple import PostgresPgstattupleMixin
from .extensions.pg_logicalinspect import PostgresPgLogicalinspectMixin
from .extensions.pg_jsonschema import PostgresPgJsonSchemaMixin
from .extensions.timescaledb import PostgreTimescaleDBMixin
from .extensions.earthdistance import PostgresEarthdistanceMixin
from .extensions.tablefunc import PostgresTablefuncMixin
from .extensions.pg_stat_statements import PostgresPgStatStatementsMixin
from .extensions.citext import PostgresCitextMixin
from .extensions.pgcrypto import PostgresPgcryptoMixin
from .extensions.fuzzystrmatch import PostgresFuzzystrmatchMixin
from .extensions.cube import PostgresCubeMixin
from .extensions.uuid_ossp import PostgresUuidOssMixin
from .uuid import PostgresUUIDMixin
from .extensions.bloom import PostgresBloomMixin
from .extensions.btree_gin import PostgresBtreeGinMixin
from .extensions.btree_gist import PostgresBtreeGistMixin
from .extensions.pg_cron import PostgresPgCronMixin
from .extensions.pg_partman import PostgresPgPartmanMixin
from .extensions.pg_surgery import PostgresPgSurgeryMixin
from .extensions.pg_walinspect import PostgresPgWalinspectMixin
from .extensions.pglogical import PostgresPgLogicalMixin
from .extensions.pgaudit import PostgresPgauditMixin
from .extensions.pg_repack import PostgresPgRepackMixin
from .extensions.hypopg import PostgresHypoPgMixin
from .extensions.orafce import PostgresOrafceMixin
from .extensions.address_standardizer import PostgresAddressStandardizerMixin

# Additional mixins
from .query_optimization import PostgresQueryOptimizationMixin
from .data_type import PostgresDataTypeMixin
from .column_type import PostgresColumnTypeMixin
from .logical_replication import PostgresLogicalReplicationMixin
from .parallel_query import PostgresParallelQueryMixin
from .property_graph_query import PostgresPropertyGraphQueryMixin

# Per-feature mixin imports
from .cte import PostgresCTEMixin
from .window import PostgresWindowMixin
from .filter_clause import PostgresFilterMixin
from .returning import PostgresReturningMixin
from .grouping import PostgresGroupingMixin
from .explain import PostgresExplainMixin
from .merge import PostgresMergeMixin
from .upsert import PostgresUpsertMixin
from .lateral_join import PostgresLateralJoinMixin
from .set_operation import PostgresSetOperationMixin
from .ilike import PostgresILIKEMixin
from .join import PostgresJoinMixin
from .truncate import PostgresTruncateMixin
from .ddl_database import PostgresDatabaseMixin
from .schema import PostgresSchemaMixin
from .namespace import PostgresNamespaceMixin

# Deprecated alias of PostgresNamespaceMixin; kept importable so an out-of-tree
# dialect that inherited the old name keeps working.
from .catalog import PostgresCatalogMixin
from .sequence import PostgresSequenceMixin
from .transaction import PostgresTransactionMixin
from .ddl_view import PostgresViewMixin
from .xml import PostgresXMLMixin
from .collation import PostgresCollationMixin
from .ordered_set_aggregation import PostgresOrderedSetAggMixin
from .features import PostgresFeaturesMixin
from .show import PostgresShowMixin

# Introspection capability mixin
from .introspection import PostgresIntrospectionCapabilityMixin

__all__ = [
    # Core mixins
    "PostgresObjectNameMixin",
    "PostgresExtensionMixin",
    "PostgresMaterializedViewMixin",
    "PostgresTableMixin",
    "PostgresDateTimeMixin",
    "PostgresDQLMixin",
    "PostgresJSONMixin",
    "PostgresGeneratedColumnMixin",
    "PostgresIdentityColumnMixin",
    "PostgresAutoIncrementColumnMixin",
    "PostgresExpressionMixin",
    "PostgresFunctionMixin",
    "PostgresLiteralValueMixin",
    # DDL mixins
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
    # DML mixins
    "PostgresVacuumMixin",
    "PostgresCopyMixin",
    "PostgresStoredProcedureMixin",
    "PostgresExtendedStatisticsMixin",
    "PostgresAdvisoryLockMixin",
    "PostgresLockingMixin",
    # Type mixins
    "EnumTypeMixin",
    "TypesDataTypeMixin",
    "MultirangeMixin",
    "PostgresFullTextSearchMixin",
    "PostgresRangeTypeMixin",
    "PostgresJSONBEnhancedMixin",
    "PostgresArrayEnhancedMixin",
    "PostgresTypeFormatSupportMixin",
    # Extension mixins
    "PostgresPgvectorMixin",
    "PostgresPostGISMixin",
    "PostgresPostgisRasterMixin",
    "PostgresPgroutingMixin",
    "PostgresHstoreMixin",
    "PostgresLtreeMixin",
    "PostgresIntarrayMixin",
    "PostgresPgTrgmMixin",
    "PostgresPgroongaMixin",
    "PostgresHintedStatementsMixin",
    "PostgresPgHintPlanMixin",
    "PostgresUnaccentMixin",
    "PostgresAmcheckMixin",
    "PostgresPageinspectMixin",
    "PostgresPgstattupleMixin",
    "PostgresPgLogicalinspectMixin",
    "PostgresPgJsonSchemaMixin",
    "PostgreTimescaleDBMixin",
    "PostgresEarthdistanceMixin",
    "PostgresTablefuncMixin",
    "PostgresPgStatStatementsMixin",
    "PostgresCitextMixin",
    "PostgresPgcryptoMixin",
    "PostgresFuzzystrmatchMixin",
    "PostgresCubeMixin",
    "PostgresUuidOssMixin",
    "PostgresUUIDMixin",
    "PostgresBloomMixin",
    "PostgresBtreeGinMixin",
    "PostgresBtreeGistMixin",
    "PostgresPgCronMixin",
    "PostgresPgPartmanMixin",
    "PostgresPgSurgeryMixin",
    "PostgresPgWalinspectMixin",
    "PostgresPgLogicalMixin",
    "PostgresPgauditMixin",
    "PostgresPgRepackMixin",
    "PostgresHypoPgMixin",
    "PostgresOrafceMixin",
    "PostgresAddressStandardizerMixin",
    # Additional mixins
    "PostgresQueryOptimizationMixin",
    "PostgresDataTypeMixin",
    "PostgresColumnTypeMixin",
    "PostgresLogicalReplicationMixin",
    "PostgresParallelQueryMixin",
    "PostgresPropertyGraphQueryMixin",
    # Per-feature mixins
    "PostgresCTEMixin",
    "PostgresWindowMixin",
    "PostgresFilterMixin",
    "PostgresReturningMixin",
    "PostgresGroupingMixin",
    "PostgresExplainMixin",
    "PostgresMergeMixin",
    "PostgresUpsertMixin",
    "PostgresLateralJoinMixin",
    "PostgresSetOperationMixin",
    "PostgresILIKEMixin",
    "PostgresJoinMixin",
    "PostgresTruncateMixin",
    "PostgresSchemaMixin",
    "PostgresNamespaceMixin",
    "PostgresCatalogMixin",  # deprecated alias of PostgresNamespaceMixin
    "PostgresDatabaseMixin",
    "PostgresSequenceMixin",
    "PostgresTransactionMixin",
    "PostgresViewMixin",
    "PostgresXMLMixin",
    "PostgresCollationMixin",
    "PostgresOrderedSetAggMixin",
    "PostgresFeaturesMixin",
    "PostgresShowMixin",
    # Introspection capability mixin
    "PostgresIntrospectionCapabilityMixin",
]
