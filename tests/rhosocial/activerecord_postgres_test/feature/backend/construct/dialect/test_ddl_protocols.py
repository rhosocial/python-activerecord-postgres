# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_ddl_protocols.py
"""Tests for PostgreSQL DDL protocol feature detection.

This module tests the protocol-based feature detection methods:
- PostgresPartitionSupport
- PostgresCommentSupport
- PostgresIndexSupport
- PostgresMaterializedViewSupport
- PostgresPolicySupport
"""
import pytest  # noqa: F401

from rhosocial.activerecord.backend.dialect.protocols import (
    AlterDomainSupport,
    AlterTypeSupport,
    CreateDomainSupport,
    CreateTypeSupport,
    DropDomainSupport,
    DropTypeSupport,
    TypeObjectSupport,
)
from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.dialect.mixins import DomainMixin, UserDefinedTypeMixin
from rhosocial.activerecord.backend.expression.value_types.parameter import Parameter
from rhosocial.activerecord.backend.expression.statements.ddl_domain import (
    DomainCheckConstraint,
    DomainValueExpression,
)
from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect
from rhosocial.activerecord.backend.impl.postgres.expression.statements.ddl import (
    PostgresAddDomainCheckAction,
    PostgresCompositeTypeDefinition,
    PostgresEnumTypeDefinition,
    PostgresRangeTypeDefinition,
    PostgresBaseTypeDefinition,
    PostgresRenameEnumValueAction,
    PostgresSetTypePropertiesAction,
    PostgresShellTypeDefinition,
)
from rhosocial.activerecord.backend.impl.postgres.mixins.ddl.domain import PostgresDomainMixin
from rhosocial.activerecord.backend.impl.postgres.mixins.ddl.partition import PostgresPartitionMixin
from rhosocial.activerecord.backend.impl.postgres.mixins.ddl.partition_maintenance import (
    PostgresPartitionMaintenanceMixin,
)
from rhosocial.activerecord.backend.impl.postgres.mixins.ddl.type import PostgresTypeMixin
from rhosocial.activerecord.backend.impl.postgres.protocols.ddl.domain import PostgresDomainSupport
from rhosocial.activerecord.backend.impl.postgres.protocols.ddl.type import PostgresTypeSupport


class TestPartitionSupportFeatureDetection:
    """Test PostgresPartitionSupport feature detection methods."""

    def test_supports_table_partitioning_pg9(self):
        """Declarative table partitioning requires PG 10+."""
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_table_partitioning() is False

    def test_supports_table_partitioning_pg10(self):
        """PostgreSQL 10 supports declarative table partitioning."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_table_partitioning() is True

    def test_supports_hash_table_partitioning_pg10(self):
        """HASH partitioning requires PG 11+."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_hash_table_partitioning() is False

    def test_supports_hash_table_partitioning_pg11(self):
        """PostgreSQL 11 supports HASH partitioning."""
        dialect = PostgresDialect(version=(11, 0, 0))
        assert dialect.supports_hash_table_partitioning() is True

    def test_supports_partitioned_table_creation_pg9(self):
        """Declarative partitioned table creation requires PG 10+."""
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_partitioned_table_creation() is False

    def test_supports_partitioned_table_creation_pg10(self):
        """PostgreSQL 10 supports partitioned parent table creation."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_partitioned_table_creation() is True

    def test_supports_range_and_list_partitioning_pg10(self):
        """PostgreSQL 10 supports RANGE and LIST partitioning."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_range_table_partitioning() is True
        assert dialect.supports_list_table_partitioning() is True

    def test_subpartitioning_pg10(self):
        """Nested partitioning is available with PostgreSQL 10+."""
        assert PostgresDialect(version=(9, 6, 0)).supports_subpartitioning() is False
        assert PostgresDialect(version=(10, 0, 0)).supports_subpartitioning() is True

    def test_partition_introspection_pg9(self):
        """Partition metadata introspection follows declarative partitioning support."""
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_partition_metadata_introspection() is False

    def test_partition_introspection_pg10(self):
        """PostgreSQL 10 supports partition metadata through pg_catalog."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_partition_metadata_introspection() is True

    def test_partition_maintenance_capabilities_pg9(self):
        """Generic partition maintenance capabilities require PG 10+."""
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_add_partition() is False
        assert dialect.supports_drop_partition() is False
        assert dialect.supports_truncate_partition() is False
        assert dialect.supports_attach_partition() is False
        assert dialect.supports_detach_partition() is False

    def test_partition_maintenance_capabilities_pg10(self):
        """PostgreSQL maps generic maintenance capabilities to PG operations."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_add_partition() is True
        assert dialect.supports_drop_partition() is True
        assert dialect.supports_truncate_partition() is True
        assert dialect.supports_attach_partition() is True
        assert dialect.supports_detach_partition() is True
        assert dialect.supports_reorganize_partition() is False

    def test_supports_default_partition_pg10(self):
        """DEFAULT partition requires PG 11+."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_default_partition() is False

    def test_supports_default_partition_pg11(self):
        """PostgreSQL 11 supports DEFAULT partition."""
        dialect = PostgresDialect(version=(11, 0, 0))
        assert dialect.supports_default_partition() is True

    def test_supports_partition_key_update_pg10(self):
        """Partition key update requires PG 11+."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_partition_key_update() is False

    def test_supports_partition_key_update_pg11(self):
        """PostgreSQL 11 supports partition key update."""
        dialect = PostgresDialect(version=(11, 0, 0))
        assert dialect.supports_partition_key_update() is True

    def test_supports_detach_partition_concurrently_pg13(self):
        """CONCURRENTLY DETACH requires PG 14+."""
        dialect = PostgresDialect(version=(13, 0, 0))
        assert dialect.supports_detach_partition_concurrently() is False

    def test_supports_detach_partition_concurrently_pg14(self):
        """PostgreSQL 14 supports CONCURRENTLY DETACH."""
        dialect = PostgresDialect(version=(14, 0, 0))
        assert dialect.supports_detach_partition_concurrently() is True

    def test_supports_attach_partition_concurrently_pg13(self):
        """CONCURRENTLY ATTACH requires PG 14+."""
        dialect = PostgresDialect(version=(13, 0, 0))
        assert dialect.supports_attach_partition_concurrently() is False

    def test_supports_attach_partition_concurrently_pg14(self):
        """CONCURRENTLY ATTACH remains disabled on PostgreSQL 14+."""
        dialect = PostgresDialect(version=(14, 0, 0))
        assert dialect.supports_attach_partition_concurrently() is False

    def test_supports_partition_bounds_expression_pg11(self):
        """Partition bounds expression requires PG 12+."""
        dialect = PostgresDialect(version=(11, 0, 0))
        assert dialect.supports_partition_bounds_expression() is False

    def test_supports_partition_bounds_expression_pg12(self):
        """PostgreSQL 12 supports partition bounds expression."""
        dialect = PostgresDialect(version=(12, 0, 0))
        assert dialect.supports_partition_bounds_expression() is True

    def test_supports_partitionwise_join_pg10(self):
        """Partitionwise join requires PG 11+."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_partitionwise_join() is False

    def test_supports_partitionwise_join_pg11(self):
        """PostgreSQL 11 supports partitionwise join."""
        dialect = PostgresDialect(version=(11, 0, 0))
        assert dialect.supports_partitionwise_join() is True

    def test_supports_partitionwise_aggregate_pg10(self):
        """Partitionwise aggregate requires PG 11+."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_partitionwise_aggregate() is False

    def test_supports_partitionwise_aggregate_pg11(self):
        """PostgreSQL 11 supports partitionwise aggregate."""
        dialect = PostgresDialect(version=(11, 0, 0))
        assert dialect.supports_partitionwise_aggregate() is True


class TestPartitionMixinDirect:
    """Test PostgresPartitionMixin partition capability methods directly."""

    class _Host:
        version = (15, 0, 0)

        def version_at_least(self, floor):
            return self.version >= floor

    class _Pg10Host:
        version = (10, 0, 0)

        def version_at_least(self, floor):
            return self.version >= floor

    class _LowHost:
        version = (9, 6, 0)

        def version_at_least(self, floor):
            return self.version >= floor

    class _PartitionMixin(_Host, PostgresPartitionMaintenanceMixin, PostgresPartitionMixin):
        pass

    class _PartitionMixinPg10(_Pg10Host, PostgresPartitionMaintenanceMixin, PostgresPartitionMixin):
        pass

    class _PartitionMixinLow(_LowHost, PostgresPartitionMaintenanceMixin, PostgresPartitionMixin):
        pass

    def test_supports_table_partitioning_direct(self):
        """PostgreSQL 15 supports declarative table partitioning."""
        assert self._PartitionMixin().supports_table_partitioning() is True

    def test_supports_table_partitioning_low(self):
        """PostgreSQL 9.6 does not support declarative table partitioning."""
        assert self._PartitionMixinLow().supports_table_partitioning() is False

    def test_supports_partitioned_table_creation_direct(self):
        """Partitioned parent table creation follows table partitioning."""
        assert self._PartitionMixin().supports_partitioned_table_creation() is True
        assert self._PartitionMixinLow().supports_partitioned_table_creation() is False

    def test_supports_range_and_list_partitioning_direct(self):
        """PostgreSQL 10 supports RANGE and LIST partitioning."""
        mixin = self._PartitionMixinPg10()
        assert mixin.supports_range_table_partitioning() is True
        assert mixin.supports_list_table_partitioning() is True

    def test_supports_hash_table_partitioning_direct(self):
        """HASH table partitioning follows PostgreSQL 11+ support."""
        assert self._PartitionMixin().supports_hash_table_partitioning() is True
        assert self._PartitionMixinPg10().supports_hash_table_partitioning() is False

    def test_subpartitioning_direct(self):
        """Nested partitioning follows declarative partitioning support."""
        assert self._PartitionMixin().supports_subpartitioning() is True
        assert self._PartitionMixinPg10().supports_subpartitioning() is True
        assert self._PartitionMixinLow().supports_subpartitioning() is False

    def test_partition_introspection_direct(self):
        """Partition metadata introspection follows table partitioning support."""
        assert self._PartitionMixin().supports_partition_metadata_introspection() is True
        assert self._PartitionMixinLow().supports_partition_metadata_introspection() is False

    def test_partition_maintenance_capabilities_direct(self):
        """Generic partition maintenance capabilities map to PostgreSQL operations."""
        mixin = self._PartitionMixin()
        assert mixin.supports_add_partition() is True
        assert mixin.supports_drop_partition() is True
        assert mixin.supports_truncate_partition() is True
        assert mixin.supports_attach_partition() is True
        assert mixin.supports_detach_partition() is True
        assert mixin.supports_reorganize_partition() is False

    def test_supports_attach_partition_concurrently_direct(self):
        """CONCURRENTLY ATTACH is always disabled."""
        assert self._PartitionMixin().supports_attach_partition_concurrently() is False
        assert self._PartitionMixinPg10().supports_attach_partition_concurrently() is False


class TestIndexSupportFeatureDetection:
    """Test PostgresIndexSupport feature detection methods."""

    def test_supports_safe_hash_index_pg9(self):
        """Hash index WAL requires PG 10+."""
        dialect = PostgresDialect(version=(9, 0, 0))
        assert dialect.supports_safe_hash_index() is False

    def test_supports_safe_hash_index_pg10(self):
        """PostgreSQL 10 supports safe hash indexes."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_safe_hash_index() is True

    def test_supports_parallel_create_index_pg10(self):
        """Parallel CREATE INDEX requires PG 11+."""
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_parallel_create_index() is False

    def test_supports_parallel_create_index_pg11(self):
        """PostgreSQL 11 supports parallel CREATE INDEX."""
        dialect = PostgresDialect(version=(11, 0, 0))
        assert dialect.supports_parallel_create_index() is True

    def test_supports_gist_include_pg11(self):
        """GiST INCLUDE requires PG 12+."""
        dialect = PostgresDialect(version=(11, 0, 0))
        assert dialect.supports_gist_include() is False

    def test_supports_gist_include_pg12(self):
        """PostgreSQL 12 supports GiST INCLUDE."""
        dialect = PostgresDialect(version=(12, 0, 0))
        assert dialect.supports_gist_include() is True

    def test_supports_reindex_concurrently_pg11(self):
        """REINDEX CONCURRENTLY requires PG 12+."""
        dialect = PostgresDialect(version=(11, 0, 0))
        assert dialect.supports_reindex_concurrently() is False

    def test_supports_reindex_concurrently_pg12(self):
        """PostgreSQL 12 supports REINDEX CONCURRENTLY."""
        dialect = PostgresDialect(version=(12, 0, 0))
        assert dialect.supports_reindex_concurrently() is True

    def test_supports_btree_deduplication_pg12(self):
        """B-tree deduplication requires PG 13+."""
        dialect = PostgresDialect(version=(12, 0, 0))
        assert dialect.supports_btree_deduplication() is False

    def test_supports_btree_deduplication_pg13(self):
        """PostgreSQL 13 supports B-tree deduplication."""
        dialect = PostgresDialect(version=(13, 0, 0))
        assert dialect.supports_btree_deduplication() is True

    def test_supports_brin_multivalue_pg13(self):
        """BRIN multivalue requires PG 14+."""
        dialect = PostgresDialect(version=(13, 0, 0))
        assert dialect.supports_brin_multivalue() is False

    def test_supports_brin_multivalue_pg14(self):
        """PostgreSQL 14 supports BRIN multivalue."""
        dialect = PostgresDialect(version=(14, 0, 0))
        assert dialect.supports_brin_multivalue() is True

    def test_supports_brin_bloom_pg13(self):
        """BRIN bloom requires PG 14+."""
        dialect = PostgresDialect(version=(13, 0, 0))
        assert dialect.supports_brin_bloom() is False

    def test_supports_brin_bloom_pg14(self):
        """PostgreSQL 14 supports BRIN bloom."""
        dialect = PostgresDialect(version=(14, 0, 0))
        assert dialect.supports_brin_bloom() is True

    def test_supports_spgist_include_pg13(self):
        """SP-GiST INCLUDE requires PG 14+."""
        dialect = PostgresDialect(version=(13, 0, 0))
        assert dialect.supports_spgist_include() is False

    def test_supports_spgist_include_pg14(self):
        """PostgreSQL 14 supports SP-GiST INCLUDE."""
        dialect = PostgresDialect(version=(14, 0, 0))
        assert dialect.supports_spgist_include() is True


class TestMaterializedViewSupportFeatureDetection:
    """Test PostgresMaterializedViewSupport feature detection methods."""

    def test_supports_materialized_view_concurrent_refresh_pg93(self):
        """CONCURRENTLY refresh requires PG 9.4+."""
        dialect = PostgresDialect(version=(9, 3, 0))
        assert dialect.supports_materialized_view_concurrent_refresh() is False

    def test_supports_materialized_view_concurrent_refresh_pg94(self):
        """PostgreSQL 9.4 supports CONCURRENTLY refresh."""
        dialect = PostgresDialect(version=(9, 4, 0))
        assert dialect.supports_materialized_view_concurrent_refresh() is True


class TestVacuumFeatureDetection:
    """Test PostgresVacuumMixin feature detection methods."""

    def test_supports_parallel_vacuum_pg12(self):
        """Parallel VACUUM requires PG 13+."""
        dialect = PostgresDialect(version=(12, 0, 0))
        assert dialect.supports_parallel_vacuum() is False

    def test_supports_parallel_vacuum_pg13(self):
        """PostgreSQL 13 supports parallel VACUUM."""
        dialect = PostgresDialect(version=(13, 0, 0))
        assert dialect.supports_parallel_vacuum() is True

    def test_supports_index_cleanup_auto_pg13(self):
        """INDEX_CLEANUP requires PG 14+."""
        dialect = PostgresDialect(version=(13, 0, 0))
        assert dialect.supports_index_cleanup_auto() is False

    def test_supports_index_cleanup_auto_pg14(self):
        """PostgreSQL 14 supports INDEX_CLEANUP."""
        dialect = PostgresDialect(version=(14, 0, 0))
        assert dialect.supports_index_cleanup_auto() is True

    def test_supports_vacuum_process_toast_pg13(self):
        """PROCESS_TOAST requires PG 14+."""
        dialect = PostgresDialect(version=(13, 0, 0))
        assert dialect.supports_vacuum_process_toast() is False

    def test_supports_vacuum_process_toast_pg14(self):
        """PostgreSQL 14 supports PROCESS_TOAST."""
        dialect = PostgresDialect(version=(14, 0, 0))
        assert dialect.supports_vacuum_process_toast() is True


class TestProtocolRuntimeCheckable:
    """Test that protocols are runtime checkable."""

    def test_postgres_partition_support_is_runtime_checkable(self):
        """PostgresPartitionSupport should be runtime checkable."""
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresPartitionSupport,
        )

        dialect = PostgresDialect(version=(14, 0, 0))
        assert isinstance(dialect, PostgresPartitionSupport)

    def test_postgres_comment_support_is_runtime_checkable(self):
        """PostgresCommentSupport should be runtime checkable."""
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresCommentSupport,
        )
        dialect = PostgresDialect(version=(14, 0, 0))
        assert isinstance(dialect, PostgresCommentSupport)

    def test_postgres_index_support_is_runtime_checkable(self):
        """PostgresIndexSupport should be runtime checkable."""
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresIndexSupport,
        )
        dialect = PostgresDialect(version=(14, 0, 0))
        assert isinstance(dialect, PostgresIndexSupport)

    def test_postgres_materialized_view_support_is_runtime_checkable(self):
        """PostgresMaterializedViewSupport should be runtime checkable."""
        from rhosocial.activerecord.backend.impl.postgres.protocols import (
            PostgresMaterializedViewSupport,
        )
        dialect = PostgresDialect(version=(14, 0, 0))
        assert isinstance(dialect, PostgresMaterializedViewSupport)

    def test_postgres_policy_support_is_runtime_checkable(self):
        """PostgresPolicySupport should be runtime checkable."""
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresPolicySupport,
        )
        # Versions >= 9.5 should satisfy the Protocol
        dialect = PostgresDialect(version=(14, 0, 0))
        assert isinstance(dialect, PostgresPolicySupport)

    def test_postgres_policy_support_rejected_on_unsupported_version(self):
        """Pre-9.5 dialects still satisfy Protocol methods (no attributes
        differ structurally), but capability switches report False."""
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresPolicySupport,
        )
        dialect = PostgresDialect(version=(9, 4, 0))
        # Structural isinstance still passes (Protocol only checks method
        # presence, not version gates), but capability report is False:
        assert dialect.supports_create_policy() is False
        # The Protocol *presence* is still satisfied (the methods exist):
        assert isinstance(dialect, PostgresPolicySupport)


class TestPostgresRlsConfigFeatureDetection:
    """Test PostgresRlsConfigSupport feature detection methods."""

    def test_rls_enable_disable_pg94(self):
        dialect = PostgresDialect(version=(9, 4, 0))
        assert dialect.supports_rls_enable_disable() is False

    def test_rls_enable_disable_pg95(self):
        dialect = PostgresDialect(version=(9, 5, 0))
        assert dialect.supports_rls_enable_disable() is True
        assert dialect.supports_rls_force() is True
        assert dialect.supports_rls_enable_always() is True

    def test_rls_support_is_runtime_checkable(self):
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresRlsConfigSupport,
        )
        assert isinstance(PostgresDialect(version=(14, 0, 0)), PostgresRlsConfigSupport)


class TestPostgresAlterTableSettingsFeatureDetection:
    """Test PostgresAlterTableSettingsSupport feature detection methods."""

    def test_table_logging_switch_pg95(self):
        dialect = PostgresDialect(version=(9, 5, 0))
        assert dialect.supports_table_logging_switch() is False

    def test_table_logging_switch_pg96(self):
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_table_logging_switch() is True
        assert dialect.supports_table_set_access_method() is False

    def test_table_set_access_method_pg15(self):
        dialect = PostgresDialect(version=(15, 0, 0))
        assert dialect.supports_table_set_access_method() is True

    def test_alter_table_settings_support_is_runtime_checkable(self):
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresAlterTableSettingsSupport,
        )
        assert isinstance(
            PostgresDialect(version=(14, 0, 0)), PostgresAlterTableSettingsSupport
        )


class TestPostgresClusterFeatureDetection:
    """Test PostgresClusterSupport feature detection methods."""

    def test_cluster_pg95(self):
        dialect = PostgresDialect(version=(9, 5, 0))
        assert dialect.supports_cluster() is False

    def test_cluster_pg96(self):
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_cluster() is True

    def test_cluster_support_is_runtime_checkable(self):
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresClusterSupport,
        )
        assert isinstance(PostgresDialect(version=(14, 0, 0)), PostgresClusterSupport)


class TestDomainFeatureDetection:
    """Test PostgresDomainSupport feature detection methods."""

    def test_domain_pg95(self):
        dialect = PostgresDialect(version=(9, 5, 0))
        assert dialect.supports_create_domain() is False

    def test_domain_pg96(self):
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_create_domain() is True

    def test_domain_support_is_runtime_checkable(self):
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresDomainSupport,
        )
        assert isinstance(PostgresDialect(version=(14, 0, 0)), PostgresDomainSupport)


class TestCollationDDLFeatureDetection:
    """Test PostgresCollationDDLSupport feature detection methods."""

    def test_collation_ddl_pg95(self):
        dialect = PostgresDialect(version=(9, 5, 0))
        assert dialect.supports_collation_ddl() is False

    def test_collation_ddl_pg96(self):
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_collation_ddl() is True

    def test_collation_ddl_support_is_runtime_checkable(self):
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresCollationDDLSupport,
        )
        assert isinstance(PostgresDialect(version=(14, 0, 0)), PostgresCollationDDLSupport)


class TestPostgresForeignTableDDLFeatureDetection:
    """Test PostgresForeignTableDDLSupport feature detection methods."""

    def test_foreign_table_ddl_pg95(self):
        dialect = PostgresDialect(version=(9, 5, 0))
        assert dialect.supports_foreign_table_ddl() is False

    def test_foreign_table_ddl_pg96(self):
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_foreign_table_ddl() is True

    def test_foreign_table_ddl_support_is_runtime_checkable(self):
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresForeignTableDDLSupport,
        )
        assert isinstance(
            PostgresDialect(version=(14, 0, 0)), PostgresForeignTableDDLSupport
        )


class TestRoutineDDLFeatureDetection:
    """Test PostgresRoutineDDLSupport feature detection methods."""

    def test_routine_ddl_pg95(self):
        dialect = PostgresDialect(version=(9, 5, 0))
        assert dialect.supports_function_ddl() is False
        assert dialect.supports_aggregate_ddl() is False

    def test_routine_ddl_pg96(self):
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_function_ddl() is True
        assert dialect.supports_aggregate_ddl() is True

    def test_routine_ddl_support_is_runtime_checkable(self):
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresRoutineDDLSupport,
        )
        assert isinstance(PostgresDialect(version=(14, 0, 0)), PostgresRoutineDDLSupport)


class TestPostgresPublicationFeatureDetection:
    """Test PostgresPublicationSupport feature detection methods."""

    def test_publication_pg99(self):
        dialect = PostgresDialect(version=(9, 6, 0))
        assert dialect.supports_publication() is False
        assert dialect.supports_subscription() is False

    def test_publication_pg100(self):
        dialect = PostgresDialect(version=(10, 0, 0))
        assert dialect.supports_publication() is True
        assert dialect.supports_subscription() is True

    def test_publication_support_is_runtime_checkable(self):
        from rhosocial.activerecord.backend.impl.postgres.protocols.ddl import (
            PostgresPublicationSupport,
        )
        assert isinstance(PostgresDialect(version=(14, 0, 0)), PostgresPublicationSupport)


class TestDdlVersionBaselineCoverage:
    """Version-boundary sweep across the plan's supported baseline 9.6–19.

    Plan §6.3 requires capability switches be exercised at
    9.6 / 10 / 11 / 14 / 15 / 17 / 19 — not just the historical 9.4/9.5 set.
    """

    def test_baseline_96(self):
        d = PostgresDialect(version=(9, 6, 0))
        assert d.supports_rls_enable_disable() is True
        assert d.supports_table_logging_switch() is True
        assert d.supports_cluster() is True
        assert d.supports_create_domain() is True
        assert d.supports_collation_ddl() is True
        assert d.supports_foreign_table_ddl() is True
        assert d.supports_function_ddl() is True
        assert d.supports_aggregate_ddl() is True
        assert d.supports_unlogged_table() is True
        assert d.supports_publication() is False
        assert d.supports_subscription() is False

    def test_baseline_10(self):
        d = PostgresDialect(version=(10, 0, 0))
        assert d.supports_publication() is True
        assert d.supports_subscription() is True

    def test_baseline_11(self):
        d = PostgresDialect(version=(11, 0, 0))
        assert d.supports_publication() is True
        assert d.supports_subscription() is True
        assert d.supports_create_domain() is True

    def test_baseline_14(self):
        d = PostgresDialect(version=(14, 0, 0))
        assert d.supports_cluster() is True
        assert d.supports_function_ddl() is True

    def test_baseline_15(self):
        d = PostgresDialect(version=(15, 0, 0))
        assert d.supports_table_set_access_method() is True

    def test_baseline_17(self):
        d = PostgresDialect(version=(17, 0, 0))
        assert d.supports_unlogged_table() is True
        assert d.supports_rls_enable_always() is True
        assert d.supports_table_set_access_method() is True

    def test_baseline_19(self):
        d = PostgresDialect(version=(19, 0, 0))
        assert d.supports_table_set_access_method() is True
        assert d.supports_subscription() is True
        assert d.supports_create_domain() is True
        assert d.supports_collation_ddl() is True
        assert d.supports_publication() is True


class TestTypeDomainProtocols:
    def test_protocol_derivation_and_runtime_support(self):
        # Core split the former umbrella protocols into one per statement
        # expression, so a backend protocol derives from each it restates.
        for generic in (CreateTypeSupport, AlterTypeSupport, DropTypeSupport):
            assert issubclass(PostgresTypeSupport, generic)
        for generic in (CreateDomainSupport, AlterDomainSupport, DropDomainSupport):
            assert issubclass(PostgresDomainSupport, generic)
        # Naming a type is separate from declaring one, and both apply here.
        # ``issubclass`` refuses protocols with non-method members (the naming
        # protocols carry ``separator``), so assert the derivation via the MRO.
        assert TypeObjectSupport in PostgresTypeSupport.__mro__
        dialect = PostgresDialect(version=(14, 0, 0))
        assert isinstance(dialect, PostgresTypeSupport)
        assert isinstance(dialect, TypeObjectSupport)
        assert isinstance(dialect, PostgresDomainSupport)

    def test_postgres_mixins_precede_core_mro(self):
        mro = PostgresDialect.__mro__
        assert mro.index(PostgresTypeMixin) < mro.index(UserDefinedTypeMixin)
        assert mro.index(PostgresDomainMixin) < mro.index(DomainMixin)
        # The protocols are declarations, not bases. They are satisfied
        # structurally by the mixins above, so listing them would only add
        # ellipsis stubs to the MRO -- and a stub is not an implementation.
        assert PostgresTypeSupport not in mro
        assert PostgresDomainSupport not in mro
        assert CreateTypeSupport not in mro
        assert CreateDomainSupport not in mro

    def test_dialect_initializes_core_validation_state(self) -> None:
        dialect = PostgresDialect(version=(14, 0, 0))
        assert dialect.strict_validation is True

    def test_type_definitions_are_explicitly_registered(self):
        dialect = PostgresDialect(version=(14, 0, 0))
        definitions = (
            PostgresCompositeTypeDefinition,
            PostgresEnumTypeDefinition,
            PostgresRangeTypeDefinition,
            PostgresBaseTypeDefinition,
            PostgresShellTypeDefinition,
        )
        assert dialect.supported_type_definitions() == definitions
        assert all(item in definitions for item in dialect.supported_type_definitions())

    def test_type_capability_version_gates(self):
        old = PostgresDialect(version=(9, 5, 0))
        baseline = PostgresDialect(version=(9, 6, 0))
        assert old.supports_type_objects() is False
        assert baseline.supports_type_objects() is True
        assert baseline.supports_create_type_if_not_exists() is False
        assert baseline.supports_create_type_or_replace() is False
        assert baseline.supports_alter_type_if_exists() is False
        assert baseline.supports_drop_type_if_exists() is True
        assert baseline.supports_drop_type_cascade() is True
        assert baseline.supports_drop_type_restrict() is True

    def test_multirange_data_type_gates(self):
        pg13 = PostgresDialect(version=(13, 0, 0))
        pg14 = PostgresDialect(version=(14, 0, 0))
        assert pg13.supports_multirange_type() is False
        assert pg13.supports_multirange() is False
        assert pg13.supports_multirange_constructor() is False
        assert pg13.supports_data_type_postgres_int4multirange() is False
        with pytest.raises(UnsupportedFeatureError, match="INT4MULTIRANGE"):
            pg13.format_data_type_postgres_int4multirange(None)
        assert pg14.supports_multirange_type() is True
        assert pg14.supports_multirange() is True
        assert pg14.supports_multirange_constructor() is True
        assert pg14.supports_data_type_postgres_int4multirange() is True

    def test_type_action_version_gates(self):
        pg96 = PostgresDialect(version=(9, 6, 0))
        pg100 = PostgresDialect(version=(10, 0, 0))
        pg12 = PostgresDialect(version=(12, 0, 0))
        pg13 = PostgresDialect(version=(13, 0, 0))
        rename_96 = PostgresRenameEnumValueAction(pg96, "old", "new")
        with pytest.raises(UnsupportedFeatureError, match="RENAME VALUE"):
            pg96.format_type_alter_action(rename_96)
        rename_100 = PostgresRenameEnumValueAction(pg100, "old", "new")
        assert pg100.format_type_alter_action(rename_100) == (
            "RENAME VALUE 'old' TO 'new'",
            (),
        )
        settings_12 = PostgresSetTypePropertiesAction(pg12, {"RECEIVE": "public.recv"})
        with pytest.raises(UnsupportedFeatureError, match="SET properties"):
            pg12.format_type_alter_action(settings_12)
        settings_13 = PostgresSetTypePropertiesAction(pg13, {"RECEIVE": "public.recv"})
        assert pg13.format_type_alter_action(settings_13)[0].startswith("SET (")

    def test_domain_capability_gates_and_actions(self):
        old = PostgresDialect(version=(9, 5, 0))
        baseline = PostgresDialect(version=(9, 6, 0))
        assert old.supports_domains() is False
        assert baseline.supports_create_domain() is True
        assert baseline.supports_alter_domain() is True
        assert baseline.supports_drop_domain() is True
        assert baseline.supports_drop_domain_if_exists() is True
        assert baseline.supports_drop_domain_cascade() is True
        assert baseline.supports_drop_domain_restrict() is True
        check = DomainCheckConstraint(
            baseline,
            DomainValueExpression(baseline) > Parameter(baseline, 0, inline=True),
        )
        add_check = PostgresAddDomainCheckAction(baseline, check)
        assert baseline.format_domain_alter_action(add_check)[0].startswith("ADD CHECK")
        assert isinstance(check, DomainCheckConstraint)

    def test_unsupported_94_rejects_unlogged(self):
        d = PostgresDialect(version=(9, 4, 0))
        assert d.supports_unlogged_table() is False