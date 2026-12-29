# src/rhosocial/activerecord/backend/impl/postgres/suggestion/__init__.py
"""PostgreSQL backend-suggestion implementations.

Suggestions are not expressions: the immutable suggestion values live in
``rhosocial.activerecord.backend.suggestion``. This package holds PostgreSQL's
concrete answer mixins -- which the dialect installs ahead of the core mixins
so no portable default can shadow them. Each partition operation PostgreSQL
can answer has its own module, protocol method and core value class; the
operations it cannot spell are answered by explicit refusal values, and the
five sub-operations with no child-table equivalent are structurally absent.
Shared plan readers and value constructors live in :mod:`._common`.

The migration change-point mixins (column reorder, constraint/index change,
partition scheme change) answer the frozen points added by core's change
planner.
"""

from ._common import PostgresPartitionSuggestionBase
from .batch_limits_suggestion import PG_MAX_PARAMS, PostgresBatchLimitsSuggestionMixin
from .column_reorder_suggestion import PostgresColumnReorderSuggestionMixin
from .column_type_suggestion import PostgresColumnTypeSuggestionMixin
from .create_table_suggestion import PostgresCreateTableSuggestionMixin
from .alter_table_suggestion import PostgresAlterTableSuggestionMixin
from .data_adapter_suggestion import PostgresDataAdapterSuggestionMixin
from .data_type_suggestion import PostgresDataTypeSuggestionMixin
from .data_type_suggestions import (
    POSTGRES_DATA_TYPE_SUGGESTIONS,
    POSTGRES_SPECIFIC_DATA_TYPE_SUGGESTIONS,
    PostgresDataTypeSuggestionsMixin,
)
from .dml_returning_suggestion import PostgresDMLReturningSuggestionMixin
from .drop_table_suggestion import PostgresDropTableSuggestionMixin
from .explain_format_suggestion import PostgresExplainFormatSuggestionMixin
from .function_suggestion import PostgresFunctionSuggestionMixin
from .generated_key_suggestion import PostgresGeneratedKeySuggestionMixin
from .general_suggestions import (
    PostgresCreateTableLayoutSuggestionMixin,
    PostgresStringConcatenationSuggestionMixin,
)
from .index_type_suggestion import PostgresIndexTypeSuggestionMixin
from .partition_add_suggestion import PostgresPartitionAddSuggestionMixin
from .partition_analyze_suggestion import PostgresPartitionAnalyzeSuggestionMixin
from .partition_attach_suggestion import PostgresPartitionAttachSuggestionMixin
from .partition_build_suggestion import PostgresPartitionBuildSuggestionMixin
from .partition_check_suggestion import PostgresPartitionCheckSuggestionMixin
from .partition_coalesce_suggestion import PostgresPartitionCoalesceSuggestionMixin
from .partition_detach_suggestion import PostgresPartitionDetachSuggestionMixin
from .partition_drop_suggestion import PostgresPartitionDropSuggestionMixin
from .partition_exchange_suggestion import PostgresPartitionExchangeSuggestionMixin
from .partition_merge_suggestion import PostgresPartitionMergeSuggestionMixin
from .partition_move_suggestion import PostgresPartitionMoveSuggestionMixin
from .partition_optimize_suggestion import PostgresPartitionOptimizeSuggestionMixin
from .partition_rebuild_suggestion import PostgresPartitionRebuildSuggestionMixin
from .partition_remove_partitioning_suggestion import (
    PostgresPartitionRemovePartitioningSuggestionMixin,
)
from .partition_repair_suggestion import PostgresPartitionRepairSuggestionMixin
from .partition_retention_suggestion import PostgresPartitionRetentionSuggestionMixin
from .partition_scheme_change_suggestion import PostgresPartitionSchemeChangeSuggestionMixin
from .partition_split_suggestion import PostgresPartitionSplitSuggestionMixin
from .partition_sub_add_suggestion import PostgresPartitionSubAddSuggestionMixin
from .partition_sub_drop_suggestion import PostgresPartitionSubDropSuggestionMixin
from .partition_table_drop_suggestion import PostgresPartitionTableDropSuggestionMixin
from .partition_truncate_suggestion import PostgresPartitionTruncateSuggestionMixin
from .specific_column_type_suggestion import PostgresSpecificColumnTypeSuggestionMixin
from .specific_data_adapter_suggestion import PostgresSpecificDataAdapterSuggestionMixin
from .specific_data_type_suggestion import PostgresSpecificDataTypeSuggestionMixin
from .substitute_type_suggestion import PostgresSubstituteTypeSuggestionMixin
from .table_constraint_change_suggestion import PostgresTableConstraintChangeSuggestionMixin
from .table_index_change_suggestion import PostgresTableIndexChangeSuggestionMixin
from .table_reshape_suggestion import PostgresTableReshapeSuggestionMixin
from .upsert_suggestion import PostgresUpsertSuggestionMixin

__all__ = [
    "PG_MAX_PARAMS",
    "POSTGRES_DATA_TYPE_SUGGESTIONS",
    "POSTGRES_SPECIFIC_DATA_TYPE_SUGGESTIONS",
    "PostgresBatchLimitsSuggestionMixin",
    "PostgresColumnReorderSuggestionMixin",
    "PostgresColumnTypeSuggestionMixin",
    "PostgresCreateTableLayoutSuggestionMixin",
    "PostgresCreateTableSuggestionMixin",
    "PostgresAlterTableSuggestionMixin",
    "PostgresDMLReturningSuggestionMixin",
    "PostgresDataAdapterSuggestionMixin",
    "PostgresDataTypeSuggestionMixin",
    "PostgresDataTypeSuggestionsMixin",
    "PostgresDropTableSuggestionMixin",
    "PostgresExplainFormatSuggestionMixin",
    "PostgresFunctionSuggestionMixin",
    "PostgresGeneratedKeySuggestionMixin",
    "PostgresIndexTypeSuggestionMixin",
    "PostgresPartitionAddSuggestionMixin",
    "PostgresPartitionAnalyzeSuggestionMixin",
    "PostgresPartitionAttachSuggestionMixin",
    "PostgresPartitionBuildSuggestionMixin",
    "PostgresPartitionCheckSuggestionMixin",
    "PostgresPartitionCoalesceSuggestionMixin",
    "PostgresPartitionDetachSuggestionMixin",
    "PostgresPartitionDropSuggestionMixin",
    "PostgresPartitionExchangeSuggestionMixin",
    "PostgresPartitionMergeSuggestionMixin",
    "PostgresPartitionMoveSuggestionMixin",
    "PostgresPartitionOptimizeSuggestionMixin",
    "PostgresPartitionRebuildSuggestionMixin",
    "PostgresPartitionRemovePartitioningSuggestionMixin",
    "PostgresPartitionRepairSuggestionMixin",
    "PostgresPartitionRetentionSuggestionMixin",
    "PostgresPartitionSchemeChangeSuggestionMixin",
    "PostgresPartitionSplitSuggestionMixin",
    "PostgresPartitionSubAddSuggestionMixin",
    "PostgresPartitionSubDropSuggestionMixin",
    "PostgresPartitionSuggestionBase",
    "PostgresPartitionTableDropSuggestionMixin",
    "PostgresPartitionTruncateSuggestionMixin",
    "PostgresSpecificColumnTypeSuggestionMixin",
    "PostgresSpecificDataAdapterSuggestionMixin",
    "PostgresSpecificDataTypeSuggestionMixin",
    "PostgresStringConcatenationSuggestionMixin",
    "PostgresSubstituteTypeSuggestionMixin",
    "PostgresTableConstraintChangeSuggestionMixin",
    "PostgresTableIndexChangeSuggestionMixin",
    "PostgresTableReshapeSuggestionMixin",
    "PostgresUpsertSuggestionMixin",
]
