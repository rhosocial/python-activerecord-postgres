# src/rhosocial/activerecord/backend/impl/postgres/suggestion/__init__.py
"""PostgreSQL backend-suggestion implementations.

Suggestions are not expressions: the immutable suggestion values live in
``rhosocial.activerecord.backend.suggestion``. This package holds PostgreSQL's
concrete answer mixins -- which the dialect installs ahead of the core mixins
so no portable default can shadow them. The eight partition answer mixins each
live in their own module and share the helpers on
:class:`PostgresPartitionSuggestionBase`; the four migration change-point
mixins (column reorder, constraint/index change, partition scheme change) answer
the frozen points added by core's change planner.
"""

from ._common import PostgresPartitionSuggestionBase
from .column_reorder_suggestion import PostgresColumnReorderSuggestionMixin
from .column_type_suggestion import PostgresColumnTypeSuggestionMixin
from .data_adapter_suggestion import PostgresDataAdapterSuggestionMixin
from .data_type_suggestion import PostgresDataTypeSuggestionMixin
from .data_type_suggestions import (
    POSTGRES_DATA_TYPE_SUGGESTIONS,
    POSTGRES_SPECIFIC_DATA_TYPE_SUGGESTIONS,
    PostgresDataTypeSuggestionsMixin,
)
from .specific_column_type_suggestion import PostgresSpecificColumnTypeSuggestionMixin
from .specific_data_adapter_suggestion import PostgresSpecificDataAdapterSuggestionMixin
from .specific_data_type_suggestion import PostgresSpecificDataTypeSuggestionMixin
from .explain_format_suggestion import PostgresExplainFormatSuggestionMixin
from .function_suggestion import PostgresFunctionSuggestionMixin
from .index_type_suggestion import PostgresIndexTypeSuggestionMixin
from .general_suggestions import (
    PostgresCreateTableLayoutSuggestionMixin,
    PostgresStringConcatenationSuggestionMixin,
)
from .dml_returning_suggestion import PostgresDMLReturningSuggestionMixin
from .generated_key_suggestion import PostgresGeneratedKeySuggestionMixin
from .batch_limits_suggestion import PG_MAX_PARAMS, PostgresBatchLimitsSuggestionMixin
from .partition_add_suggestion import PostgresPartitionAddSuggestionMixin
from .partition_build_suggestion import PostgresPartitionBuildSuggestionMixin
from .partition_drop_suggestion import PostgresPartitionDropSuggestionMixin
from .partition_merge_suggestion import PostgresPartitionMergeSuggestionMixin
from .partition_retention_suggestion import PostgresPartitionRetentionSuggestionMixin
from .partition_split_suggestion import PostgresPartitionSplitSuggestionMixin
from .partition_table_alter_suggestion import PostgresPartitionTableAlterSuggestionMixin
from .partition_table_drop_suggestion import PostgresPartitionTableDropSuggestionMixin
from .partition_scheme_change_suggestion import PostgresPartitionSchemeChangeSuggestionMixin
from .substitute_type_suggestion import PostgresSubstituteTypeSuggestionMixin
from .table_constraint_change_suggestion import PostgresTableConstraintChangeSuggestionMixin
from .table_index_change_suggestion import PostgresTableIndexChangeSuggestionMixin

__all__ = [
    "PG_MAX_PARAMS",
    "POSTGRES_DATA_TYPE_SUGGESTIONS",
    "POSTGRES_SPECIFIC_DATA_TYPE_SUGGESTIONS",
    "PostgresColumnReorderSuggestionMixin",
    "PostgresColumnTypeSuggestionMixin",
    "PostgresDataAdapterSuggestionMixin",
    "PostgresDataTypeSuggestionMixin",
    "PostgresDataTypeSuggestionsMixin",
    "PostgresSpecificColumnTypeSuggestionMixin",
    "PostgresSpecificDataAdapterSuggestionMixin",
    "PostgresSpecificDataTypeSuggestionMixin",
    "PostgresExplainFormatSuggestionMixin",
    "PostgresFunctionSuggestionMixin",
    "PostgresIndexTypeSuggestionMixin",
    "PostgresCreateTableLayoutSuggestionMixin",
    "PostgresStringConcatenationSuggestionMixin",
    "PostgresDMLReturningSuggestionMixin",
    "PostgresGeneratedKeySuggestionMixin",
    "PostgresBatchLimitsSuggestionMixin",
    "PostgresPartitionSuggestionBase",
    "PostgresPartitionAddSuggestionMixin",
    "PostgresPartitionBuildSuggestionMixin",
    "PostgresPartitionDropSuggestionMixin",
    "PostgresPartitionMergeSuggestionMixin",
    "PostgresPartitionRetentionSuggestionMixin",
    "PostgresPartitionSplitSuggestionMixin",
    "PostgresPartitionTableAlterSuggestionMixin",
    "PostgresPartitionTableDropSuggestionMixin",
    "PostgresPartitionSchemeChangeSuggestionMixin",
    "PostgresSubstituteTypeSuggestionMixin",
    "PostgresTableConstraintChangeSuggestionMixin",
    "PostgresTableIndexChangeSuggestionMixin",
]
