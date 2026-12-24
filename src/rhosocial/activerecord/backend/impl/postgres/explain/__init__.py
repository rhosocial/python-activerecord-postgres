# src/rhosocial/activerecord/backend/impl/postgres/explain/__init__.py
"""PostgreSQL-specific EXPLAIN result types."""

from rhosocial.activerecord.backend.explain.usage import IndexUsage

from .types import (
    PostgresExplainPlanLine,
    PostgresExplainPlanNode,
    PostgresExplainResult,
    PostgresPlanAccessSummary,
    PostgresPlanNodeCatalogue,
    PostgresPlanNodeKind,
    PostgresPlanRelationAccess,
    PostgresPlanTextNode,
    PostgresPlanTextTree,
)

__all__ = [
    "IndexUsage",
    "PostgresExplainPlanLine",
    "PostgresExplainPlanNode",
    "PostgresExplainResult",
    "PostgresPlanAccessSummary",
    "PostgresPlanNodeCatalogue",
    "PostgresPlanNodeKind",
    "PostgresPlanRelationAccess",
    "PostgresPlanTextNode",
    "PostgresPlanTextTree",
]
