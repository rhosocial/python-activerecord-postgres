# tests/rhosocial/activerecord_postgres_test/feature/rules/backend/conftest.py
from __future__ import annotations

import importlib

import pytest

from rhosocial.activerecord.backend.expression_registry import ExpressionRegistry
from rhosocial.activerecord.backend.impl.postgres.expression_registry import (
    POSTGRES_EXPRESSION_REGISTRY,
)
from rhosocial.activerecord.testsuite.feature.rules.backend.support import impl_root_of
from rhosocial.activerecord.testsuite.feature.rules.contracts.subject import (
    ExpressionSubject,
    Root,
)
from rhosocial.activerecord.testsuite.feature.rules.contracts.suggestion import (
    SuggestionSubject,
)

IMPL = "rhosocial.activerecord.backend.impl.postgres"
PREFIX = "Postgres"


@pytest.fixture
def subject() -> ExpressionSubject:
    """postgres's namespace, described without spelling its root."""
    expression = importlib.import_module(f"{IMPL}.expression")
    root = impl_root_of(expression)
    return ExpressionSubject(
        label="postgres",
        roots=(Root("postgres", root, IMPL),),
        prefix=PREFIX,
        open_package_root=root,
        impl_module_prefix=IMPL,
    )


@pytest.fixture
def registry() -> ExpressionRegistry:
    """postgres's published expression table, supplied to the shared contract."""
    return POSTGRES_EXPRESSION_REGISTRY


SUGGESTION_BASELINE = {
    "SUG-01": frozenset(
        {
            "general_suggestions.py::state=actions",
        }
    ),
}


@pytest.fixture
def suggestion_subject() -> SuggestionSubject:
    """This backend's suggestion tree, described by its own package."""
    suggestion = importlib.import_module(f"{IMPL}.suggestion")
    backend = impl_root_of(suggestion)
    label = IMPL.rsplit(".", 1)[-1]
    return SuggestionSubject(label=label, roots=(Root(label, backend, IMPL),))


@pytest.fixture
def suggestion_baseline():
    """This backend's pinned suggestion-shape violations."""
    return SUGGESTION_BASELINE
