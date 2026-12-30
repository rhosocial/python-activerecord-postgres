# tests/rhosocial/activerecord_postgres_test/feature/backend/construct/dialect/test_extension_registry.py
"""The extension registry covers what the project's PostgreSQL images carry.

Every extension name below is one the PostgreSQL images built for this project
install from Debian/PGDG packages (PG12-19). The names are the ones
``pg_available_extensions`` reports -- the package name is not the extension
name (``postgresql-17-pgsphere`` installs ``pg_sphere``,
``postgresql-17-squeeze`` installs ``pg_squeeze``, ``postgresql-17-pg-textsearch``
installs ``pg_textsearch``). The registry is metadata only: a name here gets a
description and a category from introspection, and no formatter or feature gate
is attached to one the expression layer does not model yet.

The pgvector half pins the other side of the same question: the images ship
``vector`` 1.0.0 for PG15-19, 0.8.7 for PG13/14 and 0.7.4 for PG12, and the
registry's 1.0.0 feature gates have to answer accordingly.

**Not server-verified.** Every assertion is a render/registry assertion; the
extension set is what the image definition installs, and reading
``pg_available_extensions`` back from a live server is the matching integration
check.
"""
import pytest

from rhosocial.activerecord.backend.impl.postgres.mixins.extension import (
    PostgresExtensionMixin,
)
from rhosocial.activerecord.backend.impl.postgres.protocols.base import (
    PostgresExtensionInfo,
)

KNOWN_EXTENSIONS = PostgresExtensionMixin.KNOWN_EXTENSIONS

#: Extensions the project's images add beyond the ones already registered.
IMAGE_ONLY_EXTENSIONS = (
    "wal2json",
    "pg_stat_kcache",
    "pg_wait_sampling",
    "pg_squeeze",
    "pg_permissions",
    "pldebugger",
    "plproxy",
    "pgl_ddl_deploy",
    "decoderbufs",
    "hll",
    "q3c",
    "roaringbitmap",
    "pg_sphere",
    "ip4r",
    "h3",
    "rum",
    "pg_textsearch",
    "age",
    "rdkit",
    "http",
    "tds_fdw",
    "mysql_fdw",
    "oracle_fdw",
)


@pytest.mark.parametrize("name", IMAGE_ONLY_EXTENSIONS)
def test_image_extension_is_registered(name):
    assert name in KNOWN_EXTENSIONS, f"{name} is installed by the images but not registered"


@pytest.mark.parametrize("name", IMAGE_ONLY_EXTENSIONS)
def test_image_extension_entry_is_described(name):
    entry = KNOWN_EXTENSIONS[name]

    assert entry["description"], f"{name} has no description"
    assert entry["category"], f"{name} has no category"
    assert entry["min_version"]
    assert isinstance(entry["features"], dict)


def test_image_only_entries_carry_no_feature_gate():
    """A gate with nothing behind it would be a claim the dialect cannot keep."""
    for name in IMAGE_ONLY_EXTENSIONS:
        assert KNOWN_EXTENSIONS[name]["features"] == {}, name


def test_every_registered_entry_is_described():
    for name, entry in KNOWN_EXTENSIONS.items():
        assert entry.get("description"), f"{name} has no description"
        assert entry.get("category"), f"{name} has no category"
        assert entry.get("min_version"), f"{name} has no min_version"


def test_registry_does_not_contain_languages():
    """PL/Perl and PL/Tcl are procedural languages, not ``CREATE EXTENSION`` packages."""
    assert "plperl" not in KNOWN_EXTENSIONS
    assert "pltcl" not in KNOWN_EXTENSIONS


def test_a_registered_extension_absent_from_the_server_is_known_but_unavailable():
    """Known-but-not-installed stays distinguishable from an unknown name."""
    extensions = PostgresExtensionMixin.create_extension_map(
        installed_rows=[],
        available_rows=[],
    )

    assert extensions["age"].installed is False
    assert extensions["age"].available is False
    assert "not_an_extension" not in extensions


def test_a_server_extension_not_in_the_registry_is_still_reported():
    """Introspection never narrows the answer to the registry."""
    extensions = PostgresExtensionMixin.create_extension_map(
        installed_rows=[("some_new_extension", "1.2", "public")],
        available_rows=[("some_new_extension", "1.2")],
    )

    assert extensions["some_new_extension"].installed is True
    assert extensions["some_new_extension"].version == "1.2"


@pytest.mark.parametrize(
    "vector_version, iterative_scan",
    [
        ("0.7.4", False),
        ("0.8.7", False),
        ("1.0.0", True),
    ],
)
def test_pgvector_1_0_0_gates_answer_for_the_image_versions(
    vector_version, iterative_scan
):
    """The three versions the images ship map onto the 1.0.0 feature gates."""
    from rhosocial.activerecord.backend.impl.postgres.dialect import PostgresDialect

    dialect = PostgresDialect(version=(17, 0, 0))
    dialect._extensions = {
        "vector": PostgresExtensionInfo(
            name="vector", installed=True, available=True, version=vector_version
        )
    }

    assert dialect.supports_pgvector_iterative_scan() is iterative_scan
    assert dialect.supports_pgvector_vacuum_progress() is iterative_scan
    assert dialect.supports_pgvector_type() is True
    assert dialect.supports_pgvector_hnsw_index() is True
