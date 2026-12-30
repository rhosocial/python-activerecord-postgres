# src/rhosocial/activerecord/backend/impl/postgres/mixins/extension.py
"""PostgreSQL extension detection mixin.

This module provides functionality to detect and manage PostgreSQL extensions,
including version checking and feature support verification.
"""

from typing import Dict, List, Optional, Tuple, TYPE_CHECKING

from ..protocols.base import PostgresExtensionInfo

if TYPE_CHECKING:
    from ..expression.statements.ddl.extension import PostgresCreateExtensionStatement, PostgresDropExtensionStatement


class PostgresExtensionMixin:
    """PostgreSQL extension detection implementation.

    Known extensions definition with minimum version requirements and descriptions.
    """

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_extension_introspection(self) -> bool:
        """PostgreSQL answers for its extensions from ``pg_extension``.

        The capability for the ``introspect extensions`` family. Declared
        beside the extension detection it describes, so a caller can ask
        which extensions are installed rather than assuming.

        This is PostgreSQL's own spelling, not the core one: ``extension``
        means a ``CREATE EXTENSION`` package here, and no engine's flavour of
        the concept is interchangeable with it. The core spelling lives beside
        the other cross-engine probes, on the introspection capability mixin,
        and delegates here -- one capability, one answer, two admissible
        spellings, neither protocol declaring the other's method.
        """
        return True

    KNOWN_EXTENSIONS = {
        # Spatial/Geospatial
        "postgis": {
            "min_version": "2.0",
            "description": "PostGIS spatial database extension",
            "category": "spatial",
            "documentation": "https://postgis.net/docs/",
            "repository": "https://postgis.net/",
            "features": {
                "geometry_type": {"min_version": "2.0"},
                "geography_type": {"min_version": "2.0"},
                "spatial_index": {"min_version": "2.0"},
                "spatial_functions": {"min_version": "2.0"},
            },
        },
        "postgis_raster": {
            "min_version": "3.0",
            "description": "PostGIS raster extension",
            "category": "spatial",
            "dependencies": ["postgis"],
            "features": {
                "raster_type": {"min_version": "3.0"},
            },
        },
        "postgis_topology": {
            "min_version": "2.0",
            "description": "PostGIS topology extension",
            "category": "spatial",
            "dependencies": ["postgis"],
            "features": {},
            "requires_dialect": False,
        },
        "postgis_sfcgal": {
            "min_version": "2.0",
            "description": "PostGIS SFCGAL 3D geometry extension",
            "category": "spatial",
            "dependencies": ["postgis"],
            "features": {},
            "requires_dialect": False,
        },
        "postgis_tiger_geocoder": {
            "min_version": "2.0",
            "description": "PostGIS Tiger geocoder extension",
            "category": "spatial",
            "dependencies": ["postgis"],
            "features": {},
            "requires_dialect": False,
        },
        "pgrouting": {
            "min_version": "2.0",
            "description": "pgRouting path finding extension",
            "category": "spatial",
            "dependencies": ["postgis"],
            "features": {
                "dijkstra": {"min_version": "2.0"},
            },
        },
        "earthdistance": {
            "min_version": "1.0",
            "description": "Great-circle distance calculations",
            "category": "spatial",
            "dependencies": ["cube"],
            "features": {
                "type": {"min_version": "1.0"},
                "operators": {"min_version": "1.0"},
            },
        },
        # Vector Search
        "vector": {
            "min_version": "0.1",
            "description": "pgvector vector similarity search",
            "category": "vector",
            "documentation": "https://github.com/pgvector/pgvector",
            "repository": "https://github.com/pgvector/pgvector",
            "features": {
                "type": {"min_version": "0.1"},
                "similarity_search": {"min_version": "0.1"},
                "ivfflat_index": {"min_version": "0.1"},
                "hnsw_index": {"min_version": "0.5.0"},
                "halfvec_type": {"min_version": "0.5.0"},
                "sparsevec_type": {"min_version": "0.7.0"},
                "halfvec_operators": {"min_version": "0.7.0"},
                "sparsevec_operators": {"min_version": "0.7.0"},
                "vector_elementwise": {"min_version": "0.5.0"},
                "vector_concat": {"min_version": "0.7.0"},
                "binary_vectors": {"min_version": "0.7.0"},
                "l1_distance": {"min_version": "0.7.0"},
                "functions": {"min_version": "0.5.0"},
                "aggregates": {"min_version": "0.5.0"},
                "halfvec_aggregates": {"min_version": "0.7.0"},
                "binary_quantize": {"min_version": "0.7.0"},
                "subvector": {"min_version": "0.7.0"},
                "sparsevec_dims": {"min_version": "1.0.0"},
                "expression_index": {"min_version": "0.7.0"},
                "iterative_scan": {"min_version": "1.0.0"},
                "vacuum_progress": {"min_version": "1.0.0"},
            },
        },
        # Full-Text Search
        "pg_trgm": {
            "min_version": "1.0",
            "description": "Trigram similarity search",
            "category": "text",
            "documentation": "https://www.postgresql.org/docs/current/pgtrgm.html",
            "features": {
                "similarity": {"min_version": "1.0"},
                "index": {"min_version": "1.0"},
            },
        },
        "pgroonga": {
            "min_version": "2.0",
            "description": "PGroonga multilingual full text search (Groonga)",
            "category": "text",
            "documentation": "https://pgroonga.github.io/reference/",
            "repository": "https://github.com/pgroonga/pgroonga",
            "features": {
                "match": {"min_version": "2.0"},
                "query": {"min_version": "2.0"},
                "match_in": {"min_version": "2.0"},
                "prefix": {"min_version": "2.0"},
                "regexp": {"min_version": "2.0"},
                "score": {"min_version": "2.0"},
                "snippet": {"min_version": "2.0"},
                "jsonb": {"min_version": "2.0"},
                "similar_search": {"min_version": "2.0"},
                "rls": {"min_version": "2.3.3"},
                "equal_query": {"min_version": "3.0.0"},
                "semantic_search": {"min_version": "4.0.5"},
            },
        },
        "pg_hint_plan": {
            "min_version": "1.3",
            "description": "pg_hint_plan optimizer hints",
            "category": "performance",
            "documentation": "https://github.com/ossc-db/pg_hint_plan",
            "repository": "https://github.com/ossc-db/pg_hint_plan",
            "features": {
                "hints": {"min_version": "1.3"},
                # Measured from upstream release notes (1.4.0 added Memoize,
                # 1.8.0 added DisableIndex) and pg-ts18: PG 18.7 + 1.8.1 renders
                # both; the gates track phrases that take effect, not doc rows.
                "memoize": {"min_version": "1.4"},
                "disable_index": {"min_version": "1.8"},
            },
        },
        "unaccent": {
            "min_version": "1.0",
            "description": "Accent-insensitive text normalization",
            "category": "text",
            "documentation": "https://www.postgresql.org/docs/current/unaccent.html",
            "features": {
                "function": {"min_version": "1.0"},
            },
        },
        "pg_jsonschema": {
            "min_version": "0.3",
            "description": "JSON Schema validation for json/jsonb",
            "category": "validation",
            "documentation": "https://github.com/supabase/pg_jsonschema",
            "repository": "https://github.com/supabase/pg_jsonschema",
            "features": {
                "validation": {"min_version": "0.3"},
            },
        },
        "timescaledb": {
            "min_version": "2.0",
            "description": "Time-series hypertables and policies",
            "category": "time_series",
            "documentation": "https://docs.timescale.com/",
            "repository": "https://github.com/timescale/timescaledb",
            "features": {
                "hypertable": {"min_version": "2.0"},
            },
        },
        "fuzzystrmatch": {
            "min_version": "1.0",
            "description": "Fuzzy string matching (Levenshtein, Soundex)",
            "category": "text",
            "documentation": "https://www.postgresql.org/docs/current/fuzzystrmatch.html",
            "features": {
                "levenshtein": {"min_version": "1.0"},
                "soundex": {"min_version": "1.0"},
            },
        },
        # Data Types
        "hstore": {
            "min_version": "1.0",
            "description": "Key-value pair storage",
            "category": "data",
            "documentation": "https://www.postgresql.org/docs/current/hstore.html",
            "features": {
                "type": {"min_version": "1.0"},
                "operators": {"min_version": "1.0"},
            },
        },
        "intarray": {
            "min_version": "1.0",
            "description": "Integer array operators and indexes",
            "category": "data",
            "documentation": "https://www.postgresql.org/docs/current/intarray.html",
            "features": {
                "operators": {"min_version": "1.0"},
                "functions": {"min_version": "1.0"},
                "index": {"min_version": "1.0"},
            },
        },
        "ltree": {
            "min_version": "1.0",
            "description": "Label tree for hierarchical data",
            "category": "data",
            "documentation": "https://www.postgresql.org/docs/current/ltree.html",
            "features": {
                "type": {"min_version": "1.0"},
                "operators": {"min_version": "1.0"},
                "index": {"min_version": "1.0"},
            },
        },
        "cube": {
            "min_version": "1.0",
            "description": "Multidimensional cube data type",
            "category": "data",
            "documentation": "https://www.postgresql.org/docs/current/cube.html",
            "features": {
                "type": {"min_version": "1.0"},
                "operators": {"min_version": "1.0"},
            },
        },
        "citext": {
            "min_version": "1.0",
            "description": "Case-insensitive text type",
            "category": "data",
            "documentation": "https://www.postgresql.org/docs/current/citext.html",
            "features": {
                "type": {"min_version": "1.0"},
            },
        },
        "uuid-ossp": {
            "min_version": "1.0",
            "description": "UUID generation functions",
            "category": "utility",
            "documentation": "https://www.postgresql.org/docs/current/uuid-ossp.html",
            "features": {},
        },
        "pgcrypto": {
            "min_version": "1.0",
            "description": "Cryptographic functions",
            "category": "security",
            "documentation": "https://www.postgresql.org/docs/current/pgcrypto.html",
            "features": {},
        },
        "tablefunc": {
            "min_version": "1.0",
            "description": "Table functions (crosstab, connectby)",
            "category": "utility",
            "documentation": "https://www.postgresql.org/docs/current/tablefunc.html",
            "features": {
                "crosstab": {"min_version": "1.0"},
                "connectby": {"min_version": "1.0"},
                "normal_rand": {"min_version": "1.0"},
            },
        },
        # Indexing
        "bloom": {
            "min_version": "1.0",
            "description": "Bloom filter index access method",
            "category": "indexing",
            "documentation": "https://www.postgresql.org/docs/current/bloom.html",
            "features": {},
        },
        "btree_gin": {
            "min_version": "1.0",
            "description": "B-tree index support for GIN",
            "category": "indexing",
            "documentation": "https://www.postgresql.org/docs/current/btree_gin.html",
            "features": {},
        },
        "btree_gist": {
            "min_version": "1.0",
            "description": "B-tree index support for GiST",
            "category": "indexing",
            "documentation": "https://www.postgresql.org/docs/current/btree_gist.html",
            "features": {},
        },
        # Partitioning
        "pg_partman": {
            "min_version": "4.0",
            "description": "Partition management extension",
            "category": "partitioning",
            "documentation": "https://github.com/pgpartman/pg_partman",
            "features": {
                "auto_partition": {"min_version": "4.0"},
            },
        },
        # Monitoring & Statistics
        "pg_stat_statements": {
            "min_version": "1.0",
            "description": "Query execution statistics",
            "category": "monitoring",
            "documentation": "https://www.postgresql.org/docs/current/pgstatstatements.html",
            "requires_preload": True,
            "features": {
                "view": {"min_version": "1.0"},
                "reset": {"min_version": "1.0"},
            },
        },
        "pg_surgery": {
            "min_version": "1.0",
            "description": "Repair corrupted data",
            "category": "monitoring",
            "documentation": "https://www.postgresql.org/docs/current/pgsurgery.html",
            "features": {},
        },
        "pg_walinspect": {
            "min_version": "1.0",
            "description": "WAL inspection functions",
            "category": "monitoring",
            "documentation": "https://www.postgresql.org/docs/current/pgwalinspect.html",
            "features": {},
        },
        "amcheck": {
            "min_version": "1.0",
            "description": "Index integrity checking",
            "category": "monitoring",
            "documentation": "https://www.postgresql.org/docs/current/amcheck.html",
            "features": {
                "integrity": {"min_version": "1.0"},
            },
            "requires_dialect": False,
        },
        "pageinspect": {
            "min_version": "1.0",
            "description": "Page-level inspection",
            "category": "monitoring",
            "documentation": "https://www.postgresql.org/docs/current/pageinspect.html",
            "features": {
                "page": {"min_version": "1.0"},
            },
            "requires_dialect": False,
        },
        "pgstattuple": {
            "min_version": "1.0",
            "description": "Tuple-level statistics",
            "category": "monitoring",
            "documentation": "https://www.postgresql.org/docs/current/pgstattuple.html",
            "features": {
                "tuple_stats": {"min_version": "1.0"},
            },
        },
        # Replication
        "pglogical": {
            "min_version": "2.0",
            "description": "Logical replication",
            "category": "replication",
            "documentation": "https://www.2ndquadrant.com/en/resources/pglogical/",
            "features": {
                "replication": {"min_version": "2.0"},
            },
        },
        "pg_logicalinspect": {
            "min_version": "1.0",
            "description": "Logical replication inspection",
            "category": "replication",
            "documentation": "https://www.postgresql.org/docs/current/pglogicalinspect.html",
            "features": {
                "snapshot": {"min_version": "1.0"},
            },
            "requires_dialect": False,
        },
        # Security & Auditing
        "pgaudit": {
            "min_version": "1.0",
            "description": "Audit logging extension",
            "category": "security",
            "documentation": "https://www.pgaudit.org/",
            "features": {
                "session": {"min_version": "1.0"},
                "row": {"min_version": "1.7"},
            },
        },
        # Scheduling
        "pg_cron": {
            "min_version": "1.0",
            "description": "Job scheduling extension",
            "category": "scheduling",
            "documentation": "https://github.com/citusdata/pg_cron",
            "features": {
                "schedule": {"min_version": "1.0"},
                "cancel": {"min_version": "1.0"},
                "run": {"min_version": "1.5"},
            },
        },
        # Database Maintenance
        "pg_repack": {
            "min_version": "1.0",
            "description": "Online table and index rebuild",
            "category": "maintenance",
            "documentation": "https://github.com/reorg/pg_repack",
            "features": {
                "rebuild": {"min_version": "1.0"},
            },
        },
        # Testing
        "pgtap": {
            "min_version": "1.0",
            "description": "Database testing framework",
            "category": "testing",
            "documentation": "https://pgtap.org/",
            "features": {
                "tests": {"min_version": "1.0"},
            },
            "requires_dialect": False,
        },
        # Performance & Optimization
        "hypopg": {
            "min_version": "1.0",
            "description": "Hypothetical indexes",
            "category": "performance",
            "documentation": "https://github.com/HypoPG/hypopg",
            "features": {
                "hypothetical_indexes": {"min_version": "1.0"},
            },
        },
        # Oracle Compatibility
        "orafce": {
            "min_version": "3.0",
            "description": "Oracle compatibility functions",
            "category": "compatibility",
            "documentation": "https://github.com/orafce/orafce",
            "features": {
                "functions": {"min_version": "3.0"},
            },
        },
        # Address Standardization
        "address_standardizer": {
            "min_version": "2.0",
            "description": "Address standardization",
            "category": "utility",
            "dependencies": ["postgis"],
            "documentation": "https://postgis.net/docs/Geocode.html",
            "features": {},
        },
        "address_standardizer_data_us": {
            "min_version": "2.0",
            "description": "US address standardization data",
            "category": "utility",
            "dependencies": ["address_standardizer"],
            "features": {},
            "requires_dialect": False,
        },
        # -- Extensions the project's PostgreSQL images carry alongside the
        #    ones above (Debian/PGDG packages, PG12-19). They are registered so
        #    ``detect_extensions`` reports a description and category for them
        #    instead of only a name, and so an unknown name stays distinguishable
        #    from a known-but-not-installed one. No formatter or feature gate is
        #    attached: the expression layer does not model these types or
        #    operators yet, and a gate with nothing behind it would be a claim
        #    the dialect cannot keep. ``min_version`` is the first release that
        #    shipped the packaged extension, not the version an image pins.
        "wal2json": {
            "min_version": "2.0",
            "description": "Logical decoding output plugin emitting JSON",
            "category": "replication",
            "features": {},
            "requires_dialect": False,
        },
        "pg_stat_kcache": {
            "min_version": "2.2",
            "description": "Per-query kernel CPU and I/O statistics",
            "category": "performance",
            "features": {},
            "requires_dialect": False,
        },
        "pg_wait_sampling": {
            "min_version": "1.1",
            "description": "Sampled wait-event profiling",
            "category": "performance",
            "features": {},
            "requires_dialect": False,
        },
        "pg_squeeze": {
            "min_version": "1.6",
            "description": "Online table and index reorganization",
            "category": "maintenance",
            "features": {},
            "requires_dialect": False,
        },
        "pg_permissions": {
            "min_version": "1.3",
            "description": "Object permission audit views",
            "category": "administration",
            "features": {},
            "requires_dialect": False,
        },
        "pldebugger": {
            "min_version": "1.0",
            "description": "PL/pgSQL debugger (preloads plugin_debugger)",
            "category": "administration",
            "features": {},
            "requires_dialect": False,
        },
        "plproxy": {
            "min_version": "2.9",
            "description": "Database partitioning and proxy language",
            "category": "sharding",
            "features": {},
            "requires_dialect": False,
        },
        "pgl_ddl_deploy": {
            "min_version": "2.0",
            "description": "Transparent DDL delivery over logical replication",
            "category": "replication",
            "features": {},
            "requires_dialect": False,
        },
        "decoderbufs": {
            "min_version": "3.0",
            "description": "Protobuf logical decoding output plugin",
            "category": "replication",
            "features": {},
            "requires_dialect": False,
        },
        "hll": {
            "min_version": "2.10",
            "description": "HyperLogLog approximate distinct counting",
            "category": "analytics",
            "features": {},
        },
        "q3c": {
            "min_version": "2.0",
            "description": "Spherical sky-region indexing",
            "category": "spatial",
            "features": {},
        },
        "roaringbitmap": {
            "min_version": "1.0",
            "description": "Roaring bitmap type and aggregate functions",
            "category": "analytics",
            "features": {},
        },
        "pg_sphere": {
            "min_version": "1.5",
            "description": "Spherical geometry data type and operators",
            "category": "spatial",
            "features": {},
        },
        "ip4r": {
            "min_version": "2.4",
            "description": "IPv4/IPv6 address and range types",
            "category": "network",
            "features": {},
        },
        "h3": {
            "min_version": "4.0",
            "description": "Uber H3 hexagonal hierarchical indexing",
            "category": "spatial",
            "features": {},
        },
        "rum": {
            "min_version": "1.3",
            "description": "RUM index for full-text search with positions",
            "category": "text",
            "features": {},
        },
        "pg_textsearch": {
            "min_version": "1.0",
            "description": "BM25 full-text search index (PG17+)",
            "category": "text",
            "features": {},
        },
        "age": {
            "min_version": "1.5",
            "description": "Apache AGE graph database (cypher, agtype)",
            "category": "graph",
            "features": {},
        },
        "rdkit": {
            "min_version": "202303",
            "description": "RDKit cheminformatics types and functions",
            "category": "cheminformatics",
            "features": {},
        },
        "http": {
            "min_version": "1.5",
            "description": "HTTP client functions callable from SQL",
            "category": "network",
            "features": {},
            "requires_dialect": False,
        },
        "tds_fdw": {
            "min_version": "2.0",
            "description": "Foreign data wrapper for SQL Server (TDS)",
            "category": "fdw",
            "features": {},
            "requires_dialect": False,
        },
        "mysql_fdw": {
            "min_version": "2.9",
            "description": "Foreign data wrapper for MySQL/MariaDB",
            "category": "fdw",
            "features": {},
            "requires_dialect": False,
        },
        "oracle_fdw": {
            "min_version": "2.5",
            "description": "Foreign data wrapper for Oracle (needs Instant Client)",
            "category": "fdw",
            "features": {},
            "requires_dialect": False,
        },
    }

    # SQL queries for extension detection (shared by sync/async backends)
    SQL_INSTALLED_EXTENSIONS: str = """
        SELECT extname, extversion, nspname as schema_name
        FROM pg_extension
        JOIN pg_namespace ON pg_extension.extnamespace = pg_namespace.oid
    """

    SQL_AVAILABLE_EXTENSIONS: str = """
        SELECT name, default_version
        FROM pg_available_extensions
    """

    @staticmethod
    def create_extension_map(
        installed_rows: List[Tuple[str, str, str]],
        available_rows: List[Tuple[str, Optional[str]]],
    ) -> Dict[str, PostgresExtensionInfo]:
        """Map the detection query rows to extension info.

        This method contains the shared logic used by both sync and async
        backends for processing extension detection query results.

        Args:
            installed_rows: Rows from pg_extension query (extname, extversion, schema_name)
            available_rows: Rows from pg_available_extensions query (name, default_version)

        Returns:
            Dictionary mapping extension names to extension info
        """
        extensions = {}

        for row in installed_rows:
            ext_name = row[0]
            extensions[ext_name] = PostgresExtensionInfo(
                name=ext_name,
                installed=True,
                available=True,
                version=row[1],
                schema=row[2],
            )

        for row in available_rows:
            ext_name = row[0]
            if ext_name in extensions:
                # Already installed, ensure available is True
                extensions[ext_name].available = True
            else:
                # Not installed but available
                extensions[ext_name] = PostgresExtensionInfo(
                    name=ext_name,
                    installed=False,
                    available=True,
                    version=row[1],
                )

        # Add known extensions that might not be in pg_available_extensions
        for known_ext in PostgresExtensionMixin.KNOWN_EXTENSIONS:
            if known_ext not in extensions:
                extensions[known_ext] = PostgresExtensionInfo(
                    name=known_ext,
                    installed=False,
                )

        return extensions

    def detect_extensions(self, connection) -> Dict[str, PostgresExtensionInfo]:
        """Query installed and available extensions from database.

        Queries pg_extension for installed extensions and pg_available_extensions
        for available (installable) extensions.

        Args:
            connection: Database connection object

        Returns:
            Dictionary mapping extension names to extension info
        """
        cursor = connection.cursor()
        try:
            extensions = {}

            cursor.execute("""
                SELECT extname, extversion, nspname as schema_name
                FROM pg_extension
                JOIN pg_namespace ON pg_extension.extnamespace = pg_namespace.oid
            """)

            for row in cursor.fetchall():
                ext_name = row[0]
                extensions[ext_name] = PostgresExtensionInfo(
                    name=ext_name,
                    installed=True,
                    available=True,
                    version=row[1],
                    schema=row[2],
                )

            cursor.execute("""
                SELECT name, default_version
                FROM pg_available_extensions
            """)

            for row in cursor.fetchall():
                ext_name = row[0]
                if ext_name in extensions:
                    extensions[ext_name].available = True
                else:
                    extensions[ext_name] = PostgresExtensionInfo(
                        name=ext_name,
                        installed=False,
                        available=True,
                        version=row[1],
                    )

            return extensions
        finally:
            cursor.close()

    def is_extension_installed(self, name: str) -> bool:
        """Check if extension is installed."""
        if self._extensions is None:
            return False
        info = self._extensions.get(name)
        return info.installed if info else False

    def is_extension_available(self, name: str) -> bool:
        """Check if extension is available (can be installed)."""
        if self._extensions is None:
            return False
        info = self._extensions.get(name)
        return info.available if info else False

    def get_extension_version(self, name: str) -> Optional[str]:
        """Get extension version."""
        if self._extensions is None:
            return None
        info = self._extensions.get(name)
        return info.version if info else None

    def get_extension_info(self, name: str) -> Optional[PostgresExtensionInfo]:
        """Get extension info."""
        if self._extensions is None:
            return None
        return self._extensions.get(name)

    def check_extension_feature(self, ext_name: str, feature_name: str) -> bool:
        """Check if an extension feature is supported based on installed version.

        This method checks if:
        1. The extension is installed
        2. The extension version meets the minimum requirement for the feature

        Args:
            ext_name: Extension name (e.g., 'vector', 'postgis')
            feature_name: Feature name defined in KNOWN_EXTENSIONS features dict

        Returns:
            True if extension is installed and version meets feature requirement

        Example:
            >>> dialect.check_extension_feature('vector', 'hnsw_index')
            True  # Only if pgvector >= 0.5.0 is installed
        """
        # Check if extension is installed
        if not self.is_extension_installed(ext_name):
            return False

        # Get extension info from KNOWN_EXTENSIONS
        ext_config = self.KNOWN_EXTENSIONS.get(ext_name)
        if not ext_config or "features" not in ext_config:
            # No feature requirements defined, assume supported if installed
            return True

        # Get feature requirements
        feature_config = ext_config.get("features", {}).get(feature_name)
        if not feature_config:
            # Feature not defined, assume supported if extension installed
            return True

        # Check version requirement
        min_version = feature_config.get("min_version")
        if not min_version:
            # No version requirement, assume supported
            return True

        # Compare with installed version
        installed_version = self.get_extension_version(ext_name)
        if not installed_version:
            # Cannot determine version, assume not supported
            return False

        return self._compare_versions(installed_version, min_version) >= 0

    def get_extension_min_version_for_feature(self, ext_name: str, feature_name: str) -> Optional[str]:
        """Get the minimum extension version required for a feature.

        Args:
            ext_name: Extension name
            feature_name: Feature name

        Returns:
            Minimum version string, or None if not defined
        """
        ext_config = self.KNOWN_EXTENSIONS.get(ext_name)
        if not ext_config:
            return None

        feature_config = ext_config.get("features", {}).get(feature_name)
        if not feature_config:
            return None

        return feature_config.get("min_version")

    def _compare_versions(self, v1: str, v2: str) -> int:
        """Compare version numbers.

        Returns:
            Positive if v1 > v2, negative if v1 < v2, 0 if equal
        """

        def parse_version(v):
            parts = []
            for part in v.split("."):
                try:
                    parts.append(int(part))
                except ValueError:
                    # Handle versions like "0.5.0.dev"
                    num = "".join(c for c in part if c.isdigit())
                    parts.append(int(num) if num else 0)
            return parts

        p1, p2 = parse_version(v1), parse_version(v2)
        # Pad version lengths
        max_len = max(len(p1), len(p2))
        p1.extend([0] * (max_len - len(p1)))
        p2.extend([0] * (max_len - len(p2)))

        for a, b in zip(p1, p2):
            if a != b:
                return a - b
        return 0

    def format_create_extension_statement(
        self, expr: "PostgresCreateExtensionStatement"
    ) -> Tuple[str, tuple]:
        """Format CREATE EXTENSION expression.

        Args:
            expr: PostgresCreateExtensionStatement instance

        Returns:
            Tuple of (SQL string, empty params tuple).
        """
        parts = ["CREATE EXTENSION"]

        if expr.if_not_exists:
            parts.append("IF NOT EXISTS")

        # The name's quoting was decided where the name arrived; render it.
        name = f'"{expr.name}"' if expr.name_need_quote else expr.name
        parts.append(name)

        if expr.schema:
            parts.append(f"SCHEMA {expr.schema}")

        if expr.version:
            parts.append(f"VERSION '{expr.version}'")

        if expr.cascade:
            parts.append("CASCADE")

        return " ".join(parts), ()

    def format_drop_extension_statement(
        self, expr: "PostgresDropExtensionStatement"
    ) -> Tuple[str, tuple]:
        """Format DROP EXTENSION expression.

        Args:
            expr: PostgresDropExtensionStatement instance

        Returns:
            Tuple of (SQL string, empty params tuple).
        """
        parts = ["DROP EXTENSION"]

        if expr.if_exists:
            parts.append("IF EXISTS")

        # The name's quoting was decided where the name arrived; render it.
        name = f'"{expr.name}"' if expr.name_need_quote else expr.name
        parts.append(name)

        if expr.cascade:
            parts.append("CASCADE")
        elif expr.restrict:
            parts.append("RESTRICT")

        return " ".join(parts), ()

