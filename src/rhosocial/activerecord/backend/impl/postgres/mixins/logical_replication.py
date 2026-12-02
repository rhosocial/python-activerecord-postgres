# src/rhosocial/activerecord/backend/impl/postgres/mixins/logical_replication.py
"""PostgreSQL logical replication enhancements implementation."""


class PostgresLogicalReplicationMixin:
    """PostgreSQL logical replication enhancements implementation.

    All features are native, using version number for detection.
    """

    #: Each member answers for itself; the group declares no master gate.
    __capability_gate__ = False

    def supports_commit_timestamp(self) -> bool:
        """Commit timestamp is native feature, PG 10+."""
        return self.version_at_least((10, 0, 0))

    def supports_streaming_transactions(self) -> bool:
        """Streaming transactions is native feature, PG 14+."""
        return self.version_at_least((14, 0, 0))

    def supports_two_phase_decoding(self) -> bool:
        """Two-phase decoding is native feature, PG 14+."""
        return self.version_at_least((14, 0, 0))

    def supports_binary_replication(self) -> bool:
        """Binary replication is native feature, PG 14+."""
        return self.version_at_least((14, 0, 0))
