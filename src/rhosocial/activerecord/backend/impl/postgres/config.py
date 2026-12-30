# src/rhosocial/activerecord/backend/impl/postgres/config.py
"""postgres connection configuration."""

from dataclasses import dataclass
from typing import AbstractSet, Dict, Any, Optional, Literal
from enum import Enum
from urllib.parse import quote

from rhosocial.activerecord.backend.config import ConnectionConfig, ConnectionPoolMixin


class RangeAdapterMode(str, Enum):
    """Range adapter mode selection.

    Determines which range type adapter to use for PostgreSQL range types.

    Attributes:
        NATIVE: Use psycopg's native Range type (default, recommended)
        CUSTOM: Use custom PostgresRange type
        BOTH: Make both adapters available, with native as default
    """
    #: A member *is* the word it carries, so ``str()`` -- what the artifact
    #: and every f-string spell a closed value with -- names the value rather
    #: than the member (rules §11.3: ``(str, Enum)`` alone is not enough --
    #: ``Enum.__str__`` wins unless it is replaced).
    __str__ = str.__str__

    NATIVE = "native"
    CUSTOM = "custom"
    BOTH = "both"


SSL_CONNECTION_PARAMS = (
    "sslmode",
    "sslcert",
    "sslkey",
    "sslrootcert",
    "sslcrl",
    "sslcompression",
)


@dataclass
class PostgresSSLMixin:
    """Mixin implementing postgres-specific SSL/TLS options.

    The field names mirror libpq connection keywords so they can be handed to
    ``psycopg.connect()`` unchanged. They are deliberately distinct from the
    generic :class:`~rhosocial.activerecord.backend.config.SSLMixin` names
    (``ssl_ca``/``ssl_cert``/``ssl_key``/``ssl_mode``), which libpq does not
    understand.
    """

    sslmode: Optional[str] = None  # 'disable', 'allow', 'prefer', 'require', 'verify-ca', 'verify-full'
    sslcert: Optional[str] = None
    sslkey: Optional[str] = None
    sslrootcert: Optional[str] = None
    sslcrl: Optional[str] = None
    sslcompression: Optional[bool] = None


@dataclass
class PostgresConnectionMixin:
    """Mixin implementing postgres-specific connection options."""

    application_name: Optional[str] = None
    target_session_attrs: Optional[str] = None  # 'any', 'primary', 'standby', 'prefer-standby'
    connect_timeout: Optional[int] = None
    client_encoding: Optional[str] = None
    service: Optional[str] = None
    gssencmode: Optional[str] = None
    channel_binding: Optional[str] = None
    # Transaction behavior. The psycopg connection always runs with driver-level
    # autocommit enabled and transactions are managed explicitly by the framework.
    # When False (default), the backend issues an explicit COMMIT after statements
    # executed outside a managed transaction; when True, those commits are skipped.
    autocommit: bool = False
    # Schema namespace support.
    # default_schema qualifies SQL object references for models that do not
    # declare schema_name() themselves. It is never sent to the server as a
    # session setting; when unset, object references stay unqualified.
    default_schema: Optional[str] = None


@dataclass
class PostgresTypeAdapterMixin:
    """Mixin implementing PostgreSQL type adapter configuration options.

    This mixin provides configuration options for controlling how
    PostgreSQL-specific types are handled by the backend.

    Attributes:
        range_adapter_mode: How to handle range types (native/custom/both)
        multirange_adapter_mode: How to handle multirange types (PG 14+)
        json_type_preference: Preferred JSON type for dict fields
        enable_type_compatibility_warnings: Enable type conversion warnings
    """

    range_adapter_mode: RangeAdapterMode = RangeAdapterMode.NATIVE
    multirange_adapter_mode: RangeAdapterMode = RangeAdapterMode.NATIVE
    json_type_preference: Literal["json", "jsonb"] = "jsonb"
    enable_type_compatibility_warnings: bool = True


@dataclass
class PostgresConnectionConfig(
    ConnectionConfig, ConnectionPoolMixin, PostgresSSLMixin, PostgresConnectionMixin, PostgresTypeAdapterMixin
):
    """postgres-specific connection configuration with dedicated postgres options.

    This class extends the base ConnectionConfig with postgres-specific
    parameters and functionality.

    Type Adapter Configuration:
        range_adapter_mode: Controls how range types are handled
            - NATIVE (default): Use psycopg's native Range type
            - CUSTOM: Use custom PostgresRange type
            - BOTH: Make both available
        multirange_adapter_mode: Same for multirange types (PG 14+)
        json_type_preference: Preferred JSON type for dict fields (default: jsonb)
        enable_type_compatibility_warnings: Enable type conversion warnings (default: True)
    """

    def get_ssl_connection_params(self) -> Dict[str, Any]:
        """Get the libpq SSL/TLS keywords that should be forwarded to the driver.

        Both the sync and async backends call this when constructing their
        ``psycopg.connect()`` keyword arguments, so the two paths cannot drift
        apart. ``None`` values are dropped so that psycopg (which also drops
        ``None``) falls back to libpq/PGSERVICE defaults for anything the user
        did not set.
        """
        params: Dict[str, Any] = {}
        for name, value in (
            ("sslmode", self.sslmode),
            ("sslcert", self.sslcert),
            ("sslkey", self.sslkey),
            ("sslrootcert", self.sslrootcert),
            ("sslcrl", self.sslcrl),
            ("sslcompression", self.sslcompression),
        ):
            if value is not None:
                params[name] = value
        return params

    def get_libpq_options(self, exclude: AbstractSet[str] = frozenset()) -> Optional[str]:
        """The ``options`` keyword to hand to ``psycopg.connect()``.

        The user's ``options`` mapping (or a pre-formatted string) becomes
        libpq ``-c name=value`` pairs, minus ``exclude`` -- framework policy
        keys such as ``retry_on_transient`` are not server settings.

        Returns ``None`` when there is nothing to send, so the driver keeps
        libpq/PGSERVICE defaults.
        """
        fragments: list[str] = []
        if isinstance(self.options, dict):
            fragments.extend(
                f"-c {key}={value}" for key, value in self.options.items() if key not in exclude
            )
        elif self.options:
            fragments.append(str(self.options))
        return " ".join(fragments) if fragments else None

    def to_dict(self) -> Dict[str, Any]:
        """Convert config to dictionary, including postgres-specific parameters."""
        # Get base config
        config_dict = super().to_dict()

        # Add postgres-specific parameters
        pg_params = {
            "sslmode": self.sslmode,
            "sslcert": self.sslcert,
            "sslkey": self.sslkey,
            "sslrootcert": self.sslrootcert,
            "sslcrl": self.sslcrl,
            "sslcompression": self.sslcompression,
            "application_name": self.application_name,
            "target_session_attrs": self.target_session_attrs,
            "connect_timeout": self.connect_timeout,
            "client_encoding": self.client_encoding,
            "service": self.service,
            "gssencmode": self.gssencmode,
            "channel_binding": self.channel_binding,
            "default_schema": self.default_schema,
        }

        # Only include non-None values
        for key, value in pg_params.items():
            if value is not None:
                config_dict[key] = value

        return config_dict

    def to_connection_string(self) -> str:
        """Convert configuration to postgres connection URI.

        Warning:
            The returned connection string includes the password in plaintext.
            Avoid logging or storing this string.

        Returns:
            postgres connection URI string

        Example:
            postgres://user:password@localhost:5432/mydb?sslmode=require
        """
        # Compose the basic connection string
        if self.username and self.password:
            conn_str = f"postgres://{self.username}:{self.password}@{self.host}:{self.port}/{self.database}"
        elif self.username:
            conn_str = f"postgres://{self.username}@{self.host}:{self.port}/{self.database}"
        else:
            conn_str = f"postgres://{self.host}:{self.port}/{self.database}"

        # Add query parameters from postgres-specific parameters
        params = []
        if self.sslmode:
            params.append(f"sslmode={self.sslmode}")
        if self.sslcert:
            params.append(f"sslcert={self.sslcert}")
        if self.sslkey:
            params.append(f"sslkey={self.sslkey}")
        if self.sslrootcert:
            params.append(f"sslrootcert={self.sslrootcert}")
        if self.sslcrl:
            params.append(f"sslcrl={self.sslcrl}")
        if self.sslcompression is not None:
            params.append(f"sslcompression={self.sslcompression}")
        if self.application_name:
            params.append(f"application_name={self.application_name}")
        if self.target_session_attrs:
            params.append(f"target_session_attrs={self.target_session_attrs}")
        if self.connect_timeout:
            params.append(f"connect_timeout={self.connect_timeout}")
        if self.client_encoding:
            params.append(f"client_encoding={self.client_encoding}")
        if self.service:
            params.append(f"service={self.service}")
        if self.gssencmode:
            params.append(f"gssencmode={self.gssencmode}")
        if self.channel_binding:
            params.append(f"channel_binding={self.channel_binding}")

        # ``options`` carries server settings as ``-c name=value`` pairs.
        options_value = self.get_libpq_options()
        if options_value:
            params.append(f"options={quote(options_value, safe='')}")

        if params:
            conn_str += "?" + "&".join(params)

        return conn_str

    def validate(self) -> bool:
        """Validate postgres connection configuration.

        Returns:
            True if configuration is valid

        Raises:
            ValueError: If configuration is invalid
        """
        if not self.host:
            raise ValueError("Host is required for postgres connection")

        if not self.database:
            raise ValueError("Database name is required for postgres connection")

        if self.port is not None and (self.port <= 0 or self.port > 65535):
            raise ValueError(f"Invalid port number: {self.port}")

        # Validate SSL mode if specified
        if self.sslmode:
            valid_ssl_modes = {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
            if self.sslmode not in valid_ssl_modes:
                raise ValueError(f"Invalid sslmode: {self.sslmode}. Must be one of: {', '.join(valid_ssl_modes)}")

        # Validate target_session_attrs if specified
        if self.target_session_attrs:
            valid_session_attrs = {"any", "primary", "standby", "prefer-standby", "read-write", "read-only"}
            if self.target_session_attrs not in valid_session_attrs:
                raise ValueError(
                    f"Invalid target_session_attrs: {self.target_session_attrs}. "
                    f"Must be one of: {', '.join(valid_session_attrs)}"
                )

        return True

    def get_pool_config(self) -> Dict[str, Any]:
        """Get connection pool configuration for postgres.

        Returns:
            Dictionary of pool configuration parameters
        """
        pool_config = {
            "min_size": self.pool_min_size or 1,
            "max_size": self.pool_max_size or 10,
            "timeout": self.pool_timeout or 30.0,
        }

        return pool_config
