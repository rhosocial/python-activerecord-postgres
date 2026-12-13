# src/rhosocial/activerecord/backend/impl/postgres/cli/_protocols.py
"""Small structural types shared by the CLI modules."""

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class ModelDump(Protocol):
    """A value that serializes itself, such as a Pydantic model."""

    def model_dump(self, **kwargs: Any) -> Any: ...
