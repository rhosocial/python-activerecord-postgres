# BackendGroup 与 BackendManager（PostgreSQL）

本文说明如何在 PostgreSQL 后端上使用 `BackendGroup` 与 `BackendManager`。完整 API 文档见[核心库文档](../../../../python-activerecord/docs/zh_CN/connection/connection_management.md)。

## 快速示例

```python
from rhosocial.activerecord.connection import BackendGroup
from rhosocial.activerecord.backend.impl.postgres.backend import PostgresBackend
from rhosocial.activerecord.backend.impl.postgres.config import PostgresConnectionConfig
from rhosocial.activerecord.model import ActiveRecord


class User(ActiveRecord):
    name: str
    email: str


# Using context manager
with BackendGroup(
    name="main",
    models=[User],
    config=PostgresConnectionConfig(
        host="localhost",
        port=5432,
        database="myapp",
        username="app",
        password="secret",
    ),
    backend_class=PostgresBackend,
) as group:
    user = User(name="John", email="john@example.com")
    user.save()

# Using with multiple groups via BackendManager
from rhosocial.activerecord.connection import BackendManager

manager = BackendManager()
manager.create_group(
    name="main",
    models=[User],
    config=PostgresConnectionConfig(host="localhost", database="main_db"),
    backend_class=PostgresBackend,
)
manager.create_group(
    name="stats",
    config=PostgresConnectionConfig(host="localhost", database="stats_db"),
    backend_class=PostgresBackend,
)

main_backend = manager.get_group("main").get_backend()
stats_backend = manager.get_group("stats").get_backend()
```

## PostgreSQL 特有功能

### SSL/TLS 配置

```python
config = PostgresConnectionConfig(
    host="localhost",
    port=5432,
    database="myapp",
    username="app",
    password="secret",
    sslmode="require",
    sslrootcert="/path/to/ca.pem",
    sslcert="/path/to/client.pem",
    sslkey="/path/to/client.key",
)
```

### 连接池

PostgreSQL 后端支持连接池配置（通过 `psycopg` 的连接池）：

```python
config = PostgresConnectionConfig(
    host="localhost",
    port=5432,
    database="myapp",
    username="app",
    password="secret",
    min_pool_size=5,
    max_pool_size=20,
)
```

### Search Path

设置默认 schema 搜索路径：

```python
config = PostgresConnectionConfig(
    host="localhost",
    port=5432,
    database="myapp",
    username="app",
    password="secret",
    options="-c search_path=public,extensions",
)
```
