# PostgreSQL 特定字段类型

## 类型常量

为方便使用，提供了 PostgreSQL 类型常量。这些常量是字符串值，可在类型转换中使用：

```python
from rhosocial.activerecord.backend.impl.postgres.type_values.constants import (
    # 数值类型
    SMALLINT, INTEGER, BIGINT, NUMERIC, DECIMAL,
    REAL, DOUBLE_PRECISION, FLOAT8, FLOAT4,
    SERIAL, BIGSERIAL, SMALLSERIAL,
    
    # 货币类型
    MONEY,
    
    # 字符类型
    VARCHAR, TEXT, CHAR, CHARACTER, CHARACTER_VARYING,
    
    # 时间类型
    DATE, TIME, TIMESTAMP, TIMESTAMPTZ, INTERVAL,
    
    # 布尔类型
    BOOLEAN, BOOL,
    
    # JSON 类型
    JSON, JSONB, JSONPATH,
    
    # UUID 类型
    UUID,
    
    # 网络地址类型
    INET, CIDR, MACADDR, MACADDR8,
    
    # 几何类型
    POINT, LINE, LSEG, BOX, PATH, POLYGON, CIRCLE,
    
    # 位串类型
    BIT, VARBIT,
    
    # 文本搜索类型
    TSVECTOR, TSQUERY,
    
    # XML 类型
    XML,
    
    # 范围类型
    INT4RANGE, INT8RANGE, NUMRANGE, TSRANGE, TSTZRANGE, DATERANGE,
    
    # 多范围类型 (PostgreSQL 14+)
    INT4MULTIRANGE, INT8MULTIRANGE, NUMMULTIRANGE,
    TSMULTIRANGE, TSTZMULTIRANGE, DATEMULTIRANGE,
    
    # 对象标识符类型
    OID, REGCLASS, REGTYPE, REGPROC,
)

# 常量值为字符串，可直接使用
assert INTEGER == "integer"
assert MONEY == "money"
assert JSONB == "jsonb"

# 在类型转换中使用
from rhosocial.activerecord.backend.expression import Column
col = Column(dialect, "price")
expr = col.cast(INTEGER)  # 等同于 col.cast("integer")
```

## 数组类型

PostgreSQL 原生支持数组：

```python
from rhosocial.activerecord.model import ActiveRecord

class Article(ActiveRecord):
    @classmethod
    def table_name(cls):
        return "articles"

    title: str
    tags: list        # TEXT[]

# 创建带有数组的记录
article = Article(
    title="PostgreSQL 数组",
    tags=["database", "postgres", "arrays"]
)
article.save()

# 查询数组
articles = Article.query().where(
    "? = ANY(tags)", ("postgres",)
).all()
```

## JSONB 类型

JSONB 提供二进制 JSON 存储，支持索引：

```python
class Product(ActiveRecord):
    @classmethod
    def table_name(cls):
        return "products"

    name: str
    attributes: dict    # JSONB

product = Product(
    name="笔记本电脑",
    attributes={
        "brand": "Dell",
        "specs": {"cpu": "Intel i7", "ram": "16GB"}
    }
)
product.save()

# JSONB 查询
products = Product.query().where(
    "attributes->>'brand' = ?", ("Dell",)
).all()

# JSONB 包含 (@>)
products = Product.query().where(
    "attributes @> ?", ('{"brand": "Dell"}',)
).all()
```

## UUID 类型

PostgreSQL 原生支持 UUID：

```python
from uuid import UUID, uuid4

class User(ActiveRecord):
    @classmethod
    def table_name(cls):
        return "users"

    id: UUID
    name: str

user = User(id=uuid4(), name="张三")
user.save()
```

## 范围类型

PostgreSQL 支持范围类型：

```python
from datetime import date

class Booking(ActiveRecord):
    @classmethod
    def table_name(cls):
        return "bookings"

    room_id: int
    date_range: tuple    # DATERANGE

booking = Booking(
    room_id=101,
    date_range=(date(2024, 1, 1), date(2024, 1, 7))
)
booking.save()

# 查询范围
bookings = Booking.query().where(
    "date_range @> ?", (date(2024, 1, 3),)
).all()
```

💡 *AI 提示词：* "使用 JSONB 与使用单独的表有什么性能影响？"
