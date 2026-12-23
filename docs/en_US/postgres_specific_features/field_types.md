# PostgreSQL-Specific Field Types

## Type Constants

For convenience, PostgreSQL type constants are provided. These constants are string values that can be used in type casting:

```python
from rhosocial.activerecord.backend.impl.postgres.type_values.constants import (
    # Numeric types
    SMALLINT, INTEGER, BIGINT, NUMERIC, DECIMAL,
    REAL, DOUBLE_PRECISION, FLOAT8, FLOAT4,
    SERIAL, BIGSERIAL, SMALLSERIAL,
    
    # Monetary type
    MONEY,
    
    # Character types
    VARCHAR, TEXT, CHAR, CHARACTER, CHARACTER_VARYING,
    
    # Temporal types
    DATE, TIME, TIMESTAMP, TIMESTAMPTZ, INTERVAL,
    
    # Boolean type
    BOOLEAN, BOOL,
    
    # JSON types
    JSON, JSONB, JSONPATH,
    
    # UUID type
    UUID,
    
    # Network address types
    INET, CIDR, MACADDR, MACADDR8,
    
    # Geometric types
    POINT, LINE, LSEG, BOX, PATH, POLYGON, CIRCLE,
    
    # Bit string types
    BIT, VARBIT,
    
    # Text search types
    TSVECTOR, TSQUERY,
    
    # XML type
    XML,
    
    # Range types
    INT4RANGE, INT8RANGE, NUMRANGE, TSRANGE, TSTZRANGE, DATERANGE,
    
    # Multirange types (PostgreSQL 14+)
    INT4MULTIRANGE, INT8MULTIRANGE, NUMMULTIRANGE,
    TSMULTIRANGE, TSTZMULTIRANGE, DATEMULTIRANGE,
    
    # Object identifier types
    OID, REGCLASS, REGTYPE, REGPROC,
)

# Constants are string values and can be used directly
assert INTEGER == "integer"
assert MONEY == "money"
assert JSONB == "jsonb"

# Use in type casting
from rhosocial.activerecord.backend.expression import Column
col = Column(dialect, "price")
expr = col.cast(INTEGER)  # Equivalent to col.cast("integer")
```

## Array Types

PostgreSQL natively supports arrays:

```python
from rhosocial.activerecord.model import ActiveRecord

class Article(ActiveRecord):
    @classmethod
    def table_name(cls):
        return "articles"

    title: str
    tags: list        # TEXT[]

# Create with array
article = Article(
    title="PostgreSQL Arrays",
    tags=["database", "postgres", "arrays"]
)
article.save()

# Query arrays
articles = Article.query().where(
    "? = ANY(tags)", ("postgres",)
).all()
```

## JSONB Type

JSONB provides binary JSON storage with indexing support:

```python
class Product(ActiveRecord):
    @classmethod
    def table_name(cls):
        return "products"

    name: str
    attributes: dict    # JSONB

product = Product(
    name="Laptop",
    attributes={
        "brand": "Dell",
        "specs": {"cpu": "Intel i7", "ram": "16GB"}
    }
)
product.save()

# JSONB queries
products = Product.query().where(
    "attributes->>'brand' = ?", ("Dell",)
).all()

# JSONB contains (@>)
products = Product.query().where(
    "attributes @> ?", ('{"brand": "Dell"}',)
).all()
```

## UUID Type

PostgreSQL has native UUID support:

```python
from uuid import UUID, uuid4

class User(ActiveRecord):
    @classmethod
    def table_name(cls):
        return "users"

    id: UUID
    name: str

user = User(id=uuid4(), name="John")
user.save()
```

## Range Types

PostgreSQL supports range types:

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

# Query ranges
bookings = Booking.query().where(
    "date_range @> ?", (date(2024, 1, 3),)
).all()
```

💡 *AI Prompt:* "What are the performance implications of using JSONB versus separate tables?"
