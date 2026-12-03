# RETURNING Clause

PostgreSQL's RETURNING clause returns data from modified rows.

## INSERT RETURNING

```python
user = User(name="John", email="john@example.com")
user.save()

# The user object now contains all generated values
print(user.id)        # Auto-generated
print(user.created_at)  # Default value
```

## UPDATE RETURNING

```python
# Update with returning
result = User.query().where(
    User.c.id == 1
).update(name="Jane")

# Returns updated rows
```

## DELETE RETURNING

```python
# Delete with returning
result = User.query().where(
    User.c.id == 1
).delete()

# Returns deleted rows
```

## Insert read-back and bulk scope

PostgreSQL has no `last_insert_id`, so a generated key comes from `INSERT ...
RETURNING` or not at all. The dialect's `suggest_dml_returning` answers
`RETURNING` from 8.2:

- a single-row `save()` gets `scope=SINGLE`;
- `bulk_create` gets `scope=PER_ROW` — one row is returned per inserted row, so
  every model can be backfilled.

Without `RETURNING`, a natural key or caller-supplied key yields `FOLLOW_UP`
(a same-transaction read); otherwise the answer is `NONE`. See the core
[DML write-back](https://github.com/rhosocial/python-activerecord/blob/main/docs/en_US/backend/dml_returning.md)
chapter for the full decision flow.

## Use Cases

1. **Get auto-generated IDs**: Retrieve serial/identity values after INSERT
2. **Audit changes**: Log the actual values that were modified
3. **Cascade info**: Get related data before deletion

💡 *AI Prompt:* "How does RETURNING improve efficiency compared to separate SELECT queries?"
