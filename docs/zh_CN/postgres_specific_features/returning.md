# RETURNING 子句

PostgreSQL 的 RETURNING 子句返回被修改行的数据。

## INSERT RETURNING

```python
user = User(name="张三", email="zhangsan@example.com")
user.save()

# user 对象现在包含所有生成的值
print(user.id)        # 自动生成
print(user.created_at)  # 默认值
```

## UPDATE RETURNING

```python
# 带返回的更新
result = User.query().where(
    User.c.id == 1
).update(name="李四")

# 返回更新的行
```

## DELETE RETURNING

```python
# 带返回的删除
result = User.query().where(
    User.c.id == 1
).delete()

# 返回被删除的行
```

## 插入读回与批量 scope

PostgreSQL 没有 `last_insert_id`，生成键只能由 `INSERT ... RETURNING` 返回，否则
拿不到。方言的 `suggest_dml_returning` 自 8.2 起回答 `RETURNING`：

- 单行 `save()` 的 `scope=SINGLE`；
- `bulk_create` 的 `scope=PER_ROW`：每个插入行返回一行，因此每个模型都能回填。

没有 `RETURNING` 时，自然键或调用方键会得到 `FOLLOW_UP`（同事务回查）；否则为
`NONE`。完整决策流程见核心文档
[DML 写回](https://github.com/rhosocial/python-activerecord/blob/main/docs/zh_CN/backend/dml_returning.md)。

## 使用场景

1. **获取自动生成的 ID**：INSERT 后获取 serial/identity 值
2. **审计变更**：记录实际被修改的值
3. **级联信息**：删除前获取相关数据

💡 *AI 提示词：* "RETURNING 如何相比单独的 SELECT 查询提高效率？"
