# SQLite

## Database Define

```python
db = danio.Database("sqlite://test.db")
```

## Primary Field

We may need change danio's field type define to `INTEGER` for primary field:
```python
@danio.model
class BaseSQLiteModel(danio.Model):
    id: int = danio.field(
        danio.IntField, primary=True, auto_increment=True, type="INTEGER"
    )
```

## For Update/Share

SQLite do not support `for update` and `for share` lock.

## Foreign Keys

SQLite do not enforce foreign keys by default, `ON DELETE CASCADE` will not work. Enable it for all connections by:
```python
db = danio.Database("sqlite:///test.db", foreign_keys=True)
```

Rows which already break foreign keys are not changed, find them by `PRAGMA foreign_key_check`.

## Transaction Mode

By default, SQLite transaction gets the write lock at the first write. If it reads before writing, it may fail with `database is locked` when others are writing. Get the write lock at the beginning by:
```python
async with db.transaction(mode="IMMEDIATE"):
    ...
```

`mode` can be `DEFERRED`(default), `IMMEDIATE` or `EXCLUSIVE`. A nested transaction is a savepoint, it can't have stronger mode than the outermost one, `OperationException` will be raised. So `mode="IMMEDIATE"` can't be used with `Database(url, force_rollback=True)`.
