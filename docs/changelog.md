# Changelog

## 0.10.0 (2026-12-24)

Please check "Behavior changes" before upgrading from 0.9.2 if you use `save()` to insert rows with given primary key.

### Features

* New way to define fields: `age: danio.Col[int] = danio.col()`. `User.age` is a field and `user.age` is `int` for type checkers, without generated hints. Wrong field names and value types in `where()` are reported by mypy and pyright. `Annotated` and `danio.field` are still supported. See [Define Model](model_definition.md).
* `write_model_hints()` writes only comments for `Col` fields, like ``# age: `age` int NOT NULL``. Other fields are same as before.
* `id` of `danio.Model` is defined by `Col` too, so type checkers know `User.id` is a field. If a model redefines `id` by `Annotated` or `danio.field`, it still works, but pyright in standard mode reports `reportIncompatibleVariableOverride`. Use `Col` to fix it.
* Danio has `py.typed` now, so type checkers use its type hints. They may report new errors in your code.

### Fixes

* `danio.manage.show_model_define()` printed code which can't be used for many tables: primary key, auto increment, nullable and comment were lost, types of time fields were wrong. Now it prints `Col` definitions which are same as the table. Indexes are still not included.
* Expressions lost parentheses: `(User.age + 1) * 2` was `age + 1 * 2` in SQL and got wrong result.

### Behavior changes

* `save()` raises `danio.exception.NotFound` if primary key is set but the row does not exist. It returned as if saved before. To insert a row with given primary key, use `save(force_insert=True)` or `create()`. `update()` still returns `False`.

## 0.9.2 (2026-12-24)

### Fixes

* SQLite: raw sql with `%`, like `LIKE 'a%'`, raised `ValueError`, `KeyError` or `TypeError`.

## 0.9.1 (2026-12-24)

### Performance

* `bulk_create()`, `upsert()` and other writes are much faster for many values, because SQLAlchemy does not compile every value any more. For about 100,000 values, `bulk_create()` is 11 times faster in SQLite. Stored values are same as before.
* `bulk_update()` of more than 100 instances runs in batches in one transaction. For 1,000 instances with 9 fields, it is more than 10 times faster in SQLite. More instances than the parameter limit of database can be updated by one call too.

## 0.9.0 (2026-12-24)

Please check "Behavior changes" before upgrading from 0.8.0 if you use `JsonField`.

### Features

* Python 3.13 and 3.14 are tested.

### Fixes

* `write_model_hints()` wrote hints before the docstring, so the class lost its docstring. Now they are after it. Run it again to move the old hints.
* `write_model_hints()` wrote hints to wrong place for the second and later models of a file in Python 3.13+. Hints written to the beginning of the file by old versions should be removed by hand.
* `write_model_hints()` broke the source file if the class header has many lines, the class body is in the same line, or comment of a field has many lines.

### Behavior changes

* `JsonField` saves non-ASCII characters as they are, not as `\uXXXX`. Old data can still be read. But for text columns, comparing the whole value by `==` does not match old data with escaped characters. For MySQL, the column should be `utf8mb4` to save emoji.
* `JsonField(not_null=False)` saves `None` as SQL `NULL`, not as json `null`, and `== None` is `IS NULL`. `JsonField` with default `not_null=True` is not changed. Old data is still read as `None`, but `== None` does not match it before it is updated:

    ```sql
    -- text column
    UPDATE t SET data = NULL WHERE data = 'null';
    -- PostgreSQL json/jsonb column
    UPDATE t SET data = NULL WHERE data::text = 'null';
    -- MySQL json column
    UPDATE t SET data = NULL WHERE JSON_TYPE(data) = 'NULL';
    ```

## 0.8.0 (2026-12-24)

Please check "Behavior changes" before upgrading from 0.7.0.

### Features

* `bulk_create()` supports primary field without auto increment, like UUID. All instances must have primary key value.
* SQLite: `Database(url, foreign_keys=True)` enforces foreign keys. It is off by default, same as before.
* SQLite: `transaction(mode="IMMEDIATE")` and `transaction(mode="EXCLUSIVE")`. `mode` was ignored before, other databases raise `OperationException` now.

### Fixes

* SQLite: reading table schema only worked for tables with backtick quoted names and one column per line. `make_migration()` generated `CREATE TABLE` for other existing tables, and `DROP TABLE` in the down sql. Migrations generated for such tables before should be checked, **especially the down sql**.
* SQLite: nullable columns were read as `NOT NULL`.
* The connection was never released if starting, committing or rolling back a transaction failed.
* SQLite: the transaction was left open if `COMMIT` failed.
* PostgreSQL: reading table schema mixed columns of tables with same name in different PostgreSQL schemas, and failed for descending, partial and mixed case indexes. Now the table is found by `search_path`.
* PostgreSQL: primary key was not detected if its constraint has a custom name. Precision of `numeric`, array type, nullable, auto increment and comment were lost.
* MySQL: `unsigned` and types with space, like `enum('a b')`, were truncated when reading table schema.
* `decimal` and `numeric`, `varchar` and `character varying`, `char` and `character` are same types for migration.

### Behavior changes

* `databases` is not a dependency any more, because it is archived. SQLAlchemy 2.0.11+ is required, older versions could not work. The used part is included in danio, `danio.Database` works same as before. But `danio.Database` is not a subclass of `databases.Database`, and `databases.DatabaseURL` should be passed as `str(url)`. Add `databases` to your own dependencies if you import it.
* Migrations may have type changes which were not detected before, like `int` to `int unsigned` for MySQL and `numeric(4,2)` to `numeric(6,2)` for PostgreSQL. **Check them before executing.**
* MySQL: the `FOREIGN KEY not support!` warning is removed.
* Partial and expression indexes are ignored with a warning when reading table schema, so migrations never drop them.

## 0.7.0 (2026-12-22)

### Behavior changes

Please check these before upgrading from 0.6.3:

* Python 3.9+ is required. 3.8 was declared but could not work, because of `typing.Annotated`.
* `where(...).update()` and `where(...).delete()` raise `OperationException` if `limit`, `offset` or `order_by` is set. They were ignored before, so more rows than expected were changed.
* `raw` is combined with other conditions, and with previous `raw`, by `AND` (`OR` if `is_and=False`). One of them was dropped before.
* `where(a).where(b, is_and=False)` is `a OR b`, it was `a AND b` before. `where(a).where(b, c, is_and=False)` is `a OR b OR c`, it was `a AND (b OR c)` before. Use `where(a).where(b | c)` to keep the old result, **especially for `update()` and `delete()`**, which may match more rows now.
* Changes made in `before_create` and `before_save` are saved by `create()`.
* `refetch()` raises `NotFound` if the row does not exist. `refetch(fields=...)` only refreshes the given fields, others are not reset to default any more.
* `== None` and `!= None` are `IS NULL` and `IS NOT NULL`, except for `JsonField`.
* `SQLExpression` is not changed in place any more. Use the returned value of `expression & other`.

### Fixes

* `where(raw=...).update()` and `where(raw=...).delete()` ignored `raw` and changed the **whole table**.
* `save()`, `update()` and `where().update()` failed if a field has a different name in database.
* One where chain could not be executed more than once.
* Fields sharing one `Annotated` type overwrote each other.
* `get_models()` missed models in nested packages.
* `case(default=...)` ignored falsy values like `0`.
* MySQL: modifying field type lost `NOT NULL`, `AUTO_INCREMENT` and `COMMENT`.
* MySQL: reading table schema lost columns with `KEY` in name or comment, read `CHECK` constraint as column, and failed for MariaDB json column with comment.
* PostgreSQL: auto increment value was not set to the instance if the primary field is not named `id`.
* Quotes in field comment generated invalid SQL.
* Renaming table generated invalid SQL for SQLite.
* `datetime` and `timestamp` columns were detected as `DateField` and `TimeField`.
