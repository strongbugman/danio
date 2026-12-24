# Changelog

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
