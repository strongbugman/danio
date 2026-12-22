# Changelog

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
