# Model Migration

Danio's provide a simple way to support model migration.

## Get Migration SQL

`danio.manage.make_migration`:
```python
async def make_migration(
    db: Database, models: typing.Sequence[typing.Type[Model]], dir: str
) -> str
```

This function will compare the table schema between passed `models` and **current database**, then write 2 migration sql file(*_up.sql, *_down.sql) to `dir` directory.

Support migrate action for now:

* add new table
* add/drop field
* modify field type
* add/drop table index

For MySQL, modifying field type keeps `NOT NULL`, `AUTO_INCREMENT` and `COMMENT` of the field. SQLite do not support modifying field type, `danio.exception.OperationException` will be raised.

The example migration sql file(change field `data` type from `TEXT` to `VARCHAR(255)`):

2022_02_28_08_43_00_up.sql:
```sql
USE `test`;
ALTER TABLE `log` MODIFY `data` VARCHAR(255) NOT NULL  COMMENT '';
```

2022_02_28_08_43_00_down.sql:
```sql
USE `test`;
ALTER TABLE `log` MODIFY `data` TEXT NOT NULL  COMMENT '';
```

## Get Model Code From Table

`danio.manage.show_model_define`:
```python
async def show_model_define(db: Database, table: str)
```

This function will print model code of an existing table, indexes are not included, eg:
```python
import typing
import danio


@danio.model
class UserProfile(danio.Model):
    id: danio.Col[int] = danio.col(type="int", primary=True, auto_increment=True)
    name: danio.Col[str] = danio.col(type="varchar(255)", comment="User name")
    note: danio.Col[typing.Optional[str]] = danio.col(type="text")
```

If a column name can't be used in model, like `class` or `save`, the field will be `class_` with `name="class"`.

## Get Code Models

`danio.manage.get_models`:
```python
def get_models(paths: typing.List[str]) -> typing.List[typing.Type[Model]]
```

This function will find and return all model except abstracted, nested packages are included.
