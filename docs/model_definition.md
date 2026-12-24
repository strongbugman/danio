# Define Model

Danio use python's dataclasses as model layer. A danio model is basically a `dataclass` with special method and variable.

## Field

Define a field by `danio.Col[<python type>]` and `danio.col()`:

```python
import enum
import typing

import danio

@danio.model
class Cat(danio.Model):
    class Gender(enum.Enum):
        MALE = 0
        FEMALE = 1

    name: danio.Col[str] = danio.col(comment="cat name")
    age: danio.Col[int] = danio.col()
    note: danio.Col[typing.Optional[str]] = danio.col(danio.TextField)
    gender: danio.Col[Gender] = danio.col(danio.IntField)
```

The primary field `id` is inherited from `danio.Model`. There are the corresponding database table schema:

```sql
CREATE TABLE `cat` (
`id` int NOT NULL AUTO_INCREMENT COMMENT '',
`name` varchar(255) NOT NULL  COMMENT 'cat name',
`age` int NOT NULL  COMMENT '',
`note` text   COMMENT '',
`gender` int NOT NULL  COMMENT '',
PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
```

### Class Attribute and Instance Attribute

Type checkers(mypy, pyright) know the difference between them, no plugin or generated code needed:

```python
cat = Cat(name="dangdang", age=5)
Cat.age  # Col[int], a field to build queries
cat.age  # int, a normal value

Cat.where(Cat.age > 1)
Cat.where(Cat.age == "1")  # error from type checker
Cat.where(Cat.agee == 1)  # error from type checker
Cat(age="1")  # error from type checker
```

Keyword arguments of `where(...).update(age=1)` are not checked by type checkers.

### Params

```python
def col(
    field_cls: typing.Optional[typing.Type[Field]] = None,
    *,
    type: str = "",
    name: str = "",
    comment: str = "",
    default: typing.Any = Field.FieldDefault,
    primary: bool = False,
    auto_increment: bool = False,
) -> typing.Any
```

* Define a different name in database:

    `name: danio.Col[str] = danio.col(name="name_in_database")`

* Define a custom type:

    `name: danio.Col[str] = danio.col(type="varchar(16)")`

* Define default value(Only affect model layer, **will not** set database field default), it can be a function too:

    `age: danio.Col[int] = danio.col(default=1)`

    `tags: danio.Col[typing.List[str]] = danio.col(danio.JsonField, default=list)`

* Define primary field:

    `id: danio.Col[int] = danio.col(danio.BigIntField, primary=True, auto_increment=True)`

* Define nullable field by `Optional`, default is `None`:

    `note: danio.Col[typing.Optional[str]] = danio.col()`

* Define enum class(Only affect model layer, danio will load database value to defined enum), default is the first one. Nullable enum is not supported:

    `gender: danio.Col[Gender] = danio.col(danio.IntField, default=Gender.FEMALE)`

`= danio.col()` is always required.

### Field class

`field_cls` can be omitted for these types:

| Python type | Field class |
|---|---|
| `int` | `IntField` |
| `bool` | `BoolField`(actually use tinyint in database by default) |
| `float` | `FloatField` |
| `str` | `CharField` |
| `datetime.datetime` | `DateTimeField` |
| `datetime.date` | `DateField` |
| `datetime.timedelta` | `TimeField` |

Others must be passed, `danio.SchemaException` will be raised otherwise:

* TinyIntField, SmallIntField, BigIntField
* DecimalField, eg: `price: danio.Col[decimal.Decimal] = danio.col(danio.DecimalField, type="decimal(10,2)")`
* TextField
* BytesField, BlobField
* JsonField(actually use varchar in database by default)
* [Custom field](custom_field.md)

### Write table information to code

Danio can write the table information to the model as comments, call it again after the model is changed:

```python
await danio.manage.write_model_hints(database, Cat)
```

Then the model file will be updated like:

```python
class Cat(danio.Model):
    # --------------------Danio Hints--------------------
    # TABLE NAME: cat
    # TABLE IS MIGRATED!
    # id: `id` int NOT NULL AUTO_INCREMENT COMMENT ''
    # name: `name` varchar(255) NOT NULL  COMMENT 'cat name'
    # age: `age` int NOT NULL  COMMENT ''
    # --------------------Danio Hints--------------------
    name: danio.Col[str] = danio.col(comment="cat name")
    age: danio.Col[int] = danio.col()
```

### Other ways to define field

These ways are still supported, and can be used together with `Col` in one model. But type checkers don't know `Cat.age` is a field.

By `danio.field`:

```python
@danio.model
class Cat(danio.Model):
    name: str = danio.field(danio.CharField, comment="cat name")
    age: int = danio.field(danio.IntField, default=1)
    note: typing.Optional[str] = danio.field(danio.TextField, not_null=False, default=None)
    gender: Gender = danio.field(danio.IntField, enum=Gender)
```

By `typing.Annotated`, one `Annotated` type can be shared by many fields:

```python
Name = typing.Annotated[str, danio.CharField(type="varchar(64)")]

@danio.model
class User(danio.Model):
    first_name: Name = ""
    last_name: Name = ""
    age: typing.Annotated[int, danio.IntField] = 0
```

For type checkers, use the upcase class attribute(`User.AGE` is same as `User.age`) in queries, and let danio write its type hints to the source file, `import typing` is needed in it:

```python
await danio.manage.write_model_hints(database, User)
```

Then the user model file will be updated like:

```python
class User(danio.Model):
    # --------------------Danio Hints--------------------
    # TABLE NAME: user
    # TABLE IS MIGRATED!
    # id: `id` int NOT NULL AUTO_INCREMENT COMMENT ''
    FIRST_NAME: typing.ClassVar[danio.Field]  # `first_name` varchar(64) NOT NULL  COMMENT ''
    LAST_NAME: typing.ClassVar[danio.Field]  # `last_name` varchar(64) NOT NULL  COMMENT ''
    AGE: typing.ClassVar[danio.Field]  # `age` int NOT NULL  COMMENT ''
    # --------------------Danio Hints--------------------
    ...
```

To change an old model to `Col`:

```python
age: typing.Annotated[int, danio.IntField(comment="age")] = 1
# to
age: danio.Col[int] = danio.col(comment="age", default=1)
```

The table is not changed, no migration needed. If a model redefines `id` by the old ways, pyright in standard mode reports that its type is different from `danio.Model`, use `Col` to fix it.

## Index

Danio store index information in model's classvar `_table_*_keys`, eg:

```python
@danio.model
class UserProfile(danio.Model):
    user_id: danio.Col[int] = danio.col()
    level: danio.Col[int] = danio.col()

    _table_index_keys = ((level, user_id),)
    _table_unique_keys = (("user_id",),)
```

or


```python
@danio.model
class UserProfile(danio.Model):
    user_id: danio.Col[int] = danio.col()
    level: danio.Col[int] = danio.col()

    @classmethod
    def get_table_index_keys(cls) -> typing.Tuple[typing.Tuple[typing.Any, ...], ...]:
        return ((cls.level, cls.user_id),)

    @classmethod
    def get_table_unique_keys(cls) -> typing.Tuple[typing.Tuple[typing.Any, ...], ...]:
        return (("user_id",),)
```


There are the corresponding database table schema:

```sql
...
UNIQUE KEY `user_id_471_uiq` (`user_id`),
KEY `level_user_id_231_idx` (`level`, `user_id`)
...
```

## Model Inherit

Danio use dataclasses's way to inherit, we can define a base model first:
```python
@danio.model
class Pet(danio.Model):
    name: danio.Col[str] = danio.col()
    age: danio.Col[int] = danio.col()

    _table_abstracted: typing.ClassVar[bool] = True
    _table_index_keys = ((age,),)
```
`_table_abstracted=True` means no pet table in database.
Then we inherit Pet:
```python
@danio.model
class Cat(Pet):
    weight: danio.Col[int] = danio.col()
```
So Cat has 4 field now: *id, name, age and weight*.We can disable or redefine a field:
```python
@danio.model
class Dog(Pet):
    name: str = ""
    age: danio.Col[int] = danio.col(danio.SmallIntField)
```
Now Dog got 2 fields: *id, age*.We can still use `name` variable as a normal dataclass's variable.And all Cat and Dog got same one index by field age.We can change this index too:
```python
@danio.model
class Fish(Pet):
    _table_index_keys = ((Pet.name,),)
```
Or add new one to the original index:
```python
@danio.model
class Fish(Pet):
    _table_index_keys = Pet._table_index_keys + ((Pet.name,),)
```

## Config database

### Table name

Danio obtain model schema's table name by `get_table_name` method, just join `_table_name_prefix` and snake case model name by default, eg: `UserProfile` -> `user_profile`. Set `_table_name_snake_case = False` to use lower case only(`userprofile`).

### Database

For model's database instance, defined by `get_database` method:

```python
def get_database(
    cls, operation: Operation, *args, **kwargs
) -> Database
```

We can define this at a base model:

```python
db = danio.Database(
    "mysql://root:letmein@server:3306/test",
    maxsize=3,
    charset="utf8mb4",
    use_unicode=True,
    connect_timeout=60,
)

@danio.model
class BaseModel(danio.Model):
    @classmethod
    def get_database(
        cls, operation: danio.Operation, *args, **kwargs
    ) -> danio.Database:
        return db
```

Now any model inherit BaseModel will get `db` as database.

And we can set more than one database instance:

```python
# read_db = ...
# config_db = ...
# write_db = ...
@classmethod
def get_database(
    cls, operation: danio.Operation, *args, **kwargs
) -> danio.Database:
    if operation == danio.Operation.READ:
        return read_db
    elif cls.table_name.startswith("config_"):
        return config_db
    else:
        return write_db
```