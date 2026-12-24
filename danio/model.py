"""
Base ORM model with CRUD
"""

from __future__ import annotations

import copy
import dataclasses
import enum
import logging
import re
import typing
import warnings
from contextvars import ContextVar

from typing_extensions import dataclass_transform

from . import exception, schema
from ._databases.interfaces import Record
from .database import Database
from .schema import (
    Col,
    Field,
    Index,
    Operation,
    RelationField,
    Schema,
    SQLExpression,
    col,
)
from .utils import class_property

BULK_UPDATE_BATCH_SIZE = 100
MODEL_TV = typing.TypeVar("MODEL_TV", bound="Model")
SQLCHAIN_TV = typing.TypeVar("SQLCHAIN_TV", bound="SqlChain")


@dataclass_transform()
def model(cls: typing.Type[MODEL_TV]) -> typing.Type[MODEL_TV]:
    cls = dataclasses.dataclass(cls)
    cls.schema = cls.get_schema()
    return cls


@model
class Model:
    DATABASE: typing.ClassVar[ContextVar[typing.Optional[Database]]] = ContextVar(
        "database"
    )
    schema: typing.ClassVar[Schema]

    ID: typing.ClassVar[Field]
    id: Col[int] = col(primary=True, auto_increment=True)
    # for table schema
    _table_prefix: typing.ClassVar[str] = ""
    _table_name_prefix: typing.ClassVar[str] = ""
    _table_name_snake_case: typing.ClassVar[bool] = True
    _table_index_keys: typing.ClassVar[
        typing.Tuple[typing.Tuple[typing.Any, ...], ...]
    ] = tuple()
    _table_unique_keys: typing.ClassVar[
        typing.Tuple[typing.Tuple[typing.Any, ...], ...]
    ] = tuple()
    _table_abstracted: typing.ClassVar[bool] = (
        True  # do not impact subclass, default false for every child class except defined as true
    )

    @class_property
    @classmethod
    def table_name(cls) -> str:
        return cls.get_table_name()

    @class_property
    @classmethod
    def table_index_keys(cls) -> typing.Tuple[typing.Tuple[typing.Any, ...], ...]:
        return cls.get_table_index_keys()

    @class_property
    @classmethod
    def table_unique_keys(cls) -> typing.Tuple[typing.Tuple[typing.Any, ...], ...]:
        return cls.get_table_unique_keys()

    @class_property
    @classmethod
    def table_abstracted(cls) -> bool:
        return cls.__dict__.get("_table_abstracted", False)

    @property
    def primary(self) -> int:
        assert self.schema.primary_field
        return getattr(self, self.schema.primary_field.model_name)

    def __post_init__(self):
        self.after_init()

    def after_init(self):
        for f in self.schema.fields:
            value = getattr(self, f.model_name)
            if isinstance(value, Field):
                setattr(self, f.model_name, f.default_value)

    async def after_read(self):
        await self.load_relations(auto=True)

    async def before_create(self, validate: bool = True):
        await self.before_save()
        if validate:
            await self.validate()

    async def after_create(self):
        await self.after_save()

    async def before_update(self, validate: bool = True):
        await self.before_save()
        if validate:
            await self.validate()

    async def after_update(self):
        await self.after_save()

    async def before_save(self):
        pass

    async def after_save(self):
        pass

    async def before_delete(self):
        pass

    async def after_delete(self):
        pass

    async def validate(self):
        for f in self.schema.fields:
            value = getattr(self, f.model_name)
            # choices
            if f.enum:
                if isinstance(value, enum.Enum):
                    value = value.value
                if value not in set(c.value for c in f.enum):
                    raise exception.ValidateException(
                        f"{self.__class__.__name__}.{f.model_name} value: {value} not in choices: {f.enum}"
                    )
            # no default
            if isinstance(value, f.NoDefault):
                raise exception.ValidateException(
                    f"{self.table_name}.{f.model_name} required!"
                )

    async def load_relations(self, auto=False):
        for relation_field in self.schema.relation_fields:
            if auto and not relation_field.auto:
                continue
            setattr(self, relation_field.model_name, await relation_field.load(self))

    def dump(
        self,
        fields: typing.Iterable[Field] = (),
        ignore_fields: typing.Iterable[Field] = (),
    ) -> typing.Dict[str, typing.Any]:
        """Dump model to dict with only database fields"""
        data = {}
        _ignore_fields = {f.name for f in ignore_fields}
        for f in fields or self.schema.fields:
            if f.name in _ignore_fields:
                continue
            data[f.name] = getattr(self, f.model_name)

        return data

    async def create(
        self,
        database: typing.Optional[Database] = None,
        fields: typing.Iterable[Field] = (),
        ignore_fields: typing.Iterable[Field] = (),
        validate: bool = True,
    ):
        database = (
            database if database else self.__class__.get_database(Operation.CREATE)
        )
        await self.before_create(validate=validate)
        # dump after hooks, which may change the instance
        data = self.dump(fields=fields, ignore_fields=ignore_fields)
        primary_field = self.schema.primary_field
        primary_supplied = bool(getattr(self, primary_field.model_name))
        if primary_field.name in data and not data[primary_field.name]:
            data.pop(primary_field.name)
        primary_omitted = primary_field.name not in data

        builder = schema.Insert(
            insert_data=[data],
            schema=self.__class__.schema,
        )
        last_id = (
            await database.execute(builder.to_sql(database.type), builder._vars)
        )[0]
        if primary_field.auto_increment and primary_omitted and not primary_supplied:
            setattr(self, primary_field.model_name, last_id)
        await self.after_create()
        return self

    async def update(
        self,
        database: typing.Optional[Database] = None,
        fields: typing.Iterable[Field] = (),
        ignore_fields: typing.Iterable[Field] = (),
        validate: bool = True,
    ) -> bool:
        """Write all fields, or only the given ones, to the row with same primary key

        Return False if no row is changed: the row does not exist or, only for MySQL,
        it already has the same values.

        See save() for why `fields` should be passed.
        """
        assert self.primary
        await self.before_update(validate=validate)
        # dump() uses column names, SqlChain.update() uses model names
        model_names = {f.name: f.model_name for f in self.schema.fields}
        data = {
            model_names[k]: v
            for k, v in self.dump(fields=fields, ignore_fields=ignore_fields).items()
        }
        rowcount = await self.__class__.where(
            self.schema.primary_field == self.primary,
            database=database,
        ).update(**data)
        await self.after_update()
        return rowcount > 0

    async def save(
        self: MODEL_TV,
        database: typing.Optional[Database] = None,
        fields: typing.Iterable[Field] = (),
        ignore_fields: typing.Iterable[Field] = (),
        force_insert=False,
        validate: bool = True,
    ) -> MODEL_TV:
        """Update the row if primary key is set, or insert a new one

        Raise NotFound if the row to update does not exist. To insert a row with given
        primary key, use `force_insert=True` or create().

        All fields are written by default, because the instance does not know which
        fields were loaded or changed. Pass `fields` to write only what you changed:

        * After reading a part of fields, others have default values, and save() writes
          these defaults to database:
              user = await User.where(...).fetch_one(fields=[User.ID, User.NAME])
              await user.save()  # age is overwritten by default value
              await user.save(fields=[User.NAME])  # age is kept
        * If others changed the row after it was read, save() writes old values back.
          `fields` keeps their changes to other fields. For the same field, use
          for_update() in transaction, or where(...).update(age=User.AGE + 1).

        Fields changed in before_update()/before_save(), like updated_at, are written
        only if they are in `fields` too.
        """
        if self.primary and not force_insert:
            if not database:
                database = self.__class__.get_database(Operation.UPDATE)
            updated = await self.update(
                database=database,
                fields=fields,
                ignore_fields=ignore_fields,
                validate=validate,
            )
            if not updated:
                # MySQL returns 0 for a row with same values too, so check it. Locking
                # read sees the latest data, not the snapshot of transaction
                row = self.__class__.where(
                    self.schema.primary_field == self.primary, database=database
                ).select(self.schema.primary_field)
                if database.type == Database.Type.MYSQL:
                    row = row.for_update()
                if not await row.fetch_row():
                    raise exception.NotFound(
                        f"{self.table_name} {self.primary} does not exist,"
                        " use force_insert=True to insert it"
                    )
        else:
            await self.create(
                database=database,
                fields=fields,
                ignore_fields=ignore_fields,
                validate=validate,
            )
        return self

    async def delete(
        self,
        database: typing.Optional[Database] = None,
    ) -> bool:
        await self.before_delete()
        row_count = await self.__class__.where(
            self.schema.primary_field == self.primary, database=database
        ).delete()
        await self.after_delete()
        return row_count > 0

    async def refetch(
        self: MODEL_TV,
        database: typing.Optional[Database] = None,
        fields: typing.Iterable[Field] = tuple(),
    ) -> MODEL_TV:
        """Refresh all fields, or only the given ones; raise NotFound if row is gone"""
        fields = list(fields)
        new = await self.__class__.where(
            self.schema.primary_field == self.primary, database=database
        ).must_fetch_one(
            # relations loaded after reading need the primary key
            fields=[self.schema.primary_field, *fields] if fields else ()
        )
        names = (
            [f.model_name for f in fields]
            if fields
            else [f.name for f in dataclasses.fields(self)]  # type: ignore[arg-type]
        )
        for name in names:
            setattr(self, name, getattr(new, name))
        return self

    async def get_or_create(
        self: MODEL_TV,
        key_fields: typing.Iterable[Field],
        database: typing.Optional[Database] = None,
        fields: typing.Iterable[Field] = (),
        validate: bool = True,
        for_update: bool = False,
    ) -> typing.Tuple[MODEL_TV, bool]:
        if not database:
            # using write db by default
            database = self.__class__.get_database(Operation.CREATE)
        conditions = []
        created = False
        for f in key_fields:
            conditions.append(f == getattr(self, f.model_name))
        where = self.__class__.where(*conditions, database=database)
        if for_update:
            where = where.for_update()
        ins = await where.fetch_one(fields=fields)
        if not ins:
            try:
                ins = await self.create(
                    database=database, fields=fields, validate=validate
                )
                created = True
            except exception.IntegrityError as e:
                where = self.__class__.where(*conditions, database=database)
                if for_update:
                    where = where.for_update()
                ins = await where.fetch_one(fields=fields)
                if not ins:
                    raise e
        assert ins
        return ins, created

    async def create_or_update(
        self: MODEL_TV,
        key_fields: typing.Iterable[Field],
        database: typing.Optional[Database] = None,
        fields: typing.Iterable[Field] = (),
        update_fields: typing.Iterable[Field] = (),
        for_update: bool = True,
        validate: bool = True,
    ) -> typing.Tuple[MODEL_TV, bool, bool]:
        """Try get_or_create then update.

        For SQLite, updated will always be True.
        """
        if not database:
            database = self.__class__.get_database(Operation.CREATE)
        if fields and self.schema.primary_field.name not in (f.name for f in fields):
            fields = list(fields)
            fields.append(self.schema.primary_field)

        created = False
        updated = False
        async with database.transaction():
            ins, created = await self.get_or_create(
                key_fields,
                database=database,
                fields=fields,
                validate=validate,
                for_update=for_update,
            )
            if not created:
                setattr(self, self.schema.primary_field.model_name, ins.primary)
                updated = await self.update(
                    validate=validate, fields=update_fields, database=database
                )
                ins = self
        return ins, created, updated

    @classmethod
    def get_table_name(cls) -> str:
        prefix = cls._table_name_prefix or cls._table_prefix
        if cls._table_name_snake_case:
            return prefix + re.sub(r"(?P<n>[A-Z])", r"_\g<n>", cls.__name__).lower()[1:]
        else:
            return prefix + cls.__name__.lower()

    @classmethod
    def get_table_index_keys(cls) -> typing.Tuple[typing.Tuple[typing.Any, ...], ...]:
        return cls._table_index_keys

    @classmethod
    def get_table_unique_keys(cls) -> typing.Tuple[typing.Tuple[typing.Any, ...], ...]:
        return cls._table_unique_keys

    @classmethod
    def get_database(cls, operation: Operation, *args, **kwargs) -> Database:
        """Get database instance, route database by operation"""
        db = cls.DATABASE.get()
        if not db:
            raise RuntimeError("No database provide")
        return db

    @classmethod
    def load(
        cls: typing.Type[MODEL_TV], rows: typing.List[typing.Mapping]
    ) -> typing.List[MODEL_TV]:
        """Load DB data to model"""
        instances = []
        for row in rows:
            data = {}
            for f in cls.schema.fields:
                if f.name in row:
                    data[f.model_name] = f.to_python(row[f.name])
            instances.append(cls(**data))
        return instances

    @classmethod
    def where(
        cls: typing.Type[MODEL_TV],
        *conditions: SQLExpression,
        database: typing.Optional[Database] = None,
        raw="",
        is_and=True,
    ) -> SqlChain[MODEL_TV]:
        return SqlChain(model=cls, database=database, schema=cls.schema).where(
            *conditions, is_and=is_and, raw=raw
        )

    @classmethod
    async def upsert(
        cls,
        insert_data: typing.List[typing.Dict[str, typing.Any]],
        database: typing.Optional[Database] = None,
        update_fields: typing.Iterable[str] = (),
        conflict_targets: typing.Iterable[str] = (),
    ) -> typing.Tuple[bool, bool]:
        """
        Using insert on duplicate:
          https://dev.mysql.com/doc/refman/5.6/en/insert-on-duplicate.html
          https://www.sqlite.org/lang_upsert.html
          https://www.postgresql.org/docs/9.4/plpgsql-control-structures.html#PLPGSQL-ERROR-TRAPPING

        For MySQL, rowcount=2 means the table has been updated
        For SQLITE, rowcount!=0 will always be true
        For PostgreSQL, last_id != 0 and rowcount != 0 always be true
        """
        database = database if database else cls.get_database(Operation.CREATE)
        builder = schema.Insert(
            insert_data=insert_data,
            schema=cls.schema,
            update_fields=update_fields,
            conflict_targets=conflict_targets,
        )
        last_id, rowcount = await database.execute(
            builder.to_sql(database.type), builder._vars
        )
        if database.type == Database.Type.MYSQL:
            return rowcount == 1, rowcount == 2
        else:
            return last_id != 0, rowcount != 0

    @classmethod
    async def bulk_create(
        cls: typing.Type[MODEL_TV],
        instances: typing.Sequence[MODEL_TV],
        fields: typing.Iterable[Field] = (),
        database: typing.Optional[Database] = None,
        validate: bool = True,
    ) -> typing.Sequence[MODEL_TV]:
        assert cls.schema.primary_field
        if not database:
            database = cls.get_database(Operation.CREATE)

        for ins in instances:
            await ins.before_create(validate=validate)
        data = [ins.dump(fields=fields) for ins in instances]
        auto_increment = cls.schema.primary_field.auto_increment
        if not auto_increment:
            # database can't generate it
            if not all(d.get(cls.schema.primary_field.name) for d in data):
                raise exception.OperationException(
                    f"{cls}'s primary_field is not auto incremented, all instances must have primary key value"
                )
        elif database.type != Database.Type.MYSQL:
            for d in data:
                if (
                    cls.schema.primary_field.name in d
                    and not d[cls.schema.primary_field.name]
                ):
                    d.pop(cls.schema.primary_field.name)
            if len({len(d) for d in data}) != 1:
                raise exception.OperationException(
                    "For SQLite or PostgreSQL, all instances either have primary key value or none"
                )

        builder = schema.Insert(insert_data=data, schema=cls.schema)
        next_ins_id = (
            await database.execute(builder.to_sql(database.type), builder._vars)
        )[0]

        if not auto_increment:
            pass
        elif database.type == database.type.MYSQL:
            for ins in instances:
                if not ins.primary:
                    setattr(ins, cls.schema.primary_field.model_name, next_ins_id)
                next_ins_id = ins.primary + 1
        else:
            for ins in reversed(instances):
                if not ins.primary:
                    setattr(ins, cls.schema.primary_field.model_name, next_ins_id)
                next_ins_id = ins.primary - 1

        for ins in instances:
            await ins.after_create()
        return instances

    @classmethod
    async def bulk_update(
        cls: typing.Type[MODEL_TV],
        instances: typing.Iterable[MODEL_TV],
        fields: typing.Iterable[Field] = (),
        database: typing.Optional[Database] = None,
        validate: bool = True,
    ) -> typing.Iterable[MODEL_TV]:
        assert cls.schema.primary_field

        database = database if database else cls.get_database(Operation.UPDATE)
        for ins in instances:
            await ins.before_update(validate=validate)

        data = []
        for ins in instances:
            assert ins.primary, "Need primary"
            data.append(ins.dump(fields=fields))
            data[-1][cls.schema.primary_field.name] = ins.primary

        if len(data) <= BULK_UPDATE_BATCH_SIZE:
            await cls._case_update(data, database)
        else:
            # database compares every row with every CASE, small batches are much faster
            async with database.transaction():
                for i in range(0, len(data), BULK_UPDATE_BATCH_SIZE):
                    await cls._case_update(
                        data[i : i + BULK_UPDATE_BATCH_SIZE], database
                    )

        for ins in instances:
            await ins.after_update()
        return instances

    @classmethod
    async def _case_update(
        cls, data: typing.List[typing.Dict[str, typing.Any]], database: Database
    ) -> None:
        builder = schema.CaseUpdate(data=data, schema=cls.schema)
        await database.execute(builder.to_sql(database.type), builder._vars)

    @classmethod
    async def bulk_delete(
        cls,
        instances: typing.Iterable[MODEL_TV],
        database: typing.Optional[Database] = None,
    ) -> int:
        for ins in instances:
            await ins.before_delete()
        row_count = await cls.where(
            cls.schema.primary_field.contains(tuple(ins.primary for ins in instances)),
            database=database,
        ).delete()
        for ins in instances:
            await ins.after_delete()
        return row_count

    # deprecation
    @classmethod
    async def count(cls, *args, **kwargs):
        warnings.warn("Will discard", DeprecationWarning, stacklevel=2)
        return await cls.where(*args, **kwargs).fetch_count()

    @classmethod
    async def select(cls, *args, **kwargs):
        warnings.warn("Will discard", DeprecationWarning, stacklevel=2)
        return await cls.where(*args, **kwargs).fetch_all()

    @classmethod
    async def get(cls, *args, **kwargs):
        warnings.warn("Will discard", DeprecationWarning, stacklevel=2)
        return await cls.where(*args, **kwargs).fetch_one()

    @classmethod
    def get_schema(cls) -> Schema:
        schema = Schema(name=cls.table_name)
        schema.abstracted = cls.table_abstracted
        # original Annotated field id -> this model's copy
        copied_fields: typing.Dict[int, Field] = {}
        # fields
        for f in dataclasses.fields(cls):  # type: ignore[arg-type]
            hint = typing.get_type_hints(cls, include_extras=True).get(f.name)
            if isinstance(f.default, Col) or typing.get_origin(hint) is Col:
                if not isinstance(f.default, Col):
                    raise exception.SchemaException(
                        f"{cls.__name__}.{f.name}: Col[...] needs = col()"
                    )
                col_field = f.default.to_field(f.name, hint)
                copied_fields[id(f.default)] = col_field
                schema.fields.append(col_field)
                setattr(cls, f.name, col_field)
                setattr(cls, f.name.upper(), col_field)
                continue
            if isinstance(f.default, Field):  # from dataclass default
                f.default.model_name = f.name
                if not f.default.name:
                    f.default.name = f.name
                    f.default.__post_init__()
                schema.fields.append(f.default)
            if hint:  # from Annotated
                for meta in getattr(hint, "__metadata__", ()):
                    if type(meta) is type and issubclass(meta, Field):
                        meta = meta()
                    if isinstance(meta, Field):
                        # one Annotated alias may be shared by many fields
                        origin, meta = meta, copy.copy(meta)
                        copied_fields.setdefault(id(origin), meta)
                        meta.model_name = f.name
                        if not meta.name:
                            meta.name = f.name
                            meta.__post_init__()
                        if f.default is not dataclasses.MISSING:
                            meta.default = f.default
                        schema.fields.append(meta)
                        setattr(cls, f.name, meta)
                        setattr(cls, f.name.upper(), meta)
                    elif isinstance(meta, RelationField):
                        meta = copy.copy(meta)
                        meta.set_model_name(f.name)
                        schema.relation_fields.append(meta)
                        setattr(cls, f.name, meta)
                        setattr(cls, f.name.upper(), meta)
        fields = {f.model_name: f for f in schema.fields}
        # index
        for i, index_keys in enumerate((cls.table_index_keys, cls.table_unique_keys)):
            for keys in index_keys:
                if keys:
                    _fields = []
                    for key in keys:
                        if isinstance(key, Field):
                            _fields.append(copied_fields.get(id(key), key))
                        elif isinstance(key, str) and key in fields:
                            _fields.append(fields[key])
                        else:
                            raise exception.SchemaException(
                                f"Index: {keys} not supported"
                            )
                    schema.indexes.append(Index(fields=_fields, unique=i == 1))
        return schema

    @classmethod
    async def get_db_schema(cls, database: Database) -> typing.Optional[Schema]:
        schema = Schema(name=cls.table_name if cls else "table")
        model_names = {f.name: f.model_name for f in cls.schema.fields} if cls else {}
        if database.type == database.type.MYSQL:
            table_name = database.type.quote(cls.table_name)
            try:
                columns = await database.fetch_all(
                    f"SHOW FULL COLUMNS FROM {table_name}"
                )
            except Exception as e:
                # ER_NO_SUCH_TABLE
                if e.args and e.args[0] == 1146:
                    return None
                raise e
            for r in columns:
                d = dict(r)
                schema.fields.append(
                    Schema.detect_field_type(database, d["Type"])(
                        name=d["Field"],
                        type=d["Type"],
                        model_name=model_names.get(d["Field"], ""),
                        auto_increment="auto_increment" in d["Extra"].lower(),
                        not_null=d["Null"] == "NO",
                        comment=d["Comment"],
                    )
                )
            index_columns: typing.Dict[str, typing.List[typing.Dict]] = {}
            for r in await database.fetch_all(f"SHOW INDEX FROM {table_name}"):
                d = dict(r)
                index_columns.setdefault(d["Key_name"], []).append(d)
            for index_name, ds in index_columns.items():
                ds.sort(key=lambda d: d["Seq_in_index"])
                cls._add_db_index(
                    schema,
                    index_name,
                    [d["Column_name"] for d in ds],
                    unique=not ds[0]["Non_unique"],
                    primary=index_name == "PRIMARY",
                )
        elif database.type == database.type.SQLITE:
            # ask SQLite for columns and indexes, table sql can be in any style
            table = await database.fetch_one(
                "SELECT name, sql FROM sqlite_schema"
                " WHERE type = 'table' AND lower(name) = lower(:name)",
                {"name": cls.table_name},
            )
            if not table:
                return None
            # AUTOINCREMENT is only in table sql, skip strings, names and comments
            table_sql = re.sub(
                r"""'[^']*'|"[^"]*"|`[^`]*`|\[[^\]]*\]|--[^\n]*|/\*.*?\*/""",
                " ",
                table[1],
                flags=re.DOTALL,
            )
            auto_increment = bool(
                re.search(r"\bAUTOINCREMENT\b", table_sql, re.IGNORECASE)
            )
            for r in await database.fetch_all(
                'SELECT name, type, "notnull", pk FROM pragma_table_xinfo(:name)'
                " WHERE hidden != 1 ORDER BY cid",
                {"name": table[0]},
            ):
                db_name, field_type, not_null, pk = (r[i] for i in range(4))
                primary = pk == 1
                schema.fields.append(
                    Schema.detect_field_type(database, field_type)(
                        name=db_name,
                        type=field_type,
                        model_name=model_names.get(db_name, ""),
                        primary=primary,
                        auto_increment=primary and auto_increment,
                        not_null=primary or bool(not_null),
                    )
                )
            # origin "c": by CREATE INDEX, others belong to table constraints
            for r in await database.fetch_all(
                'SELECT name, "unique", partial FROM pragma_index_list(:name)'
                " WHERE origin = 'c'",
                {"name": table[0]},
            ):
                index_name, unique, partial = (r[i] for i in range(3))
                cls._add_db_index(
                    schema,
                    index_name,
                    [
                        c[0]
                        for c in await database.fetch_all(
                            "SELECT name FROM pragma_index_info(:name) ORDER BY seqno",
                            {"name": index_name},
                        )
                    ],
                    unique=bool(unique),
                    partial=bool(partial),
                )
        else:
            # to_regclass finds the table by search_path, same as other queries
            names: typing.Dict[str, str] = {}
            for r in await database.fetch_all(
                "SELECT a.attnum, a.attname, format_type(a.atttypid, a.atttypmod),"
                " a.attnotnull, col_description(a.attrelid, a.attnum),"
                " a.attidentity <> '' OR"
                " coalesce(pg_get_expr(d.adbin, d.adrelid), '') LIKE 'nextval(%'"
                " FROM pg_attribute a"
                " JOIN pg_class c ON c.oid = a.attrelid"
                " LEFT JOIN pg_attrdef d"
                " ON d.adrelid = a.attrelid AND d.adnum = a.attnum"
                " WHERE a.attrelid = to_regclass(quote_ident(:name))"
                " AND c.relkind IN ('r', 'p', 'v', 'm', 'f')"
                " AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
                {"name": cls.table_name},
            ):
                no, db_name, field_type, not_null, comment, auto_increment = (
                    r[i] for i in range(6)
                )
                names[str(no)] = db_name
                field_type = re.sub(r"^character varying\b", "varchar", field_type)
                field_type = re.sub(r"^character\b", "char", field_type)
                schema.fields.append(
                    Schema.detect_field_type(database, field_type)(
                        name=db_name,
                        model_name=model_names.get(db_name, ""),
                        type=field_type,
                        auto_increment=auto_increment,
                        not_null=not_null,
                        comment=comment or "",
                    )
                )
            for r in await database.fetch_all(
                "SELECT c.relname, i.indkey::text, i.indnkeyatts, i.indisunique,"
                " i.indisprimary, i.indpred IS NOT NULL"
                " FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid"
                " WHERE i.indrelid = to_regclass(quote_ident(:name))"
                " ORDER BY c.relname",
                {"name": cls.table_name},
            ):
                index_name, keys, key_count, unique, primary, partial = (
                    r[i] for i in range(6)
                )
                cls._add_db_index(
                    schema,
                    index_name,
                    # columns after key_count are from INCLUDE, 0 is expression
                    [names.get(no) for no in keys.split()[:key_count]],
                    unique=unique,
                    primary=primary,
                    partial=partial,
                )

        return schema if schema.fields else None

    @staticmethod
    def _add_db_index(
        schema: Schema,
        name: str,
        columns: typing.Sequence[typing.Optional[str]],
        unique: bool = False,
        primary: bool = False,
        partial: bool = False,
    ) -> None:
        """Add index of database to schema, column is None for expression"""
        fields = {f.name: f for f in schema.fields}
        index_fields = [fields[c] for c in columns if c is not None]
        if primary:
            index_fields[0].primary = True
        elif partial or len(index_fields) != len(columns):
            logging.warning(f"Partial or expression index {name} not support!")
        else:
            schema.indexes.append(Index(fields=index_fields, unique=unique, name=name))


@dataclasses.dataclass
class SqlChain(schema.Crud, typing.Generic[MODEL_TV]):
    model: typing.Optional[typing.Type[MODEL_TV]] = None
    database: typing.Optional[Database] = None

    async def fetch_all(
        self,
        fields: typing.Iterable[Field] = tuple(),
        ignore_fields: typing.Iterable[Field] = tuple(),
    ) -> typing.List[MODEL_TV]:
        assert self.model
        self.database = (
            self.database if self.database else self.model.get_database(Operation.READ)
        )

        instances = self.model.load(
            [
                dict(r)
                for r in await self.database.fetch_all(
                    self.to_select_sql(
                        type=self.database.type,
                        fields=fields,
                        ignore_fields=ignore_fields,
                    ),
                    self._vars,
                )
            ]
        )
        for ins in instances:
            await ins.after_read()

        return instances

    async def fetch_one(
        self,
        fields: typing.Iterable[Field] = tuple(),
        ignore_fields: typing.Iterable[Field] = tuple(),
    ) -> typing.Optional[MODEL_TV]:
        assert self.model
        self.database = (
            self.database if self.database else self.model.get_database(Operation.READ)
        )

        data = await self.database.fetch_one(
            self.to_select_sql(
                type=self.database.type, fields=fields, ignore_fields=ignore_fields
            ),
            self._vars,
        )
        if data:
            ins = self.model.load([dict(data)])[0]
            await ins.after_read()
            return ins
        else:
            return None

    async def must_fetch_one(
        self,
        fields: typing.Iterable[Field] = tuple(),
        ignore_fields: typing.Iterable[Field] = tuple(),
    ) -> MODEL_TV:
        fields, ignore_fields = list(fields), list(ignore_fields)
        instance = await self.fetch_one(fields=fields, ignore_fields=ignore_fields)
        if instance is None:
            sql = self.to_select_sql(fields=fields, ignore_fields=ignore_fields)
            raise exception.NotFound(f"{self.model} {sql}")
        else:
            return instance

    async def fetch_row(
        self,
        fields: typing.Iterable[Field] = tuple(),
        ignore_fields: typing.Iterable[Field] = tuple(),
    ) -> typing.List[Record]:
        assert self.model
        self.database = (
            self.database if self.database else self.model.get_database(Operation.READ)
        )

        return await self.database.fetch_all(
            self.to_select_sql(
                type=self.database.type, fields=fields, ignore_fields=ignore_fields
            ),
            self._vars,
        )

    async def fetch_count(self) -> int:
        assert self.model
        self.database = (
            self.database if self.database else self.model.get_database(Operation.READ)
        )

        data = await self.database.fetch_one(
            self.to_select_sql(count=True, type=self.database.type), self._vars
        )
        assert data
        return data[0]

    async def delete(self) -> int:
        assert self.model
        self.database = (
            self.database
            if self.database
            else self.model.get_database(Operation.DELETE)
        )

        return (
            await self.database.execute(
                self.to_delete_sql(type=self.database.type), self._vars
            )
        )[1]

    async def update(self, **data) -> int:
        assert self.model
        self.database = (
            self.database
            if self.database
            else self.model.get_database(Operation.UPDATE)
        )

        return (
            await self.database.execute(
                self.to_update_sql(data, type=self.database.type), self._vars
            )
        )[1]


def id_to_one(
    related_model: typing.Type[Model], related_field: Field, auto: bool = False
) -> RelationField:
    return RelationField(
        lambda ins: related_model.where(related_field == ins.id).must_fetch_one(),
        auto=auto,
    )


def id_to_many(
    related_model: typing.Type[Model], related_field: Field, auto: bool = False
) -> RelationField:
    return RelationField(
        lambda ins: related_model.where(related_field == ins.id).fetch_all(), auto=auto
    )
