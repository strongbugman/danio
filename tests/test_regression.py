import ast
import asyncio
import dataclasses
import datetime
import decimal
import enum
import importlib
import itertools
import re
import sqlite3
import typing
import uuid

import mypy.api
import pytest
import pytest_asyncio
import sqlalchemy

import danio
from danio._databases import binding
from danio.database import Database
from danio.schema import Index, Insert

MYSQL = Database.Type.MYSQL
POSTGRES = Database.Type.POSTGRES
SQLITE = Database.Type.SQLITE

SharedName = typing.Annotated[str, danio.CharField()]


@danio.model
class Animal(danio.Model):
    id: typing.Annotated[
        int, danio.IntField(primary=True, auto_increment=True, type="INTEGER")
    ] = 0
    name: typing.Annotated[str, danio.CharField(name="animal_name")] = ""
    age: typing.Annotated[int, danio.IntField] = 5
    note: typing.Annotated[
        typing.Optional[str], danio.CharField(not_null=False, default=None)
    ] = None

    async def before_save(self):
        self.name = self.name.strip()


@pytest_asyncio.fixture
async def db(tmp_path):
    async with Database(f"sqlite:///{tmp_path}/test.db") as database:
        await database.execute(Animal.schema.to_sql(type=SQLITE))
        token = danio.Model.DATABASE.set(database)
        yield database
        danio.Model.DATABASE.reset(token)


@pytest_asyncio.fixture
async def animals(db):
    # contextvars set in an async fixture may be invisible in tests, pass db explicitly
    return await Animal.bulk_create(
        [Animal(name=f"n{i}", age=i) for i in range(3)], database=db
    )


@pytest.mark.asyncio
async def test_raw_where_in_update_and_delete(db, animals):
    def where(*args, **kwargs):
        return Animal.where(*args, database=db, **kwargs)

    assert await where(raw="age = 100").delete() == 0
    assert await where().fetch_count() == 3
    assert await where(raw="age = 1").update(age=50) == 1
    assert await where(Animal.AGE == 50).fetch_count() == 1
    # conditions and raw are combined, OR in raw can't escape
    raw = "age = 0 OR age = 2"
    assert await where(Animal.AGE > 0, raw=raw).fetch_count() == 1
    assert await where(raw=raw).where(raw="age = 2").fetch_count() == 1
    assert await where(Animal.AGE > 0, raw=raw).delete() == 1
    assert await where().fetch_count() == 2


@pytest.mark.asyncio
async def test_is_and_in_where_chain(db, animals):
    a, b, c = Animal.AGE == 0, Animal.AGE == 1, Animal.AGE == 2

    async def ages(chain):
        return [i.age for i in await chain.order_by(Animal.AGE).fetch_all()]

    def where(*args, **kwargs):
        return Animal.where(*args, database=db, **kwargs)

    assert await ages(where(a).where(b, is_and=False)) == [0, 1]
    assert await ages(where(a).where(b, c, is_and=False)) == [0, 1, 2]
    assert await ages(where(a).where(b | c)) == []
    assert await ages(where().where(b, c, is_and=False)) == [1, 2]
    # from left to right
    assert await ages(where(a).where(b, is_and=False).where(b)) == [1]
    assert await ages(where(a).where(b).where(c, is_and=False)) == [2]
    # raw follows the same rule, and OR in raw is grouped
    assert await ages(where(a).where(raw="age = 1", is_and=False)) == [0, 1]
    assert await ages(where(a, raw="age = 1", is_and=False)) == [0, 1]
    assert await ages(where(raw="age = 0 OR age = 1").where(b)) == [1]
    # update and delete
    assert await where(a).where(b, is_and=False).update(name="x") == 2
    assert await where(a).where(b, is_and=False).delete() == 2
    assert await ages(where()) == [2]


@pytest.mark.asyncio
async def test_update_and_delete_refuse_select_clauses(db, animals):
    for chain in (
        Animal.where(database=db).limit(1),
        Animal.where(database=db).order_by(Animal.AGE),
    ):
        with pytest.raises(danio.exception.OperationException):
            await chain.delete()
        with pytest.raises(danio.exception.OperationException):
            await chain.update(age=1)
    assert await Animal.where(database=db).fetch_count() == 3


@pytest.mark.asyncio
async def test_create_saves_hook_changes(db):
    animal = await Animal(name="  cat ").create(database=db)
    assert animal.id
    assert animal.name == "cat"
    fetched = await Animal.where(Animal.ID == animal.id, database=db).fetch_one()
    assert fetched.name == "cat"


@pytest.mark.asyncio
async def test_update_with_custom_column_name(db, animals):
    animal = animals[0]
    animal.name = "saved"
    await animal.save(database=db)
    chain = Animal.where(Animal.ID == animal.id, database=db)
    assert (await chain.fetch_one()).name == "saved"
    await chain.update(name="chained")
    assert (await chain.fetch_one()).name == "chained"
    await chain.update(name=Animal.NAME.case(Animal.AGE == 0, "cased"))
    assert (await chain.fetch_one()).name == "cased"


@pytest.mark.asyncio
async def test_chain_can_be_executed_many_times(db, animals):
    chain = Animal.where(Animal.AGE >= 1, database=db)
    assert await chain.fetch_count() == 2
    assert len(await chain.fetch_all(fields=[Animal.ID])) == 2
    # fields of the previous call are not kept
    assert {a.name for a in await chain.fetch_all()} == {"n1", "n2"}
    # as subquery, then alone again
    ids = Animal.where(Animal.AGE >= 1, database=db).select(Animal.ID)
    outer = Animal.where(Animal.AGE < 2, Animal.ID.contains(ids), database=db)
    assert await outer.fetch_count() == 1
    assert await outer.fetch_count() == 1
    assert await ids.fetch_count() == 2


@pytest.mark.asyncio
async def test_refetch(db, animals):
    animal = animals[1]
    await Animal.where(Animal.ID == animal.id, database=db).update(age=9, name="new")
    await animal.refetch(database=db, fields=[Animal.AGE])
    assert (animal.id, animal.name, animal.age) == (animals[0].id + 1, "n1", 9)
    await animal.refetch(database=db)
    assert animal.name == "new"
    await animal.delete(database=db)
    with pytest.raises(danio.exception.NotFound):
        await animal.refetch(database=db)


@pytest.mark.asyncio
async def test_none_condition(db, animals):
    await animals[0].refetch(database=db)
    animals[0].note = "x"
    await animals[0].save(database=db)
    assert await Animal.where(Animal.NOTE == None, database=db).fetch_count() == 2  # noqa: E711
    assert await Animal.where(Animal.NOTE != None, database=db).fetch_count() == 1  # noqa: E711
    # JsonField saves None as json null if the column can't be NULL
    json_field = danio.JsonField(name="data")
    assert "IS NULL" not in (json_field == None).to_sql()  # noqa: E711
    json_field = danio.JsonField(name="data", not_null=False)
    assert "IS NULL" in (json_field == None).to_sql()  # noqa: E711


def test_shared_annotated_alias():
    @danio.model
    class Person(danio.Model):
        first: SharedName = "a"
        last: SharedName = "b"

    fields = [(f.name, f.model_name, f.default) for f in Person.schema.fields[1:]]
    assert fields == [("first", "first", "a"), ("last", "last", "b")]


def test_index_key_by_annotated_field_object():
    code = danio.CharField()

    @danio.model
    class Item(danio.Model):
        code_: typing.Annotated[str, code] = ""
        _table_index_keys = ((code,),)

    assert Item.schema.indexes[0].fields[0] is Item.CODE_
    assert Item.schema.indexes[0].fields[0].name == "code_"


def test_expression_is_not_changed_by_use():
    adult = Animal.AGE >= 18
    sql = adult.to_sql()
    Animal.where(adult, Animal.ID == 1)
    _ = (adult | (Animal.ID == 2), adult == 1)
    assert adult.to_sql().startswith(sql.split(":")[0])
    assert len(adult.values) == 1


def test_case_default():
    condition = Animal.AGE == 1
    assert Animal.AGE.case(condition, 2, default=0).default == 0
    assert Animal.AGE.case(condition, 2).default == 5


def test_find_models_in_nested_packages(tmp_path, monkeypatch):
    package = tmp_path / "danio_nested_pkg" / "sub" / "deep"
    package.mkdir(parents=True)
    for path in (package, package.parent, package.parent.parent):
        (path / "__init__.py").touch()
    (package / "models.py").write_text(
        "import danio\n\n\n@danio.model\nclass Nested(danio.Model):\n    pass\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    models = danio.manage.get_models(["danio_nested_pkg"])
    assert [m.__name__ for m in models] == ["Nested"]


def test_detect_time_field_types():
    for type_, field_cls in (
        ("datetime", danio.DateTimeField),
        ("timestamp without time zone", danio.DateTimeField),
        ("date", danio.DateField),
        ("time", danio.TimeField),
    ):
        assert danio.Schema.detect_field_type(None, type_) is field_cls


def test_comment_is_escaped():
    field = danio.IntField(name="a", primary=True, comment="it's a \\")
    assert field.to_sql(MYSQL).endswith("COMMENT 'it''s a \\\\'")
    sql = danio.Schema(name="t", fields=[field]).to_sql(POSTGRES)
    assert sql.endswith("is 'it''s a \\';")


def test_change_type_keeps_column_attributes():
    old = danio.Schema(name="t", fields=[danio.IntField(name="a", comment="old")])
    new = danio.Schema(name="t", fields=[danio.BigIntField(name="a", comment="new")])
    migration = new - old
    assert "MODIFY `a` bigint NOT NULL  COMMENT 'new'" in migration.to_sql(MYSQL)
    assert "MODIFY `a` int NOT NULL  COMMENT 'old'" in (~migration).to_sql(MYSQL)
    assert 'ALTER COLUMN "a" TYPE bigint' in migration.to_sql(POSTGRES)


@pytest.mark.asyncio
async def test_rename_table(db):
    old = await Animal.get_db_schema(db)
    new = danio.Schema(
        name="renamed", fields=old.fields, indexes=[Index([old.fields[1]], False)]
    )
    async with db.connection() as connection:
        async with connection._connection._connection.cursor() as cursor:
            await cursor.executescript((new - old).to_sql(type=SQLITE))
    assert not await db.fetch_all("SELECT * FROM renamed")


def test_postgres_returning_custom_primary_key():
    schema = danio.Schema(
        name="t",
        fields=[danio.IntField(name="uid", primary=True), danio.IntField(name="a")],
    )
    sql = Insert(schema=schema, insert_data=[{"a": 1}]).to_sql(POSTGRES)
    assert sql.endswith('RETURNING "uid";')


@danio.model
class Card(danio.Model):
    id: typing.Annotated[str, danio.CharField(primary=True, type="TEXT")] = ""
    name: typing.Annotated[str, danio.CharField(type="TEXT")] = ""
    price: typing.Annotated[int, danio.IntField(type="DECIMAL(4, 2)")] = 0

    _table_index_keys: typing.ClassVar = (("name",),)


CARD_INDEX = "CREATE INDEX card_name ON card (name)"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ddl",
    [
        "CREATE TABLE card (\nid TEXT PRIMARY KEY,\nname TEXT NOT NULL,\nprice DECIMAL(4, 2)\n)",
        'CREATE TABLE "card" (\n"id" TEXT PRIMARY KEY,\n"name" TEXT NOT NULL,\n"price" DECIMAL(4, 2)\n)',
        "CREATE TABLE [card] ([id] TEXT PRIMARY KEY, [name] TEXT NOT NULL, [price] DECIMAL(4, 2))",
        "CREATE TABLE `card` (`id` TEXT PRIMARY KEY, `name` TEXT NOT NULL, `price` DECIMAL(4, 2))",
        "CREATE TABLE card (\nid TEXT,\n`name` TEXT NOT NULL,\nprice DECIMAL(4, 2),\nPRIMARY KEY (id)\n)",
        "CREATE TABLE Card (id text primary key, name text not null, price decimal(4, 2))",
    ],
)
async def test_sqlite_schema_of_existing_table(db, tmp_path, ddl):
    await db.execute(ddl)
    await db.execute(CARD_INDEX)

    schema = await Card.get_db_schema(db)
    assert schema
    assert [f.name for f in schema.fields] == ["id", "name", "price"]
    assert [f.model_name for f in schema.fields] == ["id", "name", "price"]
    assert [f.primary for f in schema.fields] == [True, False, False]
    assert [f.not_null for f in schema.fields] == [True, True, False]
    assert not any(f.auto_increment for f in schema.fields)
    assert [(i.name, i.unique) for i in schema.indexes] == [("card_name", False)]
    # CREATE TABLE for an existing table, and DROP TABLE in down sql
    assert not await danio.manage.make_migration(db, [Card], str(tmp_path))
    assert not list(tmp_path.glob("*.sql"))


@pytest.mark.asyncio
async def test_sqlite_schema_after_add_column(db, tmp_path):
    await db.execute("CREATE TABLE card (\nid TEXT PRIMARY KEY\n)")
    await db.execute("ALTER TABLE card ADD COLUMN `name` TEXT NOT NULL DEFAULT ''")
    await db.execute(CARD_INDEX)

    up = await danio.manage.make_migration(db, [Card], str(tmp_path))
    assert up.startswith("ALTER TABLE `card` ADD COLUMN `price`")
    assert up.count("ALTER TABLE") == 1
    (down,) = tmp_path.glob("*_down.sql")
    assert down.read_text() == "ALTER TABLE `card` DROP COLUMN `price`;"
    # both can be executed
    await db.execute(up)
    assert Card.schema == await Card.get_db_schema(db)
    await db.execute(down.read_text())


@pytest.mark.asyncio
async def test_sqlite_schema_auto_increment(db):
    schema = await Animal.get_db_schema(db)
    assert schema
    assert [f.name for f in schema.fields if f.auto_increment] == ["id"]

    await db.execute(
        "CREATE TABLE card (id INTEGER PRIMARY KEY, -- no AUTOINCREMENT\n"
        "name TEXT DEFAULT 'AUTOINCREMENT')"
    )
    schema = await Card.get_db_schema(db)
    assert schema
    assert not any(f.auto_increment for f in schema.fields)


@pytest.mark.asyncio
async def test_sqlite_schema_ignores_unsupported_index_and_view(db):
    await db.execute("CREATE VIEW card AS SELECT id FROM animal")
    assert await Card.get_db_schema(db) is None
    await db.execute("DROP VIEW card")

    await db.execute("CREATE TABLE card (id TEXT PRIMARY KEY, name TEXT UNIQUE)")
    await db.execute("CREATE INDEX card_expr ON card (lower(name))")
    await db.execute("CREATE UNIQUE INDEX card_part ON card (name) WHERE name != ''")
    schema = await Card.get_db_schema(db)
    # a migration must not drop indexes which can't be described by danio
    assert schema
    assert not schema.indexes


CARD_TABLE = "CREATE TABLE card (id TEXT PRIMARY KEY, name TEXT, price INTEGER)"


@pytest.mark.asyncio
async def test_bulk_create_without_auto_increment(db):
    class HookCard(Card):
        table_name: typing.ClassVar[str] = "card"

        async def before_create(self, **kwargs):
            self.id = self.id or str(uuid.uuid4())
            await super().before_create(**kwargs)

    await db.execute(CARD_TABLE)
    cards = [Card(id=str(uuid.uuid4()), name=f"n{i}") for i in range(1000)]
    ids = [c.id for c in cards]
    assert await Card.bulk_create(cards, database=db) is cards
    assert [c.id for c in cards] == ids
    saved = await Card.where(database=db).fetch_all()
    assert {c.id: c.name for c in saved} == {c.id: c.name for c in cards}

    # nothing is saved if any primary value is missing
    with pytest.raises(danio.exception.OperationException):
        await Card.bulk_create([Card(id="a"), Card(name="b")], database=db)
    with pytest.raises(danio.exception.OperationException):
        await Card.bulk_create([Card(id="a")], fields=[Card.name], database=db)
    assert await Card.where(database=db).fetch_count() == 1000
    # primary value can be set by hook
    hooked = await danio.model(HookCard).bulk_create(
        [HookCard(name="a"), HookCard(name="b")], database=db
    )
    assert len({c.id for c in hooked} - {""}) == 2


FOREIGN_KEY_SQLS = (
    "CREATE TABLE deck (id INTEGER PRIMARY KEY)",
    "CREATE TABLE item (deck_id INTEGER REFERENCES deck (id)"
    " ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED)",
    "INSERT INTO deck VALUES (1)",
    "INSERT INTO item VALUES (1), (1)",
)


@pytest.mark.asyncio
@pytest.mark.parametrize("options, left", [({}, 2), ({"foreign_keys": True}, 0)])
async def test_sqlite_foreign_keys(tmp_path, options, left):
    async with Database(f"sqlite:///{tmp_path}/fk.db", **options) as db:
        for sql in FOREIGN_KEY_SQLS:
            await db.execute(sql)
        await db.execute("DELETE FROM deck WHERE id = 1")
        assert (await db.fetch_one("SELECT COUNT(*) FROM item"))[0] == left


@pytest.mark.asyncio
async def test_sqlite_failed_commit(tmp_path):
    async with Database(f"sqlite:///{tmp_path}/fk.db", foreign_keys=True) as db:
        for sql in FOREIGN_KEY_SQLS:
            await db.execute(sql)
        # the connection is still used by others after the failure
        async with db.connection() as connection:
            with pytest.raises(danio.exception.IntegrityError):
                async with db.transaction():
                    await db.execute("INSERT INTO item VALUES (2)")
            assert connection._connection_counter == 1
            async with db.transaction():
                assert (await db.fetch_one("SELECT COUNT(*) FROM item"))[0] == 2
        assert connection._connection_counter == 0


@pytest.mark.asyncio
async def test_sqlite_immediate_transaction(db):
    await db.execute(CARD_TABLE)
    await db.execute("INSERT INTO card VALUES ('a', '', 0)")

    async def increase():
        async with db.transaction(mode="immediate"):
            price = (await db.fetch_one("SELECT price FROM card"))[0]
            # nested transaction is a savepoint
            async with db.transaction(), db.transaction(mode="IMMEDIATE"):
                await db.execute("UPDATE card SET price = :p", {"p": price + 1})

    await asyncio.gather(*(asyncio.create_task(increase()) for _ in range(5)))
    assert (await db.fetch_one("SELECT price FROM card"))[0] == 5

    # can't get the write lock by a savepoint
    with pytest.raises(danio.exception.OperationException):
        async with db.transaction():
            async with db.transaction(mode="IMMEDIATE"):
                pass
    with pytest.raises(danio.exception.OperationException):
        async with db.transaction(mode="WRONG"):
            pass
    async with db.connection() as connection:
        async with connection.transaction(mode="IMMEDIATE"):
            pass
        assert connection._connection_counter == 1


@pytest.mark.asyncio
async def test_failed_transaction_start_releases_connection(tmp_path):
    path = f"{tmp_path}/locked.db"
    other = sqlite3.connect(path, isolation_level=None)
    async with Database(f"sqlite:///{path}", timeout=0.01) as db:
        other.execute("BEGIN IMMEDIATE")
        connection = db.connection()
        for start in (db.transaction, connection.transaction):
            with pytest.raises(sqlite3.OperationalError):
                async with start(mode="IMMEDIATE"):
                    pass
            assert connection._connection_counter == 0
            assert connection._connection._connection is None
        other.execute("ROLLBACK")
        async with db.transaction(mode="IMMEDIATE"):
            pass
    other.close()


@pytest.mark.asyncio
async def test_transaction_mode_is_only_for_sqlite():
    db = Database("mysql://root@localhost:1/none")
    with pytest.raises(danio.exception.OperationException):
        await db.transaction(mode="IMMEDIATE").start()


@pytest.mark.parametrize(
    "type1, type2, same",
    [
        ("DECIMAL(4, 2)", "numeric(4,2)", True),
        ("numeric(4,2)", "numeric(6,2)", False),
        ("character varying(10)", "varchar(10)", True),
        ("bigserial", "bigint", True),
        ("INTEGER", "int(11)", True),
        ("int unsigned", "int(10) unsigned", True),
        ("int", "int(10) unsigned", False),
        ("tinyint(1)", "tinyint", True),
        ("enum('a','b')", "enum('a','c')", False),
    ],
)
def test_compare_type(type1, type2, same):
    old, new = (
        danio.Schema(name="t", fields=[danio.Field(name="a", type=t)])
        for t in (type1, type2)
    )
    assert bool((new - old).change_type_fields) is not same


@danio.model
class Doc(danio.Model):
    id: typing.Annotated[
        int, danio.IntField(primary=True, auto_increment=True, type="INTEGER")
    ] = 0
    data: typing.Annotated[
        typing.Any, danio.JsonField(type="TEXT", not_null=False, default=None)
    ] = None
    required: typing.Annotated[
        typing.Any, danio.JsonField(type="TEXT", default=None)
    ] = None


@pytest.mark.asyncio
async def test_json_field_storage(db):
    await db.execute(Doc.schema.to_sql(type=SQLITE))
    values = [None, {"k": "日本語😀"}, [], 0, "", False]
    for value in values:
        await Doc(data=value, required=value).create(database=db)
    rows = await db.fetch_all("SELECT data, required FROM doc ORDER BY id")
    assert [r[0] for r in rows] == [None, '{"k": "日本語😀"}', "[]", "0", '""', "false"]
    assert rows[0][1] == "null"
    docs = await Doc.where(database=db).order_by(Doc.id).fetch_all()
    assert [d.data for d in docs] == values
    assert [d.required for d in docs] == values
    assert await Doc.where(Doc.data == None, database=db).fetch_count() == 1  # noqa: E711
    assert await Doc.where(Doc.data != None, database=db).fetch_count() == 5  # noqa: E711
    # update
    docs[1].data = None
    await docs[1].save(database=db)
    docs[2].data = None
    docs[3].data = {"n": 1}
    await Doc.bulk_update(docs[2:4], database=db)
    rows = await db.fetch_all("SELECT data FROM doc ORDER BY id")
    assert [r[0] for r in rows[:4]] == [None, None, None, '{"n": 1}']
    # values stored by old versions
    await db.execute("UPDATE doc SET data = 'null' WHERE id = 1")
    await db.execute("""UPDATE doc SET data = '"\\u65e5"' WHERE id = 2""")
    docs = await Doc.where(database=db).order_by(Doc.id).fetch_all()
    assert [d.data for d in docs[:2]] == [None, "日"]


def test_json_field_lone_surrogate():
    # it can't be encoded by utf-8
    field = danio.JsonField(name="data")
    assert field.to_database("\ud83d") == '"\\ud83d"'
    assert field.to_python(field.to_database("\ud83d")) == "\ud83d"


@pytest.mark.parametrize("type_", [MYSQL, POSTGRES, SQLITE])
def test_add_nullable_json_field(type_):
    old = danio.Schema(name="t", fields=[])
    new = danio.Schema(
        name="t", fields=[danio.JsonField(name="a", not_null=False, default=None)]
    )
    assert "DEFAULT NULL" in (new - old).to_sql(type=type_)


FIELDS = """    id: typing.Annotated[int, danio.IntField(primary=True, type="INTEGER")] = 0
    name: typing.Annotated[str, danio.CharField(comment="a\\nb")] = ""
"""
HINT_MODELS = {
    "Plain": f"class Plain(danio.Model):\n{FIELDS}",
    "Documented": f'''class Documented(danio.Model):
    """说明

    second line
    """

{FIELDS}''',
    "NoBlank": f'''class NoBlank(danio.Model):
    """doc"""
{FIELDS}''',
    "Wide": f"class Wide(\n    danio.Model,\n):  # wide\n    # comment of id\n{FIELDS}",
    "DocOnly": '''class DocOnly(Plain):
    """doc only"""
''',
    "OneLine": "class OneLine(Plain): pass\n",
    "Decorated": f"""class Decorated(danio.Model):
    @property
    def x(self):
        return 1

{FIELDS}""",
    "Nested": f"""class Nested(danio.Model):
    @danio.model
    class Inner(danio.Model):
{FIELDS.replace("    id", "        id").replace("    name", "        name")}
{FIELDS}""",
}
hint_module_no = itertools.count()


def write_hint_module(tmp_path, monkeypatch, body):
    name = f"danio_hint_models_{next(hint_module_no)}"
    path = tmp_path / f"{name}.py"
    path.write_text(f"import typing\n\nimport danio\n\n\n{body}", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    return path, importlib.import_module(name)


def get_hints(source, qualname):
    """Return docstring of class and tables of its own hints"""
    body = ast.parse(source).body
    for name in qualname.split("."):
        node = next(n for n in body if isinstance(n, ast.ClassDef) and n.name == name)
        body = node.body
    indent = " " * node.body[0].col_offset
    end = node.end_lineno + 1  # the last line of hints is comment
    return ast.get_docstring(node), [
        line.split(": ")[1]
        for line in source.splitlines()[node.lineno - 1 : end]
        if line.startswith(f"{indent}# TABLE NAME")
    ]


@pytest.mark.asyncio
async def test_write_model_hints(db, tmp_path, monkeypatch):
    path, module = write_hint_module(
        tmp_path,
        monkeypatch,
        "\n\n".join(f"@danio.model\n{code}" for code in HINT_MODELS.values()),
    )
    original = path.read_text(encoding="utf-8")
    models = {name: getattr(module, name) for name in HINT_MODELS}
    models["Nested.Inner"] = module.Nested.Inner
    # any order, any times
    results = []
    for names in (list(models), list(models), list(models)[::-1]):
        for name in names:
            await danio.manage.write_model_hints(db, models[name])
        results.append(path.read_text(encoding="utf-8"))
    assert results[0] == results[1] == results[2]
    source = results[0]
    for name, model in models.items():
        doc, tables = get_hints(source, name)
        assert doc == get_hints(original, name)[0], name
        assert tables == [model.table_name], name
    assert source.startswith("import typing\n")
    assert source.count("# TABLE NAME") == len(models)
    # comment of the field is not separated from it
    assert "    # comment of id\n    id: " in source


@pytest.mark.asyncio
async def test_write_model_hints_moves_old_hints(db, tmp_path, monkeypatch):
    flag = f"# {'-' * 20}Danio Hints{'-' * 20}"
    path, module = write_hint_module(
        tmp_path,
        monkeypatch,
        f'''@danio.model
class Old(danio.Model):
    {flag}
    # TABLE NAME: old
    ID: typing.ClassVar[danio.Field]
    {flag}
    """doc"""

{FIELDS}''',
    )
    await danio.manage.write_model_hints(db, module.Old)
    source = path.read_text(encoding="utf-8")
    assert get_hints(source, "Old") == ("doc", ["old"])
    assert source.count(flag) == 2


class Color(str, enum.Enum):
    RED = "red"


BIND_VALUES = {
    "a": 1,
    "b": 2**40,
    "c": "日本語😀 100% :a $1 ? \\",
    "d": 1.5,
    "e": decimal.Decimal("1.50"),
    "f": datetime.datetime(2026, 1, 2, 3, 4, 5),
    "g": datetime.datetime(2026, 1, 2, tzinfo=datetime.timezone.utc),
    "h": datetime.date(2026, 1, 2),
    "i": datetime.time(1, 2),
    "j": datetime.timedelta(hours=1),
    "k": uuid.UUID(int=1),
    "l": True,
    "m": None,
    "n": b"x",
    "o": [1, 2],
    "p": Color.RED,
    "var1": "1",
    "var10": "10",
}
BIND_QUERIES = [
    "INSERT INTO t VALUES (" + ", ".join(f":{k}" for k in reversed(BIND_VALUES)) + ")",
    "SELECT :a, :c, :a, :c",
    r"SELECT '5%' LIKE :c, :k\:\:text, '12\:30', :a",
    "SELECT ':z', :a",
    "SELECT 'x:z', a::int, :a",
]


@pytest.mark.parametrize("query", BIND_QUERIES)
@pytest.mark.parametrize("scheme", ["sqlite", "mysql", "postgres", "aiopg"])
def test_bind_text_same_as_sqlalchemy(scheme, query):
    connection = Database(f"{scheme}://u:p@localhost/db")._backend.connection()
    style = {"sqlite": "qmark", "postgres": "dollar"}.get(scheme, "format")
    names = set(re.findall(r"(?<![:\w\\]):(\w+)(?![:\w])", query))
    if "z" in names:
        # no value for it, SQLAlchemy decides what to do
        assert not binding.bind_text(query, {"a": 1}, connection._dialect, style)
        return
    values = {k: v for k, v in BIND_VALUES.items() if k in names}
    sql, args = binding.bind_text(query, values, connection._dialect, style)
    old_sql, old_args, *_ = connection._compile(
        sqlalchemy.text(query).bindparams(**values)
    )

    def render(sql, args):
        if style == "dollar":
            return re.sub(r"\$(\d+)", lambda m: repr(args[int(m.group(1)) - 1]), sql)
        if isinstance(args, dict):
            return sql % {k: repr(v) for k, v in args.items()}
        return sql % tuple(repr(v) for v in args)

    if style == "qmark":
        assert (sql, args) == (old_sql, old_args)
    else:
        assert render(sql, args) == render(old_sql, old_args)
    # unused value is an error of SQLAlchemy
    values["unused"] = 1
    assert not binding.bind_text(query, values, connection._dialect, style)


@pytest.mark.asyncio
async def test_execute_wrong_values(db):
    with pytest.raises(sqlalchemy.exc.ArgumentError):
        await db.execute("DELETE FROM animal WHERE id = :id", {"id": 1, "x": 1})
    with pytest.raises(sqlalchemy.exc.InvalidRequestError):
        await db.execute("DELETE FROM animal WHERE id = :id AND age = :y", {"id": 1})


@pytest.mark.asyncio
async def test_bulk_create_does_not_compile_every_value(db, monkeypatch):
    calls = []
    get_rule = binding._get_rule
    monkeypatch.setattr(
        binding, "_get_rule", lambda *args: calls.append(args) or get_rule(*args)
    )
    items = await Animal.bulk_create(
        [Animal(name=f"n{i}") for i in range(100)], database=db
    )
    assert [i.id for i in items] == list(range(items[0].id, items[0].id + 100))
    assert 0 < len(calls) <= 3  # int, str, None


@pytest.mark.asyncio
async def test_bulk_create_is_atomic(db):
    await Animal.bulk_create([Animal(id=5, name="old")], database=db)
    with pytest.raises(danio.exception.IntegrityError):
        await Animal.bulk_create(
            [Animal(id=i, name="n") for i in (4, 5, 6)], database=db
        )
    assert await Animal.where(database=db).fetch_count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [100, 101, 5000])
async def test_bulk_update_in_batches(db, count):
    items = [Animal(id=i, name=f"n{i}") for i in range(1, count + 1)]
    for i in range(0, count, 1000):
        await Animal.bulk_create(items[i : i + 1000], database=db)
    for item in items:
        item.name = f"new{item.id}"
    # the last one wins
    items.append(Animal(id=1, name="last"))
    # all fields of 5000 rows exceed parameter limit of SQLite in one sql
    assert await Animal.bulk_update(items, database=db) is items
    saved = await Animal.where(database=db).order_by(Animal.id).fetch_all()
    assert [a.name for a in saved] == ["last"] + [
        f"new{i}" for i in range(2, count + 1)
    ]
    assert {a.age for a in saved} == {5}


@pytest.mark.asyncio
async def test_bulk_update_is_atomic(db):
    await db.execute("CREATE UNIQUE INDEX animal_uniq ON animal (animal_name)")
    items = await Animal.bulk_create(
        [Animal(name=f"n{i}") for i in range(300)], database=db
    )
    for item in items:
        item.name = f"new{item.id}"
    items[-1].name = items[0].name
    with pytest.raises(danio.exception.IntegrityError):
        await Animal.bulk_update(items, database=db)
    assert await Animal.where(Animal.name.like("new%"), database=db).fetch_count() == 0
    # in transaction of user
    items[-1].name = "ok"
    with pytest.raises(ZeroDivisionError):
        async with db.transaction():
            await Animal.bulk_update(items, database=db)
            assert await Animal.where(Animal.name == "ok", database=db).fetch_count()
            raise ZeroDivisionError()
    assert await Animal.where(Animal.name == "ok", database=db).fetch_count() == 0
    await Animal.bulk_update(items, database=db)
    assert await Animal.where(Animal.name == "ok", database=db).fetch_count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query, values, expected",
    [
        ("SELECT 'a%', 5 % 3", None, ("a%", 2)),
        ("SELECT 'a%', 5 % 3, :v", {"v": "x%"}, ("a%", 2, "x%")),
        ("SELECT '%s %(v)s %c %%'", None, ("%s %(v)s %c %%",)),
    ],
)
async def test_percent_in_raw_sql(db, query, values, expected):
    rows = [
        await db.fetch_one(query, values),
        *await db.fetch_all(query, values),
        *[row async for row in db.iterate(query, values)],
    ]
    assert [tuple(r[i] for i in range(len(expected))) for r in rows] == [expected] * 3
    await db.execute("DELETE FROM animal WHERE animal_name LIKE 'a%'")


@pytest.mark.parametrize("type_", (MYSQL, POSTGRES, SQLITE))
def test_expression_precedence(type_):
    def sql(expression):
        return re.sub(r"var\d+", "v", expression.to_sql(type_)).replace("`", '"')

    age = Animal.AGE
    assert sql((age + 1) * 2) == '("age" + :v) * :v'
    assert sql(age + 1 * 2) == '"age" + :v'
    assert sql(age - (age - 1)) == '"age" - ("age" - :v)'
    assert sql((age + 1) * 2 >= 4) == '(("age" + :v) * :v) >= :v'
    a, b, c = age == 1, age == 2, age == 3
    assert sql((a | b) & c) == '(("age" = :v) OR ("age" = :v)) AND ("age" = :v)'


@pytest.mark.asyncio
async def test_update_by_compound_expression(db, animals):
    chain = Animal.where(Animal.ID == animals[2].id, database=db)
    await chain.update(age=(Animal.AGE + 1) * 2)
    assert (await chain.must_fetch_one()).age == 6
    assert await chain.where((Animal.AGE - 1) * 2 == 10).fetch_count() == 1


@pytest.mark.asyncio
async def test_save_missing_row(db, animals):
    missing = Animal(id=999, name="ghost")
    with pytest.raises(danio.exception.NotFound):
        await missing.save(database=db)
    assert await Animal.where(database=db).fetch_count() == 3
    # update() still returns bool
    assert not await missing.update(database=db)
    await missing.save(database=db, force_insert=True)
    assert await Animal.where(Animal.ID == 999, database=db).fetch_count() == 1
    # same values
    await missing.save(database=db)


@danio.model
class Player(danio.Model):
    class Level(enum.Enum):
        LOW = 1
        HIGH = 2

    name: danio.Col[str] = danio.col(name="player_name", comment="name")
    age: danio.Col[int] = danio.col(default=5)
    note: danio.Col[typing.Optional[str]] = danio.col(danio.TextField)
    level: danio.Col[Level] = danio.col(danio.IntField)

    _table_index_keys = ((name, "age"),)


@danio.model
class ProPlayer(Player):
    team: danio.Col[str] = danio.col()


def test_col_schema():
    fields = {f.model_name: f for f in Player.schema.fields}
    assert [type(f) for f in fields.values()] == [
        danio.IntField,
        danio.CharField,
        danio.IntField,
        danio.TextField,
        danio.IntField,
    ]
    assert fields["name"].name == "player_name"
    assert fields["name"].not_null and not fields["note"].not_null
    assert Player.age is Player.AGE is fields["age"]  # type: ignore[attr-defined]
    assert Player.schema.indexes[0].fields == [fields["name"], fields["age"]]
    # fields are not shared with subclass
    assert ProPlayer.name is not Player.name
    assert ProPlayer.schema.indexes[0].fields[0] is ProPlayer.name
    # still a dataclass
    player = Player(name="a")
    assert dataclasses.asdict(player) == {
        "id": 0,
        "name": "a",
        "age": 5,
        "note": None,
        "level": Player.Level.LOW,
    }
    assert dataclasses.replace(player, age=6).age == 6


@pytest.mark.asyncio
async def test_col_crud(db):
    sql = ProPlayer.schema.to_sql(type=SQLITE).replace('" int ', '" integer ')
    async with db.connection() as connection:
        async with connection.raw_connection.cursor() as cursor:
            await cursor.executescript(sql.replace("` int PRI", "` integer PRI"))
    player = await ProPlayer(name="a", team="x").save(database=db)
    player.level = Player.Level.HIGH
    await player.save(database=db, fields=[ProPlayer.level])
    chain = ProPlayer.where(ProPlayer.name == "a", ProPlayer.age > 4, database=db)
    assert await chain.must_fetch_one() == player
    assert await chain.where(ProPlayer.note == None).fetch_count() == 1  # noqa: E711


def test_col_wrong_define():
    class Color(enum.Enum):
        RED = 1

    for hint, default in (
        (danio.Col[decimal.Decimal], danio.col()),
        (danio.Col[typing.Union[int, str]], danio.col()),
        (danio.Col[typing.Optional[Color]], danio.col(danio.IntField)),
        (int, danio.col()),
        (danio.Col[int], 1),
    ):
        namespace = {"__annotations__": {"a": hint}, "a": default}
        with pytest.raises(danio.SchemaException):
            danio.model(type("Wrong", (danio.Model,), namespace))


def test_col_type_check(tmp_path):
    """Lines with "error" must be reported by type checker, others must not"""
    source = """\
import typing
import danio

@danio.model
class User(danio.Model):
    name: danio.Col[str] = danio.col()
    age: danio.Col[int] = danio.col()
    note: danio.Col[typing.Optional[str]] = danio.col()

@danio.model
class OldStyle(danio.Model):
    id: typing.Annotated[int, danio.BigIntField(primary=True)] = 0

user = User(name="a", age=1)
age: int = user.age
user.age = 2
User.where(User.age == 1, User.name.like("a%"), User.note == None)
User.where((User.age + 1) * 2 > 4, User.age.contains([1, 2]), User.age < User.age)
User.where(User.age == 1).order_by(User.age).select(User.name)
User.where(User.id == 1, User.id.contains([1])).order_by(User.id)
pk: int = user.id
User.where(User.id == "x")  # error
User(age="x")  # error
user.age = "x"  # error
User.where(User.age == "x")  # error
User.where(User.age > "x")  # error
User.where(User.age.contains(["x"]))  # error
User.where(User.agee == 1)  # error
name: str = user.age  # error
"""
    path = tmp_path / "models.py"
    path.write_text(source)
    out, err, _ = mypy.api.run(
        ["--ignore-missing-imports", "--cache-dir", str(tmp_path / "cache"), str(path)]
    )
    assert not err
    lines = {int(n) for n in re.findall(r"models\.py:(\d+): error", out)}
    expected = {i for i, s in enumerate(source.splitlines(), 1) if "# error" in s}
    assert lines == expected, out


@pytest.mark.asyncio
async def test_show_model_define(db, capsys):
    async def define(table):
        await danio.manage.show_model_define(db, table)
        code = capsys.readouterr().out
        namespace = {}
        exec(code, namespace)  # noqa: S102
        model = next(
            v
            for v in namespace.values()
            if isinstance(v, type) and issubclass(v, danio.Model)
        )
        db_schema = await model.get_db_schema(db)
        assert model.table_name == table
        assert not (model.schema - db_schema).to_sql(SQLITE)
        for field, db_field in zip(model.schema.fields, db_schema.fields):
            for name in ("name", "type", "primary", "auto_increment", "not_null"):
                assert getattr(field, name) == getattr(db_field, name), code
        return model, code

    await db.execute(
        "CREATE TABLE user_profile (uid INTEGER PRIMARY KEY AUTOINCREMENT,"
        " name varchar(20) NOT NULL, note text, price decimal(6,2) NOT NULL,"
        " created datetime NOT NULL, data json, raw blob NOT NULL, other xyz,"
        ' "class" int NOT NULL, "schema" int, "a-b" int, "a_b" int, "1a" int)'
    )
    model, code = await define("user_profile")
    assert (
        code
        == """\
import datetime
import decimal
import typing
import danio


@danio.model
class UserProfile(danio.Model):
    id: int = 0  # not in database
    uid: danio.Col[int] = danio.col(type="INTEGER", primary=True, auto_increment=True)
    name: danio.Col[str] = danio.col(type="varchar(20)")
    note: danio.Col[typing.Optional[str]] = danio.col(type="TEXT")
    price: danio.Col[decimal.Decimal] = danio.col(danio.DecimalField, type="decimal(6,2)")
    created: danio.Col[datetime.datetime] = danio.col(type="datetime")
    data: danio.Col[typing.Optional[typing.Any]] = danio.col(danio.JsonField, type="json")
    raw: danio.Col[bytes] = danio.col(danio.BytesField, type="BLOB")
    other: danio.Col[typing.Optional[typing.Any]] = danio.col(danio.Field, type="xyz")
    class_: danio.Col[int] = danio.col(name="class", type="INT")
    schema_: danio.Col[typing.Optional[int]] = danio.col(name="schema", type="INT")
    a_b: danio.Col[typing.Optional[int]] = danio.col(name="a-b", type="INT")
    a_b_: danio.Col[typing.Optional[int]] = danio.col(name="a_b", type="INT")
    f_1a: danio.Col[typing.Optional[int]] = danio.col(name="1a", type="INT")
"""
    )
    row = await model(name="a", class_=1).create(database=db)
    assert (await row.refetch(database=db)).uid == 1

    # class name can't be converted to table name
    for table in ("Order-1", "1st", "none"):
        await db.execute(f'CREATE TABLE "{table}" (id INTEGER PRIMARY KEY)')
        await define(table)
    with pytest.raises(RuntimeError):
        await danio.manage.show_model_define(db, "nothing")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    (
        "    age: danio.Col[int] = danio.col()\n",
        '    """Doc"""\n\n    # user age\n    age: danio.Col[int] = danio.col()\n',
        "    pass\n",
    ),
)
async def test_write_model_hints_of_col(db, tmp_path, monkeypatch, body):
    name = f"col_hints_{uuid.uuid4().hex}"
    path = tmp_path / f"{name}.py"
    source = f"import danio\n\n\n@danio.model\nclass Player(danio.Model):\n{body}"
    path.write_text(source)
    monkeypatch.syspath_prepend(str(tmp_path))
    module = importlib.import_module(name)

    await danio.manage.write_model_hints(db, module.Player)
    result = path.read_text()
    # only comments are added, file without "import typing" still works
    assert "    # id: `id` int PRIMARY KEY AUTOINCREMENT" in result
    assert ("    # age: `age` int" in result) == ("age" in body)
    assert ast.dump(ast.parse(result)) == ast.dump(ast.parse(source))
    exec(result, {"__name__": name})  # noqa: S102
    # write again, nothing is changed
    await danio.manage.write_model_hints(db, module.Player)
    assert path.read_text() == result


@pytest.mark.asyncio
async def test_write_model_hints_after_change_to_col(db, tmp_path, monkeypatch):
    name = f"col_hints_{uuid.uuid4().hex}"
    path = tmp_path / f"{name}.py"
    flag = f"    # {'-' * 20}Danio Hints{'-' * 20}\n"
    path.write_text(
        "import typing\nimport danio\n\n\n@danio.model\nclass Player(danio.Model):\n"
        f"{flag}    AGE: typing.ClassVar[danio.Field]  # old\n"
        f"    OLD: typing.ClassVar[danio.Field]  # old\n{flag}"
        "    age: danio.Col[int] = danio.col()\n"
        "    old: typing.Annotated[int, danio.IntField] = 0\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    await danio.manage.write_model_hints(db, importlib.import_module(name).Player)
    result = path.read_text()
    assert result.count(flag) == 2
    assert "AGE:" not in result and "# old" not in result
    assert "    # age: `age` int" in result
    assert "    OLD: typing.ClassVar[danio.Field]  # `old` int" in result
