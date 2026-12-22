import typing

import pytest
import pytest_asyncio

import danio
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
    age: typing.Annotated[int, danio.IntField(default=5)] = 5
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
    # JsonField saves None as json null, not as sql NULL
    json_field = danio.JsonField(name="data")
    assert "IS NULL" not in (json_field == None).to_sql()  # noqa: E711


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
