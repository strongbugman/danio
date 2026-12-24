import ast
import dataclasses
import decimal
import inspect
import json
import keyword
import logging
import os
import re
import tokenize
import typing
from datetime import datetime

from . import utils
from .database import Database
from .model import Model
from .schema import BytesField, Col, DecimalField


def get_models(paths: typing.List[str]) -> typing.List[typing.Type[Model]]:
    models = []
    for m in utils.find_classes(Model, paths):
        if not m.schema.abstracted:
            models.append(m)

    return models


async def make_migration(
    db: Database, models: typing.Iterable[typing.Type[Model]], dir: str
) -> str:
    """Make migration sql, compare model schema and database schema"""
    sqls = []
    down_sqls = []
    min_len = 0
    if db.type == Database.Type.MYSQL:
        min_len = 1
        sqls.append(f"USE `{db.url.database}`;")
    down_sqls.extend(sqls)
    for m in models:
        db_schema = None if not db.is_connected else await m.get_db_schema(db)
        migration = m.schema - db_schema
        migration_sql = migration.to_sql(type=db.type)
        if migration_sql:
            sqls.append(migration_sql)
            down_sqls.append((~migration).to_sql(type=db.type))
    if len(sqls) == min_len:
        logging.info("No migration detected")
        return ""
    # write to file
    sql = "\n".join(sqls)
    down_sql = "\n".join(down_sqls)
    with open(
        os.path.join(dir, f"{datetime.now().strftime('%Y_%m_%d_%H_%M_%S')}_up.sql"), "w"
    ) as f:
        f.write(sql)
        logging.info(f"New migration sql file: {f.name}")
    with open(
        os.path.join(dir, f"{datetime.now().strftime('%Y_%m_%d_%H_%M_%S')}_down.sql"),
        "w",
    ) as f:
        f.write(down_sql)
        logging.info(f"New migration sql file: {f.name}")

    return sql


def _find_class(lines: typing.List[str], model_cls: typing.Type[Model]) -> ast.ClassDef:
    """Find class in current source, line numbers from inspect may be outdated"""
    qualname = model_cls.__qualname__
    found = None
    nodes: typing.List[typing.Tuple[str, ast.AST]] = [("", ast.parse("".join(lines)))]
    while nodes:
        prefix, parent = nodes.pop()
        for node in ast.iter_child_nodes(parent):
            node_prefix = prefix
            if isinstance(node, ast.ClassDef):
                if prefix + node.name == qualname and (
                    not found or node.lineno > found.lineno
                ):
                    found = node  # the last definition wins, same as runtime
                node_prefix = f"{prefix}{node.name}."
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                node_prefix = f"{prefix}{node.name}.<locals>."
            nodes.append((node_prefix, node))
    if not found:
        raise OSError(f"Could not find class definition of {qualname}")
    return found


def _replace_hints(
    lines: typing.List[str], model_cls: typing.Type[Model], hints: typing.List[str]
) -> typing.List[str]:
    """Remove old hints of the model and add new ones, they start and end with flag"""
    lines = lines[:]
    node = _find_class(lines, model_cls)
    first = node.body[0]
    line = lines[first.lineno - 1].encode()  # col_offset is offset of bytes
    header, code = line[: first.col_offset].decode(), line[first.col_offset :].decode()
    if header.strip():
        # class A(B): pass
        indent = " " * (node.col_offset + 4)
        lines[first.lineno - 1 : first.lineno] = [f"{header.rstrip()}\n", indent + code]
        node = _find_class(lines, model_cls)
    else:
        indent = header
    hints = [f"{indent}{hint}\n" for hint in hints]

    flags = [i for i, text in enumerate(lines) if text.rstrip() == hints[0].rstrip()]
    # the last flag may be after the end of class, because it is comment
    flags = [i for i in flags if i >= node.lineno][:2]
    if len(flags) == 2 and flags[0] < typing.cast(int, node.end_lineno):
        old_hints = range(flags[0], flags[1] + 1)
    else:
        old_hints = range(0)
    body = [n for n in node.body if n.lineno - 1 not in old_hints]
    is_doc = (
        bool(body)
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
        and isinstance(body[0].value.value, str)
    )
    if is_doc:
        # keep one blank line between docstring and hints
        index = typing.cast(int, body[0].end_lineno)
        if index < len(lines) and not lines[index].strip():
            index += 1
        else:
            hints.insert(0, "\n")
    else:
        # after "class ...:", before comments of the first field
        first = node.body[0]
        index = min(n.lineno for n in (first, *getattr(first, "decorator_list", ())))
        index -= 1
        while not lines[index - 1].strip() or lines[index - 1].strip().startswith("#"):
            index -= 1
    result = []
    for i, text in enumerate([*lines, ""]):
        if i == index:
            result.extend(hints)
        if i not in old_hints:
            result.append(text)
    return result


async def write_model_hints(
    db: Database,
    model_cls: typing.Type[Model],
    type_hint="typing.ClassVar[danio.Field]",
):
    db_schema = await model_cls.get_db_schema(db)
    migrated = bool(db_schema and db_schema == model_cls.schema)
    if migrated:
        model_cls.schema.sync_index_name(db_schema)  # type: ignore

    hints_flag = f"# {'-' * 20}Danio Hints{'-' * 20}"
    hints = [
        hints_flag,
        f"# TABLE NAME: {model_cls.table_name}",
        f"# TABLE IS {'NOT ' if not migrated else ''}MIGRATED!",
    ]
    col_names = {
        f.name
        for f in dataclasses.fields(model_cls)  # type: ignore[arg-type]
        if isinstance(f.default, Col)
    }
    for f in model_cls.schema.fields:
        # comment of field may have many lines
        sql = " ".join(f.to_sql(db.type).splitlines())
        if f.model_name in col_names:
            # type checkers know it already, and the file may not import typing
            hints.append(f"# {f.model_name}: {sql}")
        else:
            hints.append(f"{f.model_name.upper()}: {type_hint}  # {sql}")
    for idx in model_cls.schema.indexes:
        hints.append(
            f"# TABLE {'UNIQUE ' if idx.unique else ''}INDEX: {idx.name if migrated else ''}({','.join(f.name for f in idx.fields)})"
        )
    hints.append(hints_flag)

    path = inspect.getsourcefile(model_cls)
    assert path
    with tokenize.open(path) as file:
        encoding = file.encoding
        lines = file.readlines()
    source = "".join(_replace_hints(lines, model_cls, hints))
    ast.parse(source)  # never write broken code
    with open(path, "w", encoding=encoding) as file:
        file.write(source)


async def init(db: Database, paths: typing.List[str]) -> None:
    for model_cls in get_models(paths):
        await write_model_hints(db, model_cls)


async def show_model_define(
    db: Database,
    table: str,
):
    """Print model code of an existing table, indexes are not included"""
    schema = await type("ModelCls", (Model,), {"table_name": table}).get_db_schema(db)  # type: ignore
    if not schema:
        raise RuntimeError(f"table {table} not founded!")

    # user_profile -> UserProfile
    cls_name = "".join(s[:1].upper() + s[1:] for s in re.split(r"\W|_", table))
    if not cls_name.isidentifier() or keyword.iskeyword(cls_name):
        cls_name = f"Table{cls_name}"
    lines = []
    if type(cls_name, (Model,), {}).get_table_name() != table:  # type: ignore[attr-defined]
        lines.append(f"table_name: typing.ClassVar[str] = {_quote(table)}")
    if all(f.name != "id" for f in schema.fields):
        lines.append("id: int = 0  # not in database")

    python_types = {
        **{v: k for k, v in Col.FIELD_CLASSES.items()},
        DecimalField: decimal.Decimal,
        BytesField: bytes,
    }
    names: typing.Set[str] = set()
    for field in schema.fields:
        # "a-b" -> a_b, "class" -> class_, "save" -> save_
        name = re.sub(r"\W", "_", field.name)
        if not name.isidentifier():
            name = f"f_{name}"
        while (
            keyword.iskeyword(name)
            or name in names
            or (name != "id" and hasattr(Model, name))
        ):
            name += "_"
        names.add(name)

        field_cls = field.__class__
        python_type = python_types.get(field_cls)
        if not python_type:
            hint = "typing.Any"
        elif python_type.__module__ == "builtins":
            hint = python_type.__name__
        else:
            hint = f"{python_type.__module__}.{python_type.__name__}"
        if not field.not_null:
            hint = f"typing.Optional[{hint}]"

        params = []
        if python_type not in Col.FIELD_CLASSES:
            params.append(f"danio.{field_cls.__name__}")
        if name != field.name:
            params.append(f"name={_quote(field.name)}")
        field_type = field.type
        auto_increment = field.auto_increment
        if auto_increment and db.type == Database.Type.POSTGRES:
            # integer -> serial, bigint -> bigserial
            field_type = re.sub(r"int(eger)?$", "serial", field_type)
            auto_increment = False
        params.append(f"type={_quote(field_type)}")
        if field.primary:
            params.append("primary=True")
        if auto_increment:
            params.append("auto_increment=True")
        if field.comment:
            params.append(f"comment={_quote(field.comment)}")
        lines.append(f"{name}: danio.Col[{hint}] = danio.col({', '.join(params)})")

    code = "\n".join(f"    {line}" for line in lines)
    modules = [m for m in ("datetime", "decimal", "typing") if f"{m}." in code]
    print(
        "\n".join(f"import {m}" for m in [*modules, "danio"])
        + f"\n\n\n@danio.model\nclass {cls_name}(danio.Model):\n{code}"
    )


def _quote(value: str) -> str:
    """Python string literal in double quotes"""
    return json.dumps(value, ensure_ascii=False)
