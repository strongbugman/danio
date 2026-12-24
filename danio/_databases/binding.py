"""
Bind values to text query without compiling every value by SQLAlchemy.

This module is written for danio, it is not from encode/databases.
"""

import logging
import typing
import weakref

from sqlalchemy import text
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.sql.compiler import BIND_PARAMS, BIND_PARAMS_ESC

logger = logging.getLogger("databases")

# index(from 1) of value -> placeholder of driver
PLACEHOLDERS: typing.Dict[str, typing.Callable[[int], str]] = {
    "qmark": lambda index: "?",
    "format": lambda index: "%s",
    "dollar": lambda index: f"${index}",
}
Processor = typing.Optional[typing.Callable[[typing.Any], typing.Any]]
# dialect -> type of value -> (suffix of placeholder like "::UUID", processor)
_rules: "weakref.WeakKeyDictionary[Dialect, typing.Dict[type, typing.Tuple[str, Processor]]]" = weakref.WeakKeyDictionary()


def _get_rule(value: typing.Any, dialect: Dialect) -> typing.Tuple[str, Processor]:
    compiled = text(":p").bindparams(p=value).compile(dialect=dialect)
    placeholder = "?" if dialect.paramstyle == "qmark" else "%(p)s"
    assert compiled.string.startswith(placeholder)
    return compiled.string[len(placeholder) :], compiled._bind_processors.get("p")  # type: ignore


def bind_text(
    query: str, values: typing.Dict[str, typing.Any], dialect: Dialect, style: str
) -> typing.Optional[typing.Tuple[str, typing.List[typing.Any]]]:
    """
    Same result as compiling text(query).bindparams(**values), but SQLAlchemy is only
    used once for each type of value. Return None if names don't match values.
    """
    rules = _rules.setdefault(dialect, {})
    get_placeholder = PLACEHOLDERS[style]
    used: typing.Dict[str, str] = {}
    args: typing.List[typing.Any] = []

    def replace(match: typing.Match) -> str:
        name = match.group(1)
        if style == "dollar" and name in used:
            return used[name]
        value = values[name]
        rule = rules.get(value.__class__)
        if rule is None:
            rule = rules[value.__class__] = _get_rule(value, dialect)
        suffix, processor = rule
        args.append(processor(value) if processor else value)
        used[name] = placeholder = get_placeholder(len(args)) + suffix
        return placeholder

    if style == "format":
        query = query.replace("%", "%%")
    try:
        sql = BIND_PARAMS.sub(replace, query)
    except KeyError:
        return None
    if len(used) != len(values):
        return None
    sql = BIND_PARAMS_ESC.sub(lambda m: m.group(1), sql)
    if logger.isEnabledFor(logging.DEBUG):
        from .core import LOG_EXTRA

        logger.debug("Query: %s Args: %s", sql, repr(tuple(args)), extra=LOG_EXTRA)
    return sql, args
