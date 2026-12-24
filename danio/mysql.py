import typing

import aiomysql
from sqlalchemy.sql.elements import ClauseElement

from . import exception
from ._databases import mysql
from ._databases.binding import bind_text


class MySQLConnection(mysql.MySQLConnection):
    async def execute(self, query: ClauseElement) -> typing.Any:
        _query, args, *_ = self._compile(query)
        return await self._execute(_query, args)

    async def execute_text(
        self, query: str, values: typing.Dict[str, typing.Any]
    ) -> typing.Any:
        bound = bind_text(query, values, self._dialect, "format")
        if not bound:
            return await super().execute_text(query, values)
        return await self._execute(*bound)

    async def _execute(self, _query: str, args: typing.Any) -> typing.Any:
        try:
            assert self._connection is not None, "Connection is not acquired"
            cursor = await self._connection.cursor()
            try:
                await cursor.execute(_query, args)
                return (cursor.lastrowid, cursor.rowcount)
            finally:
                await cursor.close()
        except Exception as e:
            if isinstance(e, aiomysql.IntegrityError):
                raise exception.IntegrityError(str(e)) from e
            else:
                raise e


class MySQLBackend(mysql.MySQLBackend):
    def connection(self) -> MySQLConnection:
        return MySQLConnection(self, self._dialect)
