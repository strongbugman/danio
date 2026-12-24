import typing

import psycopg2
from sqlalchemy.sql.elements import ClauseElement

from . import exception
from ._databases import aiopg
from ._databases.binding import bind_text


class PostgresConnection(aiopg.AiopgConnection):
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
                lastrowid = 0
                if "RETURNING " in _query and cursor.description:
                    rows = await cursor.fetchall()
                    lastrowid = rows[-1][0] if rows else 0
                return lastrowid, cursor.rowcount
            finally:
                cursor.close()
        except Exception as e:
            if isinstance(e, psycopg2.IntegrityError):
                raise exception.IntegrityError(str(e)) from e
            else:
                raise e


class PostgresBackend(aiopg.AiopgBackend):
    def connection(self) -> PostgresConnection:
        return PostgresConnection(self, self._dialect)
