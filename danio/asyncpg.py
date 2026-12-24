import typing

import asyncpg
from sqlalchemy.sql.elements import ClauseElement

from . import exception
from ._databases import postgres
from ._databases.binding import bind_text


class PostgresConnection(postgres.PostgresConnection):
    async def execute(self, query: ClauseElement) -> typing.Any:
        _query, args, *_ = self._compile(query)
        return await self._execute(_query, args)

    async def execute_text(
        self, query: str, values: typing.Dict[str, typing.Any]
    ) -> typing.Any:
        bound = bind_text(query, values, self._dialect, "dollar")
        if not bound:
            return await super().execute_text(query, values)
        return await self._execute(*bound)

    async def _execute(self, _query: str, args: typing.Any) -> typing.Any:
        try:
            assert self._connection is not None, "Connection is not acquired"
            data, _status, _d = await self._connection._execute(
                _query, args, 0, None, return_status=True
            )
            status = _status.decode()
            last_id = row_count = 0
            if "RETURNING " in _query and data:
                last_id = data[-1][0]
            if "INSERT" in status or "UPDATE" in status or "DELETE" in status:
                row_count = int(status.split(" ")[-1])
            return last_id, row_count
        except Exception as e:
            if isinstance(e, asyncpg.IntegrityConstraintViolationError):
                raise exception.IntegrityError(str(e)) from e
            else:
                raise e


class PostgresBackend(postgres.PostgresBackend):
    def connection(self) -> PostgresConnection:
        return PostgresConnection(self, self._dialect)
