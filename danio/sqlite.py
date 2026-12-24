import typing

import aiosqlite
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.sql.elements import ClauseElement

from . import exception
from ._databases import sqlite
from ._databases.binding import bind_text
from ._databases.core import DatabaseURL


class SQLiteTransaction(sqlite.SQLiteTransaction):
    # from weak to strong
    MODES: typing.ClassVar[typing.Sequence[str]] = (
        "DEFERRED",
        "IMMEDIATE",
        "EXCLUSIVE",
    )

    _connection: "SQLiteConnection"

    async def start(
        self, is_root: bool, extra_options: typing.Dict[typing.Any, typing.Any]
    ) -> None:
        mode = str(extra_options.get("mode") or self.MODES[0]).upper()
        if mode not in self.MODES:
            raise exception.OperationException(
                f"Transaction mode must be one of {self.MODES}"
            )
        if is_root:
            assert self._connection._connection is not None
            self._is_root = True
            async with self._connection._connection.execute(f"BEGIN {mode}"):
                self._connection.transaction_mode = mode
        else:
            root_mode = self._connection.transaction_mode
            if self.MODES.index(mode) > self.MODES.index(root_mode):
                raise exception.OperationException(
                    f"Can't start {mode} transaction in {root_mode} transaction"
                )
            await super().start(is_root, extra_options)

    async def commit(self) -> None:
        try:
            await super().commit()
        except Exception as e:
            # SQLite keeps the transaction open if COMMIT failed
            connection = self._connection._connection
            if self._is_root and connection and connection.in_transaction:
                await self.rollback()
            if isinstance(e, aiosqlite.IntegrityError):
                raise exception.IntegrityError(str(e)) from e
            raise


class SQLiteConnection(sqlite.SQLiteConnection):
    def __init__(
        self, pool: sqlite.SQLitePool, dialect: Dialect, foreign_keys: bool = False
    ) -> None:
        super().__init__(pool, dialect)
        self._foreign_keys = foreign_keys
        self.transaction_mode = SQLiteTransaction.MODES[0]

    async def acquire(self) -> None:
        await super().acquire()
        if self._foreign_keys:
            assert self._connection is not None
            try:
                async with self._connection.execute("PRAGMA foreign_keys = ON"):
                    pass
            except BaseException:
                await self.release()
                raise

    def transaction(self) -> SQLiteTransaction:
        return SQLiteTransaction(self)

    async def execute(self, query: ClauseElement) -> typing.Any:
        _query, args, *_ = self._compile(query)
        return await self._execute(_query, args)

    async def execute_text(
        self, query: str, values: typing.Dict[str, typing.Any]
    ) -> typing.Any:
        bound = bind_text(query, values, self._dialect, "qmark")
        if not bound:
            return await super().execute_text(query, values)
        return await self._execute(*bound)

    async def _execute(self, _query: str, args: typing.Any) -> typing.Any:
        try:
            assert self._connection is not None, "Connection is not acquired"
            async with self._connection.cursor() as cursor:
                await cursor.execute(_query, args)
                return cursor.lastrowid, cursor.rowcount
        except Exception as e:
            if isinstance(e, aiosqlite.IntegrityError):
                raise exception.IntegrityError(str(e)) from e
            else:
                raise e


class SQLiteBackend(sqlite.SQLiteBackend):
    def __init__(
        self,
        database_url: typing.Union[DatabaseURL, str],
        foreign_keys: bool = False,
        **options: typing.Any,
    ) -> None:
        super().__init__(database_url, **options)
        self._foreign_keys = foreign_keys

    def connection(self) -> SQLiteConnection:
        return SQLiteConnection(self._pool, self._dialect, self._foreign_keys)
