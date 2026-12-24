from __future__ import annotations

import enum
import typing

from databases import Database as _Database
from databases.core import Connection as _Connection
from databases.core import Transaction as _Transaction

from . import exception


class Transaction(_Transaction):
    """Release the connection even if start, commit or rollback failed"""

    async def start(self) -> Transaction:
        connection = self._connection
        if (
            "mode" in self._extra_options
            and connection._database.type != Database.Type.SQLITE  # type: ignore[attr-defined]
        ):
            raise exception.OperationException("Transaction mode is only for SQLite")

        self._transaction = transaction = connection._connection.transaction()
        async with connection._transaction_lock:
            await connection.__aenter__()
            try:
                await transaction.start(
                    is_root=not connection._transaction_stack,
                    extra_options=self._extra_options,
                )
            except BaseException:
                self._transaction = None
                await connection.__aexit__()
                raise
            connection._transaction_stack.append(self)
        return self

    async def commit(self) -> None:
        await self._finish("commit")

    async def rollback(self) -> None:
        await self._finish("rollback")

    async def _finish(self, action: str) -> None:
        connection = self._connection
        async with connection._transaction_lock:
            assert connection._transaction_stack[-1] is self
            connection._transaction_stack.pop()
            assert self._transaction is not None
            try:
                await getattr(self._transaction, action)()
            finally:
                self._transaction = None
                await connection.__aexit__()


class Connection(_Connection):
    def transaction(
        self, *, force_rollback: bool = False, **kwargs: typing.Any
    ) -> Transaction:
        return Transaction(lambda: self, force_rollback, **kwargs)


class Database(_Database):
    class Type(enum.Enum):
        MYSQL = "mysql"
        POSTGRES = "postgres"
        SQLITE = "sqlite"

        def quote(self, content: str) -> str:
            qt = "`"
            if self == self.POSTGRES:
                qt = '"'

            return f"{qt}{content}{qt}"

    SUPPORTED_BACKENDS = {  # noqa: RUF012
        "mysql": "danio.mysql:MySQLBackend",
        "sqlite": "danio.sqlite:SQLiteBackend",
        "postgres": "danio.asyncpg:PostgresBackend",
        "aiopg": "danio.aiopg:PostgresBackend",
    }

    @property
    def type(self) -> Type:
        for t in self.Type:
            if t.value in str(self._backend).lower():
                return t
        raise exception.SchemaException(f"Can't determine {self._backend}'s type")

    def connection(self) -> _Connection:
        if self._global_connection is None and not self._connection:
            self._connection = Connection(self, self._backend)
        return super().connection()

    def transaction(
        self, *, force_rollback: bool = False, **kwargs: typing.Any
    ) -> Transaction:
        """
        For SQLite, `mode` can be "DEFERRED"(default), "IMMEDIATE" or "EXCLUSIVE"
        """
        return Transaction(self.connection, force_rollback, **kwargs)
