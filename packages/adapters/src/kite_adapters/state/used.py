from datetime import datetime
from hashlib import sha256
from typing import Any

from kite_kernel import adapter
from kite_kernel.ports import UsedCredentials

from .postgres import Postgres

_AT_ONCE = 100  # old ones removed with each new one, so the table does not grow


@adapter(UsedCredentials, "postgres", vendor="PostgreSQL")
class PostgresUsedCredentials:
    """When the answer to the write is lost, it raises, and the sign-in is refused: nobody knows whether it counted.

    The clocks of copies differ, so only that of the database counts, and what was used is kept for a day longer than it
    is valid."""

    def __init__(self, store: Postgres) -> None:
        self._store = store

    async def seen(self, tenant: str, assertion_id: str, until: datetime) -> bool:
        digest = sha256(assertion_id.encode()).hexdigest()

        async def work(con: Any, number: int) -> bool:
            await con.execute(
                """DELETE FROM kite.used_credentials WHERE tenant = $1 AND digest IN (
                    SELECT digest FROM kite.used_credentials WHERE tenant = $1 AND until <= now()
                    ORDER BY until LIMIT $2 FOR UPDATE SKIP LOCKED)""",
                *(number, _AT_ONCE),
            )
            sql = """INSERT INTO kite.used_credentials (tenant, digest, until)
                VALUES ($1, $2, greatest($3, now()) + interval '1 day') ON CONFLICT DO NOTHING RETURNING true"""
            return not await con.fetchval(sql, number, digest, until)

        return await self._store.write(tenant, work)
