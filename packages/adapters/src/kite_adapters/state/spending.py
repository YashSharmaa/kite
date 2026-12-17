from typing import Any

from kite_kernel import adapter

from kite_adapters.llm.budget import TokenBudget

from .postgres import Postgres

_MONTH = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM')"  # by one clock for every copy


@adapter(TokenBudget, "postgres", vendor="PostgreSQL")
class PostgresTokenBudget:
    """When the answer to a write is lost, it raises: the call is refused, and what it reserved may stay counted."""

    def __init__(self, store: Postgres) -> None:
        self._store = store

    async def spent(self, tenant: str, alias: str) -> int:
        async def work(con: Any, number: int) -> int:
            sql = f"SELECT tokens FROM kite.llm_spent WHERE tenant = $1 AND alias = $2 AND month = {_MONTH}"
            return await con.fetchval(sql, number, alias) or 0

        return await self._store.read(tenant, work)

    async def reserve(self, tenant: str, alias: str, tokens: int, limit: int) -> int | None:
        async def work(con: Any, number: int) -> int | None:
            return await con.fetchval(
                f"""INSERT INTO kite.llm_spent AS s (tenant, alias, month, tokens)
                SELECT $1, $2, {_MONTH}, $3::bigint WHERE $3::bigint <= $4::bigint
                ON CONFLICT (tenant, alias, month) DO UPDATE SET tokens = s.tokens + excluded.tokens
                    WHERE s.tokens + excluded.tokens <= $4::bigint RETURNING tokens""",
                *(number, alias, tokens, limit),
            )

        return await self._store.write(tenant, work)

    async def spend(self, tenant: str, alias: str, tokens: int) -> int:
        async def work(con: Any, number: int) -> int:
            return await con.fetchval(
                f"""INSERT INTO kite.llm_spent AS s (tenant, alias, month, tokens)
                VALUES ($1, $2, {_MONTH}, greatest($3::bigint, 0))
                ON CONFLICT (tenant, alias, month) DO UPDATE SET tokens = greatest(s.tokens + $3::bigint, 0)
                RETURNING tokens""",
                *(number, alias, tokens),
            )

        return await self._store.write(tenant, work)
