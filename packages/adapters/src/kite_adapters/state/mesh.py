from typing import Any

from kite_kernel import Config, adapter
from kite_mesh import StateDatabase

from .signin import PostgresConfig, SignIn


@adapter(StateDatabase, "postgres", vendor="PostgreSQL")
class PostgresStateDatabase:
    """Connections for libraries that keep their own pool and tables, which they make in a schema of their own."""

    schema: str | None = "kite_agents"

    def __init__(self, config: Config) -> None:
        self._signin = SignIn(config)
        prepared = config.section(PostgresConfig).prepared_statements
        self.url = "postgresql+asyncpg://" + ("" if prepared else "?prepared_statement_cache_size=0")

    async def connect(self) -> Any:
        return await self._signin.connect()
