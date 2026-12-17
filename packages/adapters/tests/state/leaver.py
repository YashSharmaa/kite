"""Another copy of Kite. For each line it is sent it answers whether a person may come in, or whether a single-use
credential was used before."""

import asyncio
import json
import sys
from datetime import timedelta
from typing import Any

from kite_adapters.clock import SystemClock
from kite_adapters.state.directory import PostgresDirectory
from kite_adapters.state.postgres import Postgres
from kite_adapters.state.used import PostgresUsedCredentials
from kite_kernel import Config, RequestContext


async def main() -> None:
    config, clock = Config(json.loads(sys.argv[1])), SystemClock()
    store = Postgres(config)
    directory, used = PostgresDirectory(store, config, clock), PostgresUsedCredentials(store)
    while line := (await asyncio.to_thread(sys.stdin.readline)).strip():
        what, _, name = line.partition(" ")
        answer: Any
        if what == "used":
            answer = await used.seen("acme", name, clock.now() + timedelta(minutes=5))
        else:
            person = await directory.person([name], RequestContext.system("acme", "test"))
            answer = [person.active, person.roles] if person else None
        print(json.dumps(answer), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
