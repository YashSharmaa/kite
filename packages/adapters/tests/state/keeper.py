"""A copy of Kite that asks for the keys of people, always in another order, and says what it got."""

import asyncio
import json
import random
import sys
from hashlib import sha256
from pathlib import Path

from kite_adapters.blob.obstore import LocalObjectStore
from kite_adapters.state.postgres import Postgres
from kite_adapters.state.subjects import PostgresSubjectKeys
from kite_kernel import Config, RequestContext

CTX, PEOPLE = RequestContext.system("acme", "test"), [f"crm:{n}" for n in range(400)]


async def main(config: Config) -> None:
    db, held = Postgres(config), dict[str, bytes]()
    keys = PostgresSubjectKeys(db, LocalObjectStore(config), config)
    order = random.sample(PEOPLE, len(PEOPLE))
    for start in range(0, len(order), 20):
        held |= await keys.keys(order[start : start + 20], CTX, create=True)
        print(len(held), flush=True)
    print(json.dumps({who: sha256(key).hexdigest() for who, key in sorted(held.items())}), flush=True)
    await db.close()


if __name__ == "__main__":
    asyncio.run(main(Config(json.loads(sys.argv[1]), root=Path(sys.argv[2]))))
