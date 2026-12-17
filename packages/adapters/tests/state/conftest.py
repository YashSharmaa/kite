import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

PACKAGES = Path(__file__).parents[3]
OTHERS = ("process", "kinetic", "notify", "privacy", "context", "graph")
for tests in (Path(__file__).parent, Path(__file__).parents[1], *(PACKAGES / name / "tests" for name in OTHERS)):
    sys.path.insert(0, str(tests))

from cluster import PASSWORDS, Cluster, binaries  # noqa: E402


@pytest.fixture(scope="session")
def cluster(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Cluster]:
    if not (found := binaries()):
        pytest.skip("no PostgreSQL 15 or later on this machine")
    server = Cluster(found, tmp_path_factory.mktemp("postgres") / "primary")
    with pytest.MonkeyPatch.context() as environment:
        for name, value in PASSWORDS.items():
            environment.setenv(name, value)
        try:
            yield server.create()
        finally:
            server.stop()
