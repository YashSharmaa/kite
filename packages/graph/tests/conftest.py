import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))


@pytest.fixture(params=["fakes", "adapters"])
def world(request: pytest.FixtureRequest, tmp_path: Path):
    """The same storage guarantees twice: from the fakes, and from Iceberg, the object store and DuckDB."""
    from graph_fakes import World
    from kite_graph import FactPolicy

    tier = FactPolicy(predicate="tier", functional=True, half_life_days=None)
    made = World([tier], {"crm": 0.9, "contract": 0.95})
    if request.param == "adapters":
        from kite_adapters.blob.obstore import LocalObjectStore
        from kite_adapters.sql.compute import DuckDBCompute
        from kite_adapters.tables.iceberg import IcebergTableStore
        from kite_kernel import Config

        config = Config({}, root=tmp_path)
        made.blobs, made.tables = LocalObjectStore(config), IcebergTableStore(config)
        made.compute = DuckDBCompute(config)
        made.graph = made.writer()
    return made
