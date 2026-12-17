import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))


@pytest.fixture
async def world(tmp_path: Path):
    from context_world import World

    return await World.begin(tmp_path)
