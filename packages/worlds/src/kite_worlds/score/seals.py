"""What shows more than before counts only with the seal of somebody who approved it. Here the loader of a development
or test platform approves what it brings; the platform refuses that in prod."""

import secrets
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from kite_fabric.approvals import Approvals
from kite_kernel import Container
from kite_kernel.ports import IRStore
from kite_kernel.ports.ir import ChangeSet


def keyed(fabric: Mapping[str, Any], folder: Path) -> dict[str, Any]:
    """The section of the sources with a key to seal approvals with, made once for a data folder."""
    key = folder.resolve() / "approval.key"
    if not key.is_file():
        key.touch(mode=0o600)
        key.write_text(secrets.token_hex(32))
    return {**fabric, "added": {**fabric.get("added", {}), "approval_keys": [f"file:{key}"]}}


async def commit(platform: Container, change: ChangeSet) -> None:
    approvals = platform.resolve(Approvals)
    sealed = await approvals.approve(change.upserts, change.author, "development loader")
    await platform.resolve(IRStore).commit(change.model_copy(update={"upserts": sealed}))
    await approvals.landed(sealed)
