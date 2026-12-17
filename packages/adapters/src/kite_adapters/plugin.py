"""Registers every adapter module that is switched on and whose optional dependencies are installed. New adapter
modules need no edit here; switched-off modules (and their SDKs) are never imported."""

import asyncio
import sys
from concurrent.futures import ThreadPoolExecutor

from kite_kernel import Config, Container
from kite_kernel.ports import EventBus
from kite_kernel.switches import discover

import kite_adapters

discover(kite_adapters)


def check(container: Container) -> list[tuple[str, str]]:
    """What `kite check` says of the adapters as configured."""
    ledger = sys.modules.get("kite_adapters.audit.postgres")
    found = ledger.check(container) if ledger else []
    if book := sys.modules.get("kite_adapters.irstore.inforce"):
        found = [*found, *book.check(container)]
    if topics := sys.modules.get("kite_adapters.bus.personal"):
        bus, config = container.resolve(EventBus), container.resolve(Config)
        with ThreadPoolExecutor(1) as apart:  # whoever checks may be in a loop of its own
            told: list[tuple[str, str]] = apart.submit(lambda: asyncio.run(topics.endless(bus, config))).result()
        found = [*found, *told]
    return found
