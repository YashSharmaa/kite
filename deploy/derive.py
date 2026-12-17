"""Writes chart/files/derived.json: what the chart and the modules have to know of Kite, read from its code. `build.py
image` runs it, and deploy/tests fail when the file is not what the code says.

    uv run --no-sync python deploy/derive.py"""

import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
FILE = Path(__file__).resolve().parent / "chart/files/derived.json"


def derived() -> dict[str, Any]:
    from kite_adapters.bus.personal import topics_of
    from kite_fabric.catalog import _shipped, shipped
    from kite_runtime.bootstrap import prepare

    config = prepare()
    products = {name: shipped(name) for name in sorted(_shipped())}
    drivers = dict[str, dict[str, Any]]()  # that a customer adds, by the name that Kite looks for
    for name, product in products.items():
        if product.driver == "odbc" or (product.driver == "adbc" and product.driver_options["driver"] not in _ours()):
            at = drivers.setdefault(product.driver_options["driver"], {"kind": product.driver, "for": []})
            at["for"].append(name)
    ports = {name: list(product.ports) for name, product in products.items()}
    return {"topics": topics_of(config), "drivers": drivers, "connectors": ports}


def _ours() -> set[str]:
    """Those in the image: built for it, and the one that comes as a package."""
    from common import drivers

    return {*drivers(), "postgresql"}


def written() -> str:
    """One topic and one product on a line, so that a change is easy to read."""
    parts = derived()
    told = [f'"topics": [\n{",\n".join(f"    {json.dumps(topic)}" for topic in parts["topics"])}\n  ]']
    for part in ("drivers", "connectors"):
        lines = (f"    {json.dumps(name)}: {json.dumps(value)}" for name, value in parts[part].items())
        told.append(f'"{part}": {{\n{",\n".join(lines)}\n  }}')
    return "{\n  " + ",\n  ".join(told) + "\n}\n"


if __name__ == "__main__":
    FILE.write_text(written())
    print(FILE)
    sys.exit(0)
