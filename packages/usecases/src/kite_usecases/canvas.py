"""Where things sit on the designer canvas, and nothing else. Meaning lives in the IR documents the canvas draws;
this document only remembers positions, so moving a box never changes meaning and placed boxes never move by
themselves."""

from collections.abc import Mapping
from typing import Literal

from kite_kernel import Model, ResourceKey, ir_kind


class Position(Model):
    x: float
    y: float
    pinned: bool = True  # placed by a person: automatic layout leaves it where it is


@ir_kind("CanvasView", doc="Positions of a designer canvas: never meaning, only where each element is drawn.")
class CanvasView(Model):
    level: Literal["company", "flow"] = "flow"  # level 1 (company) or 2 (one use case's flow)
    usecase: ResourceKey | None = None  # the use case a flow canvas draws; None for the company canvas
    positions: Mapping[str, Position] = {}  # element key ("<Kind>/<namespace>/<name>") -> where it is drawn
    collapsed: tuple[str, ...] = ()  # group keys folded on this canvas
    viewport: tuple[float, float, float] = (0.0, 0.0, 1.0)  # x, y, zoom
