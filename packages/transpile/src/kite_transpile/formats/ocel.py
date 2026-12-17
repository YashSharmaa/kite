"""The types of a procedure as an OCEL 2.0 log (specification of 16 October 2023, JSON) in which nothing has happened
yet: its activities as types of events and its objects with theirs. What did happen is people's data, and
`kite_process.EventLog.export_ocel` writes that for whoever may read it."""

from collections.abc import Iterator, Sequence
from typing import Any

from kite_kernel import Resource, adapter

from kite_transpile.common import Lossy, write_json
from kite_transpile.ports import Transpiler
from kite_transpile.projected import Made, ProjectedFormat, slot


@adapter(Transpiler, "ocel", vendor="OCEL")
class Ocel(ProjectedFormat):
    name = "ocel"
    kinds = ("ProcessModel",)

    def make(self, resources: Sequence[Resource[Any]], lossy: Lossy) -> Iterator[Made]:
        for r in resources:
            lossy.add(r, "which activity may follow which, and how soon, is said in bpmn, as a log has no rules")
            activities = {t.activity: None for machine in r.spec.objects.values() for t in machine.transitions}
            typed = lambda names: [{"name": n, "attributes": []} for n in names]  # noqa: E731
            log = {"objectTypes": typed(r.spec.objects), "eventTypes": typed(activities), "objects": [], "events": []}
            yield Made(slot(r, ".ocel.json"), write_json(log), (r,))
