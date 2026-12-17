from kite_kernel import RequestContext, capability

from .model import Events, ExportLineage, RecordedLineage, RecordLineage, Trace, TraceQuery
from .ports import Lineage

_EVENT = {
    "eventTime": "2026-12-17T06:00:00Z",
    "producer": "https://scheduler.example/jobs",
    "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent",
    "job": {"namespace": "scheduler", "name": "nightly.late_fee_report"},
    "inputs": [{"namespace": "kite://demo/source/erp", "name": "main.invoice"}],
    "outputs": [
        {
            "namespace": "file",
            "name": "/reports/late_fees.csv",
            "facets": {
                "columnLineage": {
                    "_producer": "https://scheduler.example/jobs",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json",
                    "fields": {
                        "late_fees": {
                            "inputFields": [
                                {
                                    "namespace": "kite://demo/source/erp",
                                    "name": "main.invoice",
                                    "field": "LATE_FEE",
                                    "transformations": [{"type": "DIRECT", "subtype": "AGGREGATION"}],
                                }
                            ]
                        }
                    },
                }
            },
        }
    ],
}


@capability(
    "lineage.trace",
    tags=("lineage", "personal"),
    examples=(
        {"node": "property:https://kite.dev/demo#lateFee"},
        {"node": "column:crm.main.account#OwnerName", "direction": "downstream"},
    ),
)
async def trace(req: TraceQuery, ctx: RequestContext, *, lineage: Lineage) -> Trace:
    """Where a number, a column or a signal comes from, or what breaks if it changes: every step, what only decided
    which rows count, who answers for it, and each place where the trail ends and why. For a person: when and where
    their values went."""
    return await lineage.trace(req, ctx)


@capability(
    "lineage.export", tags=("lineage", "export"), examples=({}, {"node": "property:https://kite.dev/demo#tier"})
)
async def export(req: ExportLineage, ctx: RequestContext, *, lineage: Lineage) -> Events:
    """Lineage as OpenLineage events, for any catalogue that reads them: all of it, what changed since a number, or
    everything that one node comes from."""
    return await lineage.export(req, ctx)


@capability(
    "lineage.record",
    effect="write",
    idempotent=True,
    tags=("lineage",),
    examples=({"events": [_EVENT], "idempotency_key": "nightly-2026-12-17"},),
)
async def record(req: RecordLineage, ctx: RequestContext, *, lineage: Lineage) -> RecordedLineage:
    """Take in OpenLineage events from pipelines, schedulers and model training, so that the trail goes on through
    them. A later event of a job replaces what its earlier ones said."""
    return await lineage.record(req, ctx)
