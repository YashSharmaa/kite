import asyncio
from collections.abc import Sequence

import pyarrow as pa
from kite_kernel import ArrowStream, RequestContext, adapter

from kite_signals.model import Step
from kite_signals.ports import Forecaster


@adapter(Forecaster, "seasonal")
class SeasonalForecaster:
    """Weekdays, the time of the year, trend, the days beside holidays and the turn of the month, each as far as the
    past of the series itself bears it out. Needs no model and no accelerator."""

    async def forecast(
        self, history: ArrowStream, every: Step, horizon: int, quantiles: Sequence[float], ctx: RequestContext
    ) -> ArrowStream:
        from kite_kernels import forecast_series

        return pa.table(await asyncio.to_thread(forecast_series, history, every, horizon, list(quantiles)))
