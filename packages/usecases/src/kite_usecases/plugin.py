"""Everything this package registers."""

from . import api, canvas, model, probes, service, stakes

# stakes.UseCaseStakes provides kite_identity.worth.Stakes once every provider of it is switched on together

__all__ = ["api", "canvas", "model", "probes", "service", "stakes"]
