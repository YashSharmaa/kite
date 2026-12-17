"""Whether policy is applied or only recorded, asked at each decision: observe mode ends by itself at its end."""

from kite_kernel import Config, KiteConfig, component
from kite_kernel.ports import Clock

from .model import GovernanceConfig


@component(uses=(Clock,))
class Mode:
    def __init__(self, clock: Clock, config: Config) -> None:
        self._clock, self._settings = clock, config.section(GovernanceConfig)
        self._prod = config.section(KiteConfig).env == "prod"

    def observing(self) -> bool:
        return self._settings.observing(self._clock.now(), prod=self._prod)
