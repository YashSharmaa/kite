"""`[packs]`."""

from kite_kernel import Model, config_section
from pydantic import Field


@config_section("packs")
class PacksConfig(Model):
    largest_error: float = Field(default=0.1, gt=0, le=1)  # beyond it an estimate is of no use
    rough_error: float = Field(default=0.25, gt=0, le=1)  # the same where numbers are only compared or followed
    feed_s: float = Field(default=300.0, gt=0)  # how often the tables are asked for what signals have to know
