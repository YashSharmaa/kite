"""Settings of buses whose client may not be installed: the configuration is valid all the same."""

from datetime import datetime, timedelta
from typing import Literal, NamedTuple

from kite_kernel import Model, config_section
from kite_kernel.secrets import Secret


@config_section("kafka")
class KafkaConfig(Model):
    bootstrap_servers: str = "localhost:9092"
    client_id: str = "kite"
    security_protocol: Literal["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"] = "PLAINTEXT"
    sasl_mechanism: Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] = "SCRAM-SHA-512"
    auth: Literal["password", "azure", "aws", "gcp"] = "password"  # else the identity the cloud gives to Kite
    region: str | None = None  # of the cluster on AWS
    username: str | None = None
    password_env: Secret | None = None  # the environment variable that holds it
    handling_s: float = 300.0  # a consumer that takes longer between batches loses its partitions
    poll_s: float = 0.1


@config_section("webhooks")
class WebhooksConfig(Model):
    """Deliveries of every source that calls Kite wait on one topic, so that nobody has to make another when a source is
    added. Each event says which source brought it."""

    topic: str = "deliveries"


class Retention(NamedTuple):
    """How long a topic keeps events."""

    limit: timedelta | None  # None: for good

    def ends(self, before: datetime) -> datetime | None:
        """When the last event from before that moment is gone."""
        return before + self.limit if self.limit else None
