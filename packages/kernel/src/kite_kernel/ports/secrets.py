from typing import Protocol

from kite_kernel.registry import port


@port(
    "Resolves secret references held by a vault: Azure Key Vault, AWS Secrets Manager, GCP Secret Manager.",
    multi=True,
    key="secrets",
)
class SecretStore(Protocol):
    schemes: tuple[str, ...]  # the reference schemes it answers, e.g. ("azure-kv",)

    def resolve(self, ref: str) -> str:
        """The secret named by `ref`; raises ConfigError when it does not exist or cannot be read."""
        ...
