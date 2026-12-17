import asyncio
from collections.abc import Callable
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from kite_kernel import ConfigError, Unavailable, adapter

from . import MasterKey, parts

_OURS = (
    "AccessDenied",
    "NotFound",
    "Disabled",
    "InvalidCiphertext",
    "IncorrectKey",
    "InvalidKeyUsage",
    "PendingDeletion",
)


@adapter(MasterKey, "aws", vendor="AWS KMS")
class AwsMasterKey:
    """A symmetric key. AWS finds the version that wrapped something by itself, so its own rotation needs nothing."""

    async def name(self, ref: str) -> str:
        return ref

    async def wrap(self, ref: str, key: bytes, about: bytes) -> bytes:
        return await _ask(ref, lambda kms, id: kms.encrypt(KeyId=id, Plaintext=key, EncryptionContext=_context(about)))

    async def unwrap(self, ref: str, wrapped: bytes, about: bytes) -> bytes:
        return await _ask(
            ref, lambda kms, id: kms.decrypt(KeyId=id, CiphertextBlob=wrapped, EncryptionContext=_context(about))
        )


async def _ask(ref: str, call: Callable[[Any, str], dict[str, Any]]) -> bytes:
    region, id = parts(ref, "aws-kms://<region>/<key id>", 2)

    def run() -> dict[str, Any]:
        return call(boto3.client("kms", region_name=region), id)

    try:
        answer = await asyncio.to_thread(run)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code.startswith(_OURS) or code.startswith("KMSInvalid"):
            raise ConfigError(f"AWS KMS refused the master key: {code}") from None
        raise Unavailable(f"AWS KMS failed: {code}") from None
    except BotoCoreError as e:
        raise Unavailable(f"AWS KMS cannot be reached: {type(e).__name__}") from None
    return answer.get("CiphertextBlob") or answer["Plaintext"]


def _context(about: bytes) -> dict[str, str]:
    return {"kite": about.hex()}
