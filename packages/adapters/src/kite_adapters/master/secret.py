import asyncio
import base64
import binascii
import hmac

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESSIV
from kite_kernel import Config, ConfigError, adapter

from . import MasterKey


@adapter(MasterKey, "secret", vendor="kite")
class SecretMasterKey:
    """A secret of the customer's vault, an environment variable or a mounted file."""

    async def name(self, ref: str) -> str:
        return "secret:" + (await asyncio.to_thread(_derived, ref, "name")).hex()[:16]

    async def wrap(self, ref: str, key: bytes, about: bytes) -> bytes:
        return AESSIV(await asyncio.to_thread(_derived, ref, "wrap")).encrypt(key, [about])

    async def unwrap(self, ref: str, wrapped: bytes, about: bytes) -> bytes:
        try:
            return AESSIV(await asyncio.to_thread(_derived, ref, "wrap")).decrypt(wrapped, [about])
        except InvalidTag:
            raise ConfigError("this was not wrapped with this master key, or was changed") from None


def _derived(ref: str, use: str) -> bytes:
    try:
        master = base64.b64decode(Config.secret(ref), validate=True)
    except binascii.Error, ValueError:
        raise ConfigError("the privacy master key must be base64") from None
    if len(master) < 32:
        raise ConfigError("the privacy master key must have at least 32 bytes")
    return hmac.digest(master, f"kite master {use}".encode(), "sha512")
