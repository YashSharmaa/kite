import asyncio
from base64 import b64decode, b64encode
from typing import Any

import google.auth
from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from kite_kernel import ConfigError, Unavailable, adapter
from requests import RequestException

from . import MasterKey, parts

_SCOPE = "https://www.googleapis.com/auth/cloudkms"


@adapter(MasterKey, "gcp", vendor="Google Cloud KMS")
class GcpMasterKey:
    """A symmetric key. Google finds the version that wrapped something by itself, so its own rotation needs nothing."""

    async def name(self, ref: str) -> str:
        return ref

    async def wrap(self, ref: str, key: bytes, about: bytes) -> bytes:
        return await _ask(ref, "encrypt", {"plaintext": key, "additionalAuthenticatedData": about}, "ciphertext")

    async def unwrap(self, ref: str, wrapped: bytes, about: bytes) -> bytes:
        return await _ask(ref, "decrypt", {"ciphertext": wrapped, "additionalAuthenticatedData": about}, "plaintext")


async def _ask(ref: str, verb: str, body: dict[str, bytes], wanted: str) -> bytes:
    project, location, ring, key = parts(ref, "gcp-kms://<project>/<location>/<key ring>/<key>", 4)
    place = f"projects/{project}/locations/{location}/keyRings/{ring}/cryptoKeys/{key}:{verb}"

    def run() -> Any:
        credentials, _ = google.auth.default([_SCOPE])
        given = {name: b64encode(value).decode() for name, value in body.items()}
        return AuthorizedSession(credentials).post(
            f"https://cloudkms.googleapis.com/v1/{place}", json=given, timeout=30
        )

    try:
        answer = await asyncio.to_thread(run)
    except (RequestException, GoogleAuthError) as e:
        raise Unavailable(f"Google Cloud KMS cannot be reached: {type(e).__name__}") from None
    if answer.status_code == 429 or answer.status_code >= 500:
        raise Unavailable(f"Google Cloud KMS failed with {answer.status_code}")
    if answer.status_code != 200:
        raise ConfigError(f"Google Cloud KMS refused the master key with {answer.status_code}")
    return b64decode(answer.json()[wanted])
