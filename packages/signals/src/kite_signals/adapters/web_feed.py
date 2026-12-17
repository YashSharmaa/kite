from collections.abc import Mapping

import httpx2
from kite_kernel import Invalid, Unavailable, adapter
from kite_kernel.tls import trusting

from kite_signals.ports import FeedReader

_MOST = 100 * 2**20  # bytes of a document


@adapter(FeedReader, "web")
class WebFeedReader:
    def __init__(self) -> None:
        self._http: httpx2.AsyncClient | None = None

    async def fetch(self, url: str, headers: Mapping[str, str], known: str | None) -> tuple[bytes, str] | None:
        if self._http is None:
            self._http = httpx2.AsyncClient(timeout=60.0, follow_redirects=False, verify=trusting())
        asked = dict(headers) | ({"If-None-Match" if known[0] in '"W' else "If-Modified-Since": known} if known else {})
        try:
            async with self._http.stream("GET", url, headers=asked) as response:
                if response.status_code == 304:
                    return None
                if not response.is_success:
                    raise Unavailable(f"the feed was answered with {response.status_code}")
                document = bytearray()
                async for part in response.aiter_bytes():
                    document += part
                    if len(document) > _MOST:
                        raise Invalid(f"the feed is larger than {_MOST >> 20} MB")
                return bytes(document), response.headers.get("etag") or response.headers.get("last-modified") or ""
        except httpx2.HTTPError as e:
            raise Unavailable(f"the feed cannot be read: {type(e).__name__}") from None
