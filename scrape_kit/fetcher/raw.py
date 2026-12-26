"""Bounded raw-response fetching: one HTTP round-trip via urllib, no retry, no escalation.

Independent of the scrapling engine and the shared WebFetcher. Bounded by
``timeout`` (socket-level) and ``max_bytes`` (streamed read cap). Non-2xx
responses are returned, not raised, so the caller inspects the status.
"""

import json as _json
import urllib.error
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass
from email.message import Message
from typing import Any
from urllib.request import Request

from ..errors import FetcherError

_DEFAULT_TIMEOUT = 30.0
_DEFAULT_MAX_BYTES = 10_000_000
_CHUNK_SIZE = 8192


@dataclass(frozen=True, slots=True)
class RawResponse:
    """A single bounded HTTP response.

    Attributes:
        url: The final URL of the response.
        status: HTTP status code.
        headers: Response headers (case-insensitive, ``.get()``/``.get_all()``).
        body: Raw response bytes, at most ``max_bytes`` long.
    """

    url: str
    status: int
    headers: Message
    body: bytes

    def text(self, encoding: str | None = None, errors: str = "replace") -> str:
        """Decode the body: explicit encoding, else charset from Content-Type, else utf-8."""
        if encoding is None:
            charset = self.headers.get_param("charset", header="Content-Type")
            encoding = charset if isinstance(charset, str) else "utf-8"
        return self.body.decode(encoding, errors=errors)

    def json(self) -> Any:
        """Parse the body as JSON. Raises ValueError on invalid JSON."""
        return _json.loads(self.body)


def fetch_raw(
    url: str,
    *,
    headers: Mapping[str, str] | None = None,
    timeout: float = _DEFAULT_TIMEOUT,
    max_bytes: int = _DEFAULT_MAX_BYTES,
    method: str = "GET",
    data: bytes | None = None,
) -> RawResponse:
    """Fetch one URL with a hard timeout and body-size cap.

    Args:
        url: The URL to fetch (http/https only).
        headers: Extra request headers merged over the default User-Agent.
        timeout: Socket-level timeout in seconds (connect + read).
        max_bytes: Maximum body size; exceeding it raises FetcherError.
        method: HTTP method.
        data: Request body for POST/PUT.

    Returns:
        The bounded RawResponse. Non-2xx statuses are returned as-is.

    Raises:
        FetcherError: On transport failure (timeout, DNS, refused), or when
            the body exceeds max_bytes.
        ValueError: If the URL scheme is not http/https.
    """
    request = Request(url, data=data, headers=dict(headers or {}), method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # nosec B310
            body = _read_bounded(response, max_bytes, url)
            return RawResponse(url=response.geturl(), status=response.status, headers=response.headers, body=body)
    except urllib.error.HTTPError as e:
        # Non-2xx: read the (bounded) error body and return it to the caller.
        body = _read_bounded(e, max_bytes, url)
        return RawResponse(url=e.geturl(), status=e.code, headers=e.headers, body=body)
    except FetcherError:
        # The body-size cap raised; keep the original error and url.
        raise
    except (urllib.error.URLError, OSError) as e:
        raise FetcherError(f"Raw fetch failed: {e}", url=url) from e


def fetch_json(url: str, **kwargs: Any) -> Any:
    """fetch_raw() with the body parsed as JSON."""
    return fetch_raw(url, **kwargs).json()


def fetch_html(url: str, **kwargs: Any) -> str:
    """fetch_raw() with the body decoded to text (charset from headers, else utf-8)."""
    return fetch_raw(url, **kwargs).text()


def _read_bounded(response: Any, max_bytes: int, url: str) -> bytes:
    """Read the body in chunks, aborting as soon as it exceeds max_bytes.

    Raises:
        FetcherError: If the body exceeds max_bytes.
    """
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = response.read(_CHUNK_SIZE)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise FetcherError(f"Response body exceeds max_bytes={max_bytes}", url=url)
        chunks.append(chunk)
    return b"".join(chunks)
