"""Bounded raw-response API: fetch_raw / fetch_json / fetch_html."""

import json
from email.message import Message
from unittest.mock import MagicMock, patch

import pytest

from scrape_kit.errors import FetcherError
from scrape_kit.fetcher.raw import RawResponse, fetch_html, fetch_json, fetch_raw

pytestmark = pytest.mark.p0


def _headers(content_type: str = "application/json", charset: str | None = None) -> Message:
    msg = Message()
    msg["Content-Type"] = f"{content_type}; charset={charset}" if charset else content_type
    return msg


def _mock_response(body: bytes, status: int = 200, headers: Message | None = None) -> MagicMock:
    """A response that behaves as urllib's context manager (read then b'')."""
    response = MagicMock()
    response.status = status
    response.headers = headers or _headers()
    response.geturl.return_value = "https://example.com/final"
    chunks = [body[i : i + 8192] for i in range(0, len(body), 8192)] + [b""]
    response.read.side_effect = chunks
    # fetch_raw uses `with urlopen(...) as response`, so __enter__ must return it.
    response.__enter__.return_value = response
    response.__exit__.return_value = False
    return response


class TestRawResponse:
    """RawResponse decoding helpers."""

    def test_normal_text_decodes_utf8(self):
        resp = RawResponse("u", 200, _headers(), b"hello")
        assert resp.text() == "hello"

    def test_normal_text_uses_charset_from_headers(self):
        resp = RawResponse("u", 200, _headers("text/html", "latin-1"), "caf\u00e9".encode("latin-1"))
        assert resp.text() == "caf\u00e9"

    def test_edge_text_explicit_encoding_overrides_header(self):
        resp = RawResponse("u", 200, _headers("text/html", "latin-1"), "caf\u00e9".encode())
        assert resp.text(encoding="utf-8") == "caf\u00e9"

    def test_edge_text_replaces_bad_bytes(self):
        resp = RawResponse("u", 200, _headers("text/plain", "utf-8"), b"a\xffb")
        assert resp.text() == "a\ufffdb"

    def test_normal_json_parses_body(self):
        resp = RawResponse("u", 200, _headers(), json.dumps({"a": 1}).encode())
        assert resp.json() == {"a": 1}

    def test_edge_json_invalid_raises_value_error(self):
        resp = RawResponse("u", 200, _headers(), b"{not json")
        with pytest.raises(ValueError):
            resp.json()


class TestFetchRaw:
    """fetch_raw bounded fetch contract."""

    def test_normal_returns_raw_response_with_metadata(self):
        mock_resp = _mock_response(b'{"ok": true}', status=200)
        with patch("scrape_kit.fetcher.raw.urllib.request.urlopen", return_value=mock_resp) as m:
            resp = fetch_raw("https://example.com/start", timeout=5.0)
        assert isinstance(resp, RawResponse)
        assert resp.status == 200
        assert resp.url == "https://example.com/final"
        assert resp.body == b'{"ok": true}'
        assert m.call_args.kwargs["timeout"] == 5.0

    def test_normal_headers_and_method_passed_through(self):
        mock_resp = _mock_response(b"ok")
        with patch("scrape_kit.fetcher.raw.urllib.request.urlopen", return_value=mock_resp) as m:
            fetch_raw("https://example.com", headers={"Accept": "text/html"}, method="POST", data=b"x=1")
        request = m.call_args.args[0]
        assert request.get_method() == "POST"
        assert request.get_header("Accept") == "text/html"

    def test_edge_body_over_max_bytes_raises_fetcher_error(self):
        mock_resp = _mock_response(b"x" * 100)
        with (
            patch("scrape_kit.fetcher.raw.urllib.request.urlopen", return_value=mock_resp),
            pytest.raises(FetcherError, match="max_bytes"),
        ):
            fetch_raw("https://example.com", max_bytes=10)

    def test_edge_body_exactly_max_bytes_is_allowed(self):
        mock_resp = _mock_response(b"x" * 10)
        with patch("scrape_kit.fetcher.raw.urllib.request.urlopen", return_value=mock_resp):
            resp = fetch_raw("https://example.com", max_bytes=10)
        assert resp.body == b"x" * 10

    def test_error_transport_failure_raises_fetcher_error(self):
        with (
            patch(
                "scrape_kit.fetcher.raw.urllib.request.urlopen",
                side_effect=TimeoutError("timed out"),
            ),
            pytest.raises(FetcherError, match="Raw fetch failed") as exc_info,
        ):
            fetch_raw("https://example.com", timeout=1.0)
        assert exc_info.value.url == "https://example.com"

    def test_edge_non_2xx_returns_response_not_raises(self):
        err = __import__("urllib.error", fromlist=["HTTPError"]).HTTPError(
            "https://example.com", 404, "Not Found", _headers("text/plain"), None
        )
        err.read = MagicMock(side_effect=[b"not found", b""])
        err.geturl = MagicMock(return_value="https://example.com")
        with patch("scrape_kit.fetcher.raw.urllib.request.urlopen", side_effect=err):
            resp = fetch_raw("https://example.com")
        assert resp.status == 404
        assert resp.body == b"not found"


class TestConvenience:
    """fetch_json and fetch_html delegate to fetch_raw."""

    @staticmethod
    def _fresh(body: bytes, headers: Message):
        """Return a urlopen side_effect yielding one fresh response per call."""
        return lambda *args, **kwargs: _mock_response(body, headers=headers)

    def test_normal_fetch_json_returns_parsed(self):
        with patch(
            "scrape_kit.fetcher.raw.urllib.request.urlopen",
            side_effect=self._fresh(b'{"a": 1}', _headers("application/json")),
        ):
            assert fetch_json("https://example.com") == {"a": 1}

    def test_normal_fetch_html_returns_text(self):
        with patch(
            "scrape_kit.fetcher.raw.urllib.request.urlopen",
            side_effect=self._fresh(b"<html>hi</html>", _headers("text/html", "utf-8")),
        ):
            assert fetch_html("https://example.com") == "<html>hi</html>"


class TestExports:
    """Public surface is reachable from scrape_kit and scrape_kit.fetcher."""

    def test_normal_exports_available(self):
        import scrape_kit
        import scrape_kit.fetcher as f

        for name in ("RawResponse", "fetch_raw", "fetch_json", "fetch_html"):
            assert hasattr(f, name), f"scrape_kit.fetcher missing {name}"
            assert hasattr(scrape_kit, name), f"scrape_kit missing {name}"
