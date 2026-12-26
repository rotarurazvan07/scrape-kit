"""CI coverage for the examples/products consumer pipeline.

Starts a localhost HTTP server over the fixtures directory (zero external
network), runs the full product-monitor pipeline, and asserts every public
scrape_kit surface was exercised end to end.
"""

from __future__ import annotations

import http.server
import pathlib
import sys
import threading
from functools import partial
from unittest.mock import MagicMock, patch

import pytest

EXAMPLES_DIR = pathlib.Path(__file__).resolve().parents[1] / "examples" / "products"
FIXTURES = EXAMPLES_DIR / "fixtures"
if str(EXAMPLES_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLES_DIR))

pytestmark = pytest.mark.p0

import importlib.util  # noqa: E402

_pipeline_path = EXAMPLES_DIR / "pipeline.py"
_pipeline_spec = importlib.util.spec_from_file_location("example_pipeline_products", _pipeline_path)
pipeline = importlib.util.module_from_spec(_pipeline_spec)
_pipeline_spec.loader.exec_module(pipeline)


def _start_server() -> tuple[int, http.server.ThreadingHTTPServer]:
    """Serve the fixtures directory on a free localhost port."""
    handler = partial(http.server.SimpleHTTPRequestHandler, directory=str(FIXTURES))
    server = http.server.ThreadingHTTPServer(("localhost", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server.server_address[1], server


def _mock_stealthy(html: str) -> MagicMock:
    """Mocked StealthySession whose InteractiveSession.fetch() returns ``html``."""
    mock_session = MagicMock()
    mock_page = MagicMock()
    mock_page.content.return_value = html
    mock_session.context.new_page.return_value = mock_page
    mock_session.start.return_value = None
    return mock_session


def test_products_pipeline_runs_end_to_end(tmp_path: pathlib.Path) -> None:
    """Full consumer pipeline runs offline against a local fixture server."""
    port, server = _start_server()
    try:
        base_url = f"http://localhost:{port}"
        detail_html = (FIXTURES / "detail.html").read_text(encoding="utf-8")
        with patch("scrape_kit.fetcher.web_fetcher.StealthySession") as MockStealthy:
            MockStealthy.return_value = _mock_stealthy(detail_html)
            results = pipeline.run(base_url, db_path=str(tmp_path / "products.sqlite"))
    finally:
        server.shutdown()
        server.server_close()

    # Configuration layer.
    assert results["config_loaded"] is True
    assert results["shared_fetcher"] is True
    assert results["defaults_fetcher"] is True

    # Bounded raw-response API (issue #70).
    assert results["raw_status"] == 200
    assert results["raw_is_raw_response"] is True
    assert results["raw_text_len"] > 0
    assert results["html_len"] > 0
    assert results["json_site"] == "example-shop"

    # Fast-path fetch + block detection.
    assert results["fetched_len"] > 0
    assert results["is_blocked"] is False

    # Parse + adaptive + relocation + links.
    assert results["parsed_count"] == 3
    assert results["selector_type"] == "Selector"
    assert results["adaptive_count"] >= 1
    assert results["relocated_count"] >= 0
    assert results["extracted_links"]
    assert results["followed_links"]

    # Browser channel.
    assert results["browser_html_len"] > 0
    assert results["browser_is_blocked"] is False

    # SimilarityEngine dedup + storage + batched scrape.
    assert results["matched_count"] >= 1
    assert results["similarity_score"] >= 0
    assert results["stored_count"] is True
    assert results["dataframe_rows"] >= 1
    assert results["merge_report_rows"] >= 1
    assert results["scrape_called"] is True
    assert results["rotator"] is True

    # Shared-instance lifecycle.
    assert results["shared_reset"] is True
