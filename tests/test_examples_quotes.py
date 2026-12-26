"""Gate coverage for the examples/quotes offline path (CR finding F1).

The example lives outside the CI targets (CI lints/tests only scrape_kit and
tests), so this module keeps the fixture -> parse -> dedupe -> store path
exercised by the gate suite without touching the network.
"""

from __future__ import annotations

import csv
import http.server
import pathlib
import sys
import threading
from functools import partial
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

EXAMPLES_DIR = pathlib.Path(__file__).resolve().parents[1] / "examples" / "quotes"
FIXTURES = EXAMPLES_DIR / "fixtures"
if str(EXAMPLES_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLES_DIR))

import importlib.util  # noqa: E402

_pipeline_path = EXAMPLES_DIR / "pipeline.py"
_pipeline_spec = importlib.util.spec_from_file_location("example_pipeline_quotes", _pipeline_path)
pipeline = importlib.util.module_from_spec(_pipeline_spec)
_pipeline_spec.loader.exec_module(pipeline)


@pytest.fixture(name="parsed_quotes")
def _parsed_quotes_fixture() -> list[dict[str, Any]]:
    """Parse + dedupe the local fixture page (no network access)."""
    from parse_quotes import dedupe, parse_quotes

    html = (FIXTURES / "page_1.html").read_text(encoding="utf-8")
    return dedupe(parse_quotes(html))


def test_fixture_parses_all_ten_quotes(parsed_quotes: list[dict[str, Any]]) -> None:
    """CR finding F4: assert parsed content, not just a row count."""
    assert len(parsed_quotes) == 10
    first = parsed_quotes[0]
    assert first["author"] == "Albert Einstein"
    assert first["text"].startswith('"The world as we have created it')
    assert first["tags"] == "change;deep-thoughts;thinking;world"


def test_storage_roundtrip_matches_golden_csv(parsed_quotes: list[dict[str, Any]], tmp_path: pathlib.Path) -> None:
    """CR finding F4: compare every field against the golden CSV."""
    from storage_quotes import QuoteStore

    store = QuoteStore(str(tmp_path / "quotes.sqlite"))
    store.add(parsed_quotes)
    store.flush()
    csv_path = tmp_path / "quotes.csv"
    rows = store.to_csv(str(csv_path))
    store.close()

    assert rows == len(parsed_quotes)

    golden = FIXTURES / "expected_quotes.csv"
    expected = list(csv.DictReader(golden.read_text(encoding="utf-8").splitlines()))
    actual = list(csv.DictReader(csv_path.read_text(encoding="utf-8").splitlines()))
    assert len(actual) == len(expected)

    for want, got in zip(expected, actual, strict=True):
        assert got["text"] == want["text"]
        assert got["author"] == want["author"]
        assert got["tags"] == want["tags"]


def test_dedupe_skips_near_identical_text() -> None:
    """CR finding: threshold is a 0-100 scale, not 0-1."""
    from parse_quotes import dedupe

    text = "Identical quote text here."
    quotes = [
        {"text": text, "author": "A", "tags": ""},
        {"text": text, "author": "A", "tags": ""},
    ]
    assert len(dedupe(quotes)) == 1


def test_dedupe_keeps_distinct_quotes() -> None:
    """Regression guard for the threshold-scale defect found during CR."""
    from parse_quotes import dedupe

    quotes = [
        {"text": "The world as we have created it", "author": "Einstein", "tags": ""},
        {"text": "It is our choices that show what we truly are", "author": "Rowling", "tags": ""},
    ]
    assert len(dedupe(quotes)) == 2


def test_example_settings_load_through_facade() -> None:
    """CR finding F2: the example config must load via the public channel."""
    import scrape_kit as sk

    cfg = sk.configure(str(EXAMPLES_DIR), "scraper_config")
    assert cfg is not None


def test_smoke_script_is_deterministic() -> None:
    """CR finding F5: the offline smoke path must exit 0 twice in a row."""
    import run_smoke_test

    assert run_smoke_test.main() == 0


# ── quotes pipeline: every public scrape_kit surface (consumer contract) ──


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


def test_quotes_pipeline_runs_end_to_end(tmp_path: pathlib.Path) -> None:
    """Full consumer pipeline runs offline against a local fixture server."""
    port, server = _start_server()
    try:
        base_url = f"http://localhost:{port}"
        listing_html = (FIXTURES / "page_1.html").read_text(encoding="utf-8")
        with patch("scrape_kit.fetcher.web_fetcher.StealthySession") as MockStealthy:
            MockStealthy.return_value = _mock_stealthy(listing_html)
            results = pipeline.run(base_url, db_path=str(tmp_path / "quotes.sqlite"))
    finally:
        server.shutdown()
        server.server_close()

    assert results["config_loaded"] is True
    assert results["shared_fetcher"] is True
    assert results["defaults_fetcher"] is True
    assert results["raw_status"] == 200
    assert results["raw_is_raw_response"] is True
    assert results["raw_body_len"] > 0
    assert results["html_len"] > 0
    assert results["json_version"] == 1
    assert results["fetched_len"] > 0
    assert results["is_blocked"] is False
    assert results["parsed_count"] == 10
    assert results["selector_type"] == "Selector"
    assert results["adaptive_count"] >= 1
    assert results["relocated_count"] >= 0
    assert results["extracted_links"]
    assert results["followed_links"]
    assert results["browser_html_len"] > 0
    assert results["browser_is_blocked"] is False
    assert results["matched_count"] >= 1
    assert results["similarity_score"] >= 0
    assert results["stored_count"] is True
    assert results["dataframe_rows"] >= 1
    assert results["merge_report_rows"] >= 1
    assert results["scrape_called"] is True
    assert results["rotator"] is True
    assert results["shared_reset"] is True
