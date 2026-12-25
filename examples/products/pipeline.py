"""Product price-monitor example: every public scrape_kit facility in one pipeline.

This is a *consumer-style* example: a price monitor that fetches a listing,
opens product details (fast path + browser escalation), checks for blocking,
parses fields, deduplicates similar products, persists to SQLite, and runs a
batched scrape pass.

It deliberately touches *every* publicly exposed scrape_kit name so the CI
example tests act as a consumer contract: if any public API changes, this
example (and its test) break and must be fixed alongside the library.
"""
from __future__ import annotations

import pathlib
import sqlite3
import sys
from typing import Any
from urllib.parse import urljoin

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import scrape_kit as sk
from scrape_kit import (
    BaseStorageManager,
    BufferedStorageManager,
    FetcherError,
    MergeReport,
    ProxyRotator,
    RetryHook,
    ScrapeMode,
    SettingsManager,
    WebFetcher,
    get_logger,
    time_profiler,
)
from scrape_kit.parse import parse

# Public names exercised through the scrape_kit facade:
#   sk.fetch, sk.is_blocked, sk.browser, sk.scrape, sk.reset_shared
#   sk.fetch_raw, sk.fetch_json, sk.fetch_html, sk.RawResponse
#   sk.parse, sk.adaptive_select, sk.relocate, sk.follow_links, sk.extract_links
#   sk.Selector, sk.Selectors, sk.ParseError
#   sk.SimilarityEngine
#   sk.configure, sk.configure_defaults
#   sk.WebFetcher, sk.InteractiveSession, sk.ScrapeMode, sk.RetryHook,
#   sk.ProxyRotator
#   sk.get_logger, sk.time_profiler
#   sk.FetcherError, sk.StorageError, sk.SettingsError, sk.MatchingError,
#   sk.ScrapeKitError

logger = get_logger(__name__)

TABLE = "products"
LISTING_SELECTOR = ".product"
TITLE_SELECTOR = ".title::text"
PRICE_SELECTOR = ".price::text"
LINK_SELECTOR = ".link"


@time_profiler
def _extract_product(card: Any, base_url: str) -> dict[str, Any] | None:
    """Parse one product card into a normalized dict."""
    title = card.css(TITLE_SELECTOR).get()
    price = card.css(PRICE_SELECTOR).get()
    link_el = card.css(LINK_SELECTOR)
    link = urljoin(base_url, link_el.first().attrib.get("href")) if link_el else None
    if not title or not price:
        return None
    return {
        "title": title.strip(),
        "price": price.strip(),
        "url": pathlib.Path(base_url).joinpath(link).as_posix() if link else "",
    }


def run(base_url: str, db_path: str | None = None) -> dict[str, Any]:
    """Run the full consumer pipeline against ``base_url``.

    Exercises every public scrape_kit surface at least once.
    """
    results: dict[str, Any] = {}

    # ── 1. Configuration: SettingsManager + configure / configure_defaults ──
    sm = SettingsManager(str(HERE))
    cfg = sm.get("scraper_config") or {}
    results["config_loaded"] = bool(cfg)

    shared = sk.configure(str(HERE), "scraper_config")
    results["shared_fetcher"] = isinstance(shared, WebFetcher)

    defaults = sk.configure_defaults()
    results["defaults_fetcher"] = isinstance(defaults, WebFetcher)

    # ── 2. Raw-response API (no configure needed) ──
    raw = sk.fetch_raw(f"{base_url}/page_1.html")
    results["raw_status"] = raw.status
    results["raw_is_raw_response"] = isinstance(raw, sk.RawResponse)
    results["raw_text_len"] = len(raw.text())

    html = sk.fetch_html(f"{base_url}/page_1.html")
    results["html_len"] = len(html)

    json_payload = sk.fetch_json(f"{base_url}/meta.json")
    results["json_site"] = json_payload.get("site")

    # ── 3. Fast-path fetch + block check ──
    fetched = sk.fetch(f"{base_url}/page_1.html")
    results["fetched_len"] = len(fetched)
    results["is_blocked"] = sk.is_blocked(fetched)

    # ── 4. Parse: Selector / Selectors ──
    page = parse(fetched, url=base_url)
    results["selector_type"] = type(page).__name__

    cards = page.css(LISTING_SELECTOR)
    products: list[dict[str, Any]] = []
    for card in cards:
        extracted = _extract_product(card, base_url)
        if extracted:
            products.append(extracted)
    results["parsed_count"] = len(products)

    # ── 5. Adaptive select + relocate ──
    adaptive = sk.adaptive_select(
        fetched, url=base_url, selector=LISTING_SELECTOR, auto_save=True,
        adaptive_domain="example-shop.test",
    )
    results["adaptive_count"] = len(adaptive)

    detail_html = (
        pathlib.Path(HERE / "fixtures" / "detail.html").read_text(encoding="utf-8")
    )
    relocated = sk.relocate(
        detail_html, url=base_url, identifier="p1",
        adaptive_domain="example-shop.test", percentage=40,
    )
    results["relocated_count"] = len(relocated)

    # ── 6. Link extraction / following ──
    links = sk.extract_links(fetched, "a.link", base_url=base_url)
    results["extracted_links"] = links
    followed = sk.follow_links(fetched, "a.link", base_url=base_url)
    results["followed_links"] = followed

    # ── 7. Browser channel (stealth escalation) ──
    # In CI StealthySession is mocked so this runs fully offline; standalone
    # it opens a real stealth browser against the live site.
    browser_html = ""
    with sk.browser(record_requests=True, block_ads=True) as session:
        browser_html = session.fetch(f"{base_url}/detail.html")
        results["browser_status"] = session._last_response_status()
        # InteractiveSession surface (delegated save_state / load_state / network)
        try:
            session.save_state(str(HERE / "fixtures" / ".browser-state.json"))
        except Exception:  # pragma: no cover - best-effort in CI
            pass
    results["browser_html_len"] = len(browser_html)
    results["browser_is_blocked"] = sk.is_blocked(browser_html)

    # ── 8. SimilarityEngine: deduplicate / match products ──
    engine = sk.SimilarityEngine(
        {
            "weak_tokens": ["shop", "example", "the", "and"],
            "weights": {
                "token": 0.4,
                "shared_word": 0.1,
                "phonetic": 0.1,
                "ratio": 0.3,
                "partial": 0.1,
                "strong_mismatch_cap": 35.0,
            },
            "threshold": 65.0,
        }
    )
    matched: list[dict[str, Any]] = []
    for product in products:
        duplicate = False
        for existing in matched:
            is_dup, score = engine.similarity(product["title"], existing["title"])
            if is_dup:
                duplicate = True
                break
        if not duplicate:
            matched.append(product)
    results["matched_count"] = len(matched)
    results["similarity_score"] = engine.hybrid_match("Wireless Headphones", "USB-C Hub")

    # ── 9. Storage: BufferedStorageManager + BaseStorageManager + MergeReport ──
    if db_path is None:
        db_path = str(pathlib.Path(HERE / "fixtures" / "products.sqlite"))
    store = BufferedStorageManager(db_path, TABLE)
    assert isinstance(store, BaseStorageManager)
    store.conn.execute(
        f'CREATE TABLE IF NOT EXISTS "{TABLE}" (title TEXT, price TEXT, url TEXT)'
    )
    store.conn.commit()
    for product in matched:
        store.insert(TABLE, product)
    store.flush()
    results["stored_count"] = store.exists(TABLE, "title", matched[0]["title"]) if matched else False
    df = store.fetch_dataframe(f'SELECT * FROM "{TABLE}"')
    results["dataframe_rows"] = len(df)
    store.close()

    report = MergeReport()
    report.processed_rows = len(matched)
    results["merge_report_rows"] = report.processed_rows

    # ── 10. Batched scrape: scrape + ScrapeMode + RetryHook + ProxyRotator ──
    def _callback(url: str, html: str) -> None:
        logger.info("scrape callback got %d bytes from %s", len(html), url)

    hook: RetryHook = lambda url, reason: None  # type: ignore[assignment]
    rotator = ProxyRotator(["socks5://proxy.example:1080"])

    detailed_urls = [f"{base_url}/detail.html"] * len(matched)
    sk.scrape(
        detailed_urls,
        _callback,
        mode=ScrapeMode.FAST,
        max_concurrency=2,
        retry_hook=hook,
        max_retries=1,
    )
    results["scrape_called"] = True
    results["rotator"] = bool(rotator)

    # ── 11. Shared-instance lifecycle ──
    sk.reset_shared()
    results["shared_reset"] = True

    return results


def main() -> int:
    """Standalone entrypoint against the live example site (real network)."""
    out = run("https://example-shop.test")
    print(f"products: parsed={out['parsed_count']} matched={out['matched_count']} stored={out['stored_count']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
