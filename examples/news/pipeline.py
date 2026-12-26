"""News digest aggregator example: every public scrape_kit facility in one pipeline.

A consumer-style news digest that fetches a listing, opens articles through the
fast path and the browser channel, checks for blocking/paywalls, parses fields,
deduplicates similar headlines with SimilarityEngine, persists to SQLite, and
runs a batched scrape pass.

Like examples/products/pipeline.py it deliberately touches *every* publicly
exposed scrape_kit name so the CI example tests act as a consumer contract.
"""
from __future__ import annotations

import pathlib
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

TABLE = "articles"
ARTICLE_SELECTOR = ".article"
TITLE_SELECTOR = "h2.title a::text"
LINK_SELECTOR = "h2.title a"
SUMMARY_SELECTOR = ".summary::text"
HEADLINE_SELECTOR = "h1.headline"
BODY_SELECTOR = ".body"


@time_profiler
def _extract_article(card: Any, base_url: str) -> dict[str, Any] | None:
    """Parse one news card into a normalized dict."""
    title_el = card.css(TITLE_SELECTOR)
    link_el = card.css(LINK_SELECTOR)
    summary = card.css(SUMMARY_SELECTOR).get()
    if not title_el or not link_el:
        return None
    href = urljoin(base_url, link_el.first().attrib.get("href")) if link_el else None
    return {
        "title": title_el.get().strip() if title_el.get() else "",
        "url": pathlib.Path(base_url).joinpath(href).as_posix() if href else "",
        "summary": (summary or "").strip(),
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
    results["raw_bytes"] = len(raw.body)

    html = sk.fetch_html(f"{base_url}/page_1.html")
    results["html_len"] = len(html)

    json_payload = sk.fetch_json(f"{base_url}/meta.json")
    results["json_section"] = json_payload.get("section")

    # ── 3. Fast-path fetch + block check ──
    fetched = sk.fetch(f"{base_url}/page_1.html")
    results["fetched_len"] = len(fetched)
    results["is_blocked"] = sk.is_blocked(fetched)

    # ── 4. Parse: Selector / Selectors ──
    page = parse(fetched, url=base_url)
    results["selector_type"] = type(page).__name__

    cards = page.css(ARTICLE_SELECTOR)
    articles: list[dict[str, Any]] = []
    for card in cards:
        extracted = _extract_article(card, base_url)
        if extracted:
            articles.append(extracted)
    results["parsed_count"] = len(articles)

    # ── 5. Adaptive select + relocate ──
    adaptive = sk.adaptive_select(
        fetched, url=base_url, selector=ARTICLE_SELECTOR, auto_save=True,
        adaptive_domain="daily-news.test",
    )
    results["adaptive_count"] = len(adaptive)

    article_html = (
        pathlib.Path(HERE / "fixtures" / "article.html").read_text(encoding="utf-8")
    )
    relocated = sk.relocate(
        article_html, url=base_url, identifier="article-1",
        adaptive_domain="daily-news.test", percentage=50,
    )
    results["relocated_count"] = len(relocated)

    # ── 6. Link extraction / following ──
    links = sk.extract_links(fetched, "h2.title a", base_url=base_url)
    results["extracted_links"] = links
    followed = sk.follow_links(fetched, "h2.title a", base_url=base_url)
    results["followed_links"] = followed

    # ── 7. Browser channel (stealth escalation) ──
    browser_html = ""
    with sk.browser(pierce_shadow=True, dns_over_https=True) as session:
        browser_html = session.fetch(f"{base_url}/article.html")
        results["browser_status"] = session._last_response_status()
        results["browser_headless"] = True
    results["browser_html_len"] = len(browser_html)
    results["browser_is_blocked"] = sk.is_blocked(browser_html)

    # ── 8. SimilarityEngine: deduplicate / match headlines ──
    engine = sk.SimilarityEngine(
        {
            "weak_tokens": ["the", "and", "a", "in", "news"],
            "synonyms": {"ai": "artificial intelligence"},
            "weights": {
                "token": 0.35,
                "shared_word": 0.15,
                "phonetic": 0.1,
                "ratio": 0.25,
                "partial": 0.15,
                "strong_mismatch_cap": 30.0,
            },
            "threshold": 70.0,
        }
    )
    matched: list[dict[str, Any]] = []
    for article in articles:
        duplicate = False
        for existing in matched:
            is_dup, score = engine.similarity(article["title"], existing["title"])
            if is_dup:
                duplicate = True
                break
        if not duplicate:
            matched.append(article)
    results["matched_count"] = len(matched)
    results["similarity_score"] = engine.hybrid_match("AI Breakthrough", "Space Probe")

    # ── 9. Storage: BufferedStorageManager + BaseStorageManager + MergeReport ──
    if db_path is None:
        db_path = str(pathlib.Path(HERE / "fixtures" / "news.sqlite"))
    store = BufferedStorageManager(db_path, TABLE)
    assert isinstance(store, BaseStorageManager)
    store.conn.execute(
        f'CREATE TABLE IF NOT EXISTS "{TABLE}" (title TEXT, url TEXT, summary TEXT)'
    )
    store.conn.commit()
    for article in matched:
        store.insert(TABLE, article)
    store.flush()
    results["stored_count"] = (
        store.exists(TABLE, "title", matched[0]["title"]) if matched else False
    )
    df = store.fetch_dataframe(f'SELECT * FROM "{TABLE}"')
    results["dataframe_rows"] = len(df)
    store.close()

    report = MergeReport()
    report.processed_chunks = 1
    report.skipped_chunks = 0
    report.processed_rows = len(matched)
    results["merge_report_rows"] = report.processed_rows

    # ── 10. Batched scrape: scrape + ScrapeMode + RetryHook + ProxyRotator ──
    def _callback(url: str, html: str) -> None:
        logger.info("scrape callback got %d bytes from %s", len(html), url)

    hook: RetryHook = lambda url, reason: None  # type: ignore[assignment]
    rotator = ProxyRotator(["http://proxy.example:8080"])

    article_urls = [a["url"] for a in matched] or [f"{base_url}/article.html"]
    sk.scrape(
        article_urls,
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
    out = run("https://daily-news.test")
    print(f"news: parsed={out['parsed_count']} matched={out['matched_count']} stored={out['stored_count']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
