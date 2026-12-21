# Fetching

Use the fetcher API to download HTML, escalate blocked requests into a stealth browser, drive a persistent page, and scrape URL lists.

Import from `scrape_kit`:

```python
from scrape_kit import (
    FetcherError,
    InteractiveSession,
    ProxyRotator,
    RawResponse,
    RetryHook,
    ScrapeMode,
    WebFetcher,
    browser,
    configure,
    configure_defaults,
    fetch,
    fetch_html,
    fetch_json,
    fetch_raw,
    is_blocked,
    reset_shared,
    scrape,
)
```

## Choose a usage style

You have two equivalent tiers.

**Shared instance.** Call `configure()` or `configure_defaults()`, then use the module-level proxies `fetch()`, `browser()`, `scrape()`, and `is_blocked()`.

**Explicit instance.** Construct `WebFetcher(...)` when several fetchers with different indicator lists must coexist.

Unconfigured proxies auto-create a shared instance with `configure_defaults()` semantics. `WebFetcher()` with no arguments is different: it starts with empty indicator lists.

## Configure the shared fetcher

`configure(config_path, config_key="scraper_config")` reads `<config_path>/<config_key>.yaml` through `SettingsManager` and sets the shared `WebFetcher` used by the proxies. It returns that instance.

A missing directory or missing YAML key uses the built-in default indicator lists. Malformed YAML raises `SettingsError`.

```python
from scrape_kit import configure, fetch

configure("path/to/config")  # reads path/to/config/scraper_config.yaml
html = fetch("https://example.com")
```

Expected YAML shape:

```yaml
retry_indicators:
  - "Just a moment"
  - "403 Forbidden"
block_indicators:
  - "cf-browser-verification"
  - "Access Denied"
```

`configure_defaults()` sets the shared instance from the built-in indicator lists. Use it when you have no config file.

```python
from scrape_kit import configure_defaults, fetch

configure_defaults()
html = fetch("https://example.com")
```

`reset_shared()` clears the shared instance. The next proxy call creates a fresh default-configured instance. Use this in tests.

## Fetch one URL

```python
from scrape_kit import FetcherError, configure_defaults, fetch

configure_defaults()
try:
    html = fetch("https://example.com", stealthy_headers=False, retries=3, backoff=5.0)
except FetcherError as exc:
    print(exc.url, exc)
```

Signature: `fetch(url, stealthy_headers=False, retries=3, backoff=5.0) -> str`.

- `retries < 1` raises `ValueError`.
- Exhaustion raises `FetcherError` with `url=` set.
- Persistent retry indicators escalate to a stealth browser automatically.
- Fast-fetch transport timeouts use jittered backoff and a longer timeout on later attempts. `ERROR` is logged only after the last attempt fails.

The same signature lives on `WebFetcher.fetch()`.

## Check for blocks

```python
from scrape_kit import is_blocked

if is_blocked(html):
    print("blocked or empty")
```

Empty or missing HTML counts as blocked. Otherwise the check looks for any configured block indicator.

## Open a browser session

`browser()` returns an `InteractiveSession`. Enter it with `with` before you touch the page. State violations raise `FetcherError`.

```python
from scrape_kit import browser, configure_defaults

configure_defaults()

with browser(headless=True, solve_cloudflare=False, interactive=True) as session:
    html = session.fetch("https://example.com")
    session.wait_for_selector("h1")
    clicked = session.click("button", text="Submit")
    session.scroll_to_bottom()
```

`browser(headless=True, solve_cloudflare=False, interactive=True, **kwargs)` passes extra keywords to the underlying Scrapling session. `solve_cloudflare=True` uses a stealth session.

Do not construct `InteractiveSession` yourself. Obtain it from `browser()` or `WebFetcher.browser()`.

### Browser session keyword arguments

The following keyword arguments are passed through to Scrapling's `StealthySession`:

| Keyword | Type | Description |
| --- | --- | --- |
| `record_requests` | `bool` | Enable network request recording. When `True`, `session.network.search()` becomes available. |
| `max_recorded_requests` | `int` | Maximum requests to record (>=1). Default: 1000. |
| `pierce_shadow` | `bool` | Include open Shadow DOM content in response HTML. Default: `False`. |
| `block_ads` | `bool` | Block ~3,500 known ad/tracking domains. Default: `False`. |
| `dns_over_https` | `bool` | Route DNS through Cloudflare DoH. Default: `False`. |
| `blocked_domains` | `set[str]` or `list[str]` | Set of domains to block (subdomains matched). Accepts set or list (YAML sequences become lists). |
| `user_data_dir` | `str` | Path to User Data Directory for session persistence. Default: temporary directory. |
| `extra_flags` | `list[str]` | Additional browser launch flags. Low-memory flags (`--disable-dev-shm-usage`, `--disable-gpu`, `--no-sandbox`, `--disable-setuid-sandbox`) are added by default. |
| `proxy_rotator` | `ProxyRotator` | ProxyRotator instance for proxy rotation. |

### InteractiveSession methods

| Method | What it does |
| --- | --- |
| `fetch(url, timeout=90000, wait_until="load")` | Navigate and return settled HTML. Timeout is milliseconds. |
| `execute_script(script)` | Run JavaScript. A script that starts with `return ` is wrapped so the expression result comes back. |
| `wait_for_selector(selector, timeout=30000, **kwargs)` | Wait for a CSS selector. |
| `wait_for_function(expression, timeout=30000, **kwargs)` | Wait until a JS expression is truthy. |
| `wait_for_timeout(ms, **kwargs)` | Pause for `ms` milliseconds. |
| `scroll_to_bottom(infinite=True, idle_ms=10000, cycle_delay_ms=None)` | Scroll until content stops growing. |
| `click(selector, text=None, visible_only=False, idle_ms=5000, hard_cap_ms=None)` | Click a selector (optionally by exact text). Returns `True` on a settled click, `False` if nothing matched or the script failed. |
| `save_state(path)` | Persist browser session state (cookies, localStorage, credentials) to file. |
| `load_state(path)` | Restore browser session state from file. |
| `network.search(query)` | Query captured network requests (available when `record_requests=True`). |

Call `fetch()` on the session before the other page methods. `click()` raises `FetcherError` if you have not entered the session.

### Security considerations

- **Network recording** (`record_requests=True`): Captures Authorization headers, cookies, and PII in network traffic. Only enable when necessary and handle captured data securely.
- **User data directory** (`user_data_dir`): Persists browser profile including cookies, localStorage, and credentials. Use appropriate file permissions and only load state from trusted sources.
- **State persistence** (`save_state()` / `load_state()`): Serializes full browser state including sensitive data. The output file contains credentials and should be protected with appropriate access controls.

## Scrape many URLs

```python
from scrape_kit import ScrapeMode, configure_defaults, scrape

configure_defaults()

def on_page(url: str, html: str) -> None:
    print(url, len(html))

scrape(
    ["https://example.com", "https://example.org"],
    on_page,
    mode=ScrapeMode.FAST,
    max_concurrency=1,
)
```

Signature: `scrape(urls, callback, mode=ScrapeMode.FAST, max_concurrency=1, *, retry_hook=None, max_retries=0)`.

`ScrapeMode` is a `str` Enum: `FAST = "fast"`, `STEALTH = "stealth"`. Raw strings and enum members are interchangeable.

- The callback receives `(url, html)` for each successful fetch. Callback exceptions propagate immediately.
- `max_concurrency < 1`, `max_retries < 0`, or an unknown mode raises `ValueError`.
- `STEALTH` uses `asyncio.run` and cannot run from an already-running event loop (`RuntimeError`).
- Fetch failures raise `FetcherError`.

### Reject pages by content

Pass `retry_hook` to veto a page on content grounds, and `max_retries` to give the rejected URL another full pass. The hook receives `(url, html)` and returns a non-empty reason string to reject, or `None` to accept.

```python
from scrape_kit import RetryHook, ScrapeMode, configure_defaults, scrape


def quality_gate(url: str, html: str) -> str | None:
    return "no-listing-table" if "<table" not in html else None


hook: RetryHook = quality_gate

configure_defaults()
scrape(
    ["https://example.com/listings"],
    on_page,
    mode=ScrapeMode.FAST,
    max_retries=2,
    retry_hook=hook,
)
```

- The hook runs only after a fetch succeeds and the page is not blocked, and always before your callback.
- A rejected URL is fetched again through the same mode and `max_concurrency`, with its callback skipped for that pass. A URL still rejected on the last pass is delivered once with a `WARNING` log naming the URL and reason. Best effort: if the last pass also has fetch failures, the batch raises `FetcherError` as usual.
- Without a hook, or with `max_retries=0`, behavior is unchanged.
- Hook exceptions propagate immediately — including when the hook raises `FetcherError`. They are never retried and never reported as fetch failures.
- `max_retries` adds passes on top of every built-in retry layer, so a rejected page can cost up to `max_retries + 1` full passes.

## Rate limiting

When a host answers `429 Too Many Requests`, scrape-kit slows down instead of hammering it.

Single-URL `fetch()`:

- A `429` retry waits for the server's `Retry-After` value when the response carries one. Both forms are accepted: a number of seconds and an HTTP date. The value is capped, so an absurd header cannot stall your run.
- A missing, unparsable, or already-expired `Retry-After` falls back to the same jittered backoff used for every other retry. `503` and `403` never read `Retry-After`; they keep the existing backoff behavior.
- Attempt counts are unchanged everywhere: rate limiting changes how long a retry waits and how the failure is labeled, never how many attempts are made.
- When the retries run out, the raised `FetcherError` message keeps its usual shape and adds a `(rate limited)` label for `429`, so you can tell rate limiting apart from a generic block. Other statuses keep their exact previous wording.
- Browser escalation never hands you a rate-limited body: if the escalated navigation comes back `429` or `503`, the body is discarded and `FetcherError` is raised with `url=` set instead.

Batch `scrape()`:

- A `429` observed by any worker starts one cooldown for that `scrape()` call. Every worker in the same batch waits out the remaining time before its next request, so concurrent threads or coroutines cannot multiply the request rate against a host that already said stop.
- The cooldown is bounded, logged once per event with the URL and the wait, and scoped to the single `scrape()` call: independent concurrent calls never throttle each other.
- No URL is dropped, duplicated, or silently swallowed because of a cooldown. A rate-limited URL still reaches your callback or still shows up in the usual `FetcherError` summary.
- With no `429` anywhere, nothing changes: no cooldown is registered and no extra waiting happens.

### Per-status retry budgets

By default the engine blocked-code set (`401`, `403`, `407`, `429`, `444`, `500`, `502`, `503`, `504`) is retried with whatever `retries=` you pass, on every fetch path. Add a `status_retries` map to set a budget per status, and that budget replaces the call-time argument for that status only.

```yaml
retry_indicators:
  - "Just a moment"
  - "403 Forbidden"
block_indicators:
  - "cf-browser-verification"
  - "Access Denied"
status_retries:
  429: 5
  503: 3
  403: 0
```

Configured values merge over the defaults, so listing `429: 5` leaves `403` and `503` at their default behavior. Values are integers or `null`; status keys are integers (numeric strings are accepted). Anything else raises `SettingsError` from `configure()`.

- A positive count is the number of retries for that status, so `429: 5` allows six attempts even when `retries=3`.
- `0` opts a status out of retrying: its response body is delivered instead of retried, and on the browser path it is not treated as a failed bypass.
- `Retry-After` is honored for every listed status, not only `429`, and an unlisted status keeps the previous behavior exactly.
- The batch cooldown also applies to listed statuses, so a configured `503` throttles the pool like a `429`.
- On the browser path, a listed status with a budget above `0` is never delivered as a successful bypass; `0` delivers it. Unlisted non-default statuses keep the previous behavior.

Without the key, behavior, messages, and logs are identical to previous releases.

## Fetch a raw response

Use `fetch_raw()` when you need the status, headers, and body bytes instead of decoded HTML. It performs one HTTP round-trip through the standard library, with no retry, no browser escalation, and no block detection. Nothing needs to be configured first.

```python
from scrape_kit import FetcherError, fetch_raw

response = fetch_raw("https://api.example.com/items", timeout=10.0)

if response.status == 200:
    print(response.headers.get("Content-Type"))
    print(response.json())
```

Signature: `fetch_raw(url, *, headers=None, timeout=30.0, max_bytes=10_000_000, method="GET", data=None) -> RawResponse`.

- `timeout` is the socket-level timeout in seconds, covering connect and read. `0` is not a valid timeout; pass a positive float.
- `max_bytes` bounds the response body. The body is read in chunks and the read stops as soon as it exceeds the cap, so an unbounded stream cannot exhaust memory. Exceeding it raises `FetcherError`.
- `headers` are merged over the default request headers, so a `User-Agent` you set replaces the standard-library default.
- `method` and `data` carry the HTTP method and the request body (bytes) for `POST` or `PUT`.
- Redirects are followed by the standard library, so `response.url` is the final URL after any redirect.

`RawResponse` is a frozen dataclass with `url`, `status`, `headers` (an `email.message.Message`), and `body` (bytes). Two helpers decode the body:

```python
response.text(encoding=None, errors="replace")  # charset from Content-Type, else utf-8
response.json()                                  # parsed JSON; ValueError if the body is not JSON
```

Non-2xx responses are **returned**, not raised, so you can read an error body. Only transport failures raise:

- Timeouts, DNS failures, and refused connections raise `FetcherError` with `url=` set.
- A body over `max_bytes` raises `FetcherError` with `url=` set.

### JSON and HTML convenience wrappers

`fetch_json()` and `fetch_html()` call `fetch_raw()` and decode the body for you.

```python
from scrape_kit import fetch_html, fetch_json

data = fetch_json("https://api.example.com/items", timeout=10.0)
html = fetch_html("https://example.com/page", timeout=15.0)
```

`fetch_json()` returns the parsed JSON and raises `ValueError` when the body is not valid JSON. `fetch_html()` returns decoded text.

Because no configuration is involved, these functions are safe to call before `configure()`, and they work from a bare `WebFetcher()` instance's environment. Use `fetch()` instead when you want retries, block detection, and browser escalation.

## Explicit WebFetcher

```python
from scrape_kit import WebFetcher

fetcher = WebFetcher(
    retry_indicators=["Just a moment"],
    block_indicators=["Access Denied"],
)
html = fetcher.fetch("https://example.com")

with fetcher.browser() as session:
    session.fetch("https://example.com")
```

Class factories `WebFetcher.configure(...)` and `WebFetcher.configure_defaults(...)` also exist. The package-level `configure()` / `configure_defaults()` helpers always set the shared instance.

## Related guides

- [Errors](errors.md) for `FetcherError.url`.
- [Settings](settings.md) for the YAML directory `configure()` reads.
