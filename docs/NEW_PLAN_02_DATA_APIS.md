# Data APIs (free vs paid) — Implementation Plan

> 🆕 **NEW PLAN** · Status: **Part B implemented** (branch `feat/data-sources`, 2026-12-03) · **Part A (sign-ups) is the owner's, whenever you want keys** · Order: 01 → 03 (**02 any time**)
>
> **Changed while implementing** (the code is the reference): FMP now calls the stable endpoint `https://financialmodelingprep.com/stable/income-statement`; a refused key (HTTP error *or* an `Error Message` body) warns once and falls back to yfinance; keys are never logged (NewsAPI key goes in the `X-Api-Key` header); `bronze/news` keeps each article's own `source`; Google News stops for the run on HTTP 429. **Adding a key later:** put it in `.env` (PC) or `deploy/casaos/.env` (server, then `docker compose up -d`), then run `python -m scripts.check_sources`; the key's row changes from SKIP to OK.

> **For the implementing agent:** **Part A** is for the owner (which APIs to get and how). **Part B** is your work. Do it on a branch (`feat/data-sources`), task by task, ticking the checkboxes as you go. Each task ends with a test run and a commit. If NEW_PLAN_01 Task 1 isn't done yet, first create `requirements-dev.txt`, `pytest.ini` and the `env_bool` helper exactly as that task describes. If your environment has the superpowers skills, use `superpowers:executing-plans`.

**Goal:** Tell the owner exactly which data APIs this app needs, which are free or paid, and how to get them. Then make the small code changes that follow from that.

**Architecture:** Keep the four free, keyless sources the pipeline already uses. API keys stay optional, and a missing or rejected key never breaks a run. Add free per-ticker Google News RSS for better Indian news, plus a `scripts/check_sources.py` health check that the job app (NEW_PLAN_03) can run as a job.

**Tech Stack:** Python 3.12 · requests · `urllib` + `xml.etree` · pytest

**Spec:** the **Decisions** table below (approved 2026-12-02) plus [`docs/GROK_PLAN.md`](GROK_PLAN.md) §6 (sources).

> **Relation to `GROK_PLAN.md`:**
> - **§6 "Out of v1: Finnhub, Alpha Vantage, …"** → the unused `ALPHA_VANTAGE_KEY` is removed from the config.
> - **§6 sources** → adds **Google News RSS per ticker** (free, no key) as a v1 news source. It's on by default and can be switched off.
> - FMP stays "optional, later", as GROK says. The code now reports a rejected free key clearly instead of failing silently.
> - **Still in force:** NewsAPI is skipped for India; broker APIs stay out of this warehouse.

## Decisions (approved, don't re-open)

| # | Decision |
|---|---|
| D1 | No paid APIs. No key is required for v1. |
| D2 | `NEWSAPI_KEY` and `FMP_KEY` stay optional and empty by default. `ALPHA_VANTAGE_KEY` is removed, because no code uses it. |
| D3 | Google News RSS per ticker is added and on by default (`GOOGLE_NEWS_RSS_ENABLED=true`): at most 1 request per second, index tickers skipped. |
| D4 | `scripts/check_sources.py` checks every source and prints a table. It exits `0` when all **required** sources work (yfinance, nselib, mftool). RSS feeds, Google News and the keyed APIs are optional and only warn. |
| D5 | A failing source never fails the pipeline: it logs a warning and the run continues (today's behaviour, kept). |

---

# Part A — For the owner: which APIs you need

## A1. Short answer

You need **no paid APIs and no API keys** today. All four sources the pipeline uses are free and need no key. Leave `NEWSAPI_KEY` and `FMP_KEY` empty.

## A2. Sources already in use (free, no key)

| Source | What it gives | Cost | Key | Limits and risks | How to get it |
|---|---|---|---|---|---|
| **yfinance** (Yahoo Finance) | Daily prices for `.NS` stocks and `^NSEI`, splits, dividends, basic fundamentals, some news | Free | None | Unofficial; Yahoo can throttle or change things without notice. Personal use under Yahoo's terms. Run once a day. | Already in `requirements.txt` |
| **nselib** (NSE India website) | Daily bhavcopy with **delivery %** | Free | None | Unofficial; NSE can block or change pages. A home IP running once a day is fine. | Already in `requirements.txt` |
| **mftool** (AMFI) | Mutual fund NAVs | Free | None | Unofficial wrapper around AMFI's public NAV files | Already in `requirements.txt` |
| **Moneycontrol and Economic Times RSS** | Indian market headlines | Free | None | Feed addresses can change; headlines only | Built into `etl/ingest_news.py` |

## A3. The keys in your `.env` today

Prices change often. Check each live pricing page before you rely on these numbers.

| Key | Free plan | Paid | Useful for Indian stocks? | Verdict |
|---|---|---|---|---|
| `NEWSAPI_KEY` (newsapi.org) | Developer plan: 100 requests/day, articles 24 h late, **development and testing only**; not allowed in production, even internal use | Business plan from about $449/month | Weak: mostly US news | **Skip.** Leave it empty. |
| `FMP_KEY` (Financial Modeling Prep) | About 250 requests/day. The old `/api/v3/` addresses our code calls were closed to new accounts in Aug 2025. | Paid plans | NSE coverage on the free plan is unconfirmed | **Skip.** Leave it empty. Task B2 makes a rejected key fall back to yfinance with one clear warning. |
| `ALPHA_VANTAGE_KEY` (alphavantage.co) | 25 requests/day, 5/minute | From about $49.99/month | No code uses it | **Remove** (task B1). |

## A4. Optional free extras (only if you want more)

| Source | What it gives | Key | Code needed | Status |
|---|---|---|---|---|
| **Google News RSS search, per ticker** | Ticker-specific Indian news (`hl=en-IN&gl=IN&ceid=IN:en`) | None | Yes: task B3 in this plan | Unofficial; the address can change without notice |
| **Marketaux** | Finance news tagged with tickers | Free key: 100 requests/day, 3 articles per request | Yes; not in this plan | Test NSE coverage first |
| **FRED** (St. Louis Fed) | Macro series: USD/INR, crude oil, US rates | Free key | Yes; a later plan | Later |
| **data.gov.in** | Indian government data (CPI, IIP, …) | Free key | Yes; a later plan | Later |

## A5. Later: intraday or options data (broker APIs, a separate decision)

GROK_PLAN keeps broker feeds out of this warehouse. If you later want intraday or options data:

| Broker API | Cost | Needs | Note |
|---|---|---|---|
| **Angel One SmartAPI** | Free, including historical candles | An Angel One demat account and TOTP | The most clearly free option |
| **Upstox API** | Reported as free | An Upstox account | Confirm the data terms on Upstox's own site first |
| **Zerodha Kite Connect** | The Personal plan is free but has **no** market or historical data. The Connect plan with data costs ₹500/month. | A Zerodha account | Paid for data: avoid |

## A6. Paid: avoid (you don't need any of these)

NewsAPI Business, FMP paid plans, Alpha Vantage premium, Kite Connect's data plan.

## A7. How to get a key (only if you decide to)

| Service | Steps | Put it in |
|---|---|---|
| NewsAPI | https://newsapi.org/register → sign up with email → the key is on your account page. Development use only. | `NEWSAPI_KEY` |
| Financial Modeling Prep | https://site.financialmodelingprep.com/register → choose the Free plan → dashboard → API key | `FMP_KEY` |
| Marketaux | https://www.marketaux.com/register → Free plan → the API token is on the dashboard. No code uses it yet. | not used yet |
| FRED | Create a free account at https://fredaccount.stlouisfed.org → **API Keys** → request a key | later plan |
| data.gov.in | Sign up at https://data.gov.in → **My Account** → API key | later plan |
| Angel One SmartAPI | Needs an Angel One account. Open the SmartAPI developer portal (linked from angelone.in) → create an app → API key; turn on TOTP. | later plan |

**Where keys go:**
- **Your PC:** `.env` in the repo root (gitignored).
- **Server:** `deploy/casaos/.env` (gitignored; the containers read it).
- Never commit keys, and never paste them into chat or docs. The job app's Settings page (NEW_PLAN_03) only shows "set" or "not set".

**Not covered here:** LLM services (Ollama runs locally for free; cloud LLM keys such as Groq or Gemini) belong to the FinAiMine-AI repo.

**Sources (checked 2026-12-02):** [NewsAPI pricing](https://newsapi.org/pricing) · [FMP changelog](https://site.financialmodelingprep.com/developer/docs/changelog) · [Alpha Vantage free key](https://www.alphavantage.co/support/api-key) · [Marketaux pricing](https://marketaux.com/pricing) · [Zerodha Kite Connect data plan](https://support.zerodha.com/category/trading-and-markets/general-kite/kite-api/articles/historical-data-and-live-market-data-payment-plan) · [Broker API cost comparison](https://onetradejournal.com/trading-apis/algo-trading-charges) · [Google News RSS URLs](https://feeder.co/knowledge-base/rss-feed-creation/google-news-rss-feeds/)

---

# Part B — Code tasks (🤖 agent)

## Global Constraints

- No new paid dependencies, and no new required keys.
- A failing source logs a warning and the run continues. Never raise out of an ingest because one source is down.
- Never log or print key values, or URLs that contain them.
- Every network call has a timeout of 15 seconds or less. Google News gets at least 1 second between requests.
- Env names: `NEWSAPI_KEY`, `FMP_KEY`, `GOOGLE_NEWS_RSS_ENABLED`. `ALPHA_VANTAGE_KEY` is gone.

## Review Focus

1. **A source is down or times out**: the ingest logs a warning and continues. `check_sources` shows `FAIL` for it, and exits `1` only if a *required* source failed. (B4 `test_main_exit_code_depends_on_required_only`; B3 `test_fetch_google_news_skips_index_and_survives_errors`)
2. **Tickers with `&` or `^`** (`M&M.NS`, `^NSEI`): the Google News URL encodes `&`, and index tickers are skipped. (B3 `test_google_news_url_encodes_symbol`, `test_fetch_google_news_skips_index_and_survives_errors`)
3. **Malformed or empty RSS**: returns `[]` without raising. (B3 `test_parse_google_news_rss_bad_xml_returns_empty`)
4. **A key that's set but rejected** (HTTP 401/402/403): one warning naming the status, then fallback to yfinance. (B2 `test_fmp_rejected_key_falls_back_and_warns_once`)
5. **Secrets in output**: key values never appear in `check_sources` output or in logs. (B2 and B4 tests)

---

### Task B1: Clean up the keys in the config

**Files:**
- Modify: `.env.example` (the key section), `config/settings.py:74-76` (remove `ALPHA_VANTAGE_KEY`, add `GOOGLE_NEWS_RSS_ENABLED`)
- Create: `tests/test_settings_keys.py`

**Interfaces:**
- Produces: `config.settings.GOOGLE_NEWS_RSS_ENABLED: bool` (`env_bool("GOOGLE_NEWS_RSS_ENABLED", True)`). `ALPHA_VANTAGE_KEY` no longer exists.

- [ ] **Step 1: Write the failing test**
```python
ROOT = Path(__file__).resolve().parents[1]

def test_alpha_vantage_key_removed():
    import config.settings as s
    assert not hasattr(s, "ALPHA_VANTAGE_KEY")
    assert "ALPHA_VANTAGE" not in (ROOT / ".env.example").read_text(encoding="utf-8")

def test_google_news_enabled_by_default():
    import config.settings as s
    assert s.GOOGLE_NEWS_RSS_ENABLED is True
```
- [ ] **Step 2: Run it and confirm it fails**: `.\.venv\Scripts\python -m pytest tests/test_settings_keys.py -q` → FAIL
- [ ] **Step 3: Implement.** In `.env.example`, replace the `# Optional` key block with exactly:
```
# --- Optional API keys (free tiers; leave empty to skip) ---
# NewsAPI: free Developer plan is for development/testing only (100 req/day, 24h delay). US-centric.
NEWSAPI_KEY=
# Financial Modeling Prep: free ~250 req/day; NSE coverage unconfirmed. Leave empty unless tested.
FMP_KEY=
# Google News RSS per ticker (free, no key). Set to false to turn it off.
GOOGLE_NEWS_RSS_ENABLED=true
```
In `config/settings.py`, delete `ALPHA_VANTAGE_KEY` and add `GOOGLE_NEWS_RSS_ENABLED`.
- [ ] **Step 4: Run it and confirm it passes** → `2 passed`. `git grep -n ALPHA_VANTAGE` prints only lines in `docs/`.
- [ ] **Step 5: Commit**
```
git add .env.example config/settings.py tests/test_settings_keys.py
git commit -m "chore(config): drop unused Alpha Vantage key, document free tiers, add Google News toggle"
```

---

### Task B2: A rejected FMP key warns once and falls back

**Files:**
- Modify: `etl/ingest_fundamentals.py` (`fetch_fmp_fundamentals`, a new module flag `_fmp_warned`)
- Create: `tests/test_ingest_fundamentals.py`

**Interfaces:**
- `fetch_fmp_fundamentals(ticker: str, api_key: str) -> List[dict]`: signature unchanged.
- Module-level `_fmp_warned: bool = False`.

**Behaviour:**
- On a non-200 response, log once per run `"FMP returned HTTP %s for %s; using yfinance instead"` (status, ticker) and return `[]`. Never log the URL, because it contains the key.
- **Endpoint:** check FMP's current docs (https://site.financialmodelingprep.com/developer/docs) for the stable income-statement address. If you can confirm it, switch to it. If you can't, keep the current URL; the warning alone is enough.

- [ ] **Step 1: Write the failing test**
```python
def test_fmp_rejected_key_falls_back_and_warns_once(monkeypatch, caplog):
    class Resp:
        status_code = 403
    monkeypatch.setattr("requests.get", lambda *a, **k: Resp())
    monkeypatch.setattr(ingest_fundamentals, "_fmp_warned", False)
    assert ingest_fundamentals.fetch_fmp_fundamentals("TCS.NS", "secret-key-123") == []
    assert ingest_fundamentals.fetch_fmp_fundamentals("INFY.NS", "secret-key-123") == []
    warnings = [r for r in caplog.records if "FMP returned HTTP 403" in r.getMessage()]
    assert len(warnings) == 1
    assert "secret-key-123" not in caplog.text
```
- [ ] **Step 2: Run it and confirm it fails**: `.\.venv\Scripts\python -m pytest tests/test_ingest_fundamentals.py -q` → FAIL (no warning logged)
- [ ] **Step 3: Implement the behaviour above**
- [ ] **Step 4: Run it and confirm it passes** → `1 passed`
- [ ] **Step 5: Commit**
```
git add etl/ingest_fundamentals.py tests/test_ingest_fundamentals.py
git commit -m "fix(fundamentals): warn once and fall back to yfinance when FMP rejects the key"
```

---

### Task B3: Google News RSS per ticker

**Files:**
- Modify: `etl/ingest_news.py` (new functions; call them from `run_ingest_news`)
- Create: `tests/test_ingest_news_google.py`

**Interfaces:**
- Consumes: `config.settings.GOOGLE_NEWS_RSS_ENABLED`, `ticker_to_nse_symbol`, and the existing `_stamp_times`.
- Produces:
  - `google_news_url(ticker: str) -> str` returns `"https://news.google.com/rss/search?q=" + quote_plus(f"{symbol} share price when:7d") + "&hl=en-IN&gl=IN&ceid=IN:en"`, where `symbol = ticker_to_nse_symbol(ticker)`.
  - `parse_google_news_rss(xml_bytes: bytes, ticker: str) -> List[dict]`:
    - One dict per `<item>`, with the same keys `fetch_rss_news` produces: `ticker`, `headline`, `source`, `url`, `published_at`, `published_at_ist`, `content`.
    - `ticker` is the queried ticker; `headline` and `content` are the `<title>`; `url` is the `<link>`.
    - `source` is `"GoogleNews:" + <source> text`, or `"GoogleNews"` when there's no `<source>` element.
    - Times come from `<pubDate>` via `_stamp_times`.
    - Malformed XML → `[]` plus one warning.
  - `fetch_google_news(tickers: List[str], pause_s: float = 1.0) -> List[dict]`:
    - Skips tickers starting with `^`.
    - Calls `urlopen(Request(url, headers={"User-Agent": "FinAiMine-Data/1.0"}), timeout=15)`.
    - Sleeps `pause_s` between requests.
    - A failure on one ticker logs a warning and moves on.
  - `run_ingest_news`: right after `fetch_rss_news(names)`, add `if GOOGLE_NEWS_RSS_ENABLED: all_articles.extend(fetch_google_news(names))`.

- [ ] **Step 1: Write the failing tests**
```python
GOOGLE_XML = b"""<?xml version="1.0"?><rss><channel>
<item><title>Reliance shares rise - Mint</title><link>https://news.google.com/a1</link>
<pubDate>Mon, 30 Nov 2026 10:00:00 GMT</pubDate><source url="https://www.livemint.com">Mint</source></item>
<item><title>RIL quarterly preview - ET</title><link>https://news.google.com/a2</link>
<pubDate>Tue, 01 Dec 2026 04:30:00 GMT</pubDate><source url="https://economictimes.indiatimes.com">The Economic Times</source></item>
</channel></rss>"""

def test_parse_google_news_rss_sets_ticker_and_times():
    rows = ingest_news.parse_google_news_rss(GOOGLE_XML, "RELIANCE.NS")
    assert [r["ticker"] for r in rows] == ["RELIANCE.NS", "RELIANCE.NS"]
    assert rows[0]["published_at"].startswith("2026-11-30T10:00:00")
    assert rows[0]["published_at_ist"].startswith("2026-11-30T15:30:00")
    assert rows[0]["source"] == "GoogleNews:Mint"
    assert rows[1]["url"] == "https://news.google.com/a2"

def test_parse_google_news_rss_bad_xml_returns_empty():
    assert ingest_news.parse_google_news_rss(b"<rss><channel><item>", "TCS.NS") == []

def test_google_news_url_encodes_symbol():
    url = ingest_news.google_news_url("M&M.NS")
    assert "q=M%26M+share+price+when%3A7d" in url
    assert url.endswith("&hl=en-IN&gl=IN&ceid=IN:en")

def test_fetch_google_news_skips_index_and_survives_errors(monkeypatch):
    calls = []
    def fake_urlopen(req, timeout):
        calls.append(req.full_url)
        raise OSError("network down")
    monkeypatch.setattr(ingest_news, "urlopen", fake_urlopen)
    assert ingest_news.fetch_google_news(["^NSEI", "TCS.NS"], pause_s=0) == []
    assert len(calls) == 1 and "TCS" in calls[0]
```
- [ ] **Step 2: Run them and confirm they fail**: `.\.venv\Scripts\python -m pytest tests/test_ingest_news_google.py -q` → FAIL (`AttributeError: … parse_google_news_rss`)
- [ ] **Step 3: Implement the interfaces above**
- [ ] **Step 4: Run them and confirm they pass** → `4 passed`. Then do one live run: `.\.venv\Scripts\python -m etl.ingest_news` logs a line with a non-zero Google News article count, and the run still completes.
- [ ] **Step 5: Commit**
```
git add etl/ingest_news.py tests/test_ingest_news_google.py
git commit -m "feat(news): per-ticker Google News RSS (free, no key) with polite rate limit"
```

---

### Task B4: `scripts/check_sources.py` health check

**Files:**
- Create: `scripts/__init__.py` (if missing), `scripts/check_sources.py`, `tests/test_check_sources.py`

**Interfaces:**
- `class SkipCheck(Exception)`: raised by a check that doesn't apply, for example when its key isn't set.
- `@dataclass(frozen=True) class CheckResult: name: str; required: bool; status: str; detail: str`, where `status` is `"OK"`, `"FAIL"` or `"SKIP"`.
- `CHECKS: list[tuple[str, bool, Callable[[], str]]]`: entries are `(name, required, fn)`. On success `fn` returns a short detail string; otherwise it raises (`SkipCheck` means SKIP).
- `run_checks(checks: list[tuple[str, bool, Callable[[], str]]]) -> list[CheckResult]`
- `format_table(results: list[CheckResult]) -> str`: columns `SOURCE` (22 wide), `REQUIRED` (9), `STATUS` (7), `DETAIL`.
- `main() -> int`: reads the module-level `CHECKS` at call time, prints `format_table`, and returns `0` if every required check is `OK`, else `1`. It runs as `python -m scripts.check_sources`.
- `NEWSAPI_KEY` and `FMP_KEY` are imported by name from `config.settings`.

**`CHECKS` contents (exact):**

| Name | Required | Check | Detail on success |
|---|---|---|---|
| `yfinance` | yes | `yf.download("RELIANCE.NS", period="5d", progress=False)` has rows | `RELIANCE.NS 5d: N rows` |
| `nselib bhavcopy` | yes | `etl.ingest_bhavcopy.fetch_bhavcopy_day` for the latest weekday in the past 7 days that returns rows | `DD-MM-YYYY: N rows` |
| `mftool` | yes | `Mftool().get_scheme_quote("120716")` has a `nav` | `120716 NAV <nav>` |
| `Moneycontrol RSS` | no | Parses at least 1 `<item>` from the first `RSS_FEEDS` entry | `N items` |
| `EconomicTimes RSS` | no | Same, for the EconomicTimes entry | `N items` |
| `Google News RSS` | no | `SkipCheck("disabled")` if turned off; else `fetch_google_news(["RELIANCE.NS"], pause_s=0)` returns at least 1 row | `N items` |
| `NewsAPI` | no | `SkipCheck("NEWSAPI_KEY not set")` if empty; else one request returns HTTP 200 | `key set: HTTP 200` |
| `FMP` | no | `SkipCheck("FMP_KEY not set")` if empty; else one request returns HTTP 200 | `key set: HTTP 200` |

- [ ] **Step 1: Write the failing tests**
```python
def test_main_exit_code_depends_on_required_only(monkeypatch):
    def ok():
        return "fine"
    def boom():
        raise RuntimeError("down")
    checks = [("yfinance", True, ok), ("Moneycontrol RSS", False, boom)]
    monkeypatch.setattr(check_sources, "CHECKS", checks)
    assert check_sources.main() == 0
    checks.append(("mftool", True, boom))
    assert check_sources.main() == 1

def test_skip_is_reported():
    def skip():
        raise check_sources.SkipCheck("NEWSAPI_KEY not set")
    res = check_sources.run_checks([("NewsAPI", False, skip)])
    assert (res[0].status, res[0].detail) == ("SKIP", "NEWSAPI_KEY not set")

def test_key_values_never_printed(monkeypatch, capsys):
    monkeypatch.setattr(check_sources, "NEWSAPI_KEY", "sekret-123")
    monkeypatch.setattr("requests.get", lambda *a, **k: type("R", (), {"status_code": 200})())
    newsapi = next(c for c in check_sources.CHECKS if c[0] == "NewsAPI")
    monkeypatch.setattr(check_sources, "CHECKS", [newsapi])
    check_sources.main()
    assert "sekret-123" not in capsys.readouterr().out
```
- [ ] **Step 2: Run them and confirm they fail**: `.\.venv\Scripts\python -m pytest tests/test_check_sources.py -q` → FAIL (`ModuleNotFoundError`)
- [ ] **Step 3: Implement the interfaces above**
- [ ] **Step 4: Run them and confirm they pass** → `3 passed`. Then do a live run: `.\.venv\Scripts\python -m scripts.check_sources` prints the table with yfinance, nselib and mftool `OK`, and NewsAPI and FMP `SKIP`.
- [ ] **Step 5: Commit**
```
git add scripts/ tests/test_check_sources.py
git commit -m "feat(scripts): check_sources health check for every data source"
```

---

## Done when

- `.\.venv\Scripts\python -m pytest -q` passes.
- `python -m scripts.check_sources` shows the required sources `OK`, and the keyed ones `SKIP` when no key is set.
- The `bronze/news` table gets rows with `source` starting with `GoogleNews` after a pipeline run.
- `ALPHA_VANTAGE_KEY` appears nowhere outside `docs/`.
