"""
Silver company logos: one link per tracked stock, never the image itself.

A logo is only taken from a page that is confirmed to be the company: a Wikidata item carrying the stock's ISIN or
NSE symbol, or an English Wikipedia article with the company's legal name whose official website is the one Yahoo
lists. The logo is Wikidata's logo image, else the article's lead image when its file name says it is a logo (some
lead images are photos of offices). A stock without a confirmed logo has a null link, and the dashboard draws its
initials. ``logo_url`` on a stock in universe.json always wins.
"""

import datetime
import logging
import re
import time
from collections import defaultdict
from typing import Dict, Iterable, List, Mapping, Optional, Sequence
from urllib.parse import quote, unquote, urlsplit

import pandas as pd
import requests
import yfinance as yf

from config import store
from config.settings import TABLE_PATHS, new_run_id
from config.spark_config import read_delta_table, upsert_delta_table
from etl import run_state

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

COLUMNS = ("ticker", "logo_url", "logo_source", "source_page", "item_id", "checked_at", "_run_id")
RECHECK_FOUND_DAYS = 30
RECHECK_MISSING_DAYS = 7
BATCH = 50  # Wikipedia's and Wikidata's limit for one request
PAUSE_S = 1.0
IMAGE_WIDTH = 250  # the smallest standard width Wikimedia keeps ready
MAX_WAIT_S = 120
USER_AGENT = {"User-Agent": "FinAiMine-Data/1.0 (self-hosted stock dashboard; company logo lookup)"}
SPARQL_URL = "https://query.wikidata.org/sparql"
WIKIDATA_API = "https://www.wikidata.org/w/api.php"
WIKIPEDIA_API = "https://en.wikipedia.org/w/api.php"
COMMONS_API = "https://commons.wikimedia.org/w/api.php"
WIKIPEDIA_PAGE = "https://en.wikipedia.org/wiki/"
IMAGE_HOSTS = frozenset({"upload.wikimedia.org", "thumb.wikimedia.org"})
_LOGO_WORDS = re.compile(r"logo|wordmark|emblem", re.IGNORECASE)
_NOT_A_LOGO = re.compile(r"\b(map|flag|chart|graph|building|office|plant|headquarters)\b", re.IGNORECASE)
_LEGAL_SUFFIX = re.compile(r"[\s,]+(limited|ltd\.?)$", re.IGNORECASE)

_IDENTIFIER_QUERY = """SELECT ?key ?kind ?item ?logo ?page WHERE {
  { VALUES ?key { %(isins)s } ?item wdt:P946 ?key . BIND("isin" AS ?kind) }
  UNION
  { VALUES ?key { %(symbols)s } ?item p:P414 ?listing . ?listing ps:P414 wd:Q638740 ; pq:P249 ?key .
    FILTER NOT EXISTS { ?listing pq:P582 ?ended } BIND("symbol" AS ?kind) }
  OPTIONAL { ?item wdt:P154 ?logo }
  OPTIONAL { ?page schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> }
}"""


class Throttled(RuntimeError):
    """Wikimedia asked for a longer pause than a run should take."""


def _get_json(url: str, params: Mapping[str, object]) -> dict:
    """One polite GET: a pause before it, and one retry after the wait a 429 or 503 asks for."""
    for attempt in (1, 2):
        time.sleep(PAUSE_S)
        resp = requests.get(url, params=dict(params, format="json"), headers=USER_AGENT, timeout=(10, 60))
        if resp.status_code not in (429, 503):
            resp.raise_for_status()
            return resp.json()
        asked = resp.headers.get("Retry-After", "")
        wait = int(asked) if asked.isdigit() else 60
        if attempt == 2 or wait > MAX_WAIT_S:
            raise Throttled(f"{urlsplit(url).hostname} asked for a pause (HTTP {resp.status_code})")
        logger.info("%s asked for a pause; waiting %d s.", urlsplit(url).hostname, max(wait, 5))
        time.sleep(max(wait, 5))
    raise AssertionError("unreachable")


def _chunks(items: Sequence[str]) -> Iterable[Sequence[str]]:
    return (items[i:i + BATCH] for i in range(0, len(items), BATCH))


def is_logo_file(name: Optional[str]) -> bool:
    """Whether a lead image's file name reads like a logo. A drawing (.svg) counts unless it names something else."""
    text = (name or "").replace("_", " ")
    if _LOGO_WORDS.search(text):
        return True
    return text.lower().endswith(".svg") and not _NOT_A_LOGO.search(text)


def image_link(url: Optional[str]) -> Optional[str]:
    """A Wikimedia thumbnail link without its tracking query, or None for any other address."""
    parts = urlsplit(url or "")
    if parts.scheme != "https" or parts.netloc not in IMAGE_HOSTS:
        return None
    return f"https://{parts.netloc}{parts.path}"


def host_of(url: Optional[str]) -> str:
    host = (urlsplit(url or "").hostname or "").lower().rstrip(".")
    return host.removeprefix("www.")


def _values(keys: Iterable[str]) -> str:
    return " ".join('"%s"' % key for key in keys if re.fullmatch(r"[A-Z0-9&.\-]+", key))


def _title(page_url: str) -> str:
    return unquote(page_url.rsplit("/wiki/", 1)[-1]).replace("_", " ")


def companies_by_identifier(isins: Mapping[str, str], symbols: Mapping[str, str]) -> Dict[str, dict]:
    """ticker -> {item, logo, title} for the stocks Wikidata knows by ISIN or NSE symbol (both given by ticker).

    An ISIN names one company. A symbol can sit on several items (a parent and its subsidiary), so it only counts
    when it leads to exactly one.
    """
    if not isins and not symbols:
        return {}
    query = _IDENTIFIER_QUERY % {"isins": _values(isins.values()), "symbols": _values(symbols.values())}
    found: Dict[tuple, Dict[str, dict]] = defaultdict(dict)
    for row in _get_json(SPARQL_URL, {"query": query})["results"]["bindings"]:
        cell = {name: value["value"] for name, value in row.items()}
        item = cell["item"].rsplit("/", 1)[-1]
        company = found[(cell["kind"], cell["key"])].setdefault(item, {"item": item, "logo": None, "title": None})
        if "logo" in cell and company["logo"] is None:
            company["logo"] = unquote(cell["logo"].rsplit("/", 1)[-1])
        if "page" in cell:
            company["title"] = _title(cell["page"])
    out = {}
    for ticker in {*isins, *symbols}:
        for key in (("isin", isins.get(ticker)), ("symbol", symbols.get(ticker))):
            matches = found.get(key, {})
            if len(matches) == 1:
                out[ticker] = next(iter(matches.values()))
                break
    return out


def wikipedia_pages(titles: Sequence[str]) -> Dict[str, dict]:
    """asked title -> {title, item, file, image}; redirects are followed, disambiguation pages left out."""
    out: Dict[str, dict] = {}
    for batch in _chunks(list(dict.fromkeys(titles))):
        query = _get_json(WIKIPEDIA_API, {
            "action": "query", "titles": "|".join(batch), "redirects": 1, "prop": "pageimages|pageprops",
            "piprop": "name|thumbnail", "pithumbsize": IMAGE_WIDTH, "pilicense": "any", "pilimit": BATCH})["query"]
        renamed = {r["from"]: r["to"] for part in ("normalized", "redirects") for r in query.get(part, [])}
        pages = {p["title"]: p for p in query.get("pages", {}).values() if "missing" not in p}
        for asked in batch:
            title = asked
            for _ in range(4):  # normalised, then redirected
                title = renamed.get(title, title)
            page = pages.get(title)
            if page is None or "disambiguation" in page.get("pageprops", {}):
                continue
            out[asked] = {"title": title, "item": page.get("pageprops", {}).get("wikibase_item"),
                          "file": page.get("pageimage"), "image": (page.get("thumbnail") or {}).get("source")}
    return out


def commons_images(files: Sequence[str]) -> Dict[str, str]:
    """Commons file name -> the direct link of its small picture.

    The file's page address would work too, but it redirects twice, for every logo in every visitor's browser.
    """
    out: Dict[str, str] = {}
    for batch in _chunks(list(dict.fromkeys(files))):
        query = _get_json(COMMONS_API, {
            "action": "query", "titles": "|".join(f"File:{name}" for name in batch), "prop": "imageinfo",
            "iiprop": "url", "iiurlwidth": IMAGE_WIDTH})["query"]
        renamed = {r["from"]: r["to"] for r in query.get("normalized", [])}
        info = {p["title"]: (p.get("imageinfo") or [{}])[0] for p in query.get("pages", {}).values()}
        for name in batch:
            link = image_link(info.get(renamed.get(f"File:{name}", f"File:{name}"), {}).get("thumburl"))
            if link:
                out[name] = link
    return out


def official_hosts(items: Sequence[str]) -> Dict[str, set]:
    """Wikidata item -> the hosts of its official websites."""
    out: Dict[str, set] = {}
    for batch in _chunks(list(dict.fromkeys(items))):
        entities = _get_json(WIKIDATA_API, {"action": "wbgetentities", "ids": "|".join(batch),
                                            "props": "claims"}).get("entities", {})
        for item, entity in entities.items():
            sites = [c["mainsnak"].get("datavalue", {}).get("value") for c in entity.get("claims", {}).get("P856", [])]
            out[item] = {host_of(site) for site in sites if isinstance(site, str)} - {""}
    return out


def yahoo_website(ticker: str) -> Optional[str]:
    try:
        return (yf.Ticker(ticker).info or {}).get("website")
    except Exception as e:  # yfinance raises many types; a missing website only means no name match
        logger.info("No website for %s (%s).", ticker, type(e).__name__)
        return None


def companies_by_name(names: Mapping[str, str]) -> Dict[str, dict]:
    """ticker -> {item, title} for stocks whose legal name is a Wikipedia article with the same official website."""
    asked = {ticker: [name, _LEGAL_SUFFIX.sub("", name)] for ticker, name in names.items() if name}
    pages = wikipedia_pages([title for titles in asked.values() for title in titles])
    hits = {ticker: next((pages[t] for t in titles if pages.get(t, {}).get("item")), None)
            for ticker, titles in asked.items()}
    hits = {ticker: page for ticker, page in hits.items() if page}
    if not hits:
        return {}
    hosts = official_hosts([page["item"] for page in hits.values()])
    return {ticker: {"item": page["item"], "logo": None, "title": page["title"]} for ticker, page in hits.items()
            if host_of(yahoo_website(ticker)) in hosts.get(page["item"], set())}


def find_logos(stocks: Mapping[str, dict]) -> Dict[str, dict]:
    """ticker -> logo row fields. ``stocks`` maps a ticker to its ``isin``, ``symbol`` and legal ``name``."""
    companies = companies_by_identifier(
        {t: s["isin"] for t, s in stocks.items() if s["isin"]},
        {t: s["symbol"] for t, s in stocks.items() if s["symbol"]})
    companies.update(companies_by_name({t: s["name"] for t, s in stocks.items() if t not in companies}))
    pages = wikipedia_pages([c["title"] for c in companies.values() if c["title"] and not c["logo"]])
    images = commons_images([c["logo"] for c in companies.values() if c["logo"]])
    out = {}
    for ticker in stocks:
        company = companies.get(ticker)
        row = {"logo_url": None, "logo_source": None, "source_page": None, "item_id": company and company["item"]}
        if company and company["logo"]:
            if company["logo"] in images:
                row.update(logo_url=images[company["logo"]], logo_source="wikidata",
                           source_page=f"https://www.wikidata.org/wiki/{company['item']}")
        elif company and company["title"]:
            page = pages.get(company["title"], {})
            link = image_link(page.get("image")) if is_logo_file(page.get("file")) else None
            if link:
                row.update(logo_url=link, logo_source="wikipedia",
                           source_page=WIKIPEDIA_PAGE + quote(page["title"].replace(" ", "_")))
        out[ticker] = row
    return out


def _due(tickers: Sequence[str], previous: pd.DataFrame, now: datetime.datetime) -> List[str]:
    """New tickers, and those whose last look is old: a month with a logo, a week without."""
    known = {} if previous.empty else {r["ticker"]: r for r in previous.to_dict("records")}
    due = []
    for ticker in tickers:
        row = known.get(ticker)
        checked = pd.to_datetime(row["checked_at"], errors="coerce", utc=True) if row else pd.NaT
        days = RECHECK_FOUND_DAYS if row and isinstance(row["logo_url"], str) else RECHECK_MISSING_DAYS
        if pd.isna(checked) or row["logo_source"] == "config" or now - checked > datetime.timedelta(days=days):
            due.append(ticker)
    return due


def _identities(tickers: Sequence[str], instruments: pd.DataFrame) -> Dict[str, dict]:
    """ISIN, NSE symbol and legal name per ticker, from the official instrument lists."""
    nse, bse = {}, {}
    if not instruments.empty:
        for row in instruments.to_dict("records"):
            if row["source"] == "bse":
                bse[row["symbol"]] = row
            elif str(row["source"]).startswith("nse_"):
                nse[row["symbol"]] = row
    out = {}
    for ticker in tickers:
        symbol, _, exchange = ticker.rpartition(".")
        row = (nse if exchange == "NS" else bse).get(symbol, {})
        out[ticker] = {"isin": row.get("isin"), "symbol": symbol if exchange == "NS" else None,
                       "name": row.get("name") or ""}
    return out


def run_ingest_logos(run_id: Optional[str] = None) -> pd.DataFrame:
    if not store.load("ingestion").sources.logos.enabled:
        logger.info("Company logos are switched off in ingestion.json; skipping.")
        return pd.DataFrame()
    rid = run_id or new_run_id()
    with run_state.recording("logos", rid) as rec:
        stocks = [s for s in store.load("universe").stocks if s.enabled]
        given = {s.ticker: s.logo_url for s in stocks if s.logo_url}
        previous = read_delta_table(TABLE_PATHS["silver_company_logos"])
        now = datetime.datetime.now(datetime.timezone.utc)
        due = _due([s.ticker for s in stocks if s.ticker not in given], previous, now)
        rows = {t: {"logo_url": url, "logo_source": "config", "source_page": None, "item_id": None}
                for t, url in given.items()}
        if due:
            try:
                rows.update(find_logos(_identities(due, read_delta_table(TABLE_PATHS["bronze_instruments"]))))
            except (requests.RequestException, Throttled, ValueError, KeyError) as e:
                # Links already stored stay as they are, and the same stocks are due again on the next run.
                logger.warning("Logo lookup failed (%s: %s); keeping the links already stored.",
                               type(e).__name__, str(e)[:160])
                rec.no_data = sorted(due)
        rec.rows = len(rows)
        if not rows:
            logger.info("Company logos: nothing to look up.")
            return pd.DataFrame()
        df = pd.DataFrame([{"ticker": t, **row, "checked_at": now.isoformat(), "_run_id": rid}
                           for t, row in rows.items()]).reindex(columns=COLUMNS)
        upsert_delta_table(df, TABLE_PATHS["silver_company_logos"], key_cols=["ticker"])
        logger.info("Company logos: looked up %d stocks, %d have a logo.", len(df), int(df["logo_url"].notna().sum()))
    return df


if __name__ == "__main__":
    run_ingest_logos()
