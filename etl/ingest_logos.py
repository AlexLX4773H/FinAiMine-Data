"""
Silver company logos: one link per tracked stock or ETF, never the image itself.

A logo is only taken from a confirmed source, in order:
1. A Wikidata item carrying the stock's ISIN or NSE symbol, using its logo image (P154).
2. The confirmed English Wikipedia article's lead image, when its file name reads like a logo.
3. Another image used in that confirmed article, when its file name has "logo" and a distinctive word of the
   company's name (or confirmed article title), excluding icons and unrelated files.
4. The icon declared on the company's official website (from Yahoo Finance), or for ETFs its fund house's site:
   apple-touch-icon first, then SVG, then the largest declared size (ignoring icons under 48 px unless nothing
   else exists, and trying /apple-touch-icon.png when none or only small ones are declared). Only plain public
   HTTPS URLs returning HTTP 200 with an image content type and non-empty body are accepted.

A stock without a confirmed logo has a null link, and the dashboard draws its initials. ``logo_url`` on a stock in
universe.json always wins.
"""

import datetime
import ipaddress
import logging
import re
import socket
import time
from collections import defaultdict
from html.parser import HTMLParser
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple
from urllib.parse import quote, unquote, urljoin, urlsplit

import pandas as pd
import requests
import yfinance as yf

from config import settings, store
from config.market_args import require_market
from config.settings import TABLE_PATHS, new_run_id
from config.spark_config import read_delta_table, upsert_delta_table
from etl import run_state
from etl.ingest_news import us_company_name

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

COLUMNS = ("ticker", "logo_url", "logo_source", "source_page", "item_id", "checked_at", "_run_id")
RECHECK_FOUND_DAYS = 30
BATCH = 50  # Wikipedia's and Wikidata's limit for one request
IMAGES_BATCH = 10  # keep prop=images responses small so articles don't crowd each other out
MAX_IMAGE_CONTINUATIONS = 5
PAUSE_S = 1.0
IMAGE_WIDTH = 250  # the smallest standard width Wikimedia keeps ready
MAX_WAIT_S = 120
SITE_TIMEOUT = (8, 12)
MAX_PAGE_BYTES = 512 * 1024
MAX_REDIRECTS = 5
MAX_ICON_CANDIDATES = 4
MAX_LOGO_URL_LEN = 500
MIN_ICON_PX = 48
USER_AGENT = {"User-Agent": "FinAiMine-Data/1.0 (self-hosted stock dashboard; company logo lookup)"}
SPARQL_URL = "https://query.wikidata.org/sparql"
WIKIDATA_API = "https://www.wikidata.org/w/api.php"
WIKIPEDIA_API = "https://en.wikipedia.org/w/api.php"
COMMONS_API = "https://commons.wikimedia.org/w/api.php"
WIKIPEDIA_PAGE = "https://en.wikipedia.org/wiki/"
IMAGE_HOSTS = frozenset({"upload.wikimedia.org", "thumb.wikimedia.org"})
_PLAIN_HTTPS_LINK = re.compile(r"^https://[a-z0-9.-]+/[!-~]*$", re.IGNORECASE)
_REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})
_BLOCKED_HOST_SUFFIXES = (".local", ".localhost", ".internal", ".lan", ".home.arpa")
_IMAGE_EXTS = (".svg", ".png", ".jpg", ".jpeg", ".webp", ".gif")
_LOGO_WORDS = re.compile(r"logo|wordmark|emblem", re.IGNORECASE)
_NOT_A_LOGO = re.compile(r"\b(map|flag|chart|graph|building|office|plant|headquarters)\b", re.IGNORECASE)
_LEGAL_SUFFIX = re.compile(r"[\s,]+(limited|ltd\.?)$", re.IGNORECASE)
_LEADING_THE = re.compile(r"^the\s+", re.IGNORECASE)
_SIZES_PAIR = re.compile(r"(\d+)\s*[xX]\s*(\d+)")
_GENERIC_WORDS = frozenset({
    "the", "and", "for", "of", "in", "on", "to", "by", "co", "com", "inc", "corp", "corporation",
    "company", "companies", "limited", "ltd", "pvt", "private", "public", "plc", "llc", "llp",
    "india", "indian", "bharat", "national", "international", "global", "group", "holdings", "holding",
    "ventures", "venture", "industries", "industry", "industrial", "enterprises", "enterprise",
    "services", "service", "solutions", "solution", "technologies", "technology", "tech",
    "systems", "system", "products", "product", "capital", "financial", "finance", "finserv",
    "investment", "investments", "asset", "management", "fund", "funds", "mutual", "trust",
    "bank", "banks", "banking", "insurance", "life", "general", "power", "energy", "wind",
    "solar", "infra", "infrastructure", "infrastructures", "construction", "constructions",
    "engineering", "motors", "motor", "pharma", "pharmaceuticals", "steel", "cement", "oil",
    "gas", "chemicals", "chemical", "textiles", "foods", "consumer", "retail", "media",
    "network", "networks", "new", "all",
})
_NOT_ARTICLE_LOGO = frozenset({
    "icon", "favicon", "commons", "wikidata", "wikipedia", "wikimedia", "wiki", "edit", "search",
    "arrow", "stub", "ambox", "padlock", "disambig", "flag", "map", "chart", "graph", "building",
    "office", "plant", "headquarters", "award", "seal", "badge", "certification", "iso", "partner",
    "sponsor", "appstore", "playstore", "social", "facebook", "twitter", "linkedin", "youtube",
    "instagram", "telegram", "whatsapp", "button", "banner", "screenshot",
})
_OLD_LOGO_WORDS = frozenset({"old", "former", "previous", "historic", "historical", "deprecated"})

# Prefix marker in official NSE ETF names -> verified fund house website returning HTTP 200 and an image icon.
FUND_HOUSE_SITES: Tuple[Tuple[str, str], ...] = (
    ("GROWWAMC", "https://growwmf.in/"),
    ("NIPPONAMC", "https://mf.nipponindiaim.com/"),
    ("NIPINDETF", "https://mf.nipponindiaim.com/"),
    ("NIP IND ETF", "https://mf.nipponindiaim.com/"),
    ("KOTAKMAMC", "https://www.kotakmf.com/"),
    ("KOTAKMUTUAL", "https://www.kotakmf.com/"),
    ("KOTAKMAHINDR", "https://www.kotakmf.com/"),
    ("KOTAKNIFTYET", "https://www.kotakmf.com/"),
    ("ICICIPRAMC", "https://www.icicipruamc.com/"),
    ("ICICIPRU", "https://www.icicipruamc.com/"),
    ("SBIAMC", "https://www.sbimf.com/"),
    ("SBI-", "https://www.sbimf.com/"),
    ("SBI ", "https://www.sbimf.com/"),
    ("UTIAMC", "https://www.utimf.com/"),
    ("MIRAEAMC", "https://www.miraeassetmf.co.in/"),
    ("MOTILALAMC", "https://www.motilaloswalmf.com/"),
    ("MOTILALOSWAL", "https://www.motilaloswalmf.com/"),
    ("DSPAMC", "https://www.dspim.com/"),
    ("BIRLASLAMC", "https://mutualfund.adityabirlacapital.com/"),
    ("AXISAMC", "https://www.axismf.com/"),
    ("EDELAMC", "https://www.edelweissmf.com/"),
    ("TATAAML", "https://www.tatamutualfund.com/"),
)

_IDENTIFIER_QUERY = """SELECT ?key ?kind ?item ?logo ?page WHERE {
  { VALUES ?key { %(isins)s } ?item wdt:P946 ?key . BIND("isin" AS ?kind) }
  UNION
  { VALUES ?key { %(symbols)s } ?item p:P414 ?listing . ?listing ps:P414 wd:Q638740 ; pq:P249 ?key .
    FILTER NOT EXISTS { ?listing pq:P582 ?ended } BIND("symbol" AS ?kind) }
  OPTIONAL { ?item wdt:P154 ?logo }
  OPTIONAL { ?page schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> }
}"""

_US_CIK_QUERY = """SELECT ?key ?kind ?item ?logo ?page WHERE {
  VALUES ?key { %(ciks)s }
  ?item wdt:P5531 ?key .
  BIND("cik" AS ?kind)
  OPTIONAL { ?item wdt:P154 ?logo }
  OPTIONAL { ?page schema:about ?item ; schema:isPartOf <https://en.wikipedia.org/> }
}"""


class Throttled(RuntimeError):
    """Wikimedia asked for a longer pause than a run should take."""


class UnsafeURL(ValueError):
    """A website or redirect pointed at a non-HTTPS or non-public address."""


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


def _chunks(items: Sequence[str], size: int = BATCH) -> Iterable[Sequence[str]]:
    return (items[i:i + size] for i in range(0, len(items), size))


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


def distinctive_words(name: Optional[str]) -> Set[str]:
    """Tokens of 3+ characters from a company name, excluding legal suffixes and generic business words."""
    tokens = re.split(r"[^a-z0-9]+", (name or "").lower())
    return {t for t in tokens if len(t) >= 3 and t not in _GENERIC_WORDS and not t.isdigit()}


def pick_article_logo(files: Sequence[str], legal_name: str, article_title: str = "") -> Optional[str]:
    """Choose a logo file from an article's image list: must contain 'logo' and a distinctive company word."""
    legal_words = distinctive_words(legal_name)
    title_words = distinctive_words(article_title)
    if not legal_words and not title_words:
        return None
    candidates: List[Tuple[tuple, str]] = []
    for raw in files:
        name = raw.removeprefix("File:") if raw.startswith("File:") else raw
        lower = name.lower()
        if not lower.endswith(_IMAGE_EXTS):
            continue
        stem = name.rsplit(".", 1)[0]
        tokens = [t for t in re.split(r"[^a-z0-9]+", stem.lower()) if t]
        token_set = set(tokens)
        if "logo" not in token_set or token_set & _NOT_ARTICLE_LOGO:
            continue
        legal_hits = len(token_set & legal_words)
        title_hits = len(token_set & title_words)
        if not legal_hits and not title_hits:
            continue
        is_svg = lower.endswith(".svg")
        is_old = bool(token_set & _OLD_LOGO_WORDS)
        score = (
            0 if legal_hits else 1,
            0 if not is_old else 1,
            0 if is_svg else 1,
            -max(legal_hits, title_hits),
            len(tokens),
            lower,
        )
        candidates.append((score, name))
    if not candidates:
        return None
    candidates.sort(key=lambda pair: pair[0])
    return candidates[0][1]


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


def wikipedia_article_images(titles: Sequence[str]) -> Dict[str, List[str]]:
    """article title -> list of image File: titles used in that article."""
    out: Dict[str, List[str]] = {}
    for batch in _chunks(list(dict.fromkeys(titles)), size=IMAGES_BATCH):
        collected: Dict[str, List[str]] = defaultdict(list)
        cont: Dict[str, object] = {}
        for _ in range(MAX_IMAGE_CONTINUATIONS):
            params: Dict[str, object] = {
                "action": "query", "titles": "|".join(batch), "redirects": 1, "prop": "images", "imlimit": 500,
            }
            params.update(cont)
            data = _get_json(WIKIPEDIA_API, params)
            for page in data.get("query", {}).get("pages", {}).values():
                if "missing" in page:
                    continue
                title = page.get("title", "")
                for img in page.get("images", []):
                    img_title = img.get("title")
                    if isinstance(img_title, str):
                        collected[title].append(img_title)
            nxt = data.get("continue") or {}
            if "imcontinue" not in nxt:
                break
            cont = {"imcontinue": nxt["imcontinue"]}
        out.update(collected)
    return out


def _image_info_links(api_url: str, files: Sequence[str]) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for batch in _chunks(list(dict.fromkeys(files))):
        query = _get_json(api_url, {
            "action": "query", "titles": "|".join(f"File:{name}" for name in batch), "prop": "imageinfo",
            "iiprop": "url", "iiurlwidth": IMAGE_WIDTH})["query"]
        renamed = {r["from"]: r["to"] for r in query.get("normalized", [])}
        info = {p["title"]: (p.get("imageinfo") or [{}])[0] for p in query.get("pages", {}).values()}
        for name in batch:
            entry = info.get(renamed.get(f"File:{name}", f"File:{name}"), {})
            link = image_link(entry.get("thumburl") or entry.get("url"))
            if link:
                out[name] = link
    return out


def commons_images(files: Sequence[str]) -> Dict[str, str]:
    """Commons file name -> the direct link of its small picture.

    The file's page address would work too, but it redirects twice, for every logo in every visitor's browser.
    """
    return _image_info_links(COMMONS_API, files)


def wikipedia_images(files: Sequence[str]) -> Dict[str, str]:
    """Wikipedia or Commons file name -> the direct link of its small picture (handles local fair-use files)."""
    return _image_info_links(WIKIPEDIA_API, files)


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


def fund_house_site(name: Optional[str]) -> Optional[str]:
    """Official fund house website for an NSE ETF whose legal name starts with a known house marker."""
    upper = (name or "").strip().upper()
    for marker, site in FUND_HOUSE_SITES:
        if upper.startswith(marker):
            return site
    return None


def _is_global_ip(raw_ip: str) -> bool:
    ip = ipaddress.ip_address(raw_ip)
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return bool(ip.is_global)


def is_safe_public_https(url: Optional[str]) -> bool:
    """True only for https:// URLs on public hostnames (no IP literals, localhost, private hosts or ports)."""
    if not url or not isinstance(url, str):
        return False
    parts = urlsplit(url)
    if parts.scheme != "https" or parts.username or parts.password or parts.port is not None:
        return False
    host = (parts.hostname or "").lower().rstrip(".")
    if not host or host == "localhost" or host.endswith(_BLOCKED_HOST_SUFFIXES):
        return False
    try:
        ipaddress.ip_address(host)
        return False
    except ValueError:
        pass
    try:
        infos = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    except OSError:
        return False
    if not infos:
        return False
    try:
        return all(_is_global_ip(info[4][0]) for info in infos)
    except ValueError:
        return False


def _safe_get_stream(url: str) -> Tuple[requests.Response, str]:
    """GET a public HTTPS URL with manual redirect validation and streaming."""
    current = url
    for _ in range(MAX_REDIRECTS + 1):
        if not is_safe_public_https(current):
            raise UnsafeURL(f"refused non-public or non-HTTPS address: {current}")
        resp = requests.get(current, headers=USER_AGENT, timeout=SITE_TIMEOUT, allow_redirects=False, stream=True)
        if resp.status_code in _REDIRECT_CODES:
            location = resp.headers.get("Location")
            resp.close()
            if not location:
                raise ValueError("redirect without Location header")
            current = urljoin(current, location)
            continue
        return resp, current
    raise ValueError("too many redirects")


def _max_declared_size(sizes: str) -> Optional[int]:
    best = None
    for w, h in _SIZES_PAIR.findall(sizes or ""):
        side = min(int(w), int(h))
        best = side if best is None else max(best, side)
    return best


class _IconLinkParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.links: List[Tuple[Set[str], str, str, str]] = []

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        if tag.lower() != "link":
            return
        data = {k.lower(): (v or "") for k, v in attrs}
        rel = set(data.get("rel", "").lower().split())
        href = data.get("href", "").strip()
        if not href or href.lower().startswith("data:") or href.startswith("#"):
            return
        if "apple-touch-icon" in rel or "apple-touch-icon-precomposed" in rel or "icon" in rel:
            self.links.append((rel, href, data.get("type", "").strip().lower(), data.get("sizes", "")))


def choose_icon_candidates(html: str, page_url: str) -> List[str]:
    """Ordered icon URLs from a page: apple-touch-icon, SVG, then largest size (>= 48 px first).

    Tries /apple-touch-icon.png when no icons are declared or only ones known to be under 48 px.
    """
    parser = _IconLinkParser()
    parser.feed(html)
    normal: List[Tuple[tuple, str]] = []
    small: List[Tuple[tuple, str]] = []
    for rel, href, media_type, sizes in parser.links:
        abs_url = urljoin(page_url, href)
        parts = urlsplit(abs_url)
        if parts.scheme != "https":
            continue
        is_apple = "apple-touch-icon" in rel or "apple-touch-icon-precomposed" in rel
        is_svg = media_type == "image/svg+xml" or parts.path.lower().endswith(".svg")
        size = _max_declared_size(sizes)
        if not is_svg and size is not None and size < MIN_ICON_PX:
            small.append((-size, abs_url))
        else:
            tier = 0 if is_apple else (1 if is_svg else 2)
            normal.append(((tier, -(size or 0)), abs_url))
    normal.sort(key=lambda item: item[0])
    small.sort(key=lambda item: item[0])
    ordered = [url for _, url in normal]
    if not normal:
        parts = urlsplit(page_url)
        fallback = f"{parts.scheme}://{parts.netloc}/apple-touch-icon.png"
        ordered.append(fallback)
    ordered.extend(url for _, url in small)
    return list(dict.fromkeys(ordered))


def _is_valid_image_link(url: str) -> bool:
    return len(url) <= MAX_LOGO_URL_LEN and bool(_PLAIN_HTTPS_LINK.match(url))


def _fetch_icon_url(candidate: str) -> Optional[str]:
    resp, final_url = _safe_get_stream(candidate)
    try:
        if resp.status_code != 200 or not _is_valid_image_link(final_url):
            return None
        content_type = (resp.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if not content_type.startswith("image/"):
            return None
        for chunk in resp.iter_content(4096):
            if chunk:
                return final_url
        return None
    finally:
        resp.close()


def website_icon(site_url: str) -> Optional[Tuple[str, str]]:
    """Return (icon_url, final_page_url) for a public HTTPS website, or None on any failure."""
    try:
        resp, page_url = _safe_get_stream(site_url)
        try:
            if resp.status_code != 200:
                return None
            chunks = bytearray()
            for chunk in resp.iter_content(16384):
                chunks.extend(chunk)
                if len(chunks) >= MAX_PAGE_BYTES:
                    break
            html = bytes(chunks[:MAX_PAGE_BYTES]).decode("utf-8", errors="replace")
        finally:
            resp.close()
        for candidate in choose_icon_candidates(html, page_url)[:MAX_ICON_CANDIDATES]:
            try:
                found = _fetch_icon_url(candidate)
            except (requests.RequestException, ValueError, OSError):
                continue
            if found:
                return found, page_url
        return None
    except (requests.RequestException, ValueError, OSError) as e:
        logger.info("Website icon lookup failed for %s (%s).", urlsplit(site_url).hostname, type(e).__name__)
        return None


def _pick_us_logo(logos: Sequence[str]) -> Optional[str]:
    """Prefer a logo whose file name does not contain 'white' (white logos disappear on a white page)."""
    if not logos:
        return None
    for name in logos:
        if "white" not in name.lower():
            return name
    return logos[0]


def companies_by_cik(ciks: Mapping[str, str]) -> Dict[str, dict]:
    """ticker -> {item, logo, title} for US stocks Wikidata knows uniquely by 10-digit SEC CIK (P5531)."""
    normalized = {t: str(c).strip().zfill(10) for t, c in ciks.items() if c and str(c).strip().isdigit()}
    if not normalized:
        return {}
    found: Dict[str, Dict[str, dict]] = defaultdict(dict)
    for batch in _chunks(list(dict.fromkeys(normalized.values()))):
        query = _US_CIK_QUERY % {"ciks": _values(batch)}
        for row in _get_json(SPARQL_URL, {"query": query})["results"]["bindings"]:
            cell = {name: value["value"] for name, value in row.items()}
            item = cell["item"].rsplit("/", 1)[-1]
            company = found[cell["key"]].setdefault(item, {"item": item, "logos": [], "title": None})
            if "logo" in cell:
                logo_name = unquote(cell["logo"].rsplit("/", 1)[-1])
                if logo_name not in company["logos"]:
                    company["logos"].append(logo_name)
            if "page" in cell:
                company["title"] = _title(cell["page"])
    out: Dict[str, dict] = {}
    for ticker, cik in normalized.items():
        matches = found.get(cik, {})
        if len(matches) == 1:
            entry = next(iter(matches.values()))
            out[ticker] = {
                "item": entry["item"],
                "logo": _pick_us_logo(entry["logos"]),
                "title": entry["title"],
            }
    return out


def _name_candidates(name: str) -> List[str]:
    stripped = _LEGAL_SUFFIX.sub("", name).strip()
    variants = []
    if settings.MARKET == "US":
        short = us_company_name(name)
        if short:
            variants.append(short)
    variants.extend([name, stripped, _LEADING_THE.sub("", name).strip(), _LEADING_THE.sub("", stripped).strip()])
    return [v for v in dict.fromkeys(variants) if v]


def companies_by_name(names: Mapping[str, str], website_for=None) -> Dict[str, dict]:
    """ticker -> {item, title} for stocks whose legal name is a Wikipedia article with the same official website."""
    get_site = website_for or yahoo_website
    asked = {ticker: _name_candidates(name) for ticker, name in names.items() if name}
    pages = wikipedia_pages([title for titles in asked.values() for title in titles])
    hits = {ticker: [pages[t] for t in titles if pages.get(t, {}).get("item")] for ticker, titles in asked.items()}
    if settings.MARKET != "US":
        hits = {ticker: found[:1] for ticker, found in hits.items()}
    # A US short name can be something else first (Apple, the fruit), so every article is checked against the website.
    hits = {ticker: found for ticker, found in hits.items() if found}
    if not hits:
        return {}
    hosts = official_hosts(list(dict.fromkeys(page["item"] for found in hits.values() for page in found)))
    out: Dict[str, dict] = {}
    for ticker, found in hits.items():
        site = host_of(get_site(ticker))
        page = next((p for p in found if site in hosts.get(p["item"], set())), None)
        if page is not None:
            out[ticker] = {"item": page["item"], "logo": None, "title": page["title"]}
    return out


def find_logos(stocks: Mapping[str, dict]) -> Dict[str, dict]:
    """ticker -> logo row fields. ``stocks`` maps a ticker to its identifiers and legal ``name``."""
    is_us = settings.MARKET == "US"
    yahoo_cache: Dict[str, Optional[str]] = {}

    def get_yahoo_site(ticker: str) -> Optional[str]:
        if ticker not in yahoo_cache:
            yahoo_cache[ticker] = yahoo_website(ticker)
        return yahoo_cache[ticker]

    if is_us:
        companies = companies_by_cik({t: s["cik"] for t, s in stocks.items() if s.get("cik")})
    else:
        companies = companies_by_identifier(
            {t: s["isin"] for t, s in stocks.items() if s.get("isin")},
            {t: s["symbol"] for t, s in stocks.items() if s.get("symbol")})
    companies.update(companies_by_name(
        {t: s.get("name", "") for t, s in stocks.items() if t not in companies},
        website_for=get_yahoo_site))
    pages = wikipedia_pages([c["title"] for c in companies.values() if c["title"] and not c["logo"]])
    images = commons_images([c["logo"] for c in companies.values() if c["logo"]])

    out: Dict[str, dict] = {}
    need_article_scan: Dict[str, str] = {}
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
            elif page.get("title"):
                need_article_scan[ticker] = page["title"]
        out[ticker] = row

    if need_article_scan:
        article_images = wikipedia_article_images(list(need_article_scan.values()))
        picked = {
            ticker: pick_article_logo(article_images.get(title, ()), stocks[ticker].get("name", ""), title)
            for ticker, title in need_article_scan.items()
        }
        picked = {ticker: name for ticker, name in picked.items() if name}
        resolved = wikipedia_images(list(picked.values())) if picked else {}
        for ticker, file_name in picked.items():
            link = resolved.get(file_name)
            if link:
                title = need_article_scan[ticker]
                out[ticker].update(logo_url=link, logo_source="wikipedia",
                                   source_page=WIKIPEDIA_PAGE + quote(title.replace(" ", "_")))

    site_cache: Dict[str, Optional[Tuple[str, str]]] = {}
    for ticker, info in stocks.items():
        if out[ticker]["logo_url"]:
            continue
        site = get_yahoo_site(ticker) if is_us else (fund_house_site(info.get("name")) or get_yahoo_site(ticker))
        if not site:
            continue
        key = site.strip()
        if key not in site_cache:
            site_cache[key] = website_icon(key)
        result = site_cache[key]
        if result:
            icon_url, source_page = result
            out[ticker].update(logo_url=icon_url, logo_source="website", source_page=source_page)
    return out


def _due(tickers: Sequence[str], previous: pd.DataFrame, now: datetime.datetime) -> List[str]:
    """New tickers, those without a logo, config ones, and found ones whose last look is older than 30 days."""
    known = {} if previous.empty else {r["ticker"]: r for r in previous.to_dict("records")}
    due = []
    for ticker in tickers:
        row = known.get(ticker)
        checked = pd.to_datetime(row["checked_at"], errors="coerce", utc=True) if row else pd.NaT
        has_logo = bool(row and isinstance(row["logo_url"], str) and row["logo_url"])
        if (pd.isna(checked) or row["logo_source"] == "config" or not has_logo
                or now - checked > datetime.timedelta(days=RECHECK_FOUND_DAYS)):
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


def _identities_us(
    tickers: Sequence[str],
    stocks_by_ticker: Mapping[str, object],
    instruments: pd.DataFrame,
) -> Dict[str, dict]:
    instr_names: Dict[str, str] = {}
    if not instruments.empty and "symbol" in instruments.columns and "name" in instruments.columns:
        for row in instruments.to_dict("records"):
            sym = str(row.get("symbol") or "").upper()
            nm = row.get("name")
            if sym and nm and sym not in instr_names:
                instr_names[sym] = str(nm)
    out = {}
    for ticker in tickers:
        entry = stocks_by_ticker.get(ticker)
        cik = getattr(entry, "cik", None)
        name = getattr(entry, "name", None) or instr_names.get(ticker.upper()) or ""
        out[ticker] = {
            "cik": str(cik).strip().zfill(10) if cik else None,
            "symbol": ticker,
            "isin": None,
            "name": name,
        }
    return out


def run_ingest_logos(run_id: Optional[str] = None, tickers: Optional[Sequence[str]] = None) -> pd.DataFrame:
    """Look up missing and old logos of the tracked stocks, or only of those also in ``tickers``."""
    if not store.load("ingestion").sources.logos.enabled:
        logger.info("Company logos are switched off in ingestion.json; skipping.")
        return pd.DataFrame()
    rid = run_id or new_run_id()
    with run_state.recording("logos", rid) as rec:
        stocks = [s for s in store.load("universe").stocks if s.enabled and (tickers is None or s.ticker in tickers)]
        given = {s.ticker: s.logo_url for s in stocks if s.logo_url}
        previous = read_delta_table(TABLE_PATHS["silver_company_logos"])
        now = datetime.datetime.now(datetime.timezone.utc)
        due = _due([s.ticker for s in stocks if s.ticker not in given], previous, now)
        rows = {t: {"logo_url": url, "logo_source": "config", "source_page": None, "item_id": None}
                for t, url in given.items()}
        if due:
            try:
                instruments = read_delta_table(TABLE_PATHS["bronze_instruments"])
                if settings.MARKET == "US":
                    identities = _identities_us(due, {s.ticker: s for s in stocks}, instruments)
                else:
                    identities = _identities(due, instruments)
                rows.update(find_logos(identities))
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
    require_market()
    run_ingest_logos()
