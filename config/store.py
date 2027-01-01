"""
The config store (NEW_PLAN_06): JSON files under CONFIG_STORE_PATH (/data/config in Docker).

People edit the config files (universe, ingestion, scoring), through the Config page, the API or by hand.
Only job processes write the run-state files (state/<source>.json); they run under the writer lock, so state
writes never race. Every write is atomic (temp file + fsync + os.replace). A config save must name the ETag
(sha256 of the bytes) it was based on, and the version it replaces is kept in .history/ (newest 20).
"""

import hashlib
import json
import logging
import os
import re
import secrets
import threading
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Annotated, Dict, List, Literal, Mapping, Optional, Tuple

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from config import settings
from config.markets import Market, US

logger = logging.getLogger(__name__)

CONFIG_NAMES = ("universe", "ingestion", "scoring")
HISTORY_KEEP = 20
MAX_STOCKS = 1000
MAX_BYTES = 512 * 1024
SCHEMA_VERSION = 1
DEFAULTS_DIR = Path(__file__).resolve().parent / "defaults"

# .env settings that the config files replaced: used once, to seed a missing file; ignored (with a warning) after.
LEGACY_ENV = {"TRACKED_TICKERS": "universe", "TRACKED_MF_SCHEMES": "universe", "GOOGLE_NEWS_RSS_ENABLED": "ingestion"}

_TICKER_RE = re.compile(r"^[A-Z0-9&^.\-]{1,20}$")
_SCHEME_RE = re.compile(r"^\d{3,8}$")
_HTTPS_RE = re.compile(r"^https://[a-z0-9.-]+/[!-~]*$", re.IGNORECASE)
_FACTOR_RE = re.compile(r"^[a-z][a-z0-9_]{0,39}$")
_STAMP_FORMAT = "%Y%m%dT%H%M%S%fZ"
_VERSION_RE = re.compile(r"^(universe|ingestion|scoring)\.(\d{8}T\d{12}Z)\.([a-z0-9._-]{1,40})\.json$")
_SAVE_LOCK = threading.Lock()  # one ETag check + write at a time inside this process
# (legacy env var, store folder) pairs already reported, or just used for seeding: warn once per process.
_LEGACY_NOTED: set = set()


class ConfigError(ValueError):
    """A config or state file that doesn't parse or doesn't pass its checks. errors: [{loc, msg}]."""

    def __init__(self, message: str, name: str, errors: List[Dict[str, str]]):
        super().__init__(message)
        self.name = name
        self.errors = errors


class StaleError(Exception):
    """The file changed since the version the save was based on."""


# ------------------------------------------------------------------ models
class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _Versioned(_Strict):
    schema_version: int

    @field_validator("schema_version")
    @classmethod
    def _known_version(cls, v: int) -> int:
        if v > SCHEMA_VERSION:
            raise ValueError(f"made by a newer FinAiMine (schema_version {v}; this one reads {SCHEMA_VERSION})")
        if v < 1:
            raise ValueError("must be 1")
        return v


def _clean_ticker(v):
    return v.strip().upper() if isinstance(v, str) else v


class _Entry(_Strict):
    enabled: bool = True
    name: Optional[str] = Field(default=None, max_length=80)


class Stock(_Entry):
    ticker: str
    logo_url: Optional[str] = Field(default=None, max_length=500)  # wins over the logo the job finds

    _clean = field_validator("ticker", mode="before")(_clean_ticker)

    @field_validator("ticker")
    @classmethod
    def _check(cls, v: str) -> str:
        if not _TICKER_RE.match(v):
            raise ValueError("a ticker is 1–20 of A–Z, 0–9, & ^ . -")
        if v.startswith("^"):
            raise ValueError("tickers starting with ^ are indices: put them under indices")
        return v

    @field_validator("logo_url")
    @classmethod
    def _check_logo(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and not _HTTPS_RE.match(v):
            raise ValueError("a logo link starts with https:// and has no spaces")
        return v


class USStock(Stock):
    cik: str | None = Field(default=None, pattern=r"^[0-9]{1,10}$")

    @field_validator("ticker")
    @classmethod
    def _share_class(cls, v: str) -> str:
        if "." in v:
            raise ValueError("use '-' instead of '.' in US tickers (for example BRK-B)")
        return v


class Index(_Entry):
    ticker: str

    _clean = field_validator("ticker", mode="before")(_clean_ticker)

    @field_validator("ticker")
    @classmethod
    def _check(cls, v: str) -> str:
        if not _TICKER_RE.match(v) or not v.startswith("^"):
            raise ValueError("an index ticker starts with ^ (for example ^NSEI)")
        return v


class Fund(_Entry):
    scheme_code: str
    # Yahoo identifies a share class independently of its AMFI ingestion code.
    yahoo_symbol: Optional[str] = Field(default=None, pattern=r"^[A-Z0-9][A-Z0-9.&-]{0,31}$")

    _clean_symbol = field_validator("yahoo_symbol", mode="before")(_clean_ticker)

    @field_validator("scheme_code", mode="before")
    @classmethod
    def _clean(cls, v):
        return str(v).strip() if isinstance(v, (str, int)) else v

    @field_validator("scheme_code")
    @classmethod
    def _check(cls, v: str) -> str:
        if not _SCHEME_RE.match(v):
            raise ValueError("an AMFI scheme code is 3–8 digits")
        return v


def _no_duplicates(values: List[str], what: str) -> None:
    seen = set()
    for v in values:
        if v in seen:
            raise ValueError(f"{what} {v} is listed twice")
        seen.add(v)


class _Equities(_Versioned):
    stocks: List[Stock] = Field(default_factory=list, max_length=MAX_STOCKS)
    indices: List[Index] = Field(default_factory=list, max_length=20)

    @field_validator("stocks", "indices")
    @classmethod
    def _unique_tickers(cls, v):
        _no_duplicates([e.ticker for e in v], "ticker")
        return v


class USUniverse(_Equities):
    stocks: List[USStock] = Field(default_factory=list, max_length=MAX_STOCKS)


class Universe(_Equities):
    mutual_funds: List[Fund] = Field(default_factory=list, max_length=200)

    @field_validator("mutual_funds")
    @classmethod
    def _unique_schemes(cls, v):
        _no_duplicates([e.scheme_code for e in v], "scheme code")
        _no_duplicates([e.yahoo_symbol for e in v if e.yahoo_symbol], "Yahoo symbol")
        return v


class SourceSwitch(_Strict):
    enabled: bool = True


class BhavcopySource(SourceSwitch):
    backfill_sessions: int = Field(15, ge=1, le=1500)
    max_sessions_per_run: int = Field(30, ge=1, le=250)


class NewsSource(SourceSwitch):
    google_news_rss: bool = True
    lookback_days: int = Field(7, ge=1, le=30)


class FundSource(SourceSwitch):
    backfill_history: bool = True


class IntradaySource(SourceSwitch):
    live: bool = True
    retention_days: int = Field(365, ge=30, le=1100)


class Sources(_Strict):
    prices: SourceSwitch = Field(default_factory=SourceSwitch)
    intraday: IntradaySource = Field(default_factory=IntradaySource)
    bhavcopy: BhavcopySource = Field(default_factory=BhavcopySource)
    news: NewsSource = Field(default_factory=NewsSource)
    fundamentals: SourceSwitch = Field(default_factory=SourceSwitch)
    nse_filings: SourceSwitch = Field(default_factory=SourceSwitch)
    mutual_funds: FundSource = Field(default_factory=FundSource)
    logos: SourceSwitch = Field(default_factory=SourceSwitch)


class USSources(_Strict):
    prices: SourceSwitch = Field(default_factory=SourceSwitch)
    intraday: IntradaySource = Field(default_factory=IntradaySource)
    news: NewsSource = Field(default_factory=NewsSource)
    fundamentals: SourceSwitch = Field(default_factory=SourceSwitch)
    sec_filings: SourceSwitch = Field(default_factory=SourceSwitch)
    logos: SourceSwitch = Field(default_factory=SourceSwitch)


class Ingestion(_Versioned):
    backfill_years: int = Field(10, ge=1, le=20)
    overlap_days: int = Field(5, ge=0, le=30)
    sources: Sources = Field(default_factory=Sources)


class USIngestion(Ingestion):
    sources: USSources = Field(default_factory=USSources)


class Profile(_Strict):
    description: str = Field("", max_length=200)
    weights: Dict[str, Annotated[float, Field(ge=0, le=100)]] = Field(min_length=1)

    @field_validator("weights")
    @classmethod
    def _check(cls, v: Dict[str, float]) -> Dict[str, float]:
        bad = [k for k in v if not _FACTOR_RE.match(k)]
        if bad:
            raise ValueError(f"factor names are a–z, 0–9 and _, starting with a letter: {', '.join(bad)}")
        if not any(w > 0 for w in v.values()):
            raise ValueError("at least one weight must be above 0")
        return v


class Scoring(_Versioned):
    active_profile: str
    profiles: Dict[str, Profile] = Field(min_length=1)

    @field_validator("profiles")
    @classmethod
    def _names(cls, v):
        bad = [k for k in v if not _FACTOR_RE.match(k)]
        if bad:
            raise ValueError(f"profile names are a–z, 0–9 and _, starting with a letter: {', '.join(bad)}")
        return v

    @model_validator(mode="after")
    def _active_exists(self):
        if self.active_profile not in self.profiles:
            raise ValueError(f"active_profile {self.active_profile!r} isn't one of the profiles")
        return self


MODELS = {"universe": Universe, "ingestion": Ingestion, "scoring": Scoring}
US_MODELS = {"universe": USUniverse, "ingestion": USIngestion, "scoring": Scoring}


class KeyRange(_Strict):
    """How far one stock, fund or market has been loaded: asked for from covered_from, rows up to last_date."""
    covered_from: date
    last_date: date


class RunMark(_Strict):
    run_id: str
    job_run_id: Optional[str] = None
    finished_at: str
    rows: Optional[int] = None


class Attempt(_Strict):
    run_id: str
    job_run_id: Optional[str] = None
    finished_at: str
    status: Literal["succeeded", "failed"]
    error: Optional[str] = None
    no_data: List[str] = Field(default_factory=list)


class SourceState(_Strict):
    schema_version: int = SCHEMA_VERSION
    source: str
    last_success: Optional[RunMark] = None
    last_attempt: Optional[Attempt] = None
    keys: Dict[str, KeyRange] = Field(default_factory=dict)


@dataclass(frozen=True)
class HistoryEntry:
    version: str  # the file name in .history/
    saved_at: str  # UTC ISO time this version was replaced (and kept)
    who: str  # who saved the newer version that replaced it


# ------------------------------------------------------------------ paths and errors
def _market(market: Market | None) -> Market:
    return market or settings.MARKET_PROFILE


def state_sources(market: Market | None = None) -> tuple[str, ...]:
    if _market(market) == US:
        return ("prices", "intraday", "news", "fundamentals", "sec_filings", "instruments", "stocks", "logos",
                "fx_rates", "annual_statements", "transform_silver", "transform_gold", "stock_scores", "train", "qa")
    return ("prices", "intraday", "bhavcopy", "mutual_funds", "news", "fundamentals", "nse_filings",
            "instruments", "stocks", "logos", "fx_rates", "annual_statements", "transform_silver", "transform_gold",
            "stock_scores", "train", "qa")


def windowed_sources(market: Market | None = None) -> tuple[str, ...]:
    if _market(market) == US:
        return ("prices", "intraday")
    return ("prices", "intraday", "bhavcopy", "mutual_funds")


def root(market: Market | None = None) -> Path:
    return Path(settings.CONFIG_STORE_PATH) / _market(market).config_subdir


def _label(filename: str, market: Market | None) -> str:
    return (Path(_market(market).config_subdir) / filename).as_posix()


def _config_path(name: str, root_path: Path) -> Path:
    if name not in CONFIG_NAMES:
        raise ValueError(f"unknown config file: {name!r}")
    return root_path / f"{name}.json"


def _state_path(source: str, market: Market | None) -> Path:
    if source not in state_sources(market):
        raise ValueError(f"unknown run-state source: {source!r}")
    return root(market) / "state" / f"{source}.json"


def _history_dir(root_path: Path) -> Path:
    return root_path / ".history"


def etag_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _error(label: str, name: str, errors: List[Dict[str, str]]) -> ConfigError:
    parts = [f"{label}: {e['loc']}: {e['msg']}" if e["loc"] else f"{label}: {e['msg']}" for e in errors]
    return ConfigError("; ".join(parts), name, errors)


def _json_error(label: str, name: str, e: json.JSONDecodeError) -> ConfigError:
    loc = f"line {e.lineno} column {e.colno}"
    return ConfigError(f"{label} {loc}: {e.msg}", name, [{"loc": loc, "msg": e.msg}])


def _schema_errors(e: ValidationError) -> List[Dict[str, str]]:
    out = []
    for err in e.errors():
        msg = str(err["msg"])
        if msg.startswith("Value error, "):
            msg = msg[len("Value error, "):]
        out.append({"loc": ".".join(str(p) for p in err["loc"]), "msg": msg})
    return out


def _parse(label: str, name: str, model, text: str):
    if len(text.encode("utf-8")) > MAX_BYTES:
        raise _error(label, name, [{"loc": "", "msg": f"the file is larger than {MAX_BYTES // 1024} KB"}])
    try:
        data = json.loads(text)
    except json.JSONDecodeError as e:
        raise _json_error(label, name, e) from None
    try:
        return model.model_validate(data)
    except ValidationError as e:
        raise _error(label, name, _schema_errors(e)) from None


def write_atomic(path: Path, data: bytes) -> None:
    """Write via a temp file in the same folder, fsync, then os.replace: a reader never sees half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp-{secrets.token_hex(4)}")
    try:
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


# ------------------------------------------------------------------ config files
def validate_text(name: str, text: str, market: Market | None = None):
    """The checked model for a config file's text. ConfigError names the line/column or each field."""
    _config_path(name, root(market))
    models = US_MODELS if _market(market) == US else MODELS
    return _parse(_label(f"{name}.json", market), name, models[name], text)


def read_text(name: str, *, root_path: Optional[Path] = None, market: Market | None = None) -> Tuple[str, str]:
    """(text, ETag) of a config file as it is on disk, unchecked."""
    data = _config_path(name, root_path or root(market)).read_bytes()
    return data.decode("utf-8-sig"), etag_of(data)


def _warn_legacy_env(name: str, market: Market | None) -> None:
    for var, target in LEGACY_ENV.items():
        noted = (var, str(root(market)))
        if target == name and (os.environ.get(var) or "").strip() and noted not in _LEGACY_NOTED:
            _LEGACY_NOTED.add(noted)
            logger.warning("%s is set but ignored: this now comes from %s.", var, _config_path(name, root(market)))


def load(name: str, market: Market | None = None):
    """The checked contents of a config file, seeding the store first if the file is missing."""
    if not _config_path(name, root(market)).exists():
        ensure_seeded(market=market)
    if _market(market) != US:
        _warn_legacy_env(name, market)
    text, _ = read_text(name, market=market)
    return validate_text(name, text, market=market)


def _clean_who(who: str) -> str:
    cleaned = re.sub(r"[^a-z0-9._-]", "-", (who or "").strip().lower())[:40]
    return cleaned or "unknown"


def _prune_history(name: str, root_path: Path) -> None:
    entries = list_history(name, root_path=root_path)
    for old in entries[HISTORY_KEEP:]:
        (_history_dir(root_path) / old.version).unlink(missing_ok=True)


def save_text(name: str, text: str, *, if_match: str, who: str,
              root_path: Optional[Path] = None, market: Market | None = None) -> str:
    """Check, then replace a config file if it is still the version `if_match` names. Returns the new ETag.

    The replaced version is kept in .history/. Raises ConfigError (nothing written) or StaleError (nothing written).
    """
    validate_text(name, text, market=market)
    root_path = root_path or root(market)
    path = _config_path(name, root_path)
    data = text.encode("utf-8")
    with _SAVE_LOCK:
        current = path.read_bytes() if path.exists() else None
        current_tag = etag_of(current) if current is not None else ""
        if (if_match or "") != current_tag:
            raise StaleError(f"{_label(name, market)}.json changed since it was read")
        if current is not None:
            stamp = datetime.now(timezone.utc).strftime(_STAMP_FORMAT)
            write_atomic(_history_dir(root_path) / f"{name}.{stamp}.{_clean_who(who)}.json", current)
        write_atomic(path, data)
        _prune_history(name, root_path)
    return etag_of(data)


def list_history(name: str, *, root_path: Optional[Path] = None, market: Market | None = None) -> List[HistoryEntry]:
    """The kept versions of a config file, newest first."""
    root_path = root_path or root(market)
    _config_path(name, root_path)
    folder = _history_dir(root_path)
    if not folder.is_dir():
        return []
    entries = []
    for child in folder.iterdir():
        m = _VERSION_RE.match(child.name)
        if not m or m.group(1) != name:
            continue
        when = datetime.strptime(m.group(2), _STAMP_FORMAT).replace(tzinfo=timezone.utc)
        entries.append(HistoryEntry(child.name, when.isoformat(timespec="seconds"), m.group(3)))
    entries.sort(key=lambda e: e.version.split(".")[1], reverse=True)
    return entries


def read_history(name: str, version: str, market: Market | None = None) -> str:
    """The text of one kept version. ValueError for anything that isn't a kept version of this file."""
    _config_path(name, root(market))
    m = _VERSION_RE.match(version or "")
    if not m or m.group(1) != name:
        raise ValueError(f"unknown version: {version!r}")
    path = _history_dir(root(market)) / version
    if not path.is_file():
        raise ValueError(f"unknown version: {version!r}")
    return path.read_bytes().decode("utf-8-sig")


def restore(name: str, version: str, *, who: str, market: Market | None = None) -> str:
    """Save a kept version back as the current file (checked like any save). Returns the new ETag."""
    text = read_history(name, version, market=market)
    _, tag = read_text(name, market=market)
    return save_text(name, text, if_match=tag, who=f"restore-{who}", market=market)


# ------------------------------------------------------------------ seeding
def _truthy(raw: str) -> bool:
    return raw.strip().lower() in {"1", "true", "yes"}


def _seed_data(name: str, env: Mapping[str, str], market: Market | None) -> dict:
    path = DEFAULTS_DIR / _market(market).config_subdir / f"{name}.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    if _market(market) == US:
        return data
    if name == "universe":
        known = {e["ticker"]: e.get("name") for e in data["stocks"] + data["indices"]}
        tickers = [t.strip().upper() for t in (env.get("TRACKED_TICKERS") or "").split(",") if t.strip()]
        if tickers:
            def entry(t):
                return {"ticker": t, "enabled": True, **({"name": known[t]} if known.get(t) else {})}
            data["stocks"] = [entry(t) for t in tickers if not t.startswith("^")]
            data["indices"] = [entry(t) for t in tickers if t.startswith("^")]
            _LEGACY_NOTED.add(("TRACKED_TICKERS", str(root(market))))
            logger.info("Seeded universe.json stocks and indices from TRACKED_TICKERS.")
        codes = [c.strip() for c in (env.get("TRACKED_MF_SCHEMES") or "").split(",") if c.strip()]
        if codes:
            data["mutual_funds"] = [{"scheme_code": c, "enabled": True} for c in codes]
            _LEGACY_NOTED.add(("TRACKED_MF_SCHEMES", str(root(market))))
            logger.info("Seeded universe.json mutual funds from TRACKED_MF_SCHEMES.")
    if name == "ingestion" and (env.get("GOOGLE_NEWS_RSS_ENABLED") or "").strip():
        data["sources"]["news"]["google_news_rss"] = _truthy(env["GOOGLE_NEWS_RSS_ENABLED"])
        _LEGACY_NOTED.add(("GOOGLE_NEWS_RSS_ENABLED", str(root(market))))
        logger.info("Seeded ingestion.json google_news_rss from GOOGLE_NEWS_RSS_ENABLED.")
    return data


def ensure_seeded(env: Mapping[str, str] = os.environ, market: Market | None = None) -> List[str]:
    """Create each missing config file from config/defaults/ (taking the old .env lists once). Never overwrites."""
    created = []
    for name in CONFIG_NAMES:
        path = _config_path(name, root(market))
        if path.exists():
            continue
        text = json.dumps(_seed_data(name, env, market), indent=2, ensure_ascii=False) + "\n"
        validate_text(name, text, market=market)
        write_atomic(path, text.encode("utf-8"))
        created.append(name)
    return created


# ------------------------------------------------------------------ convenience
def tracked_tickers(universe: Universe | USUniverse | None = None, market: Market | None = None) -> List[str]:
    """Enabled stocks, then enabled indices."""
    u = universe or load("universe", market=market)
    return [s.ticker for s in u.stocks if s.enabled] + [i.ticker for i in u.indices if i.enabled]


def tracked_schemes(universe: Universe | USUniverse | None = None, market: Market | None = None) -> List[str]:
    u = universe or load("universe", market=market)
    if isinstance(u, USUniverse):
        return []
    return [f.scheme_code for f in u.mutual_funds if f.enabled]


# ------------------------------------------------------------------ run state
def has_state(source: str, market: Market | None = None) -> bool:
    """Whether a source has a state file (an empty one still counts: every key was reset)."""
    return _state_path(source, market).exists()


def load_state(source: str, market: Market | None = None) -> SourceState:
    """A source's run state; empty when there is none yet."""
    path = _state_path(source, market)
    if not path.exists():
        return SourceState(source=source)
    return _parse(_label(f"state/{source}.json", market), source, SourceState, path.read_bytes().decode("utf-8-sig"))


def save_state(source: str, state: SourceState, market: Market | None = None) -> None:
    """Write a source's run state (jobs only: they hold the writer lock)."""
    write_atomic(_state_path(source, market), (state.model_dump_json(indent=2) + "\n").encode("utf-8"))
