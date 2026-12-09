"""Market-wide RSS headlines are linked to a ticker only when the ticker is really named."""

import pytest

from config import store

# The default universe: the Nifty 50 and ^NSEI (config/defaults/universe.json).
NIFTY_50_TICKERS = store.tracked_tickers(
    store.Universe.model_validate_json((store.DEFAULTS_DIR / "universe.json").read_text(encoding="utf-8")))
from etl.ingest_news import _match_ticker


@pytest.mark.parametrize("headline", [
    "Sensex ends below 80,000 as banks drag",       # BEL in "below"
    "Q2 results season: what to expect",             # LT in "results"
    "Investors switch to value stocks",              # ITC in "switch"
    "Market trend turns positive after Fed",          # TRENT from the "TREN" prefix guess
    "Tech majors drag the index lower",               # TECHM from the "TECH" prefix guess
    "Bharat Forge shares hit record",                 # BHARTIARTL from the "BHAR" prefix guess
    "Power stocks rally on demand outlook",           # POWERGRID from the "POWE" prefix guess
    "Torrent Pharma gets USFDA nod",                  # TRENT inside "Torrent"
    "Growth seen at 7% in FY 2026, says RBI",         # INFY across words
])
def test_generic_headlines_stay_market(headline):
    assert _match_ticker(headline, NIFTY_50_TICKERS) == "MARKET"


@pytest.mark.parametrize("headline,ticker", [
    ("ITC shares rise 3% on strong FMCG sales", "ITC.NS"),
    ("BEL bags Rs 500 crore defence order", "BEL.NS"),
    ("TCS signs $1 billion deal", "TCS.NS"),
    ("M&M launches new SUV", "M&M.NS"),
    ("HDFC Bank Q2 profit rises 10%", "HDFCBANK.NS"),
    ("Bajaj Auto sales jump in November", "BAJAJ-AUTO.NS"),
    ("Asian Paints shares fall after results", "ASIANPAINT.NS"),
    ("Hero MotoCorp sales up 12%", "HEROMOTOCO.NS"),
    ("Reliance Industries to raise funds", "RELIANCE.NS"),
    ("Dr Reddy's recalls batch in US", "DRREDDY.NS"),
])
def test_named_companies_are_matched(headline, ticker):
    assert _match_ticker(headline, NIFTY_50_TICKERS) == ticker
