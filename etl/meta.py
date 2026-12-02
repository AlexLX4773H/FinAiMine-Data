"""Shared bronze metadata helpers."""

from typing import Optional

import pandas as pd

from config.settings import CURRENCY, MARKET, new_run_id, ticker_to_nse_symbol


def attach_meta(
    df: pd.DataFrame,
    source: str,
    run_id: Optional[str] = None,
    ingested_at: Optional[str] = None,
) -> pd.DataFrame:
    if df.empty:
        return df
    out = df.copy()
    rid = run_id or new_run_id()
    out["market"] = MARKET
    out["currency"] = CURRENCY
    out["source"] = source
    out["_run_id"] = rid
    if ingested_at is not None:
        out["_ingested_at"] = ingested_at
    if "ticker" in out.columns and "symbol" not in out.columns:
        out["symbol"] = out["ticker"].map(ticker_to_nse_symbol)
    return out
