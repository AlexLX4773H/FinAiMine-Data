"""The official instrument lists: parsing each format, and keeping the last good rows when one fails."""

import json
from datetime import date

import pytest
import requests

from config import spark_config, store
from config.spark_config import read_delta_table
from etl import ingest_instruments as ii

NSE = ("SYMBOL,NAME OF COMPANY, SERIES, DATE OF LISTING, PAID UP VALUE, MARKET LOT, ISIN NUMBER, FACE VALUE\n"
       "RELIANCE,Reliance Industries Limited,EQ,29-NOV-1995,10,1,INE002A01018,10\n"
       "M&M,Mahindra & Mahindra Limited,EQ,03-JAN-1996,5,1,INE101A01026,5\n"
       "BROKEN,No Identifier Limited,EQ,03-JAN-1996,5,1,,5\n")
SME = "SYMBOL,NAME_OF_COMPANY,SERIES,DATE_OF_LISTING,PAID_UP_VALUE,ISIN_NUMBER,FACE_VALUE,\nTINY,Tiny Limited,SM,1-Dec-26,10,INE144J01027,10,\n"
ETF = "Symbol,Underlying Asset,SecurityName,DateofListing,MarketLot,ISINNumber,FaceValue\nNIFTYBEES,Nifty 50,NIP NIFTYBEES,08-Jan-02,1,INF204KB14I2,1\n"
AMFI = ("Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;Plan;Option;Net Asset Value;Date\n \n"
        "Open Ended Schemes(Equity Scheme)\n \n"
        "122639;INF879O01027;-;Flexi Cap Fund;Direct Plan;Growth;96.3;23-Dec-2026\n"
        "122640;INF879O01019;INF879O01308;Flexi Cap Fund;Regular Plan;IDCW;87.6;23-Dec-2026\n"
        "100001;INF000000001;-;Matured Fund;;;10.0;05-Mar-2018\n")


def _scrip(code, isin, scrip_id, name="Some Company Limited"):
    return {"SCRIP_CD": code, "ISIN_NUMBER": isin, "scrip_id": scrip_id, "Issuer_Name": name, "GROUP": "A"}


BSE = json.dumps([_scrip("500325", "INE002A01018", "RELIANCE"), _scrip("590103", "INF204KB14I2", "NIFTYBEES"),
                  _scrip("800123", "INE002A07018", "RELDEB"), _scrip("890001", "IN9002A01016", "RELPP")])


def test_nse_lists_are_read_by_header_whatever_their_spacing():
    rows = ii.parse_nse_equity(NSE)
    assert [(r["code"], r["isin"], r["kind"]) for r in rows] == [
        ("RELIANCE", "INE002A01018", "EQUITY"), ("M&M", "INE101A01026", "EQUITY")]
    assert ii.parse_nse_equity(SME)[0]["name"] == "Tiny Limited"
    assert ii.parse_nse_etf(ETF)[0] == {"code": "NIFTYBEES", "kind": "ETF", "symbol": "NIFTYBEES", "name": "NIP NIFTYBEES",
                                        "isin": "INF204KB14I2", "isin_alt": None, "series": None}


def test_bse_keeps_shares_and_etfs_but_no_debentures_or_partly_paid_shares():
    assert [(r["code"], r["kind"]) for r in ii.parse_bse(BSE)] == [("500325", "EQUITY"), ("590103", "ETF")]


def test_amfi_names_carry_plan_and_option_and_matured_schemes_are_left_out():
    rows = ii.parse_amfi(AMFI, today=date(2026, 12, 24))
    assert [(r["code"], r["name"], r["isin"], r["isin_alt"]) for r in rows] == [
        ("122639", "Flexi Cap Fund - Direct Plan - Growth", "INF879O01027", None),
        ("122640", "Flexi Cap Fund - Regular Plan - IDCW", "INF879O01019", "INF879O01308")]
    old = "Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;Net Asset Value;Date\n122639;INF879O01027;-;Flexi Cap Direct Growth;96.3;23-Dec-2026\n"
    assert ii.parse_amfi(old, today=date(2026, 12, 24))[0]["name"] == "Flexi Cap Direct Growth"
    with pytest.raises(ValueError, match="different columns"):
        ii.parse_amfi("a;b;c;d;e;f\n1;2;3;4;5;6\n")


@pytest.fixture
def lists(load_settings, tmp_path, monkeypatch):
    monkeypatch.setattr(spark_config, "DELTA_ENGINE", "deltalake")
    monkeypatch.setitem(ii.TABLE_PATHS, "bronze_instruments", str(tmp_path / "instruments"))
    answers = {"equity": NSE, "etf": ETF}
    monkeypatch.setattr(ii, "LISTS", (ii.InstrumentList("nse_equity", "equity", ii.parse_nse_equity, 1, {}),
                                      ii.InstrumentList("nse_etf", "etf", ii.parse_nse_etf, 1, {})))

    def fetch(url, headers):
        if isinstance(answers[url], Exception):
            raise answers[url]
        return answers[url]

    monkeypatch.setattr(ii, "fetch_text", fetch)
    return answers


def _codes(tmp_path):
    frame = read_delta_table(str(tmp_path / "instruments"))
    return set(zip(frame["source"], frame["code"]))


def test_a_list_that_fails_or_shrinks_keeps_its_last_good_rows(lists, tmp_path):
    ii.run_ingest_instruments("r1")
    everything = {("nse_equity", "RELIANCE"), ("nse_equity", "M&M"), ("nse_etf", "NIFTYBEES")}
    assert _codes(tmp_path) == everything
    lists["etf"] = requests.ConnectionError("down")
    lists["equity"] = NSE.replace("M&M,", ",")  # half the rows
    ii.run_ingest_instruments("r2")
    assert _codes(tmp_path) == everything
    assert store.load_state("instruments").last_attempt.no_data == ["nse_equity", "nse_etf"]


def test_nothing_loaded_and_nothing_known_is_a_failure(lists):
    lists["equity"] = lists["etf"] = requests.ConnectionError("down")
    with pytest.raises(RuntimeError, match="No instrument list"):
        ii.run_ingest_instruments("r1")
    assert store.load_state("instruments").last_attempt.status == "failed"
