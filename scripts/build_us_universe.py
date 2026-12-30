"""Build the checked-in US stock list from Wikipedia or a saved copy of its HTML."""

import argparse
import json
from pathlib import Path

import requests
from lxml import html

URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
OUTPUT = Path(__file__).resolve().parents[1] / "config/defaults/us/universe.json"


def download() -> str:
    response = requests.get(URL, headers={"User-Agent": "StockUniverseBuilder/1.0"}, timeout=30)
    response.raise_for_status()
    return response.content.decode("utf-8")


def build(document: str) -> dict:
    table = html.fromstring(document).get_element_by_id("constituents")
    header, *rows = table.xpath(".//tr")
    columns = [cell.text_content().strip() for cell in header.xpath("./th")]
    stocks = []
    for row in rows:
        values = [cell.text_content().strip() for cell in row.xpath("./td")]
        record = dict(zip(columns, values, strict=True))
        stocks.append({"ticker": record["Symbol"].replace(".", "-"), "enabled": True,
                       "name": record["Security"], "cik": record["CIK"]})
    if not stocks or len({s["ticker"] for s in stocks}) != len(stocks):
        raise ValueError("Expected a nonempty list of unique stock tickers")
    return {
        "schema_version": 1,
        "stocks": sorted(stocks, key=lambda s: s["ticker"]),
        "indices": [{"ticker": "^GSPC", "enabled": True, "name": "S&P 500"}],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--html", type=Path, help="saved Wikipedia page (otherwise download it)")
    parser.add_argument("--out", type=Path, default=OUTPUT)
    args = parser.parse_args(argv)
    document = args.html.read_text(encoding="utf-8") if args.html else download()
    text = json.dumps(build(document), indent=2, ensure_ascii=False) + "\n"
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_bytes(text.encode("utf-8"))


if __name__ == "__main__":
    main()
