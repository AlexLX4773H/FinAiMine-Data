"""Which figures in a company's SEC facts are its revenue and its profit.

Companies name both in many ways, and a name can also stand for a part of the whole or for a slip in a filing. Each
possible meaning is a *measure*: its figures by period, with every value they have had. The year decides: its measure is
also used for its quarters, and a fourth quarter has to add up with the year.
"""

import math
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from statistics import median
from typing import Any, Callable, Mapping, Optional, Sequence

# Total revenue under its several names, then sales to customers. The second kind can be only a part of the total.
TOTAL_REVENUE_TAGS = ("Revenues", "RevenuesNetOfInterestExpense", "RegulatedAndUnregulatedOperatingRevenue")
CONTRACT_REVENUE_TAGS = (
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
)
OLD_REVENUE_TAGS = ("SalesRevenueNet",)
RENT_TAG = "OperatingLeaseLeaseIncome"
# A bank's revenue: interest earned less interest paid, plus everything else it earns.
BANK_REVENUE_TAGS = ("InterestIncomeExpenseNet", "NoninterestIncome")
# Synchrony shares much of its interest income with retailers, on a line without a standard tag, so the sum is too high.
BANK_REVENUE_TOO_HIGH = {"SYF"}
# Their total isn't the revenue they report: it counts sales between their own divisions (Hasbro, Republic Services) or
# leaves out a part (Ares). Their sales to customers are the reported revenue, where they give them.
SALES_BEFORE_TOTAL = {"ARES", "HAS", "RSG"}

PROFIT_TAG = "NetIncomeLoss"
PROFIT_WITH_MINORITIES_TAG = "ProfitLoss"
MINORITY_TAG = "NetIncomeLossAttributableToNoncontrollingInterest"
FIXED_MINORITY_TAG = "NetIncomeLossAttributableToNonredeemableNoncontrollingInterest"
REDEEMABLE_MINORITY_TAG = "NetIncomeLossAttributableToRedeemableNoncontrollingInterest"
# The general tag often repeats one of the other two, so only these sets can be the minorities' whole share.
MINORITY_SHARES = (
    (MINORITY_TAG,), (FIXED_MINORITY_TAG, REDEEMABLE_MINORITY_TAG), (MINORITY_TAG, REDEEMABLE_MINORITY_TAG),
    (FIXED_MINORITY_TAG,), (REDEEMABLE_MINORITY_TAG,),
)
PREFERRED_SHARE = 0.35  # preferred dividends above this part of the profit are more likely a wrong minority share
RESTATED_SHARE = 0.1  # an earlier value further away than this isn't a restatement but another figure
COMMON_PROFIT_TAG = "NetIncomeLossAvailableToCommonStockholdersBasic"

ALLOWED_FORM_RE = re.compile(r"^10-[KQ]T?(?:/A)?$")
QUARTER_DAYS = (80, 100)
NINE_MONTH_DAYS = (260, 285)
YEAR_DAYS = (350, 380)
# This many different quarters and nine months inside a year show that a measure is also in the quarterly reports.
QUARTERLY_FIGURES = 3
SAME = 0.005  # two figures this close are one figure, rounded differently
ADDS_UP = 0.001  # a fourth quarter may differ from the year less nine months by this part of the year


@dataclass(frozen=True)
class Filed:
    """A figure as one filing gives it."""
    val: float
    form: str
    filed: str
    accn: str


Period = tuple[str, date, date]
Measure = dict[Period, list[Filed]]  # the newest filing last


@dataclass(frozen=True)
class Figure:
    """The figure chosen for a period, where it is from and when that period's figure was first public."""
    val: float
    source: Filed
    published_at: Optional[str]
    derived: bool = False


@dataclass(frozen=True)
class PeriodResult:
    kind: str
    start: date
    end: date
    revenue: Optional[Figure]
    profit: Optional[Figure]


def _parse_date(raw: Any) -> Optional[date]:
    try:
        return date.fromisoformat(str(raw or "").strip()[:10])
    except ValueError:
        return None


def _to_number(raw: Any) -> Optional[float]:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def _kind(days: int) -> Optional[str]:
    for kind, (low, high) in (("quarter", QUARTER_DAYS), ("nine_months", NINE_MONTH_DAYS), ("year", YEAR_DAYS)):
        if low <= days <= high:
            return kind
    return None


def _same(a: float, b: float) -> bool:
    return abs(a - b) <= SAME * abs(b)


def _in_filing_order(items: Sequence[Filed]) -> list[Filed]:
    return sorted(items, key=lambda it: (it.filed, it.accn))


def _first_day(items: Sequence[Filed]) -> Optional[str]:
    return next((it.filed for it in items if it.filed), None)


def _inside(period: Period, year: Period) -> bool:
    return period[0] != "year" and year[1] - timedelta(days=7) <= period[1] and period[2] <= year[2] + timedelta(days=7)


def _measure(us_gaap: Mapping[str, Any], tag: str) -> Measure:
    """The valid 10-K and 10-Q dollar figures of one tag. Yearly figures only from yearly reports."""
    tag_obj = us_gaap.get(tag)
    units = tag_obj.get("units") if isinstance(tag_obj, Mapping) else None
    entries = units.get("USD") if isinstance(units, Mapping) else None
    found: Measure = defaultdict(list)
    for item in entries if isinstance(entries, list) else ():
        if not isinstance(item, Mapping):
            continue
        form = str(item.get("form") or "").strip().upper()
        start, end, val = _parse_date(item.get("start")), _parse_date(item.get("end")), _to_number(item.get("val"))
        if not ALLOWED_FORM_RE.match(form) or start is None or end is None or val is None:
            continue
        kind = _kind((end - start).days)
        # A quarterly report can give one quarter, or the last twelve months, as if they were a fiscal year.
        if kind is None or end.year > 2100 or (kind == "year" and not form.startswith("10-K")):
            continue
        found[kind, start, end].append(
            Filed(val, form, str(item.get("filed") or "").strip()[:10], str(item.get("accn") or "").strip()))

    # Some filings repeat the year's figure under the dates of one quarter.
    years = {key: {it.val for it in items if it.val} for key, items in found.items() if key[0] == "year"}
    out: Measure = {}
    for key, items in found.items():
        wrong = set().union(*(vals for year, vals in years.items() if _inside(key, year)))
        items = [it for it in items if it.val not in wrong]
        if items:
            out[key] = _in_filing_order(items)
    return out


def _combine(measures: Sequence[Measure], join: Callable[..., float]) -> Measure:
    """Several measures as one figure, only where one filing has them all."""
    out: Measure = {}
    for key in set(measures[0]).intersection(*measures[1:]):
        by_filing = [{it.accn: it for it in measure[key]} for measure in measures]
        shared = set(by_filing[0]).intersection(*by_filing[1:])
        items = [Filed(join(*(filings[accn].val for filings in by_filing)), by_filing[0][accn].form, by_filing[0][accn].filed, accn)
                 for accn in shared]
        if items:
            out[key] = _in_filing_order(items)
    return out


# --------------------------------------------------------------------------- revenue

def _this_and_later_years(year: Period) -> list[Period]:
    """A company with a new SEC number has its first quarterly reports up to two years after its oldest yearly figures."""
    return [year, *(("year", year[1] + timedelta(days=365 * n), year[2] + timedelta(days=365 * n)) for n in (1, 2))]


def _figures_within(measure: Measure, year: Period) -> int:
    return len({(kind, end) for kind, start, end in measure if _inside((kind, start, end), year)})


def _is_stray(measure: Measure, key: Period, others: Sequence[Measure]) -> bool:
    """A "total" that can't be the whole revenue.

    Either zero beside real sales, or a yearly one below another figure that only the other measure has in the quarterly
    reports: General Mills and BlackRock give a part of the business such a total in a note of the yearly report. A total
    that is really lower than the sales (losses on hedges) also stands in the quarterly reports.
    """
    total = measure[key][-1].val
    for other in others:
        if other is measure or key not in other or other[key][-1].val <= total or _same(total, other[key][-1].val):
            continue
        if total == 0:
            return True
        if key[0] != "year":
            continue
        for period in _this_and_later_years(key):
            mine, theirs = _figures_within(measure, period), _figures_within(other, period)
            if max(mine, theirs) >= QUARTERLY_FIGURES:
                if mine < QUARTERLY_FIGURES:
                    return True
                break
    return False


def _revenue_measures(us_gaap: Mapping[str, Any], ticker: str) -> list[Measure]:
    """What can stand for a company's revenue, best first."""
    totals, contracts, old = (
        [_measure(us_gaap, tag) for tag in tags] for tags in (TOTAL_REVENUE_TAGS, CONTRACT_REVENUE_TAGS, OLD_REVENUE_TAGS)
    )
    tags = [*totals, *contracts, *old]
    totals = [{key: items for key, items in total.items() if not _is_stray(total, key, tags)} for total in totals]
    if ticker in SALES_BEFORE_TOTAL:
        return [*contracts, *totals, *old]
    bank = {} if ticker in BANK_REVENUE_TOO_HIGH else _combine(
        [_measure(us_gaap, tag) for tag in BANK_REVENUE_TAGS], lambda net_interest, other: net_interest + other)
    # A landlord's rents, only where the sales to customers are the smaller part (Camden's fees).
    rents = {
        key: items for key, items in _measure(us_gaap, RENT_TAG).items()
        if any(key in sales and sales[key][-1].val < items[-1].val for sales in contracts)
    }
    return [*totals, bank, rents, *contracts, *old]


# --------------------------------------------------------------------------- profit

def _owners_profit(whole: Measure, minorities: Mapping[str, Measure], common: Measure) -> Measure:
    """The whole profit less the minorities' share, where it is clear what that share is.

    The profit for common shareholders tells which reading is right: they agree, or differ by preferred dividends if the
    general minority tag has the share. Anything else is unknown (only one of two parts).
    """
    readings = [
        _combine([whole, *(minorities[tag] for tag in tags)], lambda profit, *shares: profit - sum(shares))
        for tags in MINORITY_SHARES
    ]
    readings.append(_combine([whole, minorities[MINORITY_TAG]], lambda profit, share: profit - abs(share)))  # wrong sign (Freeport)
    shares_by_end = [(key[2], abs(items[-1].val)) for share in minorities.values() for key, items in share.items()]
    out: Measure = {}
    for key, items in whole.items():
        profit = items[-1].val
        shares = [abs(share[key][-1].val) for share in minorities.values() if key in share]
        if not shares:  # not given for this period: judge by the periods around it
            shares = [val for end, val in shares_by_end if abs((end - key[2]).days) <= YEAR_DAYS[1]]
        without = items if all(val <= SAME * abs(profit) for val in shares) else None
        general = readings[0].get(key)
        if key in common:
            target = common[key][-1].val
            match = min((r[key] for r in [*readings, whole] if key in r), key=lambda r: abs(r[-1].val - target))
            if not _same(match[-1].val, target):
                match = next((r for r in (without, general) if r and 0 <= r[-1].val - target <= PREFERRED_SHARE * abs(r[-1].val)), None)
        else:
            match = without or general
        if match is not None:  # a first filing can have the minorities' share with the wrong sign
            out[key] = [it for it in match if abs(it.val - match[-1].val) <= RESTATED_SHARE * abs(match[-1].val)]
    return out


def _profit_measures(us_gaap: Mapping[str, Any]) -> list[Measure]:
    """What can stand for the profit that belongs to the company's owners, best first."""
    common = _measure(us_gaap, COMMON_PROFIT_TAG)
    minorities = {tag: _measure(us_gaap, tag) for tag in (MINORITY_TAG, FIXED_MINORITY_TAG, REDEEMABLE_MINORITY_TAG)}
    return [_measure(us_gaap, PROFIT_TAG), _owners_profit(_measure(us_gaap, PROFIT_WITH_MINORITIES_TAG), minorities, common), common]


# --------------------------------------------------------------------------- the figure of a period

def _first_with(measures: Sequence[Measure], key: Period) -> Optional[int]:
    return next((n for n, measure in enumerate(measures) if key in measure), None)


def _years_measure(measures: Sequence[Measure], key: Period) -> Optional[int]:
    """The measure of the fiscal year a quarter is in; before that year is filed, the one of the year before."""
    years = {year for measure in measures for year in measure if year[0] == "year"}
    around = [year for year in years if _inside(key, year)] or [year for year in years if year[2] < key[2]]
    return _first_with(measures, max(around, key=lambda year: (year[2], year[1]))) if around else None


def _choose(measures: Sequence[Measure], key: Period, *, as_the_year: bool) -> Optional[Figure]:
    index = _years_measure(measures, key) if as_the_year and key[0] == "quarter" else None
    if index is None or key not in measures[index]:
        index = _first_with(measures, key)
    if index is None:
        return None
    items = measures[index][key]
    return Figure(items[-1].val, items[-1], _first_day(items))


def _known_by(items: Optional[Sequence[Filed]], day: str) -> Optional[Filed]:
    """The newest figure filed on or before ``day``."""
    return next((it for it in reversed(items or ()) if it.filed <= day), None)


def _year_less_nine_months(measures: Sequence[Measure], year: Period, nine: Period) -> Optional[Filed]:
    """The year less nine months, both as known on the day the year was first filed.

    A company can restate one long before the other, and mixing the two gives a wrong fourth quarter. It can also file
    the year under one revenue tag and the nine months under another (Alphabet). They are the same measure only if the
    second tag has the same amount for the year. That amount must also be the year's own figure: a tag can hold the whole
    revenue in the quarterly reports and a small part of it in the yearly one (Alliant Energy, 2024).
    """
    best = _first_with(measures, year)
    if best is None:
        return None
    day = min(measure[year][0].filed for measure in measures if year in measure)
    amounts = [it.val for it in measures[best][year]]
    fits = lambda filed: filed is not None and any(_same(filed.val, amount) for amount in amounts)
    known = [(_known_by(measure.get(year), day), _known_by(measure.get(nine), day)) for measure in measures]
    for whole, part in known:
        if fits(whole) and part is not None:
            return Filed(whole.val - part.val, whole.form, day, whole.accn)
    whole = next((whole for whole, _ in known if fits(whole)), None)
    for measure, (_, part) in zip(measures, known):
        if whole is not None and part is not None and any(it.val == whole.val for it in measure.get(year, ())):
            return Filed(whole.val - part.val, whole.form, day, whole.accn)
    return None


def _fourth_quarter(measures: Sequence[Measure], year: Period, nine: Period, given: Period, *,
                    others: Sequence[float] = ()) -> Optional[Figure]:
    """The quarter's own figure if it adds up with the year, else the year less nine months.

    ``others`` is for revenue: what the year's other quarters brought in. If a restatement leaves several possible fourth
    quarters, the one nearest to them is of the same business. A quarter above all of them together is the year's figure
    in the wrong place.
    """
    best = _first_with(measures, year)
    derived = _year_less_nine_months(measures, year, nine)
    direct = {n: measure[given] for n, measure in enumerate(measures) if given in measure}
    days = [_first_day(items) for items in direct.values()] + [
        day for measure in measures
        if year in measure and (day := _first_day(measure[year])) and _known_by(measure.get(nine), day) is not None
    ] + ([derived.filed] if derived else [])
    published = min((day for day in days if day), default=None)

    if best is None:
        own = next(iter(direct.values()), None)
        chosen = own[-1] if own else None
    else:
        whole, part, own = measures[best][year][-1], measures[best].get(nine), direct.get(best)
        # The newest figures are of one restatement if the year was filed again after the nine months. If it wasn't, only
        # the other quarters can tell.
        fits = part is not None and (whole.filed >= part[-1].filed or bool(others))
        restated = Filed(whole.val - part[-1].val, whole.form, whole.filed, whole.accn) if fits else None
        calculated = [it for it in (derived, restated) if it is not None]
        given_figures = [items[-1] for items in ([own] if own else []) + [i for n, i in direct.items() if n != best]]
        chosen = next((it for it in given_figures if any(abs(it.val - sum_.val) <= ADDS_UP * abs(whole.val) for sum_ in calculated)), None)
        if chosen is None and others and calculated:
            chosen = min([*calculated, *([own[-1]] if own else [])], key=lambda it: abs(it.val - median(others)))
        elif chosen is None and calculated:
            chosen = calculated[0]
        elif chosen is None and given_figures:
            chosen = given_figures[0]
        if chosen in calculated:
            return Figure(chosen.val, chosen, published, derived=True)
    if chosen is None or (len(others) == 3 and chosen.val > sum(others) > 0):
        return None
    return Figure(chosen.val, chosen, published)


def period_results(us_gaap: Mapping[str, Any], ticker: str) -> list[PeriodResult]:
    """Revenue and profit of every quarter and fiscal year. A period can come twice if filings give it two start dates."""
    revenues, profits = _revenue_measures(us_gaap, ticker), _profit_measures(us_gaap)
    keys = {key for measure in (*revenues, *profits) for key in measure}
    out: dict[Period, PeriodResult] = {
        key: PeriodResult(*key, _choose(revenues, key, as_the_year=True), _choose(profits, key, as_the_year=False))
        for key in sorted(keys) if key[0] != "nine_months"
    }
    for year in sorted(key for key in keys if key[0] == "year"):
        _, start, end = year
        nines = [key for key in keys if key[0] == "nine_months" and key[1] == start
                 and QUARTER_DAYS[0] <= (end - key[2]).days - 1 <= QUARTER_DAYS[1]]
        given = max((key for key in out if key[0] == "quarter" and key[2] == end), default=None)
        if not nines:
            continue
        nine = max(nines)
        quarter = given or ("quarter", nine[2] + timedelta(days=1), end)
        others = [result.revenue.val for key, result in out.items()
                  if _inside(key, year) and key[2] != end and result.revenue is not None]
        result = PeriodResult(*quarter, _fourth_quarter(revenues, year, nine, quarter, others=others),
                              _fourth_quarter(profits, year, nine, quarter))
        out.pop(quarter, None)
        if result.revenue is not None or result.profit is not None:
            out[quarter] = result
    return list(out.values())
