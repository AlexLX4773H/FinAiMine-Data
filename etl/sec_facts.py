"""Which figures in a company's SEC facts are its revenue and its profit.

Companies name both in many ways, and a name can also stand for a part of the whole or for a slip in a filing. Each
possible meaning is a *measure*: its figures by period, with every value they have had. The year decides: its measure is
also used for its quarters, and a fourth quarter has to be of the same measure and restatement.
"""

import math
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from statistics import median
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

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
# Preferred dividends above this part of what the company usually earns are more likely a wrong minority share.
PREFERRED_SHARE = 0.35
RESTATED_SHARE = 0.1  # an earlier value further away than this isn't a restatement but another figure
COMMON_PROFIT_TAG = "NetIncomeLossAvailableToCommonStockholdersBasic"

ALLOWED_FORM_RE = re.compile(r"^10-[KQ]T?(?:/A)?$")
QUARTER_DAYS = (80, 100)
NINE_MONTH_DAYS = (260, 285)  # the year without its last quarter
# Retailers and PepsiCo split a year into three quarters of 12 weeks and one of 16 or 17 (Kroger's first, Costco's last).
# Only exactly these: other long periods start with a merger (TKO, 2023) or a new fiscal year (FedEx, 2025).
LONG_QUARTER_WEEKS = (16, 17)
WEEKS_BEFORE_A_LONG_QUARTER = 36
YEAR_DAYS = (350, 380)
# This many different quarters and nine months inside a year show that a measure is also in the quarterly reports.
QUARTERLY_FIGURES = 3
FIRST_YEAR, LAST_YEAR, LARGEST = 1990, 2100, 1e15  # anything outside is a slip in a filing
SMALL_SHARE = 0.01  # better the profit with this much of minorities than a profit of another kind
SAME = 0.005  # two figures this close are one figure, rounded differently
ADDS_UP = 0.001  # a fourth quarter may differ from the year less nine months by this part of the year
ROUNDING = 0.0005  # two sums this close differ only by rounding, or by one million if they are in whole millions
MILLION = 1e6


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
    except (TypeError, ValueError, OverflowError):
        return None
    return val if math.isfinite(val) and abs(val) <= LARGEST else None


def _kind(days: int) -> Optional[str]:
    for kind, (low, high) in (("quarter", QUARTER_DAYS), ("nine_months", NINE_MONTH_DAYS), ("year", YEAR_DAYS)):
        if low <= days <= high:
            return kind
    if days + 1 in [7 * weeks for weeks in LONG_QUARTER_WEEKS]:
        return "quarter"
    return "nine_months" if days + 1 == 7 * WEEKS_BEFORE_A_LONG_QUARTER else None


def _same(a: float, b: float) -> bool:
    return abs(a - b) <= SAME * abs(b)


def _equal(a: float, b: float) -> bool:
    return abs(a - b) <= max(ROUNDING * abs(b), MILLION if a % MILLION == b % MILLION == 0 else 0)


def _in_filing_order(items: Sequence[Filed]) -> list[Filed]:
    return sorted(items, key=lambda it: (it.filed, it.accn))


def _first_day(items: Sequence[Filed]) -> Optional[str]:
    return next((it.filed for it in items if it.filed), None)


def _inside(period: Period, year: Period) -> bool:
    return period[0] != "year" and year[1] - timedelta(days=7) <= period[1] and period[2] <= year[2] + timedelta(days=7)


def _measure(us_gaap: Mapping[str, Any], tag: str, *, can_repeat: bool = False) -> Measure:
    """The valid 10-K and 10-Q dollar figures of one tag. Yearly figures only from yearly reports.

    ``can_repeat``: a part of the year can really have the year's amount (the minorities' share, often the same small one).
    """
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
        if kind is None or not FIRST_YEAR < end.year < LAST_YEAR or (kind == "year" and not form.startswith("10-K")):
            continue
        found[kind, start, end].append(
            Filed(val, form, str(item.get("filed") or "").strip()[:10], str(item.get("accn") or "").strip()))

    if can_repeat:
        return {key: _in_filing_order(items) for key, items in found.items()}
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
        by_filing = [{it.accn: it for it in measure[key] if it.accn} for measure in measures]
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

def _usual_profit(whole: Measure, key: Period) -> float:
    """The largest profit or loss of such a period within a year: one weak quarter says little about the dividends."""
    return max(abs(items[-1].val) for (kind, _, end), items in whole.items()
               if kind == key[0] and abs((end - key[2]).days) <= YEAR_DAYS[1])


def _owners_profit(whole: Measure, minorities: Mapping[str, Measure], net: Measure, common: Measure) -> Measure:
    """The whole profit less the minorities' share, where it is clear what that share is.

    Net income tells which reading is right if it is one of them. It can also be the common profit (Invesco) or a slip
    (American Electric Power), so it doesn't count otherwise. Then the profit for common shareholders tells: they are equal, or differ by preferred dividends if
    the general minority tag has the share. Anything else is unknown (only one of two parts).
    """
    readings = [
        _combine([whole, *(minorities[tag] for tag in tags)], lambda profit, *shares: profit - sum(shares))
        for tags in MINORITY_SHARES
    ]
    readings.append(_combine([whole, minorities[MINORITY_TAG]], lambda profit, share: profit - abs(share)))  # wrong sign (Freeport)
    shares_by_end = [(key[2], abs(items[-1].val), tag) for tag, share in minorities.items() for key, items in share.items()]
    out: Measure = {}
    for key, items in whole.items():
        profit = items[-1].val
        shares = [val for share in minorities.values() if key in share and (val := abs(share[key][-1].val))]
        near = [(val, tag) for end, val, tag in shares_by_end if val and abs((end - key[2]).days) <= YEAR_DAYS[1]]
        around = [val for val, _ in near]
        # Without a share for this period, the periods around it tell whether the company has minorities at all.
        without = items if all(val <= SAME * abs(profit) for val in shares or around) else None
        general = readings[0].get(key)
        # If the whole profit was revised after the last report with a share, it can now be the owners' (IFF).
        then = _known_by(items, general[-1].filed) if general else None
        revised = [items] if then is None or then.val != profit else []
        possible = [*(r[key] for r in readings if key in r), *revised] if key in net else []
        named = [reading for reading in possible if abs(reading[-1].val - net[key][-1].val) < 1]
        if named:
            match = named[0]
        elif key in common:
            target = common[key][-1].val
            match = min((r[key] for r in [*readings, whole] if key in r), key=lambda r: abs(r[-1].val - target))
            unknown_but_small = items if all(val <= SMALL_SHARE * abs(profit) for val in around) else None
            if {tag for _, tag in near} == {MINORITY_TAG} and (general or unknown_but_small):
                # Nothing but the general tag: it is the whole share, and the common profit can be of another kind (PNC's
                # is without the business it sold). Only its sign can be wrong.
                match = match if _equal(match[-1].val, target) else general or unknown_but_small
            elif not _equal(match[-1].val, target):
                most = PREFERRED_SHARE * _usual_profit(whole, key)
                least = 0 if around else -most  # without minorities there is nothing to mistake (CME)
                match = next((r for r in (general, without) if r and least <= r[-1].val - target <= most), None)
        else:
            match = without or general
        if match is not None:  # a first filing can have the minorities' share with the wrong sign
            out[key] = [it for it in match if abs(it.val - match[-1].val) <= RESTATED_SHARE * abs(match[-1].val)]
    return out


def _profit_measures(us_gaap: Mapping[str, Any]) -> list[Measure]:
    """What can stand for the profit that belongs to the company's owners, best first."""
    net, common = _measure(us_gaap, PROFIT_TAG), _measure(us_gaap, COMMON_PROFIT_TAG)
    minorities = {tag: _measure(us_gaap, tag, can_repeat=True) for tag in (MINORITY_TAG, FIXED_MINORITY_TAG, REDEEMABLE_MINORITY_TAG)}
    return [net, _owners_profit(_measure(us_gaap, PROFIT_WITH_MINORITIES_TAG), minorities, net, common), common]


# --------------------------------------------------------------------------- the figure of a period

def _first_with(measures: Sequence[Measure], key: Period) -> Optional[int]:
    return next((n for n, measure in enumerate(measures) if key in measure), None)


def _years_measure(measures: Sequence[Measure], key: Period) -> Optional[int]:
    """The measure of the fiscal year a quarter is in; before that year is filed, the one of the year before."""
    years = {year for measure in measures for year in measure if year[0] == "year"}
    around = [year for year in years if _inside(key, year)] or [year for year in years if year[2] < key[2]]
    return _first_with(measures, max(around, key=lambda year: (year[2], year[1]))) if around else None


def _choose(measures: Sequence[Measure], key: Period) -> Optional[Figure]:
    index = _years_measure(measures, key) if key[0] == "quarter" else None
    if index is None or key not in measures[index]:
        index = _first_with(measures, key)
    if index is None:
        return None
    items = measures[index][key]
    return Figure(items[-1].val, items[-1], _first_public(measures, key, items))


def _first_public(measures: Sequence[Measure], key: Period, items: Sequence[Filed]) -> Optional[str]:
    """The first day with any of these amounts for the period, also under another name."""
    amounts = {it.val for it in items}
    days = [day for measure in measures if (day := _first_day([it for it in measure.get(key, ()) if it.val in amounts]))]
    return min(days, default=None)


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


def _by_quarters(measure: Measure, year: Period, given: Period, direct: Sequence[Measure]) -> list[tuple[Filed, Filed, bool]]:
    """The fourth quarter in every report that gives the year and its first three quarters, the newest first.

    All of them are of one restatement, so this is the surest source. Each item: the year, the fourth quarter, and whether
    it had to be calculated because the report doesn't give it. If it gives one that doesn't add up, its quarters are
    something else (Xcel's without a charge, in 2021).
    """
    out = []
    for whole in reversed(measure.get(year, ())):
        in_report = lambda items: next((it for it in items if it.accn == whole.accn), None)
        quarters = {key[2]: it.val for key, items in measure.items()
                    if key[0] == "quarter" and _inside(key, year) and key[2] < given[1] and (it := in_report(items))}
        if whole.accn and len(quarters) == 3:
            rest = whole.val - sum(quarters.values())
            own = next((it for named in direct if (it := in_report(named.get(given, ())))), None)
            if own is None:
                out.append((whole, Filed(rest, whole.form, whole.filed, whole.accn), True))
            elif abs(own.val - rest) <= max(ADDS_UP * abs(whole.val), 2 * MILLION if own.val % MILLION == whole.val % MILLION == 0 else 0):
                out.append((whole, own, False))
    return out


def _fourth_quarter_day(measures: Sequence[Measure], year: Period, nine: Period, given: Period) -> Optional[str]:
    """The first day the quarter was given, or could be calculated from the year and the nine months."""
    days = [_first_day(measure.get(given, ())) for measure in measures]
    for measure in measures:
        both = [_first_day(measure.get(key, ())) for key in (year, nine)]
        days.append(max(both) if all(both) else None)
    return min((day for day in days if day), default=None)


def _fourth_quarter(measures: Sequence[Measure], year: Period, nine: Period, given: Period, *,
                    others: Sequence[float], is_revenue: bool) -> Optional[Figure]:
    """The fourth quarter, of the same measure and the same restatement as the year if possible.

    In this order: from a report with all four quarters; the year less the newest nine months, if the three quarters
    confirm them and a later report repeats the year unchanged, or if a given fourth quarter confirms them; the quarter's own figure if it adds up with the year less nine months;
    that difference. ``others`` are the year's other quarters. If a restatement leaves several possible fourth
    quarters of revenue, the one nearest to them is of the same business. Revenue above all of them together is the year's
    figure in the wrong place.
    """
    best = _first_with(measures, year)
    derived = _year_less_nine_months(measures, year, nine)
    published = min((day for day in (_fourth_quarter_day(measures, year, nine, given), derived and derived.filed) if day), default=None)
    direct = [measure[given][-1] for measure in measures if given in measure]
    if best is None:
        chosen = direct[0] if direct else None
    else:
        whole, part = measures[best][year][-1], measures[best].get(nine)
        tables = _by_quarters(measures[best], year, given, [measures[best], *measures[:best]])
        for table_year, quarter, calculated in tables:
            if _same(table_year.val, whole.val):
                return Figure(quarter.val, quarter, published, derived=calculated)
        restated = Filed(whole.val - part[-1].val, whole.form, whole.filed, whole.accn) if part else None
        confirmed = part is not None and len(others) == 3 and abs(sum(others) - part[-1].val) <= ADDS_UP * abs(whole.val)
        # The newest figures are of one restatement if the year was filed again after the nine months. If it wasn't, only
        # the other quarters can tell.
        fits = part is not None and (whole.filed >= part[-1].filed or (is_revenue and bool(others)) or (
            derived is None and confirmed))
        differences = [it for it in (derived, restated if fits else None) if it is not None]
        before = _known_by(measures[best][year], part[-1].filed) if confirmed else None
        # Revised nine months are usually followed by a revised year, so the year has to be filed again after them, unchanged.
        if before is not None and before.val == whole.val and whole.filed > part[-1].filed:
            differences = [restated]
        # If the year was revised as well, both can be for different reasons (AIG, 2022). A given fourth quarter tells.
        elif fits and part[-1].val != part[0].val and any(_equal(restated.val, given_figure.val) for given_figure in direct):
            differences = [restated]
        own = measures[best][given][-1] if given in measures[best] else None
        if own is not None and any(abs(own.val - it.val) <= ADDS_UP * abs(whole.val) for it in differences):
            chosen = own
        elif tables:
            return Figure(tables[0][1].val, tables[0][1], published, derived=tables[0][2])
        elif differences and is_revenue and others:
            chosen = min([*differences, *([own] if own else [])], key=lambda it: abs(it.val - median(others)))
        elif differences:
            chosen = differences[0]
        else:
            chosen = own or (direct[0] if direct else None)
        if chosen in differences:
            return Figure(chosen.val, chosen, published, derived=True)
    if chosen is None or (is_revenue and len(others) == 3 and chosen.val > sum(others) > 0):
        return None
    return Figure(chosen.val, chosen, published)


def _by_end(figures: Iterable[tuple[date, Optional[Figure]]]) -> list[float]:
    """The figures that exist, one for each last day."""
    return list({end: figure.val for end, figure in figures if figure is not None}.values())


def period_results(us_gaap: Mapping[str, Any], ticker: str) -> list[PeriodResult]:
    """Revenue and profit of every quarter and fiscal year. A period can come twice if filings give it two start dates."""
    revenues, profits = _revenue_measures(us_gaap, ticker), _profit_measures(us_gaap)
    keys = {key for measure in (*revenues, *profits) for key in measure}
    out: dict[Period, PeriodResult] = {
        key: PeriodResult(*key, _choose(revenues, key), _choose(profits, key))
        for key in sorted(keys) if key[0] != "nine_months"
    }
    done: dict[date, PeriodResult] = {}
    for year in sorted(key for key in keys if key[0] == "year"):
        _, start, end = year
        nines = [key for key in keys if key[0] == "nine_months" and key[1] == start
                 and _kind((end - key[2]).days - 1) == "quarter"]
        given = max((key for key in out if key[0] == "quarter" and key[2] == end), default=None)
        if not nines:
            continue
        nine = max(nines)
        quarter = given or ("quarter", nine[2] + timedelta(days=1), end)
        inside = [result for key, result in out.items() if _inside(key, year) and key[2] != end]
        revenue = _fourth_quarter(revenues, year, nine, quarter, is_revenue=True, others=_by_end(
            (result.end, result.revenue) for result in inside))
        profit = _fourth_quarter(profits, year, nine, quarter, is_revenue=False, others=_by_end(
            (result.end, result.profit) for result in inside))
        if end in done:  # the same year with another start date: only what the first one lacks
            revenue, profit = done[end].revenue or revenue, done[end].profit or profit
            out.pop(("quarter", done[end].start, end), None)
        out.pop(quarter, None)
        done[end] = PeriodResult(*quarter, revenue, profit)
        if revenue is not None or profit is not None:
            out[quarter] = done[end]
    return list(out.values())
