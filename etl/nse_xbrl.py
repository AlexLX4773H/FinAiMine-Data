"""Defensive, namespace-independent XBRL parsers for NSE shareholding and financial results."""

import math
from dataclasses import dataclass, replace
from datetime import date
from typing import Any, Optional

from lxml import etree

MAX_XML_BYTES = 5 * 1024 * 1024
SUM_TOLERANCE_PP = 0.05

_SHAREHOLDING_MEMBERS: dict[str, str] = {
    "InstitutionsDomesticMember": "dii",
    "InstitutionsForeignMember": "fii",
    "ShareholdingOfPromoterAndPromoterGroupMember": "promoter",
    "PublicShareholdingMember": "public",
    "EmployeeBenefitsTrustsMember": "trust",
    "MutualFundsOrUTIMember": "mf",
    "MutualFundsOrUtiMember": "mf",
    "GovernmentsMember": "gov",
    "GovermentsMember": "gov",
    "ShareholdingPatternMember": "total",
}

_REVENUE_TAGS = ("RevenueFromOperations", "InterestEarned")
_OTHER_INCOME_TAGS = ("OtherIncome",)
_TOTAL_INCOME_TAGS = ("Income", "TotalIncome")
_PROFIT_TAGS = (
    "ProfitLossForPeriod",
    "ProfitLossForThePeriod",
    "ProfitLossFromOrdinaryActivitiesAfterTax",
    "ProfitLossAfterTaxesMinorityInterestAndShareOfProfitLossOfAssociates",
    "ConsolidatedNetProfitLossForThePeriod",
    "ProfitLossAfterTaxAndExtraordinaryItems",  # life insurers
)
_OWNERS_PROFIT_TAGS = ("ProfitOrLossAttributableToOwnersOfParent",)
_EPS_TAGS = (
    "BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
    "BasicEarningsLossPerShareFromContinuingOperations",
    "BasicEarningsPerShare",
    "BasicEarningsPerShareAfterExtraordinaryItems",
    "BasicEarningsPerShareBeforeExtraordinaryItems",
    "BasicAndDilutedEPSAfterExtraordinaryItemsNetOfTaxExpenseForThePeriodNotToBeAnnualized",  # life insurers
)
_FACE_VALUE_TAGS = ("FaceValueOfEquityShareCapital",)
_PAID_UP_TAGS = ("PaidUpValueOfEquityShareCapital",)
_EQUITY_TAGS = ("Equity", "TotalEquity")
# Banks and life insurers report no Equity line, only share capital and reserves.
_CAPITAL_TAGS = ("Capital", "ShareCapital")
_RESERVES_TAGS = ("ReservesAndSurplus",)
_DEPOSIT_TAGS = ("Deposits",)
_OWNERS_EQUITY_TAGS = ("EquityAttributableToOwnersOfParent",)
_CURRENT_BORROWINGS_TAGS = ("BorrowingsCurrent",)
_NONCURRENT_BORROWINGS_TAGS = ("BorrowingsNoncurrent",)
_TOTAL_DEBT_TAGS = ("Borrowings",)


class XbrlParseError(ValueError):
    """Raised when an XBRL document is oversized, malformed, or unsafe."""


@dataclass(frozen=True)
class ShareholdingParsed:
    promoters_pct: Optional[float]
    public_reported_pct: Optional[float]
    employee_trusts_pct: Optional[float]
    dii_pct: Optional[float]
    fii_pct: Optional[float]
    public_pct: Optional[float]
    mutual_funds_pct: Optional[float]
    government_pct: Optional[float]
    coverage: str  # complete | partial | invalid
    total_pct: Optional[float] = None


@dataclass(frozen=True)
class FinancialResultParsed:
    period_start: Optional[str]
    period_end: str
    period_type: str  # quarter | year
    consolidated: bool
    revenue: Optional[float]
    other_income: Optional[float]
    total_income: Optional[float]
    profit: Optional[float]
    owners_profit: Optional[float]
    basic_eps: Optional[float]
    equity: Optional[float]
    owners_equity: Optional[float]
    paid_up_capital: Optional[float]
    face_value: Optional[float]
    current_borrowings: Optional[float]
    noncurrent_borrowings: Optional[float]
    total_debt: Optional[float]
    coverage: str  # complete | partial | invalid
    derived_from_ytd: bool = False


def _parse_xml_root(xml_bytes: bytes) -> etree._Element:
    if not xml_bytes or len(xml_bytes) > MAX_XML_BYTES:
        raise XbrlParseError(f"XML size out of bounds ({len(xml_bytes) if xml_bytes else 0} bytes)")
    upper = xml_bytes.upper()
    if b"<!ENTITY" in upper:
        raise XbrlParseError("XML entity declarations are not permitted")
    parser = etree.XMLParser(
        resolve_entities=False,
        no_network=True,
        huge_tree=False,
        load_dtd=False,
        dtd_validation=False,
        recover=False,
    )
    try:
        return etree.fromstring(xml_bytes, parser=parser)
    except etree.XMLSyntaxError as exc:
        raise XbrlParseError(f"Malformed XML: {exc}") from exc


def _localname(tag: Any) -> str:
    if not isinstance(tag, str):
        return ""
    return etree.QName(tag).localname


def _is_nil(elem: etree._Element) -> bool:
    for key, val in elem.attrib.items():
        if key.endswith("}nil") or key == "nil":
            return str(val).strip().lower() in ("true", "1")
    return False


def _to_float(raw: Any) -> Optional[float]:
    if raw is None:
        return None
    text = str(raw).strip().replace(",", "")
    if not text or text == "-":
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def _parse_iso_date(text: Optional[str]) -> Optional[date]:
    if not text:
        return None
    raw = text.strip()[:10]
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return None


def _round4(value: Optional[float]) -> Optional[float]:
    return None if value is None else round(value, 4)


def _in_pct_range(value: Optional[float]) -> bool:
    return value is not None and -SUM_TOLERANCE_PP <= value <= 100.0 + SUM_TOLERANCE_PP


def _clamp_pct(value: float) -> float:
    return round(max(0.0, min(100.0, value)), 4)


def parse_shareholding_xbrl(
    xml_bytes: bytes,
    *,
    master_promoters: Optional[float] = None,
    master_public: Optional[float] = None,
) -> ShareholdingParsed:
    """Parse an NSE shareholding XBRL document defensively into percentage-point values."""
    root = _parse_xml_root(xml_bytes)

    ctx_map: dict[str, str] = {}
    for ctx in root.iter("{*}context"):
        ctx_id = ctx.get("id")
        if not ctx_id:
            continue
        if next(ctx.iter("{*}typedMember"), None) is not None:
            continue
        members = [(m.text or "").split(":")[-1].strip() for m in ctx.iter("{*}explicitMember")]
        if len(members) == 1 and members[0] in _SHAREHOLDING_MEMBERS:
            ctx_map[ctx_id] = _SHAREHOLDING_MEMBERS[members[0]]

    raw_vals: dict[str, float] = {}
    for elem in root:
        if _localname(elem.tag) != "ShareholdingAsAPercentageOfTotalNumberOfShares":
            continue
        if _is_nil(elem):
            continue
        role = ctx_map.get(elem.get("contextRef") or "")
        if role is None:
            continue
        val = _to_float(elem.text)
        if val is not None and role not in raw_vals:
            raw_vals[role] = val

    # Decide fraction vs percent at the document level using total or anchor maxima.
    scale = 1.0
    if "total" in raw_vals:
        if raw_vals["total"] <= 1.0001:
            scale = 100.0
    else:
        anchors = [raw_vals[k] for k in ("dii", "fii", "promoter", "public") if k in raw_vals]
        if anchors and max(anchors) <= 1.0001:
            scale = 100.0

    scaled = {k: v * scale for k, v in raw_vals.items()}

    prom = scaled.get("promoter")
    if prom is None:
        prom = _to_float(master_promoters)
    pub_reported = scaled.get("public")
    if pub_reported is None:
        pub_reported = _to_float(master_public)
    dii = scaled.get("dii")
    fii = scaled.get("fii")
    trust = scaled.get("trust")
    mf = scaled.get("mf")
    gov = scaled.get("gov")
    total = scaled.get("total")

    # Sanity-check individual components.
    if prom is not None and not _in_pct_range(prom):
        prom = None
    if pub_reported is not None and not _in_pct_range(pub_reported):
        pub_reported = None
    if dii is not None and not _in_pct_range(dii):
        dii = None
    if fii is not None and not _in_pct_range(fii):
        fii = None
    if trust is not None and not _in_pct_range(trust):
        trust = None
    if mf is not None and not _in_pct_range(mf):
        mf = None
    if gov is not None and not _in_pct_range(gov):
        gov = None

    public_pct: Optional[float] = None
    coverage = "invalid"
    if prom is not None and dii is not None and fii is not None:
        residual = 100.0 - prom - dii - fii
        if -SUM_TOLERANCE_PP <= residual <= 100.0 + SUM_TOLERANCE_PP:
            public_pct = _clamp_pct(residual)
            coverage = "complete"
        else:
            coverage = "invalid"
    elif any(v is not None for v in (prom, pub_reported, dii, fii)):
        coverage = "partial"

    return ShareholdingParsed(
        promoters_pct=None if prom is None else _clamp_pct(prom),
        public_reported_pct=None if pub_reported is None else _clamp_pct(pub_reported),
        employee_trusts_pct=_round4(trust),
        dii_pct=None if dii is None else _clamp_pct(dii),
        fii_pct=None if fii is None else _clamp_pct(fii),
        public_pct=public_pct,
        mutual_funds_pct=_round4(mf),
        government_pct=_round4(gov),
        coverage=coverage,
        total_pct=_round4(total),
    )


def _unit_kind(unit_elem: etree._Element) -> str:
    numer_measures = [
        (m.text or "").split(":")[-1].strip().lower()
        for m in unit_elem.findall(".//{*}unitNumerator/{*}measure")
    ]
    denom_measures = [
        (m.text or "").split(":")[-1].strip().lower()
        for m in unit_elem.findall(".//{*}unitDenominator/{*}measure")
    ]
    if numer_measures and denom_measures:
        if any("inr" in m for m in numer_measures) and any("share" in m for m in denom_measures):
            return "inr_per_share"
        return "other"
    measures = [(m.text or "").split(":")[-1].strip().lower() for m in unit_elem.findall("{*}measure")]
    if any(m == "inr" or m.endswith("inr") for m in measures):
        return "inr"
    if any("share" in m for m in measures):
        return "shares"
    if any(m == "pure" for m in measures):
        return "pure"
    return "other"


@dataclass(frozen=True)
class _ContextInfo:
    ctx_id: str
    start: Optional[date]
    end: Optional[date]
    instant: Optional[date]


def _parse_dimensionless_contexts(root: etree._Element) -> dict[str, _ContextInfo]:
    out: dict[str, _ContextInfo] = {}
    for ctx in root.iter("{*}context"):
        ctx_id = ctx.get("id")
        if not ctx_id:
            continue
        if next(ctx.iter("{*}explicitMember"), None) is not None:
            continue
        if next(ctx.iter("{*}typedMember"), None) is not None:
            continue
        start = _parse_iso_date(ctx.findtext(".//{*}startDate"))
        end = _parse_iso_date(ctx.findtext(".//{*}endDate"))
        instant = _parse_iso_date(ctx.findtext(".//{*}instant"))
        out[ctx_id] = _ContextInfo(ctx_id=ctx_id, start=start, end=end, instant=instant)
    return out


def _reported_periods(root: etree._Element, contexts: dict[str, _ContextInfo]) -> dict[str, _ContextInfo]:
    """Correct the OneD (quarter) and FourD (year to date) periods from the filing's own date facts.

    Filings up to 2024 give FourD the quarter's dates in its context, or leave both contexts out, and
    state the real period in DateOfStartOfReportingPeriod / DateOfEndOfReportingPeriod. Banks omit the
    start date: a quarter is then three months, and a March year to date starts on 1 April.
    """
    dates: dict[tuple[str, str], Optional[date]] = {}
    for elem in root:
        name = _localname(elem.tag)
        if name in ("DateOfStartOfReportingPeriod", "DateOfEndOfReportingPeriod"):
            dates.setdefault((elem.get("contextRef") or "", name), _parse_iso_date(elem.text))

    dimensional = {ctx.get("id") for ctx in root.iter("{*}context")} - set(contexts)
    out = dict(contexts)
    for cid in ("OneD", "FourD"):
        end = dates.get((cid, "DateOfEndOfReportingPeriod"))
        if end is None or cid in dimensional:
            continue
        start = dates.get((cid, "DateOfStartOfReportingPeriod"))
        if start is None and cid == "OneD":
            first_month = end.month - 2
            start = date(end.year, first_month, 1) if first_month >= 1 else None
        elif start is None and end.month == 3:
            start = date(end.year - 1, 4, 1)
        if start is not None:
            out[cid] = _ContextInfo(ctx_id=cid, start=start, end=end, instant=None)
    return {cid: replace(info, start=_unswapped_start(info.start)) for cid, info in out.items()}


def _unswapped_start(start: Optional[date]) -> Optional[date]:
    """Some filings swap day and month: a period starting "4 January" really starts on 1 April."""
    if start is not None and start.month == 1 and start.day in (4, 7, 10):
        return date(start.year, start.day, 1)
    return start


def _duration_kind(start: Optional[date], end: Optional[date]) -> Optional[str]:
    if start is None or end is None or end < start:
        return None
    days = (end - start).days + 1
    if 75 <= days <= 105:
        return "quarter"
    if 350 <= days <= 380:
        return "year"
    if 160 <= days <= 290:
        return "ytd"
    return None


def _is_nine_month_ytd(start: Optional[date], end: Optional[date]) -> bool:
    if start is None or end is None:
        return False
    days = (end - start).days + 1
    return 260 <= days <= 290


def _pick_first(facts: dict[str, float], names: tuple[str, ...]) -> Optional[float]:
    for name in names:
        if name in facts:
            return facts[name]
    return None


def _ctx_rank(ctx_id: str, preferred: tuple[str, ...]) -> tuple[int, str]:
    for i, token in enumerate(preferred):
        if token in ctx_id:
            return (i, ctx_id)
    return (len(preferred), ctx_id)


def _merge_facts(
    by_ctx: dict[str, dict[str, float]],
    ctx_ids: list[str],
    preferred: tuple[str, ...],
) -> dict[str, float]:
    merged: dict[str, float] = {}
    for cid in sorted(ctx_ids, key=lambda c: _ctx_rank(c, preferred)):
        for name, val in by_ctx.get(cid, {}).items():
            merged.setdefault(name, val)
    return merged


def _acceptable_unit(tag: str, unit_kind: Optional[str]) -> bool:
    if unit_kind is None:
        return True
    if tag in _EPS_TAGS or tag in _FACE_VALUE_TAGS:
        return unit_kind in ("inr_per_share", "inr", "pure")
    return unit_kind in ("inr", "pure")


def _extract_result_row(
    start: Optional[date],
    end: date,
    period_type: str,
    consolidated: bool,
    dur_facts: dict[str, float],
    bs_facts: dict[str, float],
    *,
    derived_from_ytd: bool = False,
) -> FinancialResultParsed:
    revenue = _pick_first(dur_facts, _REVENUE_TAGS)
    other_income = _pick_first(dur_facts, _OTHER_INCOME_TAGS)
    total_income = _pick_first(dur_facts, _TOTAL_INCOME_TAGS)
    if total_income is None and revenue is not None and other_income is not None:
        total_income = revenue + other_income

    profit = _pick_first(dur_facts, _PROFIT_TAGS)
    owners_profit = _pick_first(dur_facts, _OWNERS_PROFIT_TAGS)
    basic_eps = _pick_first(dur_facts, _EPS_TAGS)
    face_value = _pick_first(dur_facts, _FACE_VALUE_TAGS)
    if face_value is None:
        face_value = _pick_first(bs_facts, _FACE_VALUE_TAGS)
    paid_up_capital = _pick_first(dur_facts, _PAID_UP_TAGS)
    if paid_up_capital is None:
        paid_up_capital = _pick_first(bs_facts, _PAID_UP_TAGS)

    equity = _pick_first(bs_facts, _EQUITY_TAGS)
    capital, reserves = _pick_first(bs_facts, _CAPITAL_TAGS), _pick_first(bs_facts, _RESERVES_TAGS)
    if equity is None and capital is not None and reserves is not None:
        equity = capital + reserves
    owners_equity = _pick_first(bs_facts, _OWNERS_EQUITY_TAGS)
    current_borrowings = _pick_first(bs_facts, _CURRENT_BORROWINGS_TAGS)
    noncurrent_borrowings = _pick_first(bs_facts, _NONCURRENT_BORROWINGS_TAGS)
    total_debt = _pick_first(bs_facts, _TOTAL_DEBT_TAGS)
    if total_debt is None and current_borrowings is not None and noncurrent_borrowings is not None:
        total_debt = current_borrowings + noncurrent_borrowings
    if any(tag in bs_facts for tag in _DEPOSIT_TAGS):
        total_debt = None  # a bank funds itself with deposits, so its borrowings alone mislead

    if total_income is not None and profit is not None:
        coverage = "complete"
    elif any(v is not None for v in (total_income, revenue, profit, owners_profit, equity, owners_equity)):
        coverage = "partial"
    else:
        coverage = "invalid"

    return FinancialResultParsed(
        period_start=start.isoformat() if start is not None else None,
        period_end=end.isoformat(),
        period_type=period_type,
        consolidated=consolidated,
        revenue=revenue,
        other_income=other_income,
        total_income=total_income,
        profit=profit,
        owners_profit=owners_profit,
        basic_eps=basic_eps,
        equity=equity,
        owners_equity=owners_equity,
        paid_up_capital=paid_up_capital,
        face_value=face_value,
        current_borrowings=current_borrowings,
        noncurrent_borrowings=noncurrent_borrowings,
        total_debt=total_debt,
        coverage=coverage,
        derived_from_ytd=derived_from_ytd,
    )


def _subtract_ytd(fy: dict[str, float], ytd: dict[str, float]) -> dict[str, float]:
    out: dict[str, float] = {}
    for tags in (_REVENUE_TAGS, _OTHER_INCOME_TAGS, _TOTAL_INCOME_TAGS, _PROFIT_TAGS, _OWNERS_PROFIT_TAGS):
        for tag in tags:
            if tag in fy and tag in ytd:
                out[tag] = fy[tag] - ytd[tag]
    for tag in (*_FACE_VALUE_TAGS, *_PAID_UP_TAGS):
        if tag in fy:
            out[tag] = fy[tag]
    return out


def parse_results_xbrl(
    xml_bytes: bytes,
    *,
    consolidated_hint: Optional[bool] = None,
) -> list[FinancialResultParsed]:
    """Parse an NSE financial results XBRL document into quarter/year rows."""
    root = _parse_xml_root(xml_bytes)
    contexts = _reported_periods(root, _parse_dimensionless_contexts(root))
    units: dict[str, str] = {}
    for u in root.iter("{*}unit"):
        uid = u.get("id")
        if uid:
            units[uid] = _unit_kind(u)

    all_tags = frozenset(
        _REVENUE_TAGS
        + _OTHER_INCOME_TAGS
        + _TOTAL_INCOME_TAGS
        + _PROFIT_TAGS
        + _OWNERS_PROFIT_TAGS
        + _EPS_TAGS
        + _FACE_VALUE_TAGS
        + _PAID_UP_TAGS
        + _EQUITY_TAGS
        + _CAPITAL_TAGS
        + _RESERVES_TAGS
        + _DEPOSIT_TAGS
        + _OWNERS_EQUITY_TAGS
        + _CURRENT_BORROWINGS_TAGS
        + _NONCURRENT_BORROWINGS_TAGS
        + _TOTAL_DEBT_TAGS
    )

    by_ctx: dict[str, dict[str, float]] = {}
    detected_consolidated: Optional[bool] = None
    for elem in root:
        name = _localname(elem.tag)
        if not name:
            continue
        ctx_id = elem.get("contextRef") or ""
        if ctx_id not in contexts:
            continue
        if name == "NatureOfReportStandaloneConsolidated":
            text = (elem.text or "").strip().lower()
            if "standalone" in text or "non-consolidated" in text:
                detected_consolidated = False
            elif "consolidated" in text:
                detected_consolidated = True
            continue
        if name not in all_tags or _is_nil(elem):
            continue
        unit_ref = elem.get("unitRef")
        if not _acceptable_unit(name, units.get(unit_ref) if unit_ref else None):
            continue
        val = _to_float(elem.text)
        if val is None:
            continue
        if elem.get("sign") == "-":
            val = -abs(val)
        by_ctx.setdefault(ctx_id, {}).setdefault(name, val)

    consolidated = detected_consolidated if detected_consolidated is not None else consolidated_hint
    if consolidated is None:
        return []

    dur_groups: dict[tuple[date, date, str], list[str]] = {}
    inst_groups: dict[date, list[str]] = {}
    for cid, info in contexts.items():
        if cid not in by_ctx:
            continue
        if info.instant is not None:
            inst_groups.setdefault(info.instant, []).append(cid)
        elif info.start is not None and info.end is not None:
            dk = _duration_kind(info.start, info.end)
            if dk is not None:
                dur_groups.setdefault((info.start, info.end, dk), []).append(cid)

    results: list[FinancialResultParsed] = []
    quarters_by_end: dict[date, FinancialResultParsed] = {}
    years_by_span: dict[tuple[date, date], dict[str, float]] = {}
    ytd9_by_start: dict[date, tuple[date, dict[str, float]]] = {}

    for (start, end, dk), cids in sorted(dur_groups.items(), key=lambda item: (item[0][1], item[0][2])):
        preferred = ("OneD", "TwoD") if dk == "quarter" else ("FourD", "ThreeD")
        dur_facts = _merge_facts(by_ctx, cids, preferred)
        bs_facts = _merge_facts(by_ctx, inst_groups.get(end, []), ("OneI", "TwoI"))
        if dk == "quarter":
            row = _extract_result_row(start, end, "quarter", consolidated, dur_facts, bs_facts)
            if row.coverage != "invalid":
                results.append(row)
                quarters_by_end[end] = row
        elif dk == "year":
            years_by_span[(start, end)] = dur_facts
            row = _extract_result_row(start, end, "year", consolidated, dur_facts, bs_facts)
            if row.coverage != "invalid":
                results.append(row)
        elif dk == "ytd" and _is_nine_month_ytd(start, end):
            ytd9_by_start[start] = (end, dur_facts)

    # Derive Q4 = FY - 9M when both are in the same filing and no explicit Q4 quarter exists.
    for (fy_start, fy_end), fy_facts in years_by_span.items():
        if fy_end in quarters_by_end:
            continue
        ytd = ytd9_by_start.get(fy_start)
        if ytd is None:
            continue
        ytd_end, ytd_facts = ytd
        if not (60 <= (fy_end - ytd_end).days <= 105):
            continue
        q4_start = date.fromordinal(ytd_end.toordinal() + 1)
        q4_facts = _subtract_ytd(fy_facts, ytd_facts)
        bs_facts = _merge_facts(by_ctx, inst_groups.get(fy_end, []), ("OneI", "TwoI"))
        row = _extract_result_row(
            q4_start, fy_end, "quarter", consolidated, q4_facts, bs_facts, derived_from_ytd=True
        )
        if row.coverage != "invalid":
            results.append(row)

    # If a filing had only balance-sheet instant facts and no duration facts, skip (not a result period).
    return results
