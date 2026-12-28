"""Unit tests for etl.nse_xbrl (shareholding and financial results XML parsing)."""

import pytest

from etl.nse_xbrl import XbrlParseError, parse_results_xbrl, parse_shareholding_xbrl


def _shp_xml(*, fraction: bool, prom: float, dii: float, fii: float, pub: float, mf: float | None = None,
             total: float | None = None, extra_typed: bool = False) -> bytes:
    scale = 1.0 if not fraction else 0.01
    tot = total if total is not None else (1.0 if fraction else 100.0)
    typed = ""
    if extra_typed:
        typed = """
        <xbrli:context id="c_typed">
          <xbrli:scenario>
            <xbrldi:typedMember dimension="d:Holder">HolderName</xbrldi:typedMember>
            <xbrldi:explicitMember dimension="d:Cat">in-bse-shp:InstitutionsForeignMember</xbrldi:explicitMember>
          </xbrli:scenario>
        </xbrli:context>
        <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="c_typed">0.99</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
        """
    mf_block = ""
    if mf is not None:
        mf_block = f"""
        <xbrli:context id="c_mf"><xbrli:scenario><xbrldi:explicitMember dimension="d:Cat">in-bse-shp:MutualFundsOrUTIMember</xbrldi:explicitMember></xbrli:scenario></xbrli:context>
        <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="c_mf">{mf * scale}</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
        """
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:xbrldi="http://xbrl.org/2006/xbrldi"
            xmlns:in-bse-shp="http://www.bseindia.com/xbrl/shp/2022-09-30">
  <xbrli:context id="c_tot"><xbrli:scenario><xbrldi:explicitMember dimension="d:Cat">in-bse-shp:ShareholdingPatternMember</xbrldi:explicitMember></xbrli:scenario></xbrli:context>
  <xbrli:context id="c_prom"><xbrli:scenario><xbrldi:explicitMember dimension="d:Cat">in-bse-shp:ShareholdingOfPromoterAndPromoterGroupMember</xbrldi:explicitMember></xbrli:scenario></xbrli:context>
  <xbrli:context id="c_dii"><xbrli:scenario><xbrldi:explicitMember dimension="d:Cat">in-bse-shp:InstitutionsDomesticMember</xbrldi:explicitMember></xbrli:scenario></xbrli:context>
  <xbrli:context id="c_fii"><xbrli:scenario><xbrldi:explicitMember dimension="d:Cat">in-bse-shp:InstitutionsForeignMember</xbrldi:explicitMember></xbrli:scenario></xbrli:context>
  <xbrli:context id="c_pub"><xbrli:scenario><xbrldi:explicitMember dimension="d:Cat">in-bse-shp:PublicShareholdingMember</xbrldi:explicitMember></xbrli:scenario></xbrli:context>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="c_tot">{tot}</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="c_prom">{prom * scale}</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="c_dii">{dii * scale}</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="c_fii">{fii * scale}</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  <in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares contextRef="c_pub">{pub * scale}</in-bse-shp:ShareholdingAsAPercentageOfTotalNumberOfShares>
  {mf_block}
  {typed}
</xbrli:xbrl>""".encode("utf-8")


def test_shareholding_fraction_and_typed_member_exclusion_swiggy():
    parsed = parse_shareholding_xbrl(
        _shp_xml(fraction=True, prom=0.0, dii=34.49, fii=8.86, pub=100.0, mf=21.5, extra_typed=True)
    )
    assert parsed.coverage == "complete"
    assert parsed.promoters_pct == 0.0
    assert parsed.dii_pct == 34.49
    assert parsed.fii_pct == 8.86
    assert parsed.public_pct == 56.65
    assert parsed.mutual_funds_pct == 21.5


def test_shareholding_percent_below_one_stays_small():
    parsed = parse_shareholding_xbrl(
        _shp_xml(fraction=False, prom=50.0, dii=0.42, fii=10.58, pub=50.0, total=100.0)
    )
    assert parsed.coverage == "complete"
    assert parsed.dii_pct == 0.42
    assert parsed.public_pct == 39.0


def test_shareholding_rejects_entity_declaration():
    bad = b'<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe "boom">]><root>&xxe;</root>'
    with pytest.raises(XbrlParseError):
        parse_shareholding_xbrl(bad)


def test_shareholding_contradiction_returns_invalid_null_residual():
    parsed = parse_shareholding_xbrl(_shp_xml(fraction=False, prom=60.0, dii=30.0, fii=20.0, pub=40.0, total=100.0))
    assert parsed.coverage == "invalid"
    assert parsed.public_pct is None


def test_results_parser_quarter_fy_derived_q4_and_prefers_total_profit():
    xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
            xmlns:in-capmkt="http://www.sebi.gov.in/xbrl/2025-01-31">
  <xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
  <xbrli:unit id="INRPerShare"><xbrli:divide><xbrli:unitNumerator><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unitNumerator><xbrli:unitDenominator><xbrli:measure>xbrli:shares</xbrli:measure></xbrli:unitDenominator></xbrli:divide></xbrli:unit>
  <xbrli:context id="OneD"><xbrli:period><xbrli:startDate>2026-07-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period></xbrli:context>
  <xbrli:context id="FourD"><xbrli:period><xbrli:startDate>2025-04-01</xbrli:startDate><xbrli:endDate>2026-03-31</xbrli:endDate></xbrli:period></xbrli:context>
  <xbrli:context id="NineM"><xbrli:period><xbrli:startDate>2025-04-01</xbrli:startDate><xbrli:endDate>2025-12-31</xbrli:endDate></xbrli:period></xbrli:context>
  <xbrli:context id="OneI"><xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period></xbrli:context>
  <xbrli:context id="FY_I"><xbrli:period><xbrli:instant>2026-03-31</xbrli:instant></xbrli:period></xbrli:context>
  <in-capmkt:NatureOfReportStandaloneConsolidated contextRef="OneD">Consolidated</in-capmkt:NatureOfReportStandaloneConsolidated>
  <in-capmkt:Income contextRef="OneD" unitRef="INR">77830000000</in-capmkt:Income>
  <in-capmkt:ProfitLossForPeriod contextRef="OneD" unitRef="INR">-9220000000</in-capmkt:ProfitLossForPeriod>
  <in-capmkt:ProfitOrLossAttributableToOwnersOfParent contextRef="OneD" unitRef="INR">-5000000000</in-capmkt:ProfitOrLossAttributableToOwnersOfParent>
  <in-capmkt:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations contextRef="OneD" unitRef="INRPerShare">-3.5</in-capmkt:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations>
  <in-capmkt:Equity contextRef="OneI" unitRef="INR">100000000000</in-capmkt:Equity>
  <in-capmkt:Income contextRef="FourD" unitRef="INR">200000000000</in-capmkt:Income>
  <in-capmkt:ProfitLossForPeriod contextRef="FourD" unitRef="INR">-20000000000</in-capmkt:ProfitLossForPeriod>
  <in-capmkt:Equity contextRef="FY_I" unitRef="INR">90000000000</in-capmkt:Equity>
  <in-capmkt:Income contextRef="NineM" unitRef="INR">140000000000</in-capmkt:Income>
  <in-capmkt:ProfitLossForPeriod contextRef="NineM" unitRef="INR">-14000000000</in-capmkt:ProfitLossForPeriod>
</xbrli:xbrl>"""
    rows = parse_results_xbrl(xml)
    by_key = {(r.period_type, r.period_end, r.derived_from_ytd): r for r in rows}
    q2 = by_key[("quarter", "2026-09-30", False)]
    assert q2.total_income == 77830000000.0
    assert q2.profit == -9220000000.0
    assert q2.owners_profit == -5000000000.0
    assert q2.equity == 100000000000.0
    assert q2.consolidated is True

    fy = by_key[("year", "2026-03-31", False)]
    assert fy.total_income == 200000000000.0
    assert fy.profit == -20000000000.0

    q4 = by_key[("quarter", "2026-03-31", True)]
    assert q4.total_income == 60000000000.0
    assert q4.profit == -6000000000.0
    assert q4.period_start == "2026-01-01"


def test_results_parser_bank_interest_earned_requires_other_income():
    xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
            xmlns:in-bse-fin="http://www.bseindia.com/xbrl/fin">
  <xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
  <xbrli:context id="OneD"><xbrli:period><xbrli:startDate>2026-07-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period></xbrli:context>
  <in-bse-fin:InterestEarned contextRef="OneD" unitRef="INR">900000</in-bse-fin:InterestEarned>
  <in-bse-fin:ProfitLossForPeriod contextRef="OneD" unitRef="INR">200000</in-bse-fin:ProfitLossForPeriod>
</xbrli:xbrl>"""
    rows = parse_results_xbrl(xml, consolidated_hint=True)
    assert len(rows) == 1
    assert rows[0].revenue == 900000.0
    assert rows[0].total_income is None
    assert rows[0].coverage == "partial"


def test_bank_equity_is_capital_plus_reserves_and_deposits_hide_borrowings():
    xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
            xmlns:in-bse-fin="http://www.bseindia.com/xbrl/fin">
  <xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
  <xbrli:context id="OneD"><xbrli:period><xbrli:startDate>2026-07-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period></xbrli:context>
  <xbrli:context id="OneI"><xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period></xbrli:context>
  <in-bse-fin:NatureOfReportStandaloneConsolidated contextRef="OneD">Non-Consolidated</in-bse-fin:NatureOfReportStandaloneConsolidated>
  <in-bse-fin:ProfitLossForThePeriod contextRef="OneD" unitRef="INR">200000</in-bse-fin:ProfitLossForThePeriod>
  <in-bse-fin:Capital contextRef="OneI" unitRef="INR">15000</in-bse-fin:Capital>
  <in-bse-fin:ReservesAndSurplus contextRef="OneI" unitRef="INR">600000</in-bse-fin:ReservesAndSurplus>
  <in-bse-fin:Deposits contextRef="OneI" unitRef="INR">3000000</in-bse-fin:Deposits>
  <in-bse-fin:Borrowings contextRef="OneI" unitRef="INR">590000</in-bse-fin:Borrowings>
</xbrli:xbrl>"""
    row = parse_results_xbrl(xml, consolidated_hint=None)[0]
    assert row.equity == 615000.0
    assert row.total_debt is None
    assert row.consolidated is False


def test_life_insurer_profit_eps_and_equity():
    xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
            xmlns:in-capmkt="http://www.sebi.gov.in/xbrl/in-capmkt">
  <xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
  <xbrli:context id="OneD"><xbrli:period><xbrli:startDate>2026-07-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period></xbrli:context>
  <xbrli:context id="OneI"><xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period></xbrli:context>
  <in-capmkt:Income contextRef="OneD" unitRef="INR">242000</in-capmkt:Income>
  <in-capmkt:ProfitLossAfterTaxAndExtraordinaryItems contextRef="OneD" unitRef="INR">5216</in-capmkt:ProfitLossAfterTaxAndExtraordinaryItems>
  <in-capmkt:BasicAndDilutedEPSAfterExtraordinaryItemsNetOfTaxExpenseForThePeriodNotToBeAnnualized contextRef="OneD">2.41</in-capmkt:BasicAndDilutedEPSAfterExtraordinaryItemsNetOfTaxExpenseForThePeriodNotToBeAnnualized>
  <in-capmkt:ShareCapital contextRef="OneI" unitRef="INR">21725</in-capmkt:ShareCapital>
  <in-capmkt:ReservesAndSurplus contextRef="OneI" unitRef="INR">169930</in-capmkt:ReservesAndSurplus>
</xbrli:xbrl>"""
    row = parse_results_xbrl(xml, consolidated_hint=True)[0]
    assert (row.profit, row.basic_eps, row.equity, row.coverage) == (5216.0, 2.41, 191655.0, "complete")


def _old_filing(start_fact: str) -> bytes:
    """A March filing as made up to 2024: FourD has no usable context, only its own date facts."""
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
            xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
            xmlns:in-bse-fin="http://www.bseindia.com/xbrl/fin">
  <xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
  <in-bse-fin:DateOfEndOfReportingPeriod contextRef="OneD">2022-03-31
  </in-bse-fin:DateOfEndOfReportingPeriod>
  <in-bse-fin:DateOfEndOfReportingPeriod contextRef="FourD">2022-03-31</in-bse-fin:DateOfEndOfReportingPeriod>
  {start_fact}
  <in-bse-fin:Income contextRef="OneD" unitRef="INR">230</in-bse-fin:Income>
  <in-bse-fin:ProfitLossForThePeriod contextRef="OneD" unitRef="INR">44</in-bse-fin:ProfitLossForThePeriod>
  <in-bse-fin:Income contextRef="FourD" unitRef="INR">861</in-bse-fin:Income>
  <in-bse-fin:ProfitLossForThePeriod contextRef="FourD" unitRef="INR">141</in-bse-fin:ProfitLossForThePeriod>
</xbrli:xbrl>""".encode()


@pytest.mark.parametrize("start_fact, year_start", [
    ("", "2021-04-01"),  # banks leave the start out
    ('<in-bse-fin:DateOfStartOfReportingPeriod contextRef="FourD">2021-04-01</in-bse-fin:DateOfStartOfReportingPeriod>',
     "2021-04-01"),
])
def test_old_filings_take_the_year_from_their_date_facts(start_fact, year_start):
    rows = {r.period_type: r for r in parse_results_xbrl(_old_filing(start_fact), consolidated_hint=True)}
    assert (rows["quarter"].period_start, rows["quarter"].total_income) == ("2022-01-01", 230.0)
    assert (rows["year"].period_start, rows["year"].total_income, rows["year"].profit) == (year_start, 861.0, 141.0)


def test_swapped_day_and_month_in_the_start_date_is_corrected():
    """HDFC Life's Dec 2025 filing starts its quarter on "10 January" and its nine months on "4 January"."""
    xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance" xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
            xmlns:f="http://www.sebi.gov.in/xbrl/in-capmkt">
  <xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
  <xbrli:context id="OneD"><xbrli:period><xbrli:startDate>2025-01-10</xbrli:startDate><xbrli:endDate>2025-12-31</xbrli:endDate></xbrli:period></xbrli:context>
  <xbrli:context id="FourD"><xbrli:period><xbrli:startDate>2025-01-04</xbrli:startDate><xbrli:endDate>2025-12-31</xbrli:endDate></xbrli:period></xbrli:context>
  <f:Income contextRef="OneD" unitRef="INR">100</f:Income>
  <f:ProfitLossForPeriod contextRef="OneD" unitRef="INR">10</f:ProfitLossForPeriod>
  <f:Income contextRef="FourD" unitRef="INR">300</f:Income>
  <f:ProfitLossForPeriod contextRef="FourD" unitRef="INR">30</f:ProfitLossForPeriod>
</xbrli:xbrl>"""
    rows = parse_results_xbrl(xml, consolidated_hint=True)
    assert [(r.period_type, r.period_start, r.period_end, r.profit) for r in rows] == [
        ("quarter", "2025-10-01", "2025-12-31", 10.0)
    ]
