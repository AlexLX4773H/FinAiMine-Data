"""Data quality checks for NSE shareholding, financial results, and company profile tables."""

from typing import Mapping, Optional

import pandas as pd

from config.settings import TABLE_PATHS
from config.spark_config import read_delta_table


def filing_issues(table_paths: Optional[Mapping[str, str]] = None) -> list[str]:
    """Return human-readable QA issues found in Silver NSE filing tables."""
    paths = table_paths or TABLE_PATHS
    issues: list[str] = []

    sh = read_delta_table(paths["silver_shareholding"])
    if not sh.empty:
        if "coverage" in sh.columns:
            bad_cov = sh[~sh["coverage"].isin(["complete", "partial"])]
            if not bad_cov.empty:
                issues.append(f"silver_shareholding has {len(bad_cov)} rows with unexpected coverage.")
        complete = sh[sh["coverage"] == "complete"] if "coverage" in sh.columns else sh
        cols = ("promoters_pct", "dii_pct", "fii_pct", "public_pct")
        if all(c in complete.columns for c in cols) and not complete.empty:
            sums = complete[list(cols)].sum(axis=1, min_count=4)
            bad_sum = sums[(sums - 100.0).abs() > 0.1]
            if not bad_sum.empty:
                issues.append(f"silver_shareholding has {len(bad_sum)} complete rows not summing to 100%.")
            for col in cols:
                vals = pd.to_numeric(complete[col], errors="coerce")
                out_of_range = vals[(vals < 0) | (vals > 100)]
                if not out_of_range.empty:
                    issues.append(f"silver_shareholding.{col} has {len(out_of_range)} out-of-range values.")

    res = read_delta_table(paths["silver_financial_results"])
    if not res.empty:
        if "period_type" in res.columns:
            bad_pt = res[~res["period_type"].isin(["quarter", "year"])]
            if not bad_pt.empty:
                issues.append(f"silver_financial_results has {len(bad_pt)} rows with invalid period_type.")
        if "coverage" in res.columns:
            bad_cov = res[~res["coverage"].isin(["complete", "partial"])]
            if not bad_cov.empty:
                issues.append(f"silver_financial_results has {len(bad_cov)} rows with unexpected coverage.")

    return issues
