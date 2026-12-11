"""Data-quality checks. A batch is loaded only if every "error" check passes.

Two gates:
  1. check_raw_schema   - before transforming: does the file still have the columns we need?
  2. check_clean_batch  - after transforming: is the clean data trustworthy?

"warn" checks are logged but do not block the load.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass

import pandas as pd

from . import config
from .transform import KEY_COLUMNS, NATURAL_KEY, TransformStats


@dataclass
class CheckResult:
    name: str
    passed: bool
    severity: str  # "error" blocks the batch, "warn" only logs
    detail: str

    def to_dict(self) -> dict:
        return asdict(self)


def failed_errors(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if not r.passed and r.severity == "error"]


# ---------------------------------------------------------------- gate 1: raw schema
def check_raw_schema(raw: pd.DataFrame) -> list[CheckResult]:
    missing = [c for c in config.REQUIRED_RAW_COLUMNS if c not in raw.columns]
    results = [CheckResult(
        name="schema_required_columns",
        passed=not missing,
        severity="error",
        detail="all required columns present" if not missing else f"missing columns: {missing}",
    )]
    return results


# ---------------------------------------------------------------- gate 2: clean batch
def check_clean_batch(df: pd.DataFrame, stats: TransformStats, year: int, month: int
                      ) -> list[CheckResult]:
    r: list[CheckResult] = []

    # Volume: an almost-empty file usually means a broken download
    r.append(CheckResult("row_count", len(df) >= config.MIN_ROWS_PER_BATCH, "error",
                         f"{len(df)} rows (minimum {config.MIN_ROWS_PER_BATCH})"))

    # If cleaning threw away a lot of rows, the source changed - stop and look
    frac = stats.dropped_fraction
    r.append(CheckResult("dropped_row_fraction", frac <= config.MAX_DROPPED_ROW_FRACTION, "error",
                         f"{frac:.2%} of rows dropped (max {config.MAX_DROPPED_ROW_FRACTION:.0%}); "
                         f"{stats.dropped}"))

    # Nulls in key columns would break foreign keys in the warehouse
    null_counts = df[KEY_COLUMNS].isna().sum()
    bad = null_counts[null_counts > 0].to_dict()
    r.append(CheckResult("no_null_keys", not bad, "error",
                         "no nulls in key columns" if not bad else f"nulls: {bad}"))

    # Duplicates on the natural key would double-count flights
    dup = int(df.duplicated(subset=NATURAL_KEY).sum())
    r.append(CheckResult("natural_key_unique", dup == 0, "error", f"{dup} duplicate keys"))

    # Every flight in the "2024-01" batch must be in January 2024
    in_month = (df["flight_date"].dt.year == year) & (df["flight_date"].dt.month == month)
    outside = int((~in_month).sum())
    r.append(CheckResult("dates_in_batch_month", outside == 0, "error",
                         f"{outside} rows outside {year}-{month:02d}"))

    # Plausible ranges
    dd = df["dep_delay"].dropna()
    out_of_range = int(((dd < -240) | (dd > 3000)).sum())
    r.append(CheckResult("dep_delay_range", out_of_range == 0, "error",
                         f"{out_of_range} departure delays outside [-240, 3000] minutes"))
    r.append(CheckResult("distance_positive", bool((df["distance"].dropna() > 0).all()), "error",
                         "all distances > 0"))

    # Business rule: cancelled flights have no arrival delay
    bad_cancel = int((df["cancelled"] & df["arr_delay"].notna()).sum())
    r.append(CheckResult("cancelled_have_no_arrival", bad_cancel == 0, "warn",
                         f"{bad_cancel} cancelled flights with an arrival delay"))

    # Business rule: the 5 delay causes add up to the arrival delay (+/- 1 minute)
    causes = ["carrier_delay", "weather_delay", "nas_delay", "security_delay", "late_aircraft_delay"]
    has_causes = df[causes].notna().all(axis=1)
    diff = (df.loc[has_causes, causes].sum(axis=1) - df.loc[has_causes, "arr_delay"]).abs()
    mismatched = int((diff > 1).sum())
    r.append(CheckResult("delay_causes_sum", mismatched == 0, "warn",
                         f"{mismatched} rows where causes do not sum to arr_delay"))
    return r
