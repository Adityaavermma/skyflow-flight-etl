"""T of ETL (pandas engine): turn the raw text table into clean, typed rows.

Input : the raw BTS DataFrame (all columns are strings).
Output: one row per flight with snake_case names and proper types,
        plus a small stats object that says how many rows were dropped and why.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

log = logging.getLogger(__name__)

# raw BTS name -> our clean name
COLUMN_MAP = {
    "FlightDate": "flight_date",
    "Reporting_Airline": "carrier_code",
    "Flight_Number_Reporting_Airline": "flight_number",
    "Tail_Number": "tail_number",
    "Origin": "origin",
    "OriginCityName": "origin_city",
    "OriginState": "origin_state",
    "Dest": "dest",
    "DestCityName": "dest_city",
    "DestState": "dest_state",
    "CRSDepTime": "crs_dep_time",
    "DepTime": "dep_time",
    "DepDelay": "dep_delay",
    "CRSArrTime": "crs_arr_time",
    "ArrTime": "arr_time",
    "ArrDelay": "arr_delay",
    "Cancelled": "cancelled",
    "CancellationCode": "cancellation_code",
    "Diverted": "diverted",
    "Distance": "distance",
    "CarrierDelay": "carrier_delay",
    "WeatherDelay": "weather_delay",
    "NASDelay": "nas_delay",
    "SecurityDelay": "security_delay",
    "LateAircraftDelay": "late_aircraft_delay",
}

CODE_COLUMNS = ["carrier_code", "origin", "dest", "tail_number", "cancellation_code",
                "origin_state", "dest_state"]
TIME_COLUMNS = ["crs_dep_time", "dep_time", "crs_arr_time", "arr_time"]
FLOAT_COLUMNS = ["dep_delay", "arr_delay", "distance", "carrier_delay", "weather_delay",
                 "nas_delay", "security_delay", "late_aircraft_delay"]
KEY_COLUMNS = ["flight_date", "carrier_code", "flight_number", "origin", "dest", "crs_dep_time"]
# The "natural key": what makes one scheduled flight unique in the real world
NATURAL_KEY = ["flight_date", "carrier_code", "flight_number", "origin", "crs_dep_time"]


@dataclass
class TransformStats:
    rows_in: int = 0
    rows_out: int = 0
    dropped: dict = field(default_factory=dict)

    @property
    def dropped_total(self) -> int:
        return sum(self.dropped.values())

    @property
    def dropped_fraction(self) -> float:
        return self.dropped_total / self.rows_in if self.rows_in else 0.0


def clean_hhmm(series: pd.Series) -> pd.Series:
    """BTS times are hhmm numbers like 905 or 1730. Midnight is written 2400.

    Returns a nullable integer series; impossible values (e.g. 1275) become <NA>.
    """
    t = pd.to_numeric(series, errors="coerce")
    t = t.where(t != 2400, 0)                         # 2400 means 00:00
    valid = (t >= 0) & (t < 2400) & (t % 100 < 60)
    return t.where(valid).round().astype("Int64")


def to_flag(series: pd.Series) -> pd.Series:
    """BTS writes booleans as "1.00" / "0.00"."""
    return pd.to_numeric(series, errors="coerce").fillna(0).astype(int).astype(bool)


def transform(raw: pd.DataFrame) -> tuple[pd.DataFrame, TransformStats]:
    stats = TransformStats(rows_in=len(raw))
    df = raw[list(COLUMN_MAP)].rename(columns=COLUMN_MAP).copy()

    # 1. Standardize text: trim spaces, upper-case codes, empty string -> missing
    for col in df.columns:
        df[col] = df[col].str.strip()
        df[col] = df[col].replace("", np.nan)
    for col in CODE_COLUMNS:
        df[col] = df[col].str.upper()

    # 2. Types
    df["flight_date"] = pd.to_datetime(df["flight_date"], format="%Y-%m-%d", errors="coerce")
    df["flight_number"] = pd.to_numeric(df["flight_number"], errors="coerce").astype("Int64")
    for col in TIME_COLUMNS:
        df[col] = clean_hhmm(df[col])
    for col in FLOAT_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["cancelled"] = to_flag(df["cancelled"])
    df["diverted"] = to_flag(df["diverted"])

    # 3. Exact duplicates (checked AFTER standardizing, so " atl " == "ATL")
    before = len(df)
    df = df.drop_duplicates()
    stats.dropped["exact_duplicates"] = before - len(df)

    # 4. Rows missing a key column cannot be placed in the star schema
    before = len(df)
    df = df.dropna(subset=KEY_COLUMNS)
    stats.dropped["missing_key_fields"] = before - len(df)

    # 5. Same scheduled flight reported twice with different values -> keep the first
    before = len(df)
    df = df.drop_duplicates(subset=NATURAL_KEY, keep="first")
    stats.dropped["natural_key_duplicates"] = before - len(df)

    # 6. Derived columns that analysts always ask for
    arrived = ~df["cancelled"] & ~df["diverted"]
    df["arr_delayed_15"] = pd.array(np.where(arrived, df["arr_delay"] >= 15, pd.NA), dtype="boolean")
    df["dep_hour"] = (df["crs_dep_time"] // 100).astype("Int64")

    df = df.sort_values(NATURAL_KEY).reset_index(drop=True)
    stats.rows_out = len(df)
    log.info("Transform: %s rows in -> %s rows out, dropped %s", stats.rows_in, stats.rows_out,
             stats.dropped)
    return df, stats
