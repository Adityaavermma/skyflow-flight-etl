"""Generate a realistic *fake* BTS monthly file so the pipeline runs offline.

The output has the same column names and formats as the real BTS
"Reporting Carrier On-Time Performance" CSV, and it is deliberately a bit
dirty (duplicates, missing keys, lowercase codes, "2400" times) so that the
cleaning and data-quality steps have real work to do.
"""
from __future__ import annotations

import calendar
from pathlib import Path

import numpy as np
import pandas as pd

AIRPORTS = [
    # code, city, state, size weight (bigger = more flights)
    ("ATL", "Atlanta", "GA", 10), ("DFW", "Dallas/Fort Worth", "TX", 9),
    ("DEN", "Denver", "CO", 9), ("ORD", "Chicago", "IL", 9),
    ("LAX", "Los Angeles", "CA", 8), ("JFK", "New York", "NY", 6),
    ("LAS", "Las Vegas", "NV", 6), ("MCO", "Orlando", "FL", 6),
    ("MIA", "Miami", "FL", 5), ("CLT", "Charlotte", "NC", 7),
    ("SEA", "Seattle", "WA", 6), ("PHX", "Phoenix", "AZ", 6),
    ("EWR", "Newark", "NJ", 5), ("SFO", "San Francisco", "CA", 6),
    ("IAH", "Houston", "TX", 6), ("BOS", "Boston", "MA", 5),
    ("MSP", "Minneapolis", "MN", 5), ("DTW", "Detroit", "MI", 5),
    ("FLL", "Fort Lauderdale", "FL", 4), ("PHL", "Philadelphia", "PA", 4),
    ("LGA", "New York", "NY", 5), ("BWI", "Baltimore", "MD", 4),
    ("SLC", "Salt Lake City", "UT", 4), ("DCA", "Washington", "DC", 4),
    ("SAN", "San Diego", "CA", 4),
]

# code, typical extra delay in minutes (how "late-prone" the airline is)
CARRIERS = [
    ("AA", 6), ("DL", 2), ("UA", 5), ("WN", 4), ("B6", 9),
    ("AS", 3), ("NK", 8), ("F9", 10), ("G4", 7), ("OO", 5),
]

# airports that are congested -> extra delay
CONGESTED = {"EWR": 9, "LGA": 8, "JFK": 7, "ORD": 6, "SFO": 5, "BOS": 4}


def _hhmm(minutes: np.ndarray) -> np.ndarray:
    """Minutes after midnight -> BTS hhmm integer (e.g. 615 -> 1015)."""
    minutes = np.mod(minutes, 1440)
    return (minutes // 60) * 100 + minutes % 60


def generate_month(year: int, month: int, n_flights: int = 20_000, seed: int = 42,
                   dirty: bool = True) -> pd.DataFrame:
    rng = np.random.default_rng(seed + year * 100 + month)
    n_days = calendar.monthrange(year, month)[1]

    codes = np.array([a[0] for a in AIRPORTS])
    weights = np.array([a[3] for a in AIRPORTS], dtype=float)
    weights /= weights.sum()
    info = {a[0]: a for a in AIRPORTS}

    origin = rng.choice(codes, size=n_flights, p=weights)
    dest = rng.choice(codes, size=n_flights, p=weights)
    same = origin == dest
    while same.any():                       # no flight goes to its own origin
        dest[same] = rng.choice(codes, size=same.sum(), p=weights)
        same = origin == dest

    carrier_codes = np.array([c[0] for c in CARRIERS])
    carrier_bias = dict(CARRIERS)
    carrier = rng.choice(carrier_codes, size=n_flights)

    day = rng.integers(1, n_days + 1, size=n_flights)
    flight_date = pd.to_datetime(
        [f"{year}-{month:02d}-{d:02d}" for d in day])
    weekday = flight_date.dayofweek.to_numpy()

    # Scheduled departure between 05:00 and 23:00, in 5-minute steps
    crs_dep_min = rng.integers(5 * 12, 23 * 12, size=n_flights) * 5
    distance = rng.integers(200, 2600, size=n_flights)
    block_min = (distance / 8 + 35).astype(int)          # rough flight time
    crs_arr_min = crs_dep_min + block_min

    # ---- Delay model: base noise + carrier + airport + evening + weekend + bad-weather days
    bad_weather_days = set(rng.choice(np.arange(1, n_days + 1), size=3, replace=False))
    weather_hit = np.isin(day, list(bad_weather_days))
    dep_delay = (
        rng.normal(-3, 6, n_flights)
        + rng.exponential(1, n_flights) * np.vectorize(carrier_bias.get)(carrier) * 1.5
        + np.vectorize(lambda c: CONGESTED.get(c, 0))(origin) * rng.random(n_flights) * 2
        + (crs_dep_min / 60 - 5) * 0.9 * rng.random(n_flights)   # delays build up through the day
        + np.where(weekday >= 4, 3, 0)
        + np.where(weather_hit, rng.exponential(35, n_flights), 0)
    )
    # A few huge delays (the long tail every real dataset has)
    tail = rng.random(n_flights) < 0.03
    dep_delay[tail] += rng.exponential(120, tail.sum())
    dep_delay = np.round(dep_delay).astype(int)
    arr_delay = dep_delay + np.round(rng.normal(-4, 7, n_flights)).astype(int)

    cancelled = rng.random(n_flights) < np.where(weather_hit, 0.10, 0.015)
    diverted = (~cancelled) & (rng.random(n_flights) < 0.003)
    cancel_code = np.where(cancelled, rng.choice(["A", "B", "C", "D"], n_flights,
                                                 p=[0.3, 0.45, 0.24, 0.01]), "")

    df = pd.DataFrame({
        "Year": year,
        "Quarter": (month - 1) // 3 + 1,
        "Month": month,
        "DayofMonth": day,
        "DayOfWeek": weekday + 1,                # BTS: 1 = Monday
        "FlightDate": flight_date.strftime("%Y-%m-%d"),
        "Reporting_Airline": carrier,
        "Flight_Number_Reporting_Airline": rng.integers(1, 6000, n_flights),
        "Tail_Number": [f"N{rng.integers(100, 999)}{chr(65 + rng.integers(0, 26))}{chr(65 + rng.integers(0, 26))}"
                        for _ in range(n_flights)],
        "Origin": origin,
        "OriginCityName": [f"{info[c][1]}, {info[c][2]}" for c in origin],
        "OriginState": [info[c][2] for c in origin],
        "Dest": dest,
        "DestCityName": [f"{info[c][1]}, {info[c][2]}" for c in dest],
        "DestState": [info[c][2] for c in dest],
        "CRSDepTime": _hhmm(crs_dep_min),
        "DepTime": _hhmm(crs_dep_min + dep_delay).astype(float),
        "DepDelay": dep_delay.astype(float),
        "CRSArrTime": _hhmm(crs_arr_min),
        "ArrTime": _hhmm(crs_arr_min + arr_delay).astype(float),
        "ArrDelay": arr_delay.astype(float),
        "Cancelled": cancelled.astype(float),
        "CancellationCode": cancel_code,
        "Diverted": diverted.astype(float),
        "Distance": distance.astype(float),
    })

    # Cancelled flights never departed -> no times, no delays (exactly like the real file)
    df.loc[cancelled, ["DepTime", "DepDelay", "ArrTime", "ArrDelay"]] = np.nan
    df.loc[diverted, ["ArrTime", "ArrDelay"]] = np.nan

    # Delay causes are only reported when the flight arrived 15+ minutes late,
    # and the five causes add up to the arrival delay.
    causes = ["CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay", "LateAircraftDelay"]
    late = df["ArrDelay"].fillna(0) >= 15
    shares = rng.dirichlet([3, 1, 2.5, 0.05, 3.5], size=n_flights)
    for i, col in enumerate(causes):
        df[col] = np.nan
        df.loc[late, col] = np.floor(df.loc[late, "ArrDelay"] * shares[late.to_numpy(), i])
    # put the rounding remainder into LateAircraftDelay so the parts sum exactly
    remainder = df.loc[late, "ArrDelay"] - df.loc[late, causes].sum(axis=1)
    df.loc[late, "LateAircraftDelay"] += remainder

    if dirty:
        df = _make_dirty(df, rng)
    return df


def _make_dirty(df: pd.DataFrame, rng: np.random.Generator) -> pd.DataFrame:
    """Inject the kinds of problems real feeds have, in small amounts."""
    n = len(df)
    # 1) ~0.5% exact duplicate rows (a re-sent record)
    dupes = df.sample(frac=0.005, random_state=int(rng.integers(1e9)))
    # 2) ~0.4% rows missing a key field
    idx = rng.choice(n, size=int(n * 0.004), replace=False)
    df.loc[idx[: len(idx) // 2], "Origin"] = np.nan
    df.loc[idx[len(idx) // 2:], "Reporting_Airline"] = np.nan
    # 3) inconsistent formatting: lowercase codes with stray spaces
    idx = rng.choice(n, size=int(n * 0.01), replace=False)
    df.loc[idx, "Dest"] = " " + df.loc[idx, "Dest"].str.lower() + " "
    # 4) BTS writes midnight as 2400 - make sure some rows have it
    idx = rng.choice(n, size=20, replace=False)
    df.loc[idx, "DepTime"] = 2400.0
    # 5) ~0.2% "corrected" re-sends: the same flight (same natural key) with a different value
    resend = df.sample(frac=0.002, random_state=int(rng.integers(1e9))).copy()
    resend["DepDelay"] = resend["DepDelay"] + 5
    return pd.concat([df, dupes, resend], ignore_index=True).sample(frac=1, random_state=7).reset_index(drop=True)


def write_sample(path: Path, year: int, month: int, n_flights: int = 20_000,
                 break_schema: bool = False) -> Path:
    df = generate_month(year, month, n_flights)
    if break_schema:
        # Simulate an upstream change: a required column disappears and one is renamed
        df = df.drop(columns=["ArrDelay"]).rename(columns={"Origin": "OriginAirport"})
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)
    return path
