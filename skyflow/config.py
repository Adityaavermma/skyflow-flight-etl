"""Central configuration: folders, database URL and the raw-file contract.

Everything that might change between your laptop and a server lives here,
so the rest of the code never hard-codes a path or a password.
"""
from __future__ import annotations

import os
from pathlib import Path

# Project root = the folder that contains this package
ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = ROOT / "data"
RAW_DIR = DATA_DIR / "raw"                # files exactly as downloaded / generated
QUARANTINE_DIR = DATA_DIR / "quarantine"  # batches that failed data-quality checks
REFERENCE_DIR = ROOT / "reference"        # small lookup files kept in Git (carrier names)
LOG_DIR = ROOT / "logs"
SQL_DIR = ROOT / "sql"
REPORTS_DIR = ROOT / "reports"

# Default: a local SQLite file, so the project runs with zero setup.
# For PostgreSQL set an environment variable, e.g. in PowerShell:
#   $env:DATABASE_URL = "postgresql+psycopg2://postgres:secret@localhost:5432/skyflow"
DATABASE_URL = os.getenv("DATABASE_URL", f"sqlite:///{(DATA_DIR / 'skyflow.db').as_posix()}")

# Where the Bureau of Transportation Statistics publishes one zip per month.
BTS_URL_TEMPLATE = (
    "https://transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
)

# The raw-file contract: columns we REQUIRE from the BTS file.
# The real file has ~110 columns; we only depend on these.
REQUIRED_RAW_COLUMNS = [
    "FlightDate",
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Tail_Number",
    "Origin",
    "OriginCityName",
    "OriginState",
    "Dest",
    "DestCityName",
    "DestState",
    "CRSDepTime",
    "DepTime",
    "DepDelay",
    "CRSArrTime",
    "ArrTime",
    "ArrDelay",
    "Cancelled",
    "CancellationCode",
    "Diverted",
    "Distance",
    "CarrierDelay",
    "WeatherDelay",
    "NASDelay",
    "SecurityDelay",
    "LateAircraftDelay",
]

# Batch-level quality thresholds (see quality.py)
MAX_DROPPED_ROW_FRACTION = 0.05   # if cleaning drops >5% of rows, something is wrong upstream
MIN_ROWS_PER_BATCH = 100


def ensure_dirs() -> None:
    for d in (RAW_DIR, QUARANTINE_DIR, REFERENCE_DIR, LOG_DIR, REPORTS_DIR):
        d.mkdir(parents=True, exist_ok=True)
