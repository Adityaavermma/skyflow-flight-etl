"""E of ETL: get one month of raw data onto disk, then read it.

Two sources:
  * download_bts_month() - the real file from the Bureau of Transportation Statistics
  * generate_sample()    - a realistic fake file (works offline, used in tests)
"""
from __future__ import annotations

import logging
import zipfile
from pathlib import Path

import pandas as pd
import requests

from . import config
from .sample_data import write_sample

log = logging.getLogger(__name__)


def raw_path(year: int, month: int) -> Path:
    return config.RAW_DIR / f"bts_{year}_{month:02d}.csv"


def download_bts_month(year: int, month: int, timeout: int = 120) -> Path:
    """Download the official monthly zip (~25-35 MB) and unzip the CSV inside it."""
    config.ensure_dirs()
    url = config.BTS_URL_TEMPLATE.format(year=year, month=month)
    zip_path = config.RAW_DIR / f"bts_{year}_{month:02d}.zip"
    log.info("Downloading %s", url)

    # stream=True writes the file in chunks instead of holding 30 MB in memory
    with requests.get(url, stream=True, timeout=timeout) as r:
        r.raise_for_status()
        with open(zip_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=1 << 20):
                f.write(chunk)

    with zipfile.ZipFile(zip_path) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_names:
            raise RuntimeError(f"No CSV inside {zip_path.name}")
        target = raw_path(year, month)
        with zf.open(csv_names[0]) as src, open(target, "wb") as dst:
            dst.write(src.read())
    zip_path.unlink()          # keep only the CSV
    log.info("Saved raw file %s", target)
    return target


def generate_sample(year: int, month: int, n_flights: int = 20_000,
                    break_schema: bool = False) -> Path:
    config.ensure_dirs()
    path = raw_path(year, month)
    write_sample(path, year, month, n_flights=n_flights, break_schema=break_schema)
    log.info("Generated sample raw file %s (%s flights)", path, n_flights)
    return path


def read_raw(path: Path) -> pd.DataFrame:
    """Read every column as text ("schema-on-read").

    We do NOT let pandas guess types here. Guessing can silently turn
    flight number "0123" into 123 or a code "NA" into a missing value in the
    wrong place. Typing happens deliberately in transform.py instead.
    """
    df = pd.read_csv(path, dtype=str, encoding_errors="replace", low_memory=False)
    # The real BTS file ends every line with a comma -> an empty "Unnamed: N" column
    df = df.loc[:, ~df.columns.str.startswith("Unnamed")]
    log.info("Read %s rows x %s columns from %s", len(df), df.shape[1], path.name)
    return df
