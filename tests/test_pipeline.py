"""Unit tests. Run from the project folder with:  python -m pytest -q"""
from __future__ import annotations

import pandas as pd
import pytest
from sqlalchemy import text

from skyflow import config, load, quality
from skyflow.sample_data import generate_month
from skyflow.transform import NATURAL_KEY, clean_hhmm, transform


@pytest.fixture(scope="module")
def raw() -> pd.DataFrame:
    # Small dirty sample, read back as strings exactly like extract.read_raw does
    df = generate_month(2024, 1, n_flights=3000, seed=1)
    return df.astype(str).replace({"nan": None})


def test_clean_hhmm_handles_midnight_and_garbage():
    out = clean_hhmm(pd.Series(["2400", "905", "1275", "abc", None]))
    assert out.tolist()[:2] == [0, 905]
    assert out.isna().tolist() == [False, False, True, True, True]


def test_transform_removes_duplicates_and_bad_keys(raw):
    clean, stats = transform(raw)
    assert stats.dropped["exact_duplicates"] > 0
    assert stats.dropped["missing_key_fields"] > 0
    assert not clean.duplicated(subset=NATURAL_KEY).any()
    assert clean["dest"].str.fullmatch(r"[A-Z0-9]{3}").all()        # " atl " became "ATL"
    assert stats.rows_out == len(clean) == stats.rows_in - stats.dropped_total


def test_cancelled_flights_are_not_counted_as_on_time_or_late(raw):
    clean, _ = transform(raw)
    assert clean.loc[clean["cancelled"], "arr_delayed_15"].isna().all()


def test_quality_passes_on_good_batch(raw):
    clean, stats = transform(raw)
    results = quality.check_clean_batch(clean, stats, 2024, 1)
    assert quality.failed_errors(results) == []


def test_quality_catches_schema_change(raw):
    broken = raw.drop(columns=["ArrDelay"])
    failed = quality.failed_errors(quality.check_raw_schema(broken))
    assert [r.name for r in failed] == ["schema_required_columns"]


def test_quality_catches_wrong_month(raw):
    clean, stats = transform(raw)
    failed = quality.failed_errors(quality.check_clean_batch(clean, stats, 2024, 2))
    assert "dates_in_batch_month" in [r.name for r in failed]


def test_load_is_idempotent(raw, tmp_path):
    engine = load.get_engine(f"sqlite:///{(tmp_path / 't.db').as_posix()}")
    load.create_schema(engine)
    clean, _ = transform(raw)
    load.load_batch(engine, clean, "2024-01")
    load.load_batch(engine, clean, "2024-01")           # second run must not duplicate
    with engine.connect() as conn:
        n = conn.execute(text("SELECT COUNT(*) FROM fact_flights")).scalar()
        n_dates = conn.execute(text("SELECT COUNT(*) FROM dim_date")).scalar()
    assert n == len(clean)
    assert n_dates == clean["flight_date"].nunique()


def test_required_columns_exist_in_sample():
    df = generate_month(2024, 3, n_flights=200, dirty=False)
    assert set(config.REQUIRED_RAW_COLUMNS) <= set(df.columns)
