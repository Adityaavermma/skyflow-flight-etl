"""L of ETL: write a clean batch into the star schema.

Everything for one batch happens inside ONE database transaction:
either the dimensions AND the facts are written, or nothing is.

Re-running the same month is safe ("idempotent"): we first delete the
fact rows that carry this batch_id, then insert the fresh ones.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime

import pandas as pd
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import Connection

from . import config

log = logging.getLogger(__name__)

FACT_COLUMNS = [
    "date_key", "carrier_key", "origin_airport_key", "dest_airport_key", "flight_number",
    "tail_number", "crs_dep_time", "dep_time", "dep_hour", "crs_arr_time", "arr_time",
    "dep_delay", "arr_delay", "arr_delayed_15", "cancelled", "cancellation_code", "diverted",
    "distance", "carrier_delay", "weather_delay", "nas_delay", "security_delay",
    "late_aircraft_delay", "batch_id",
]


def get_engine(url: str | None = None) -> Engine:
    return create_engine(url or config.DATABASE_URL, future=True)


def create_schema(engine: Engine) -> None:
    """Run sql/schema.sql statement by statement (CREATE ... IF NOT EXISTS, so safe to repeat)."""
    sql = (config.SQL_DIR / "schema.sql").read_text(encoding="utf-8")
    # drop comment lines, then split on ';'
    body = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
    statements = [s.strip() for s in body.split(";") if s.strip()]
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))
    log.info("Schema ready (%s statements)", len(statements))


# ------------------------------------------------------------------ helpers
def _to_records(df: pd.DataFrame) -> list[dict]:
    """DataFrame -> list of dicts with plain Python values (None for missing)."""
    out = df.astype(object).where(df.notna(), None)
    return out.to_dict(orient="records")


def _insert(conn: Connection, table: str, df: pd.DataFrame) -> None:
    if df.empty:
        return
    cols = list(df.columns)
    stmt = text(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(':' + c for c in cols)})")
    conn.execute(stmt, _to_records(df))      # executemany under the hood


def _next_key(conn: Connection, table: str, key_col: str) -> int:
    return int(conn.execute(text(f"SELECT COALESCE(MAX({key_col}), 0) FROM {table}")).scalar()) + 1


# ------------------------------------------------------------------ dimensions
def upsert_dim_carrier(conn: Connection, clean: pd.DataFrame) -> pd.DataFrame:
    names = pd.read_csv(config.REFERENCE_DIR / "carriers.csv", dtype=str)
    names = dict(zip(names.carrier_code, names.carrier_name))

    existing = pd.read_sql(text("SELECT carrier_key, carrier_code FROM dim_carrier"), conn)
    codes = sorted(set(clean["carrier_code"]) - set(existing["carrier_code"]))
    if codes:
        start = _next_key(conn, "dim_carrier", "carrier_key")
        new = pd.DataFrame({
            "carrier_key": range(start, start + len(codes)),
            "carrier_code": codes,
            "carrier_name": [names.get(c, f"Unknown carrier ({c})") for c in codes],
        })
        _insert(conn, "dim_carrier", new)
        log.info("dim_carrier: +%s new carriers", len(new))
    return pd.read_sql(text("SELECT carrier_key, carrier_code FROM dim_carrier"), conn)


def upsert_dim_airport(conn: Connection, clean: pd.DataFrame) -> pd.DataFrame:
    # An airport can appear as origin or destination - collect both sides
    origins = clean[["origin", "origin_city", "origin_state"]].set_axis(
        ["airport_code", "city_name", "state_code"], axis=1)
    dests = clean[["dest", "dest_city", "dest_state"]].set_axis(
        ["airport_code", "city_name", "state_code"], axis=1)
    airports = pd.concat([origins, dests]).dropna(subset=["airport_code"])
    airports = airports.sort_values("city_name").drop_duplicates("airport_code")

    existing = pd.read_sql(text("SELECT airport_key, airport_code FROM dim_airport"), conn)
    new = airports[~airports["airport_code"].isin(existing["airport_code"])].sort_values("airport_code")
    if not new.empty:
        start = _next_key(conn, "dim_airport", "airport_key")
        new = new.assign(airport_key=range(start, start + len(new)))
        _insert(conn, "dim_airport", new[["airport_key", "airport_code", "city_name", "state_code"]])
        log.info("dim_airport: +%s new airports", len(new))
    return pd.read_sql(text("SELECT airport_key, airport_code FROM dim_airport"), conn)


def build_dim_date(dates: pd.Series) -> pd.DataFrame:
    d = pd.Series(pd.to_datetime(dates.unique())).sort_values()
    return pd.DataFrame({
        "date_key": d.dt.strftime("%Y%m%d").astype(int),
        "full_date": d.dt.strftime("%Y-%m-%d"),     # ISO text works for SQLite and PostgreSQL
        "year": d.dt.year,
        "quarter": d.dt.quarter,
        "month": d.dt.month,
        "month_name": d.dt.month_name(),
        "day_of_month": d.dt.day,
        "day_of_week": d.dt.dayofweek + 1,
        "day_name": d.dt.day_name(),
        "is_weekend": d.dt.dayofweek >= 5,
    })


def upsert_dim_date(conn: Connection, clean: pd.DataFrame) -> None:
    dim = build_dim_date(clean["flight_date"])
    existing = set(pd.read_sql(text("SELECT date_key FROM dim_date"), conn)["date_key"])
    new = dim[~dim["date_key"].isin(existing)]
    _insert(conn, "dim_date", new)
    if len(new):
        log.info("dim_date: +%s new dates", len(new))


# ------------------------------------------------------------------ fact
def load_batch(engine: Engine, clean: pd.DataFrame, batch_id: str) -> int:
    """Write dimensions + facts for one batch in a single transaction. Returns rows loaded."""
    with engine.begin() as conn:              # COMMIT on success, ROLLBACK on any exception
        carriers = upsert_dim_carrier(conn, clean)
        airports = upsert_dim_airport(conn, clean)
        upsert_dim_date(conn, clean)

        # Swap business codes for surrogate keys (the "key lookup" step)
        fact = clean.copy()
        fact["date_key"] = fact["flight_date"].dt.strftime("%Y%m%d").astype(int)
        fact = fact.merge(carriers, on="carrier_code", how="left")
        ap = airports.set_index("airport_code")["airport_key"]
        fact["origin_airport_key"] = fact["origin"].map(ap)
        fact["dest_airport_key"] = fact["dest"].map(ap)
        fact["batch_id"] = batch_id

        missing = fact[["carrier_key", "origin_airport_key", "dest_airport_key"]].isna().sum().sum()
        if missing:
            raise RuntimeError(f"{missing} fact rows could not be matched to a dimension")

        # Idempotency: remove anything a previous run of this batch wrote
        deleted = conn.execute(text("DELETE FROM fact_flights WHERE batch_id = :b"),
                               {"b": batch_id}).rowcount
        if deleted:
            log.info("Removed %s rows from a previous run of batch %s", deleted, batch_id)

        _insert(conn, "fact_flights", fact[FACT_COLUMNS])
    log.info("fact_flights: loaded %s rows for batch %s", len(fact), batch_id)
    return len(fact)


# ------------------------------------------------------------------ audit log
def write_batch_log(engine: Engine, *, run_id: str, batch_id: str, source_file: str, status: str,
                    rows_in: int, rows_loaded: int, failed_checks: list[str],
                    started_at: datetime) -> None:
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO etl_batch_log (run_id, batch_id, source_file, status, rows_in, rows_loaded,"
            " failed_checks, started_at, finished_at) VALUES (:run_id, :batch_id, :source_file,"
            " :status, :rows_in, :rows_loaded, :failed_checks, :started_at, :finished_at)"),
            {"run_id": run_id, "batch_id": batch_id, "source_file": source_file, "status": status,
             "rows_in": rows_in, "rows_loaded": rows_loaded,
             "failed_checks": json.dumps(failed_checks),
             "started_at": started_at.isoformat(sep=" ", timespec="seconds"),
             "finished_at": datetime.now().isoformat(sep=" ", timespec="seconds")})
