"""SkyFlow dashboard: run the ETL pipeline and explore the warehouse in the browser.

    streamlit run app.py

Then open the URL Streamlit prints (usually http://localhost:8501).
Every chart has a "Show SQL" box with the exact query behind it, and the
"SQL playground" tab lets you write your own queries against the star schema.
"""
from __future__ import annotations

import calendar
import json
import logging
import re

import altair as alt
import pandas as pd
import streamlit as st

from skyflow import config, load
from skyflow.analyze import read_query
from skyflow.pipeline import run_batch

st.set_page_config(page_title="SkyFlow", page_icon="✈️", layout="wide")


# ------------------------------------------------------------------ data access
@st.cache_resource
def get_engine():
    """One database connection pool per server process (Streamlit reruns the script on
    every click, so expensive objects are cached)."""
    config.ensure_dirs()
    engine = load.get_engine()
    load.create_schema(engine)
    return engine


def to_numeric_where_possible(df: pd.DataFrame) -> pd.DataFrame:
    """PostgreSQL returns NUMERIC as Python Decimal objects; charts need floats."""
    for col in df.columns:
        if df[col].dtype == object:
            converted = pd.to_numeric(df[col], errors="coerce")
            if converted.notna().sum() == df[col].notna().sum():
                df[col] = converted
    return df


@st.cache_data(show_spinner=False)
def query(sql: str) -> pd.DataFrame:
    """Run a query and cache the result until the pipeline loads new data."""
    with get_engine().connect() as conn:
        result = conn.exec_driver_sql(sql)
        df = pd.DataFrame(result.fetchall(), columns=list(result.keys()))
    return to_numeric_where_possible(df)


def analytics_sql(name: str) -> str:
    return read_query(config.SQL_DIR / "analytics" / f"{name}.sql")


def show_sql(sql: str) -> None:
    with st.expander("Show SQL"):
        st.code(sql.strip(), language="sql")


# ------------------------------------------------------------------ pipeline runner
class ListHandler(logging.Handler):
    """Collect the pipeline's log lines so we can show them in the page."""

    def __init__(self):
        super().__init__()
        self.lines: list[str] = []

    def emit(self, record):
        self.lines.append(self.format(record))


def run_pipeline(year: int, months: list[int], n_flights: int, break_schema: bool):
    handler = ListHandler()
    handler.setFormatter(logging.Formatter("%(levelname)-7s %(message)s"))
    logger = logging.getLogger("skyflow")            # parent of skyflow.extract/transform/load
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    try:
        outcome = {m: run_batch(get_engine(), year, m, "sample", n_flights, break_schema, "pandas")
                   for m in months}
    finally:
        logger.removeHandler(handler)
    query.clear()                                     # new data -> drop cached query results
    return outcome, handler.lines


# ------------------------------------------------------------------ sidebar
engine = get_engine()
with st.sidebar:
    st.title("✈️ SkyFlow")
    st.caption(f"Database: `{engine.url.render_as_string(hide_password=True)}`")

    st.subheader("Run the ETL pipeline")
    year = st.number_input("Year", min_value=2000, max_value=2030, value=2024, step=1)
    months = st.multiselect("Months", list(range(1, 13)), default=[1, 2, 3],
                            format_func=lambda m: calendar.month_abbr[m])
    n_flights = st.select_slider("Sample flights per month", [5_000, 10_000, 20_000, 50_000],
                                 value=20_000)
    break_schema = st.checkbox("Break the schema (watch the quarantine work)")
    if st.button("Run pipeline", type="primary", disabled=not months, use_container_width=True):
        with st.spinner("Extract → quality gates → transform → load ..."):
            st.session_state["last_run"] = run_pipeline(int(year), months, n_flights, break_schema)
    st.caption("Uses generated sample data. For real BTS data use the command line: "
               "`python -m skyflow.pipeline --year 2024 --months 1 --source bts`")

# ------------------------------------------------------------------ header + last run
st.title("SkyFlow – Flight Delay Data Warehouse")

if "last_run" in st.session_state:
    outcome, lines = st.session_state["last_run"]
    loaded = [calendar.month_abbr[m] for m, ok in outcome.items() if ok]
    held = [calendar.month_abbr[m] for m, ok in outcome.items() if not ok]
    if loaded:
        st.success(f"Loaded: {', '.join(loaded)}")
    if held:
        st.error(f"Quarantined (failed quality checks): {', '.join(held)} – see the *Pipeline runs* tab")
    with st.expander("Pipeline log of the last run"):
        st.code("\n".join(lines), language="text")

n_rows = int(query("SELECT COUNT(*) AS n FROM fact_flights")["n"].iloc[0])
if n_rows == 0:
    st.info("The warehouse is empty. Choose some months in the sidebar and click **Run pipeline**.")

tabs = st.tabs(["Overview", "Routes", "Airlines", "Star schema", "Pipeline runs", "SQL playground"])

# ------------------------------------------------------------------ Overview
with tabs[0]:
    if n_rows:
        kpi_sql = """
SELECT COUNT(*)                                                          AS flights,
       AVG(CASE WHEN arr_delayed_15 IS NULL THEN NULL
                WHEN arr_delayed_15 THEN 0.0 ELSE 1.0 END)               AS on_time_rate,
       AVG(CASE WHEN cancelled THEN 1.0 ELSE 0.0 END)                    AS cancel_rate,
       AVG(arr_delay)                                                    AS avg_arr_delay
FROM fact_flights"""
        k = query(kpi_sql).iloc[0]
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Flights loaded", f"{int(k.flights):,}")
        c2.metric("On-time arrivals", f"{100 * k.on_time_rate:.1f}%")
        c3.metric("Cancelled", f"{100 * k.cancel_rate:.2f}%")
        c4.metric("Avg arrival delay", f"{k.avg_arr_delay:.1f} min")
        show_sql(kpi_sql)

        st.subheader("Daily average arrival delay and its rolling 7-day average")
        sql = analytics_sql("01_rolling_7day_delay")
        df = query(sql)
        df["full_date"] = pd.to_datetime(df["full_date"])
        st.line_chart(df.set_index("full_date")[["avg_arr_delay", "rolling_7d_avg_delay"]],
                      color=["#c9d6e8", "#1f4e8c"], y_label="minutes")
        st.caption("The spikes are 'bad-weather days' in the sample data. The rolling average "
                   "smooths them so the trend is visible. Window function: "
                   "`SUM(...) OVER (ORDER BY full_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)`.")
        show_sql(sql)

        st.subheader("Delay builds up through the day")
        sql = analytics_sql("04_delay_by_hour")
        df = query(sql)
        st.bar_chart(df.set_index("dep_hour")["avg_dep_delay_min"], color="#1f4e8c",
                     x_label="scheduled departure hour", y_label="avg departure delay (min)")
        show_sql(sql)

# ------------------------------------------------------------------ Routes
with tabs[1]:
    if n_rows:
        sql = analytics_sql("02_route_rankings")
        routes = query(sql)
        st.subheader("Routes ranked by on-time arrival rate")
        st.caption("Only routes with at least 30 completed flights. `RANK() OVER (ORDER BY ...)` "
                   "gives the overall rank; `RANK() OVER (PARTITION BY origin ...)` ranks routes "
                   "within each origin airport.")
        origin = st.selectbox("Origin airport", ["All"] + sorted(routes["origin"].unique()))
        view = routes if origin == "All" else routes[routes["origin"] == origin]
        best, worst = st.columns(2)
        best.markdown("**Most punctual**")
        best.dataframe(view.head(10), hide_index=True, use_container_width=True)
        worst.markdown("**Least punctual**")
        worst.dataframe(view.tail(10).iloc[::-1], hide_index=True, use_container_width=True)
        show_sql(sql)

# ------------------------------------------------------------------ Airlines
with tabs[2]:
    if n_rows:
        sql = analytics_sql("03_carrier_scorecard")
        card = query(sql)
        st.subheader("Airline scorecard")
        st.dataframe(card, hide_index=True, use_container_width=True)
        # Altair instead of st.bar_chart so bars are sorted by value, not alphabetically
        st.altair_chart(alt.Chart(card).mark_bar(color="#1f4e8c").encode(
            x=alt.X("on_time_pct:Q", title="on-time arrivals %"),
            y=alt.Y("carrier_name:N", sort="-x", title=None),
            tooltip=["carrier_name", "on_time_pct", "cancel_pct", "avg_dep_delay_min"],
        ), use_container_width=True)
        show_sql(sql)

        st.subheader("Month-over-month on-time % per airline")
        sql = analytics_sql("05_carrier_month_over_month")
        mom = query(sql)
        mom["month_start"] = pd.to_datetime(mom[["year", "month"]].assign(day=1))
        pivot = mom.pivot(index="month_start", columns="carrier_code", values="on_time_pct")
        st.line_chart(pivot, y_label="on-time %")
        st.caption("`LAG(on_time_rate) OVER (PARTITION BY carrier_code ORDER BY year, month)` "
                   "compares each airline with its own previous month (column `change_pct_points`).")
        st.dataframe(mom.drop(columns="month_start"), hide_index=True, use_container_width=True)
        show_sql(sql)

# ------------------------------------------------------------------ Star schema
with tabs[3]:
    st.subheader("The star schema")
    st.graphviz_chart("""
digraph {
  rankdir=LR; node [shape=record, fontname="Helvetica", fontsize=10];
  fact [label="{fact_flights|date_key (FK)\\lcarrier_key (FK)\\lorigin_airport_key (FK)\\ldest_airport_key (FK)\\lflight_number\\lcrs_dep_time\\l--- measures ---\\ldep_delay, arr_delay\\larr_delayed_15, cancelled\\ldistance, delay causes\\l--- lineage ---\\lbatch_id\\l}", style=filled, fillcolor="#dbe6f4"];
  d [label="{dim_date|date_key (PK)\\lfull_date, year, month\\lday_name, is_weekend\\l}"];
  c [label="{dim_carrier|carrier_key (PK)\\lcarrier_code, carrier_name\\l}"];
  a [label="{dim_airport|airport_key (PK)\\lairport_code, city_name\\lstate_code\\l}"];
  d -> fact; c -> fact; a -> fact [label="origin"]; a -> fact [label="destination"];
}""")
    st.markdown("""
- **Grain:** one row of `fact_flights` = one scheduled flight.
- **Facts** hold measures you aggregate (delays, cancellations); **dimensions** hold the context you filter and group by (when, which airline, where).
- `dim_airport` is used twice (origin and destination) – a **role-playing dimension**.
- `batch_id` lets the pipeline delete and reload one month safely (**idempotent loads**).
""")
    counts = query("""
SELECT 'fact_flights' AS table_name, COUNT(*) AS row_count FROM fact_flights
UNION ALL SELECT 'dim_date',    COUNT(*) FROM dim_date
UNION ALL SELECT 'dim_carrier', COUNT(*) FROM dim_carrier
UNION ALL SELECT 'dim_airport', COUNT(*) FROM dim_airport
UNION ALL SELECT 'etl_batch_log', COUNT(*) FROM etl_batch_log""")
    st.dataframe(counts, hide_index=True)
    with st.expander("sql/schema.sql"):
        st.code((config.SQL_DIR / "schema.sql").read_text(encoding="utf-8"), language="sql")

# ------------------------------------------------------------------ Pipeline runs
with tabs[4]:
    st.subheader("Audit log: every pipeline run (etl_batch_log)")
    runs = query("SELECT batch_id, status, rows_in, rows_loaded, failed_checks, started_at, "
                 "finished_at, source_file FROM etl_batch_log ORDER BY started_at DESC")
    st.dataframe(runs, hide_index=True, use_container_width=True)

    st.subheader("Quarantined batches")
    reports = sorted(config.QUARANTINE_DIR.glob("*/quality_report.json"), reverse=True)
    if not reports:
        st.caption("Nothing quarantined yet. Tick *Break the schema* in the sidebar and run a month.")
    for path in reports:
        report = json.loads(path.read_text(encoding="utf-8"))
        failed = [c["name"] for c in report["checks"] if not c["passed"] and c["severity"] == "error"]
        with st.expander(f"{report['run_id']} – failed: {', '.join(failed)}"):
            st.dataframe(pd.DataFrame(report["checks"]), hide_index=True, use_container_width=True)
            st.caption(f"Raw file held back in `{path.parent}`")

# ------------------------------------------------------------------ SQL playground
with tabs[5]:
    st.subheader("SQL playground")
    st.caption("Write a SELECT (or WITH ...) query against the warehouse. Tables: fact_flights, "
               "dim_date, dim_carrier, dim_airport, etl_batch_log.")
    example = """-- Busiest airports by departures, with their average departure delay
SELECT a.airport_code,
       a.city_name,
       COUNT(*)                          AS departures,
       ROUND(CAST(AVG(f.dep_delay) AS NUMERIC), 1) AS avg_dep_delay
FROM fact_flights f
JOIN dim_airport a ON a.airport_key = f.origin_airport_key
GROUP BY a.airport_code, a.city_name
ORDER BY departures DESC
LIMIT 10"""
    sql = st.text_area("Query", example, height=230)
    if st.button("Run query"):
        body = re.sub(r"--[^\n]*", "", sql).strip().rstrip(";")
        writes = re.search(r"(?i)\b(insert|update|delete|drop|alter|create|truncate|attach|pragma|grant)\b",
                           body)
        if not re.match(r"(?is)^\s*(select|with)\b", body) or ";" in body or writes:
            st.error("Only a single SELECT / WITH query is allowed here (this is a read-only playground).")
        else:
            try:
                st.dataframe(query(body), hide_index=True, use_container_width=True)
            except Exception as exc:          # show SQL errors instead of crashing the page
                st.error(f"{type(exc).__name__}: {exc}")
