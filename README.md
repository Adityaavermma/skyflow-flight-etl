# SkyFlow – Flight Delay ETL Pipeline & Data Warehouse

**Stack:** Python · pandas · PySpark · SQL · PostgreSQL (or SQLite) · Streamlit · Git

SkyFlow takes one month of US flight on-time data at a time, cleans it, checks
its quality, and loads it into a **star-schema data warehouse**. Then SQL with
**CTEs and window functions** answers questions like "which routes are most
punctual?" and "what is the rolling 7-day delay trend?".

This README is written to *teach* you the project from zero. Read it top to
bottom once, run the commands, then open each file it mentions.

---

## Table of contents
1. [Run it in 5 minutes](#1-run-it-in-5-minutes)
2. [The big picture](#2-the-big-picture)
3. [Folder tour](#3-folder-tour)
4. [Step 1 – Extract](#4-step-1--extract)
5. [Step 2 – Transform (cleaning)](#5-step-2--transform-cleaning)
6. [Step 3 – Data quality gates](#6-step-3--data-quality-gates)
7. [Step 4 – The star schema](#7-step-4--the-star-schema)
8. [Step 5 – Load](#8-step-5--load)
9. [Step 6 – SQL analytics (CTEs + window functions)](#9-step-6--sql-analytics)
10. [pandas vs PySpark](#10-pandas-vs-pyspark)
11. [SQLite vs PostgreSQL (and how to switch)](#11-sqlite-vs-postgresql)
12. [Using the real BTS data](#12-using-the-real-bts-data)
13. [The Streamlit dashboard](#13-the-streamlit-dashboard)
14. [Tests](#14-tests)
15. [What a real run looks like](#15-what-a-real-run-looks-like)
16. [Exercises](#16-exercises)
17. [Interview questions you should be able to answer](#17-interview-questions)
18. [Explaining the project in 60 seconds](#18-explaining-the-project-in-60-seconds)
19. [Honest notes and limitations](#19-honest-notes-and-limitations)

---

## 1. Run it in 5 minutes

Open PowerShell **in this folder** (`skyflow-flight-etl`).

```powershell
python -m venv .venv
```
```powershell
.\.venv\Scripts\Activate.ps1
```
> If PowerShell says scripts are disabled, run
> `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once, then try again.
> With Anaconda you can also skip the venv: pandas and SQLAlchemy are already installed.

```powershell
pip install -r requirements.txt
```

Load three months of sample data into the warehouse:
```powershell
python -m skyflow.pipeline --year 2024 --months 1 2 3
```

Watch a broken file get **quarantined** instead of loaded:
```powershell
python -m skyflow.pipeline --year 2024 --months 4 --break-schema
```

Run all the SQL analytics (prints results, writes CSVs + a chart to `reports/`):
```powershell
python -m skyflow.analyze
```

Run the tests:
```powershell
python -m pytest -q
```

Open the **dashboard** (run the pipeline, explore charts, write SQL – section 13):
```powershell
streamlit run app.py
```
then open http://localhost:8501.

No database server is needed: by default everything goes into a local
SQLite file, `data/skyflow.db`. Section 11 shows how to point the same code at PostgreSQL.

---

## 2. The big picture

**ETL** = **E**xtract (get raw data) → **T**ransform (clean and reshape it) → **L**oad (write it
into the warehouse). SkyFlow adds **two quality gates** so bad data never reaches the warehouse.

```mermaid
flowchart LR
    A[BTS monthly CSV<br/>or sample generator] -->|extract.py| B[(data/raw)]
    B --> G1{Gate 1<br/>schema check}
    G1 -- fail --> Q[(data/quarantine<br/>+ quality_report.json)]
    G1 -- pass --> T[transform.py<br/>pandas or PySpark]
    T --> G2{Gate 2<br/>quality checks}
    G2 -- fail --> Q
    G2 -- pass --> L[load.py<br/>one transaction]
    L --> W[(Star schema<br/>PostgreSQL / SQLite)]
    W --> S[sql/analytics/*.sql<br/>CTEs + window functions]
    S --> R[reports/*.csv + chart]
    L -.-> LOG[(etl_batch_log)]
    Q -.-> LOG
```

**One batch = one month.** The batch id looks like `2024-01`. Every run of
every batch, good or bad, is recorded in the `etl_batch_log` table.

ETL vs ELT: in **ELT** you load the raw data into the warehouse first and
transform it there with SQL (the dbt / Snowflake / BigQuery style). SkyFlow is
**ETL** because cleaning happens in Python before the warehouse. Both are
valid; ETL is a good fit when you want bad rows stopped *before* they touch
the warehouse.

---

## 3. Folder tour

```
skyflow-flight-etl/
├── skyflow/                 the Python package
│   ├── config.py            paths, DATABASE_URL, required columns, thresholds
│   ├── sample_data.py       generates a realistic (dirty!) fake BTS file
│   ├── extract.py           download real BTS data / generate sample / read raw CSV
│   ├── transform.py         cleaning with pandas
│   ├── transform_spark.py   the same cleaning with PySpark
│   ├── quality.py           data-quality checks (gate 1 and gate 2)
│   ├── load.py              writes dimensions + facts, batch audit log
│   ├── pipeline.py          the orchestrator / command-line entry point
│   └── analyze.py           runs the analytics SQL, saves reports + chart
├── app.py                   Streamlit dashboard (section 13)
├── .streamlit/config.toml   Streamlit settings (no usage stats, no email prompt)
├── sql/
│   ├── schema.sql           CREATE TABLE statements for the star schema
│   └── analytics/           5 analysis queries (01 … 05)
├── reference/carriers.csv   airline code -> airline name lookup
├── docs/er_diagram.md       the ER diagram (Mermaid)
├── tests/test_pipeline.py   pytest unit tests
├── data/                    (created when you run) raw, quarantine, skyflow.db
├── logs/pipeline.log        (created when you run) every log line
└── reports/                 (created when you run) query results + chart
```

Read the code in this order: `config.py` → `extract.py` → `transform.py` →
`quality.py` → `sql/schema.sql` → `load.py` → `pipeline.py` → `sql/analytics/`.

---

## 4. Step 1 – Extract

**Where the data comes from.** The US Bureau of Transportation Statistics
(BTS) publishes the *Reporting Carrier On-Time Performance* dataset: one row
for every domestic flight by large US airlines, about 500,000–600,000 rows per
month, roughly 110 columns. We use 25 of them (`config.REQUIRED_RAW_COLUMNS`).

The most important raw columns:

| Raw column | Meaning |
|---|---|
| `FlightDate` | date of the flight, `2024-01-15` |
| `Reporting_Airline` | airline code, `DL` = Delta |
| `Flight_Number_Reporting_Airline` | flight number, `1234` |
| `Origin`, `Dest` | airport codes, `ATL`, `JFK` |
| `CRSDepTime` | **scheduled** departure, as `hhmm` (`CRS` = the airline's Computer Reservation System) |
| `DepTime`, `DepDelay` | actual departure, and minutes late (negative = early) |
| `ArrDelay` | minutes late at arrival |
| `Cancelled`, `CancellationCode` | `1.00` if cancelled; A = carrier, B = weather, C = National Air System, D = security |
| `CarrierDelay`, `WeatherDelay`, `NASDelay`, `SecurityDelay`, `LateAircraftDelay` | *why* a flight was late; only filled when it arrived 15+ min late, and they add up to `ArrDelay` |

**`extract.py` does three things:**
- `download_bts_month()` – downloads the official zip with `requests` (streamed in 1 MB chunks so a 30 MB file never sits in memory), unzips the CSV.
- `generate_sample()` – writes a fake month via `sample_data.py`, so you can work offline.
- `read_raw()` – reads the CSV with **`dtype=str`**.

**Why read everything as text?** That is called *schema-on-read*. If you let
pandas guess types, it can silently damage data: a flight number `0123`
becomes `123`, an empty field becomes `NaN` in an integer column and turns the
whole column into floats, and so on. We read raw text and convert types *on
purpose* in the transform step, where we can control and count every failure.

**The sample data is intentionally dirty** (`sample_data._make_dirty`), so the
pipeline has something to fix:
- ~0.5% exact duplicate rows
- ~0.4% rows missing the airline or origin airport
- ~1% destination codes like `" atl "` (lower case, extra spaces)
- times written as `2400` (BTS uses 2400 for midnight)
- ~0.2% "re-sent" flights: same flight, different delay value
- 3 "bad-weather days" per month with big delays and more cancellations

---

## 5. Step 2 – Transform (cleaning)

Open `skyflow/transform.py`. The `transform()` function runs these steps in order,
and **counts how many rows each step drops** (the `TransformStats` object):

1. **Rename** to `snake_case` (`Reporting_Airline` → `carrier_code`). Consistent names make SQL pleasant.
2. **Standardize text**: trim spaces, upper-case codes, turn `""` into missing. Now `" atl "` = `"ATL"`.
3. **Cast types**:
   - dates with an explicit format (`errors="coerce"` turns bad dates into `NaT` instead of crashing),
   - `clean_hhmm()` turns `2400` into `0` and anything impossible (like `1275`, 75 minutes!) into missing,
   - `"1.00"/"0.00"` flags into real booleans.
4. **Drop exact duplicates.** Done *after* standardizing, otherwise `" atl "` and `"ATL"` would look different.
5. **Drop rows missing a key column** (date, airline, flight number, origin, destination, scheduled time). Without these a row cannot be connected to the dimensions.
6. **Drop natural-key duplicates.** The *natural key* is what makes a flight unique in the real world: `(flight_date, carrier_code, flight_number, origin, crs_dep_time)`. If the same flight shows up twice with different values, we keep the first.
7. **Derive columns** analysts always need:
   - `arr_delayed_15`: True if it arrived 15+ minutes late. **NULL for cancelled/diverted flights** – they were neither on time nor late, and counting them as "on time" would be a classic bug.
   - `dep_hour`: hour of the scheduled departure.

Key idea: **every dropped row is counted and explained.** In the log you see
`dropped {'exact_duplicates': 99, 'missing_key_fields': 80, 'natural_key_duplicates': 40}`.
A pipeline that silently drops data is a pipeline nobody can trust.

---

## 6. Step 3 – Data quality gates

Open `skyflow/quality.py`. Each check returns a `CheckResult(name, passed, severity, detail)`.

**Gate 1 – before transforming (`check_raw_schema`).** Only reads the CSV header (cheap).
Are all 25 required columns present? If BTS renames a column, we stop here,
before any confusing errors deeper in the code. This is a **schema mismatch** check.

**Gate 2 – after transforming (`check_clean_batch`):**

| Check | Severity | Catches |
|---|---|---|
| `row_count` ≥ 100 | error | a truncated / empty download |
| `dropped_row_fraction` ≤ 5% | error | the source changed and cleaning is throwing away lots of data |
| `no_null_keys` | error | nulls that would break foreign keys |
| `natural_key_unique` | error | duplicates that would double-count flights |
| `dates_in_batch_month` | error | the 2024-02 file containing March flights (wrong file) |
| `dep_delay_range` [-240, 3000] | error | impossible values |
| `distance_positive` | error | impossible values |
| `cancelled_have_no_arrival` | warn | business rule: cancelled flights do not arrive |
| `delay_causes_sum` | warn | business rule: the 5 causes add up to the arrival delay |

**error** = blocks the batch. **warn** = logged, but the batch still loads (a
judgement call: these are worth knowing about but not worth stopping for).

**What "held back" means (quarantine).** If any error check fails, `pipeline.quarantine()`:
1. moves the raw file to `data/quarantine/<run_id>/`,
2. writes `quality_report.json` next to it with every check result,
3. records the run in `etl_batch_log` with `status = 'quarantined'` and the failed check names,
4. loads **nothing**, and the program exits with code 1 (so a scheduler such as cron or Airflow marks the run as failed).

Try it: `python -m skyflow.pipeline --year 2024 --months 4 --break-schema`, then open
the `quality_report.json` that appears under `data/quarantine/`.

---

## 7. Step 4 – The star schema

Open `sql/schema.sql` and `docs/er_diagram.md`.

```mermaid
erDiagram
    DIM_DATE    ||--o{ FACT_FLIGHTS : "date_key"
    DIM_CARRIER ||--o{ FACT_FLIGHTS : "carrier_key"
    DIM_AIRPORT ||--o{ FACT_FLIGHTS : "origin_airport_key"
    DIM_AIRPORT ||--o{ FACT_FLIGHTS : "dest_airport_key"
    FACT_FLIGHTS {
        int date_key FK
        int carrier_key FK
        int origin_airport_key FK
        int dest_airport_key FK
        float arr_delay
        bool cancelled
    }
    DIM_DATE { int date_key PK }
    DIM_CARRIER { int carrier_key PK }
    DIM_AIRPORT { int airport_key PK }
```

### Facts vs dimensions
- A **fact table** stores *events* and their *measures* (numbers you add up or average):
  `arr_delay`, `dep_delay`, `distance`, `cancelled` … It is long and narrow and grows every month.
- A **dimension table** stores the *context* you filter and group by:
  *when* (`dim_date`), *who* (`dim_carrier`), *where* (`dim_airport`). Small, wide, changes slowly.

Draw it and the fact table sits in the middle with dimensions around it → a **star**.

### Grain
The **grain** is the single most important design decision: *what does one row of
the fact table mean?* Here: **one row = one scheduled flight**. Every column must
be true at that grain. (You could not put "total flights this month" in this table,
because that is a different grain.)

### Surrogate keys vs natural keys
- **Natural (business) key**: the code the real world uses – `DL`, `ATL`.
- **Surrogate key**: a meaningless integer the warehouse assigns – `carrier_key = 3`.

Why bother with surrogate keys? Integers join faster than strings; if an airline
changes its code or name you can handle it without rewriting millions of fact rows;
and it is the foundation for tracking history (Slowly Changing Dimensions, see Exercises).

`dim_date` uses a **smart key** instead: `date_key = 20240115`. It is still an integer,
but humans can read it, and it sorts in date order.

### Role-playing dimension
`dim_airport` is joined **twice**: once as origin, once as destination. One table, two roles.

### Why a star and not a normalized (3NF) design?
Normalized designs (what apps use, called OLTP) avoid repetition and are great for
many small writes. Warehouses (OLAP) are read-heavy: analysts run big aggregations.
A star schema needs just one join per dimension, is easy for BI tools to understand,
and is fast to aggregate. Repeating a city name in a small dimension costs almost nothing.

### Portable DDL
The same `schema.sql` runs on PostgreSQL **and** SQLite. The trick: surrogate keys are
assigned by Python (`load._next_key`), so we avoid `SERIAL` (PostgreSQL only) and
`AUTOINCREMENT` (SQLite only). `CREATE TABLE IF NOT EXISTS` makes it safe to run every time.

### Indexes
`idx_fact_route`, `idx_fact_carrier`, `idx_fact_batch` speed up the most common
filters/joins. The `batch_id` index makes the "delete the old version of this batch" step fast.

---

## 8. Step 5 – Load

Open `skyflow/load.py`, function `load_batch()`.

```python
with engine.begin() as conn:     # one transaction: COMMIT if all good, ROLLBACK on any error
    upsert_dim_carrier(...)      # add airlines we have not seen before
    upsert_dim_airport(...)      # add airports (from origin AND destination columns)
    upsert_dim_date(...)         # add calendar days
    ...key lookup...             # replace 'DL' with carrier_key 3, 'ATL' with airport_key 1, ...
    DELETE FROM fact_flights WHERE batch_id = '2024-01'
    INSERT INTO fact_flights ...
```

Four ideas to understand:

1. **Dimensions load before facts.** A fact row points at dimension rows (foreign
   keys), so those must exist first.
2. **Key lookup.** The clean data says `carrier_code = 'DL'`; the fact table needs
   `carrier_key = 3`. We merge with the dimension to swap codes for keys. If any
   code fails to match, we raise an error rather than load a broken row.
3. **One transaction.** If the insert fails halfway, *nothing* is saved – you never get
   half a month in the warehouse. This is the "A" (atomicity) in ACID.
4. **Idempotency.** Running the same batch twice gives the same result as running it
   once. We achieve that with *delete-then-insert by `batch_id`*. In the run log you'll
   see `Removed 19921 rows from a previous run of batch 2024-01`. This matters because
   in real life pipelines get re-run all the time (a fix, a retry, a backfill).

**Audit log.** `write_batch_log()` writes one row per run to `etl_batch_log`:
batch, file, status, rows in, rows loaded, failed checks, start/end time. This
answers "what happened to the January load?" without digging through log files.

---

## 9. Step 6 – SQL analytics

Each file in `sql/analytics/` teaches specific SQL ideas. `python -m skyflow.analyze`
runs them all. You can also paste any file into a SQL client (DBeaver, pgAdmin,
or the SQLite extension in VS Code) and run it yourself.

### CTE (Common Table Expression)
```sql
WITH daily AS ( SELECT ... GROUP BY ... )
SELECT ... FROM daily
```
A CTE is a named, temporary result you can query like a table. It turns one
unreadable nested query into readable steps. Every analytics file uses one.

### Window functions
A normal `GROUP BY` **collapses** rows (31 days → 1 row). A **window function**
computes across related rows but **keeps every row**. Syntax:
```sql
function(...) OVER (PARTITION BY <groups> ORDER BY <order> <frame>)
```
- `PARTITION BY` – restart the calculation for each group (each airline, each origin…)
- `ORDER BY` – the order within the window
- frame (`ROWS BETWEEN 6 PRECEDING AND CURRENT ROW`) – which rows count

### The five queries

**01_rolling_7day_delay.sql – rolling average.**
```sql
SUM(total_arr_delay) OVER w * 1.0 / SUM(flights) OVER w
WINDOW w AS (ORDER BY full_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
```
- Smooths day-to-day noise so trends are visible (see `reports/rolling_7day_delay.png`).
- **Weighted**: rolls total minutes and total flights separately and divides, so busy days count more than quiet ones. Averaging daily averages would be slightly wrong.
- `days_in_window` shows that the first 6 days have a shorter window – always check the edges.
- `ROWS` counts *rows*, which equals *days* only if no day is missing. PostgreSQL can use `RANGE BETWEEN INTERVAL '6 days' PRECEDING` for true calendar windows (comment at the bottom of the file).
- `* 1.0` forces decimal division (in SQL, `7 / 2 = 3` with integers).
- `WINDOW w AS (...)` names the window once instead of repeating it.

**02_route_rankings.sql – ranking.**
- `RANK() OVER (ORDER BY on_time_rate DESC)` – overall rank.
- `RANK() OVER (PARTITION BY origin ORDER BY ...)` – rank *within each origin airport*. "Best route out of Atlanta."
- `HAVING COUNT(*) >= 30` – ignore tiny routes; 3 of 3 on time = 100% is just noise.
- `AVG(CASE WHEN arr_delayed_15 THEN 0.0 ELSE 1.0 END)` – the average of 0/1 values *is* a percentage. A very common trick.

`ROW_NUMBER` vs `RANK` vs `DENSE_RANK` with scores 90, 80, 80, 70:

| score | ROW_NUMBER | RANK | DENSE_RANK |
|---|---|---|---|
| 90 | 1 | 1 | 1 |
| 80 | 2 | 2 | 2 |
| 80 | 3 | 2 | 2 |
| 70 | 4 | **4** | **3** |

**03_carrier_scorecard.sql – conditional aggregation and share of total.**
- `SUM(CASE WHEN cancelled THEN 1 ELSE 0 END)` counts only the rows that match.
- `SUM(scheduled_flights) OVER ()` – an empty `OVER ()` means "the whole result", so `x / SUM(x) OVER ()` is a share of total.
- `NULLIF(denominator, 0)` avoids division-by-zero errors.

**04_delay_by_hour.sql – LAG.** `LAG(avg_dep_delay) OVER (ORDER BY dep_hour)` reads the
value from the previous row, so you can compute change. (`LEAD` reads the next row.)

**05_carrier_month_over_month.sql – LAG per group.** `LAG(...) OVER (PARTITION BY carrier_code ORDER BY year, month)`
compares each airline's month with *its own* previous month, not with another airline.

**Portability tricks used in every query:** `ROUND(CAST(x AS NUMERIC), 2)` works on
both PostgreSQL and SQLite (PostgreSQL's `ROUND(x, 2)` needs a NUMERIC argument);
`NOT f.cancelled` works whether booleans are stored as `true/false` or `1/0`.

---

## 10. pandas vs PySpark

`transform.py` (pandas) and `transform_spark.py` (PySpark) apply **the same rules**.
Put them side by side – it's the fastest way to learn the Spark DataFrame API.

| | pandas | PySpark |
|---|---|---|
| Runs on | one machine, data in RAM | many cores / machines |
| Good for | up to a few GB (one month ≈ 600k rows: easy) | many GB → TB (30 years of flights) |
| Execution | **eager**: each line runs immediately | **lazy**: builds a plan, runs at an *action* (`count()`, `toPandas()`, `write`) |
| Strip spaces | `df[c].str.strip()` | `F.trim(F.col(c))` |
| Duplicates on a subset | `drop_duplicates(subset, keep="first")` | `dropDuplicates(subset)` keeps an **arbitrary** row → we use `row_number()` over a window to make it deterministic |

Run the Spark engine (needs `pip install pyspark` and Java 17+):
```powershell
python -m skyflow.pipeline --year 2024 --months 1 --engine spark
```
After transforming, Spark hands a pandas DataFrame to `load.py`, so the load
step is the same for both engines. At real scale you would instead write with
Spark's JDBC writer straight into PostgreSQL.

---

## 11. SQLite vs PostgreSQL

The database connection is one string, `DATABASE_URL` (see `config.py`).
**SQLAlchemy** turns that string into a connection, so the Python code does not
care which database it talks to.

- **SQLite** (default): a whole database in one file, no server. Perfect for learning and tests.
- **PostgreSQL**: a real database server – many users, strong concurrency, rich SQL. What you would use in production (for example on AWS RDS).

### Switch to PostgreSQL
1. Install PostgreSQL for Windows from postgresql.org (the installer includes `psql` and pgAdmin). Remember the password you set for the `postgres` user.
2. Create a database:
   ```powershell
   psql -U postgres -c "CREATE DATABASE skyflow;"
   ```
3. Install the driver (already in `requirements.txt`):
   ```powershell
   pip install psycopg2-binary
   ```
4. Point SkyFlow at it, for this PowerShell window:
   ```powershell
   $env:DATABASE_URL = "postgresql+psycopg2://postgres:YOUR_PASSWORD@localhost:5432/skyflow"
   ```
5. Run exactly the same commands as before:
   ```powershell
   python -m skyflow.pipeline --year 2024 --months 1 2 3
   ```
   ```powershell
   python -m skyflow.analyze
   ```

Never write a real password into code or commit it to Git – that's why it comes
from an environment variable.

---

## 12. Using the real BTS data

```powershell
python -m skyflow.pipeline --year 2024 --months 1 --source bts
```
This downloads the official monthly zip (about 25–35 MB, ~550k flights) from the
`transtats.bts.gov` PREZIP folder. Expect the load to take a minute or two
with pandas + SQLite. If the download URL ever changes, update `BTS_URL_TEMPLATE`
in `config.py`. You can also download the zip manually from the BTS website,
put the CSV at `data/raw/bts_2024_01.csv`, and run with `--source file`.

---

## 13. The Streamlit dashboard

```powershell
streamlit run app.py
```
Open http://localhost:8501. Everything in this README can be done from the browser.

| Where | What you see | What it teaches |
|---|---|---|
| **Sidebar** | choose year, months, sample size, *Break the schema* → **Run pipeline**; the run's log appears on the page | the whole ETL run; watch a bad batch get quarantined |
| **Overview** | KPI tiles, daily delay + rolling 7-day average, delay by hour | queries 01 and 04 – every chart has a **Show SQL** box with the exact query |
| **Routes** | most / least punctual routes, filter by origin airport | `RANK()` and `RANK() OVER (PARTITION BY origin ...)` |
| **Airlines** | scorecard table, bar chart sorted by on-time %, month-over-month lines | conditional aggregation, `SUM() OVER ()`, `LAG()` |
| **Star schema** | the diagram, row counts per table, `schema.sql` | facts vs dimensions, grain, role-playing dimension |
| **Pipeline runs** | the `etl_batch_log` audit table and every quarantine report | data-quality gates, observability |
| **SQL playground** | write and run your own `SELECT` queries | practice SQL against a real star schema |

**How `app.py` works:**
- **The UI is a thin layer over the pipeline.** The *Run pipeline* button calls the same
  `run_batch()` as the command line, so there is one implementation of the ETL logic, not two.
- Streamlit **re-runs the whole script on every click**, so expensive things are cached:
  `@st.cache_resource get_engine()` creates one database connection pool;
  `@st.cache_data query(sql)` caches query results and is cleared (`query.clear()`) after a pipeline run.
- The pipeline's log lines are shown in the page by attaching a small `logging.Handler`
  to the `skyflow` logger for the duration of the run.
- PostgreSQL returns `NUMERIC` values as Python `Decimal`; `to_numeric_where_possible()`
  converts them to floats so the charts work on both databases.
- `st.bar_chart` sorts text labels alphabetically, so the airline chart uses **Altair**
  (ships with Streamlit) with `sort="-x"` to order bars by value.
- The SQL playground only accepts a single `SELECT`/`WITH` statement and blocks write
  keywords. That is a convenience guard for a local learning tool, not real security; a
  real app would connect with a **read-only database user**.

---

## 14. Tests

`tests/test_pipeline.py` (run `python -m pytest -q`) checks that:
- `clean_hhmm` handles `2400` and garbage,
- transform removes duplicates and bad keys, and the row counts add up,
- cancelled flights are neither on time nor late,
- a good batch passes every check; a missing column and wrong-month data fail,
- **loading the same batch twice does not duplicate rows** (idempotency),
- the sample generator honours the raw-file contract.

Tests for data pipelines mostly test *rules*: "what should happen to this kind of bad row?"

---

## 15. What a real run looks like

From a run of the commands in section 1 (sample data, 2024-01 to 2024-03):

```
Transform: 20140 rows in -> 19921 rows out, dropped {'exact_duplicates': 99, 'missing_key_fields': 80, 'natural_key_duplicates': 40}
  [PASS] dropped_row_fraction         1.09% of rows dropped (max 5%)
  ...
Batch 2024-01 LOADED (19921 rows)
...
  [ERROR] schema_required_columns     missing columns: ['Origin', 'ArrDelay']
Batch 2024-04 QUARANTINED -> data\quarantine\2024-04_...
```

`etl_batch_log` afterwards:
```
batch_id      status  rows_in  rows_loaded               failed_checks
 2024-01      loaded    20140        19921                          []
 2024-02      loaded    20140        19920                          []
 2024-03      loaded    20140        19920                          []
 2024-04 quarantined        0            0 ["schema_required_columns"]
```

Carrier scorecard (top rows):
```
 on_time_rank carrier_code       carrier_name  scheduled_flights  on_time_pct  cancel_pct
            1           DL    Delta Air Lines               6052         77.7        2.63
            2           AS    Alaska Airlines               6088         74.1        2.27
            3           WN Southwest Airlines               5930         71.1        1.77
```
These numbers come from **synthetic** data, so they say nothing about real airlines.
The spikes in the rolling-delay chart are the generator's "bad-weather days".

---

## 16. Exercises

Do these and you'll understand the project better than most people who list it.

1. **Add a check.** In `quality.py`, add an error check that `origin != dest`. Write a test for it.
2. **New query.** Which airport has the worst average *departure* delay on weekends? (Join `dim_date`, filter `is_weekend`.)
3. **Top-N per group.** For each airline, return its 3 most delayed routes. (Hint: `ROW_NUMBER() OVER (PARTITION BY carrier_code ORDER BY avg_delay DESC)` in a CTE, then `WHERE rn <= 3`.)
4. **Real data.** Load one real month with `--source bts`. What do you notice that the sample data didn't have?
5. **Slowly Changing Dimension (Type 2).** If an airline changes its name, keep history: add `valid_from`, `valid_to`, `is_current` to `dim_carrier`, and insert a new row instead of updating.
6. **Partitioning.** In PostgreSQL, turn `fact_flights` into a table partitioned by month (`PARTITION BY RANGE (date_key)`). Why does that make deleting/reloading a batch faster?
7. **Schedule it.** Write a PowerShell script that runs last month's batch, and schedule it with Windows Task Scheduler. (Airflow is the industry version of this.)
8. **Spark.** Install Java + `pyspark`, run `--engine spark`, and compare the output row counts with the pandas engine.

---

## 17. Interview questions

**Q: Why a star schema?** Analytics is read-heavy. A star needs one join per dimension, is easy for BI tools and fast to aggregate. Normalized 3NF is for transactional apps with many small writes.

**Q: What's the grain of your fact table?** One row per scheduled flight, identified by date, carrier, flight number, origin and scheduled departure time.

**Q: Fact vs dimension?** Facts are events with numeric measures (delay minutes). Dimensions are the descriptive context you filter/group by (date, airline, airport).

**Q: Why surrogate keys?** Faster integer joins, insulation from changes to business codes, and they enable SCD Type 2 history.

**Q: What happens if a batch is bad?** Two gates. Gate 1 checks the schema from the header; gate 2 checks nulls, duplicates, ranges, month and drop rate. Any error-level failure moves the file to quarantine with a JSON report, logs the run as quarantined in `etl_batch_log`, loads nothing, and exits non-zero.

**Q: How do you make loads idempotent?** Each fact row carries `batch_id`. Inside one transaction, I delete that batch's rows and insert the new ones. Running twice equals running once.

**Q: What if the load crashes halfway?** Dimensions and facts are written in one transaction, so a crash rolls everything back.

**Q: ROWS vs RANGE in a window frame?** `ROWS` counts physical rows; `RANGE` uses the values of the ORDER BY column (e.g. 6 days back). They differ when dates are missing or duplicated.

**Q: RANK vs DENSE_RANK vs ROW_NUMBER?** See the table in section 9.

**Q: Why are cancelled flights NULL in `arr_delayed_15`?** They were neither on time nor late. Counting them as on time inflates on-time rates.

**Q: When would you use Spark instead of pandas?** When data no longer fits comfortably in one machine's memory, e.g. all 35+ years of BTS data. Spark is lazy and distributed; pandas is eager and single-machine.

**Q: ETL or ELT?** This is ETL: cleaning happens in Python before loading, so bad rows never reach the warehouse. ELT loads raw data first and transforms inside the warehouse with SQL (dbt).

---

## 18. Explaining the project in 60 seconds

> "SkyFlow is a batch ETL pipeline for US flight on-time data from the Bureau of
> Transportation Statistics. Each month is a batch: I read the raw CSV as text,
> clean it with pandas – or PySpark for scale – standardizing codes, fixing time
> formats and removing duplicates, and every dropped row is counted. Two
> data-quality gates check the schema, nulls, duplicates and value ranges; a
> failing batch is quarantined with a JSON report and logged instead of loaded.
> Good batches go into a PostgreSQL star schema – a flights fact table with date,
> carrier and airport dimensions – in a single idempotent transaction. On top I
> wrote SQL with CTEs and window functions, like a weighted rolling 7-day delay
> average and route rankings by on-time rate."

---

## 19. Honest notes and limitations

- The bundled data is **synthetic** (generated by `sample_data.py`) so the project
  runs offline; it mimics the real BTS format but not real airline behaviour. Use
  `--source bts` for real data.
- The PostgreSQL path uses the same code through SQLAlchemy, but the tests run against SQLite.
- `transform_spark.py` mirrors the pandas logic but needs Java + PySpark, which
  were not installed where this was built, so it was **not executed** here. Run it
  yourself (Exercise 8) before talking about Spark results.
- Rows are inserted with SQLAlchemy `executemany`. For millions of rows into
  PostgreSQL you'd use `COPY` (much faster).
