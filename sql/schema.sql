-- =====================================================================
-- SkyFlow star schema
-- Portable SQL: runs unchanged on PostgreSQL and SQLite.
-- Grain of the fact table: ONE ROW PER SCHEDULED FLIGHT
--   (date, carrier, flight number, origin, scheduled departure time)
-- Surrogate keys are assigned by the pipeline (load.py), not by the database,
-- which is what keeps this file portable (no SERIAL / AUTOINCREMENT).
-- =====================================================================

-- ---------- Dimension: calendar -------------------------------------
CREATE TABLE IF NOT EXISTS dim_date (
    date_key      INTEGER     PRIMARY KEY,      -- smart key, e.g. 20240115
    full_date     DATE        NOT NULL UNIQUE,
    year          SMALLINT    NOT NULL,
    quarter       SMALLINT    NOT NULL,
    month         SMALLINT    NOT NULL,
    month_name    VARCHAR(10) NOT NULL,
    day_of_month  SMALLINT    NOT NULL,
    day_of_week   SMALLINT    NOT NULL,         -- 1 = Monday ... 7 = Sunday
    day_name      VARCHAR(10) NOT NULL,
    is_weekend    BOOLEAN     NOT NULL
);

-- ---------- Dimension: airline --------------------------------------
CREATE TABLE IF NOT EXISTS dim_carrier (
    carrier_key   INTEGER      PRIMARY KEY,     -- surrogate key
    carrier_code  VARCHAR(3)   NOT NULL UNIQUE, -- natural / business key, e.g. 'DL'
    carrier_name  VARCHAR(100) NOT NULL
);

-- ---------- Dimension: airport (used twice: origin and destination) --
CREATE TABLE IF NOT EXISTS dim_airport (
    airport_key   INTEGER      PRIMARY KEY,     -- surrogate key
    airport_code  VARCHAR(3)   NOT NULL UNIQUE, -- IATA code, e.g. 'ATL'
    city_name     VARCHAR(100),
    state_code    VARCHAR(2)
);

-- ---------- Fact: one row per scheduled flight ----------------------
CREATE TABLE IF NOT EXISTS fact_flights (
    date_key             INTEGER     NOT NULL REFERENCES dim_date (date_key),
    carrier_key          INTEGER     NOT NULL REFERENCES dim_carrier (carrier_key),
    origin_airport_key   INTEGER     NOT NULL REFERENCES dim_airport (airport_key),
    dest_airport_key     INTEGER     NOT NULL REFERENCES dim_airport (airport_key),
    flight_number        INTEGER     NOT NULL,
    tail_number          VARCHAR(10),
    crs_dep_time         SMALLINT    NOT NULL,  -- scheduled departure, hhmm
    dep_time             SMALLINT,              -- actual departure, hhmm
    dep_hour             SMALLINT    NOT NULL,
    crs_arr_time         SMALLINT,
    arr_time             SMALLINT,
    -- measures (the numbers we aggregate)
    dep_delay            REAL,                  -- minutes, negative = early
    arr_delay            REAL,
    arr_delayed_15       BOOLEAN,               -- NULL when cancelled or diverted
    cancelled            BOOLEAN     NOT NULL,
    cancellation_code    VARCHAR(1),            -- A carrier, B weather, C NAS, D security
    diverted             BOOLEAN     NOT NULL,
    distance             REAL,                  -- miles
    carrier_delay        REAL,
    weather_delay        REAL,
    nas_delay            REAL,
    security_delay       REAL,
    late_aircraft_delay  REAL,
    -- lineage: which monthly batch wrote this row (enables safe re-runs)
    batch_id             VARCHAR(7)  NOT NULL,  -- e.g. '2024-01'
    PRIMARY KEY (date_key, carrier_key, flight_number, origin_airport_key, crs_dep_time)
);

-- Indexes for the most common filters / joins
CREATE INDEX IF NOT EXISTS idx_fact_route   ON fact_flights (origin_airport_key, dest_airport_key);
CREATE INDEX IF NOT EXISTS idx_fact_carrier ON fact_flights (carrier_key);
CREATE INDEX IF NOT EXISTS idx_fact_batch   ON fact_flights (batch_id);

-- ---------- Operational table: audit log of every pipeline run ------
CREATE TABLE IF NOT EXISTS etl_batch_log (
    run_id         VARCHAR(40)  PRIMARY KEY,
    batch_id       VARCHAR(7)   NOT NULL,
    source_file    VARCHAR(255) NOT NULL,
    status         VARCHAR(20)  NOT NULL,       -- 'loaded' or 'quarantined'
    rows_in        INTEGER,
    rows_loaded    INTEGER,
    failed_checks  TEXT,                        -- JSON list of failed check names
    started_at     TIMESTAMP    NOT NULL,
    finished_at    TIMESTAMP    NOT NULL
);
