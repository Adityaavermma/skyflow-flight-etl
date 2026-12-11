# SkyFlow – ER diagram (star schema)

GitHub and VS Code (with a Mermaid extension) render this diagram automatically.

```mermaid
erDiagram
    DIM_DATE    ||--o{ FACT_FLIGHTS : "date_key"
    DIM_CARRIER ||--o{ FACT_FLIGHTS : "carrier_key"
    DIM_AIRPORT ||--o{ FACT_FLIGHTS : "origin_airport_key"
    DIM_AIRPORT ||--o{ FACT_FLIGHTS : "dest_airport_key"

    FACT_FLIGHTS {
        int     date_key           PK, FK
        int     carrier_key        PK, FK
        int     origin_airport_key PK, FK
        int     dest_airport_key   FK
        int     flight_number      PK
        int     crs_dep_time       PK
        string  tail_number
        int     dep_time
        int     dep_hour
        int     crs_arr_time
        int     arr_time
        float   dep_delay
        float   arr_delay
        bool    arr_delayed_15
        bool    cancelled
        string  cancellation_code
        bool    diverted
        float   distance
        float   carrier_delay
        float   weather_delay
        float   nas_delay
        float   security_delay
        float   late_aircraft_delay
        string  batch_id
    }
    DIM_DATE {
        int     date_key PK
        date    full_date
        int     year
        int     quarter
        int     month
        string  month_name
        int     day_of_month
        int     day_of_week
        string  day_name
        bool    is_weekend
    }
    DIM_CARRIER {
        int     carrier_key PK
        string  carrier_code
        string  carrier_name
    }
    DIM_AIRPORT {
        int     airport_key PK
        string  airport_code
        string  city_name
        string  state_code
    }
```

How to read the crow's-foot notation: `||--o{` means "exactly one" on the
dimension side and "zero or many" on the fact side. One carrier has many
flights; every flight has exactly one carrier.

`DIM_AIRPORT` connects to the fact table twice (origin and destination).
That is called a **role-playing dimension**: one physical table, two roles.
