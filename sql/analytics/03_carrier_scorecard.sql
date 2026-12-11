-- Q3. Airline scorecard: volume, on-time %, cancellations and WHY flights were late.
-- Concepts: conditional aggregation (CASE inside SUM/AVG), share-of-total with
--           SUM() OVER () (a window with no PARTITION = the whole result), DENSE_RANK.
WITH per_carrier AS (
    SELECT c.carrier_code,
           c.carrier_name,
           COUNT(*)                                                     AS scheduled_flights,
           SUM(CASE WHEN f.cancelled THEN 1 ELSE 0 END)                 AS cancelled_flights,
           AVG(CASE WHEN f.arr_delayed_15 IS NULL THEN NULL
                    WHEN f.arr_delayed_15 THEN 0.0 ELSE 1.0 END)        AS on_time_rate,
           AVG(f.dep_delay)                                             AS avg_dep_delay,
           SUM(f.carrier_delay)                                         AS carrier_min,
           SUM(f.weather_delay)                                         AS weather_min,
           SUM(f.nas_delay)                                             AS nas_min,
           SUM(f.late_aircraft_delay)                                   AS late_aircraft_min
    FROM fact_flights f
    JOIN dim_carrier c ON c.carrier_key = f.carrier_key
    GROUP BY c.carrier_code, c.carrier_name
)
SELECT DENSE_RANK() OVER (ORDER BY on_time_rate DESC)                         AS on_time_rank,
       carrier_code,
       carrier_name,
       scheduled_flights,
       ROUND(CAST(100.0 * scheduled_flights / SUM(scheduled_flights) OVER () AS NUMERIC), 1)
                                                                              AS market_share_pct,
       ROUND(CAST(100 * on_time_rate AS NUMERIC), 1)                          AS on_time_pct,
       ROUND(CAST(100.0 * cancelled_flights / scheduled_flights AS NUMERIC), 2) AS cancel_pct,
       ROUND(CAST(avg_dep_delay AS NUMERIC), 1)                               AS avg_dep_delay_min,
       -- Of all delay minutes, what share did the airline itself cause?
       ROUND(CAST(100.0 * carrier_min
             / NULLIF(carrier_min + weather_min + nas_min + late_aircraft_min, 0) AS NUMERIC), 1)
                                                                              AS self_caused_delay_pct
FROM per_carrier
ORDER BY on_time_rank;
