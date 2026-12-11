-- Q2. Rank routes (origin -> destination) by ON-TIME ARRIVAL RATE.
-- Concepts: joining the same dimension twice (role-playing dimension), HAVING,
--           RANK() overall and RANK() ... PARTITION BY (rank within each origin).
--
-- "On time" = arrived less than 15 minutes late (the official US DOT definition).
-- Cancelled / diverted flights have arr_delayed_15 = NULL and are excluded.
WITH route_stats AS (
    SELECT o.airport_code                                           AS origin,
           de.airport_code                                          AS dest,
           COUNT(*)                                                 AS flights,
           AVG(CASE WHEN f.arr_delayed_15 THEN 0.0 ELSE 1.0 END)    AS on_time_rate,
           AVG(f.arr_delay)                                         AS avg_arr_delay
    FROM fact_flights f
    JOIN dim_airport o  ON o.airport_key  = f.origin_airport_key
    JOIN dim_airport de ON de.airport_key = f.dest_airport_key
    WHERE f.arr_delayed_15 IS NOT NULL
    GROUP BY o.airport_code, de.airport_code
    HAVING COUNT(*) >= 30          -- ignore tiny routes: 3 flights, 3 on time = 100% is noise
)
SELECT RANK() OVER (ORDER BY on_time_rate DESC)                       AS overall_rank,
       RANK() OVER (PARTITION BY origin ORDER BY on_time_rate DESC)   AS rank_within_origin,
       origin,
       dest,
       flights,
       ROUND(CAST(100 * on_time_rate AS NUMERIC), 1)                  AS on_time_pct,
       ROUND(CAST(avg_arr_delay AS NUMERIC), 1)                       AS avg_arr_delay_min
FROM route_stats
ORDER BY overall_rank, origin, dest;
