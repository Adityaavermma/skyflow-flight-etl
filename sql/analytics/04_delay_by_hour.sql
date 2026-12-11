-- Q4. How does delay build up through the day?
-- Concepts: LAG() to compare each row with the previous one.
WITH hourly AS (
    SELECT f.dep_hour,
           COUNT(*)           AS flights,
           AVG(f.dep_delay)   AS avg_dep_delay
    FROM fact_flights f
    WHERE NOT f.cancelled
    GROUP BY f.dep_hour
)
SELECT dep_hour,
       flights,
       ROUND(CAST(avg_dep_delay AS NUMERIC), 1)                                  AS avg_dep_delay_min,
       ROUND(CAST(avg_dep_delay - LAG(avg_dep_delay) OVER (ORDER BY dep_hour) AS NUMERIC), 1)
                                                                                 AS change_vs_prev_hour
FROM hourly
ORDER BY dep_hour;
