-- Q5. Is each airline getting better or worse month over month?
-- Concepts: LAG() ... PARTITION BY (compare with the previous month OF THE SAME airline),
--           grouping by attributes of two dimensions.
WITH monthly AS (
    SELECT c.carrier_code,
           d.year,
           d.month,
           COUNT(*)                                                    AS flights,
           AVG(CASE WHEN f.arr_delayed_15 THEN 0.0 ELSE 1.0 END)       AS on_time_rate
    FROM fact_flights f
    JOIN dim_carrier c ON c.carrier_key = f.carrier_key
    JOIN dim_date d    ON d.date_key    = f.date_key
    WHERE f.arr_delayed_15 IS NOT NULL
    GROUP BY c.carrier_code, d.year, d.month
)
SELECT carrier_code,
       year,
       month,
       flights,
       ROUND(CAST(100 * on_time_rate AS NUMERIC), 1)                               AS on_time_pct,
       ROUND(CAST(100 * (on_time_rate
             - LAG(on_time_rate) OVER (PARTITION BY carrier_code ORDER BY year, month)) AS NUMERIC), 1)
                                                                                    AS change_pct_points
FROM monthly
ORDER BY carrier_code, year, month;
