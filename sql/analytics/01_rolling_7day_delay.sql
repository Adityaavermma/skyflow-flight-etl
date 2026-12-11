-- Q1. Daily average arrival delay + a ROLLING 7-DAY average.
-- Concepts: CTE, GROUP BY, window function with a frame, named WINDOW clause.
--
-- Why a weighted rolling average? A day with 900 flights should count more
-- than a day with 300, so we roll SUM(delay) and SUM(flights) separately and
-- divide, instead of averaging the daily averages.
WITH daily AS (
    SELECT d.full_date,
           COUNT(*)           AS flights,
           SUM(f.arr_delay)   AS total_arr_delay
    FROM fact_flights f
    JOIN dim_date d ON d.date_key = f.date_key
    WHERE NOT f.cancelled
      AND NOT f.diverted
    GROUP BY d.full_date
)
SELECT full_date,
       flights,
       ROUND(CAST(total_arr_delay * 1.0 / flights AS NUMERIC), 2)                 AS avg_arr_delay,
       ROUND(CAST(SUM(total_arr_delay) OVER w * 1.0 / SUM(flights) OVER w AS NUMERIC), 2)
                                                                                  AS rolling_7d_avg_delay,
       COUNT(*) OVER w                                                            AS days_in_window
FROM daily
WINDOW w AS (ORDER BY full_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
ORDER BY full_date;

-- Note: "ROWS BETWEEN 6 PRECEDING" means "the 6 previous ROWS", which equals
-- "the 6 previous DAYS" only if no day is missing. PostgreSQL can express the
-- calendar version directly:
--   WINDOW w AS (ORDER BY full_date RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW)
