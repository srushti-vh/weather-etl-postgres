-- name: daily_summary
SELECT city,
       (ts AT TIME ZONE 'UTC')::date               AS day,
       ROUND(AVG(temperature_c)::numeric, 1)       AS avg_temp_c,
       MAX(temperature_c)                          AS max_temp_c,
       ROUND(AVG(humidity_pct)::numeric, 0)        AS avg_humidity_pct,
       ROUND(SUM(precipitation_mm)::numeric, 1)    AS rain_mm
FROM readings
GROUP BY city, (ts AT TIME ZONE 'UTC')::date
ORDER BY city, day;

-- name: moving_average
WITH daily AS (
    SELECT city, (ts AT TIME ZONE 'UTC')::date AS day, AVG(temperature_c) AS avg_temp
    FROM readings
    GROUP BY city, (ts AT TIME ZONE 'UTC')::date
)
SELECT city, day,
       ROUND(avg_temp::numeric, 1) AS avg_temp_c,
       ROUND(AVG(avg_temp) OVER (
           PARTITION BY city ORDER BY day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
       )::numeric, 1) AS moving_avg_3day
FROM daily
ORDER BY city, day;

-- name: hottest_hour_per_city
SELECT DISTINCT ON (city) city, ts, temperature_c
FROM readings
ORDER BY city, temperature_c DESC, ts;
