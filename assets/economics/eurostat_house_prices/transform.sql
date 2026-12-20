-- 2026-Q2 becomes the first day of that quarter
SELECT geo AS country,
       CAST(make_date(CAST(left(TIME_PERIOD, 4) AS INTEGER), CAST(right(TIME_PERIOD, 1) AS INTEGER) * 3 - 2, 1) AS VARCHAR) AS quarter,
       OBS_VALUE AS price_index, OBS_FLAG AS flag
FROM raw
