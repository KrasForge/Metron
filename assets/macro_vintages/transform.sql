-- A withdrawn value comes as ACTION = Delete, with nothing but its key and the time (VALID_TO) of the withdrawal.
-- It becomes a row without a value. A unit this query does not know stays empty, which the contract refuses.
SELECT KEY AS series,
       coalesce(raw.TITLE, max(raw.TITLE) OVER (PARTITION BY KEY)) AS title,
       CASE coalesce(raw.UNIT || ':' || UNIT_MULT, max(raw.UNIT || ':' || UNIT_MULT) OVER (PARTITION BY KEY))
           WHEN 'EUR:6' THEN 'million euro, chain-linked volumes'
           WHEN 'PC:0' THEN 'percent'
           WHEN 'PCCH:0' THEN 'percent change on a year earlier'
       END AS unit,
       TIME_PERIOD AS period,
       CASE FREQ
           WHEN 'M' THEN TIME_PERIOD || '-01'
           WHEN 'Q' THEN CAST(make_date(CAST(left(TIME_PERIOD, 4) AS INTEGER),
                                        CAST(right(TIME_PERIOD, 1) AS INTEGER) * 3 - 2, 1) AS VARCHAR)
       END AS period_start,
       CASE ACTION WHEN 'Replace' THEN VALID_FROM WHEN 'Delete' THEN VALID_TO END AS released_at,
       CASE ACTION WHEN 'Replace' THEN OBS_VALUE END AS value,
       OBS_STATUS AS status
FROM raw
