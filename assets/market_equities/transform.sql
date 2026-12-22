-- Another base year, unit or multiplier leaves the value empty, which the contract refuses.
SELECT REF_AREA AS country, TIME_PERIOD || '-01' AS month,
       CASE WHEN BASE_PER = '2015' AND UNIT_MEASURE = 'IX' AND UNIT_MULT = '0' THEN OBS_VALUE END AS share_price_index,
       OBS_STATUS AS status
FROM raw
