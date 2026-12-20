SELECT geo AS country, TIME_PERIOD || '-01' AS month, OBS_VALUE AS rate, OBS_FLAG AS flag
FROM raw
