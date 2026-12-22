-- DTPOSTED is 20260102, or 20260102120000.000[+1:CET]: the day of the bank, not of UTC.
SELECT FITID AS id,
       right(ACCTID, 4) AS account,
       coalesce(CAST(try_strptime(left(DTPOSTED, 8), '%Y%m%d') AS VARCHAR), DTPOSTED) AS booked_on,
       coalesce(CAST(try_strptime(left(DTAVAIL, 8), '%Y%m%d') AS VARCHAR), DTAVAIL) AS value_on,
       coalesce(CAST(TRY_CAST(replace(TRNAMT, ',', '.') AS DECIMAL(18, 4)) * 100 AS VARCHAR), TRNAMT) AS amount_cents,
       CURDEF AS currency,
       TRNTYPE AS kind,
       NAME AS counterparty,
       NULL AS counterparty_account,
       regexp_replace(regexp_replace(MEMO, '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+', '[e-mail]', 'g'),
                      'DE[0-9]{2}( ?[0-9]{4}){4} ?[0-9]{2}', '[iban]', 'g') AS purpose
FROM raw
