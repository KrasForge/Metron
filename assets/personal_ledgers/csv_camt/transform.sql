-- The CSV of the German savings banks ("CSV-CAMT"): dates like 02.01.26, amounts like -1.234,56.
-- The bank gives no id for a transaction, so it is made of the whole line. Two equal lines are numbered.
SELECT sha256(concat_ws('|', Auftragskonto, Buchungstag, coalesce(Valutadatum, ''), Buchungstext, Verwendungszweck,
                        "Beguenstigter/Zahlungspflichtiger", "Kontonummer/IBAN", Betrag, Waehrung))
           || '-' || row_number() OVER (PARTITION BY Auftragskonto, Buchungstag, Valutadatum, Buchungstext,
                                        Verwendungszweck, "Beguenstigter/Zahlungspflichtiger", "Kontonummer/IBAN",
                                        Betrag, Waehrung) AS id,
       right(Auftragskonto, 4) AS account,
       coalesce(CAST(CASE length(Buchungstag) WHEN 8 THEN try_strptime(Buchungstag, '%d.%m.%y')
                     ELSE try_strptime(Buchungstag, '%d.%m.%Y') END AS VARCHAR), Buchungstag) AS booked_on,
       coalesce(CAST(CASE length(Valutadatum) WHEN 8 THEN try_strptime(Valutadatum, '%d.%m.%y')
                     ELSE try_strptime(Valutadatum, '%d.%m.%Y') END AS VARCHAR), Valutadatum) AS value_on,
       coalesce(CAST(TRY_CAST(replace(replace(Betrag, '.', ''), ',', '.') AS DECIMAL(18, 4)) * 100 AS VARCHAR),
                Betrag) AS amount_cents,
       Waehrung AS currency,
       Buchungstext AS kind,
       "Beguenstigter/Zahlungspflichtiger" AS counterparty,
       "Kontonummer/IBAN" AS counterparty_account,
       regexp_replace(regexp_replace(Verwendungszweck, '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+', '[e-mail]', 'g'),
                      'DE[0-9]{2}( ?[0-9]{4}){4} ?[0-9]{2}', '[iban]', 'g') AS purpose
FROM raw
-- Not booked yet: it can change or go away. may_leave_out in asset.toml allows it, and the receipt counts the lines.
WHERE Info IS DISTINCT FROM 'Umsatz vorgemerkt'
