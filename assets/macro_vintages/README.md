# macro_vintages

Statistics are revised. This table keeps every release, so that a value can be read as it was known at a date:

```sql
SELECT period, value FROM read_parquet('<metron path macro_vintages>')
WHERE series = 'RTD.M.S0.S.L_UNETO.F' AND released_at <= TIMESTAMP '2020-06-30'
QUALIFY row_number() OVER (PARTITION BY period_start ORDER BY released_at DESC) = 1
ORDER BY period_start;
```

Two times, not one: `period_start` is what the value is about, `released_at` is when it appeared.

- `released_at` is the time the ECB put the value into its Real Time Database, about eight times a year. The first
  publication by Eurostat is often some weeks older.
- **GDP levels of two releases can have two reference years.** Chain-linked volumes were rebased, for example at the
  end of 2024, and all quarters moved by about 7 %. Compare growth across releases, not levels.
- An empty `value` means that it was withdrawn at that time.
- Periods from 2010 on, with all their releases.
- `S0` is the euro area in its composition of the time.

Licence: free reuse if the source is quoted: "Source: ECB statistics."
