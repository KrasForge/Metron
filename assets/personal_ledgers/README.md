# personal_ledgers

Bank statements, as one table for each owner. CSV ("CSV-CAMT" of the German savings banks) and OFX 1 and 2 give the
same columns, so a program that reads one reads both.

```bash
assets/personal_ledgers/new_owner.sh ~/ledgers/a csv_camt     # or: ofx
cp statement.csv ~/ledgers/a/ledger/
metron --assets ~/ledgers/a --root ~/ledgers/a/lakehouse build
```

**One owner, one lakehouse.** Metron has no users and no rights: who can read a lakehouse can read all of it. So each
owner has a directory of their own that only their account can open (mode 700). Tables, quarantine, receipts and
catalog lie inside. The templates here are not named `asset.toml`, so `metron build` in this repository never builds a
ledger into the shared lakehouse. Do not set `METRON_S3_BUCKET` or `METRON_NATS_URL` for a ledger, and do not give it to
Noesis as `NOESIS_METRON_ROOT`.

**The checks for personal data stay on.** An IBAN may stand in `counterparty_account` and nowhere else. In `purpose`, e-mail
addresses and German IBANs are replaced; if something is left, the run is refused. Of the own account, only the last
four characters are kept. Refused rows, and lines that could not be read, lie in the quarantine of the same owner.

- The CSV has to be UTF-8: `iconv -f ISO-8859-1 -t UTF-8`.
- The statement is the whole ledger. Export it from the same first day each time; a shorter file is refused.
- The formats were written from their description and tested on generated files, not on a real export.
