# market_equities

National share price indices, monthly, for 48 countries and areas. `country` is the code of the OECD (ISO 3166 alpha-3,
and `EA20`).

What is not here, and why:

- **Prices of single shares.** No source was found that is free, needs no key and allows redistribution.
- **SEC EDGAR filings.** The data are free, but the SEC asks each automated client for a contact address in its user
  agent, and Metron sends a neutral one. The owner of an installation would have to choose an address first.
- **European filings (filings.xbrl.org).** The index is open, but the site states no licence for reuse.
- **NeuroNews.** Its dbt models in `imported/dbt` are about news articles. They have no table of prices or filings.
