# d000_identifiers

Canonical entity identifier crosswalk (`ADR-008` class `000`, division `000`, `ADR-009` / `METRON-204`).

Links canonical entity records (`entity_id`) across external authority registries:

- **Wikidata QID** (`wikidata_qid`): `^Q[1-9][0-9]*$`, unique when non-null.
- **ISO 17442 LEI** (`lei`): 20-character Legal Entity Identifier validated with ISO 7064 MOD-97-10 (`int(expanded) % 97 == 1`), unique when non-null.
- **ROR ID** (`ror_id`): `^https://ror\.org/0[a-z0-9]{6}[0-9]{2}$` or bare `^0[a-z0-9]{6}[0-9]{2}$`, unique when non-null.
- **ISO 3166-1 alpha-2** (`iso_3166`): `^[A-Z]{2}$`.
- **Package URL** (`purl`): `^pkg:[a-z0-9.+-]+/.+$`, unique when non-null.

The contract runs fail-closed (`on_row_violation = "fail_closed"`): duplicate primary identifiers (`key:repeated`),
conflicting duplicate authority identifiers (`<col>:repeated`), malformed LEI checksums (`lei:invalid_lei`), and
invalid authority syntax (`<col>:invalid_format`) are quarantined and never promoted.

`match.toml` defines blocking rules on exact authority keys (`wikidata_qid`, `lei`, `ror_id`, `purl`) plus fuzzy
`(entity_kind, iso_3166, left(lower(canonical_name), 4))` blocking with auto-merge at `>= 0.92` and human review in
`[0.75, 0.92)`.
