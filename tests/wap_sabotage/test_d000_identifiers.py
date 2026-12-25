"""WAP sabotage & parity tests for ADR-009 / METRON-204 (d000_identifiers crosswalk)."""

from __future__ import annotations

import csv
import io
import random
import string
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import duckdb
import pytest
from shapes import NOW

from metron import cli, matcher
from metron.catalog import Catalog, CatalogError
from metron.contract import ContractError, define, load
from metron.refinery import Refused, build, promote, stage
from metron.wap.rows import valid_lei

ROOT = Path(__file__).parents[2]
ASSET_DIR = ROOT / "assets/identifiers/d000_identifiers"
TOMORROW = NOW + timedelta(days=1)

COLUMNS = [
    "entity_id",
    "entity_kind",
    "canonical_name",
    "wikidata_qid",
    "lei",
    "ror_id",
    "iso_3166",
    "purl",
    "source_authority",
    "released_at",
]


def _make_lei(prefix18: str) -> str:
    """Compute a valid 20-char ISO 17442 LEI with ISO 7064 MOD-97-10 check digits."""
    assert len(prefix18) == 18
    expanded = "".join(str(int(ch, 36)) for ch in prefix18) + "00"
    check = 98 - (int(expanded) % 97)
    lei = f"{prefix18}{check:02d}"
    assert valid_lei(lei)
    return lei


def _write_batch(tmp_path: Path, rows: list[dict[str, str]], name: str = "batch.csv"):
    csv_path = tmp_path / name
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=COLUMNS)
    writer.writeheader()
    writer.writerows(rows)
    csv_path.write_text(buf.getvalue(), encoding="utf-8", newline="")
    asset = load(ASSET_DIR)
    return replace(asset, source={"path": str(csv_path), "format": "csv"})


def _clean_rows() -> list[dict[str, str]]:
    return [
        {
            "entity_id": "ent_gleif",
            "entity_kind": "organization",
            "canonical_name": "Global Legal Entity Identifier Foundation",
            "wikidata_qid": "Q30594173",
            "lei": "506700GE1G29325QX363",
            "ror_id": "",
            "iso_3166": "CH",
            "purl": "",
            "source_authority": "gleif",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_ecb",
            "entity_kind": "organization",
            "canonical_name": "European Central Bank",
            "wikidata_qid": "Q8901",
            "lei": "549300DTUYXVMJXZNY75",
            "ror_id": "",
            "iso_3166": "DE",
            "purl": "",
            "source_authority": "gleif",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_apple",
            "entity_kind": "organization",
            "canonical_name": "Apple Inc.",
            "wikidata_qid": "Q312",
            "lei": "HWUPKR0MPOU8FGXBT394",
            "ror_id": "",
            "iso_3166": "US",
            "purl": "",
            "source_authority": "gleif",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_eth",
            "entity_kind": "organization",
            "canonical_name": "ETH Zurich",
            "wikidata_qid": "Q11942",
            "lei": "",
            "ror_id": "https://ror.org/05a28rw58",
            "iso_3166": "CH",
            "purl": "",
            "source_authority": "ror",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_cern",
            "entity_kind": "organization",
            "canonical_name": "CERN",
            "wikidata_qid": "Q42944",
            "lei": "",
            "ror_id": "01ggx4157",  # bare 9-char ROR form is also valid
            "iso_3166": "CH",
            "purl": "",
            "source_authority": "ror",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_duckdb",
            "entity_kind": "software_pkg",
            "canonical_name": "DuckDB",
            "wikidata_qid": "Q111913063",
            "lei": "",
            "ror_id": "",
            "iso_3166": "NL",
            "purl": "pkg:pypi/duckdb@1.4.0",
            "source_authority": "purl",
            "released_at": "2026-12-01T00:00:00Z",
        },
    ]


def test_shipped_d000_identifiers_builds_and_audits_cleanly(tmp_path) -> None:
    asset = load(ASSET_DIR)
    assert asset.id == "d000_identifiers"
    assert asset.decimal_class == "000"
    assert asset.decimal_division == "000"
    assert asset.decimal_id == "d000_identifiers"
    assert asset.on_row_violation == "fail_closed"

    catalog = Catalog(tmp_path / "lake")
    receipt = build(asset, catalog, now=NOW)
    assert receipt["approved"] is True
    assert receipt["status"] == "published"
    assert receipt["quarantined"] == 0
    assert receipt["rows"] == receipt["rows_in"] >= 10

    assert (
        cli.main(
            [
                "--assets",
                str(ROOT / "assets"),
                "--root",
                str(catalog.root),
                "audit",
                receipt["snapshot_id"],
            ]
        )
        == 0
    )
    assert cli.main(["--assets", str(ROOT / "assets"), "--root", str(catalog.root), "doctor"]) == 0


def test_clean_d000_identifiers_batch_publishes_with_both_ror_forms_and_null_authorities(tmp_path) -> None:
    catalog = Catalog(tmp_path / "lake")
    rows = _clean_rows()
    receipt = build(_write_batch(tmp_path, rows), catalog, now=NOW)
    assert receipt["approved"] is True
    assert receipt["status"] == "published"
    assert receipt["rows"] == len(rows)
    assert receipt["quarantined"] == 0


def test_duplicate_primary_identifier_quarantines_and_never_promotes(tmp_path) -> None:
    catalog = Catalog(tmp_path / "lake")
    baseline = build(_write_batch(tmp_path, _clean_rows(), "baseline.csv"), catalog, now=NOW)

    bad_rows = _clean_rows()
    twin = dict(bad_rows[0])
    twin["canonical_name"] = "GLEIF Duplicate Alias"
    twin["wikidata_qid"] = "Q9999999"
    twin["lei"] = _make_lei("506700DUP000000001")
    bad_rows.append(twin)

    bad_asset = _write_batch(tmp_path, bad_rows, "dup_pk.csv")
    staged = stage(bad_asset, catalog, "trial", now=TOMORROW)
    assert staged["approved"] is False
    assert staged["status"] == "refused"
    assert staged["quarantined"] == 2
    assert staged["rules"] == {"key:repeated": 2}
    assert (catalog.root / staged["quarantine"]["file"]).is_file()
    with pytest.raises(CatalogError, match="nothing"):
        promote(catalog, "trial")

    with pytest.raises(Refused, match=r"key:repeated \(2\)"):
        build(bad_asset, catalog, now=TOMORROW)
    assert catalog.manifest("d000_identifiers")["current"] == baseline["snapshot_id"]


@pytest.mark.parametrize(
    ("column", "duplicate_value", "expected_rule"),
    [
        ("lei", "506700GE1G29325QX363", "lei:repeated"),
        ("wikidata_qid", "Q8901", "wikidata_qid:repeated"),
        ("ror_id", "https://ror.org/05a28rw58", "ror_id:repeated"),
        ("purl", "pkg:pypi/duckdb@1.4.0", "purl:repeated"),
    ],
)
def test_duplicate_authority_identifiers_quarantine_and_never_promote(
    tmp_path, column: str, duplicate_value: str, expected_rule: str
) -> None:
    catalog = Catalog(tmp_path / "lake")
    baseline = build(_write_batch(tmp_path, _clean_rows(), "baseline.csv"), catalog, now=NOW)

    bad_rows = _clean_rows()
    bad_rows.append(
        {
            "entity_id": "ent_conflicting_entity",
            "entity_kind": "organization" if column != "purl" else "software_pkg",
            "canonical_name": "Conflicting Authority Record",
            "wikidata_qid": "",
            "lei": "",
            "ror_id": "",
            "iso_3166": "DE",
            "purl": "",
            "source_authority": "curated",
            "released_at": "2026-12-01T00:00:00Z",
            column: duplicate_value,
        }
    )

    bad_asset = _write_batch(tmp_path, bad_rows, f"dup_{column}.csv")
    staged = stage(bad_asset, catalog, "trial", now=TOMORROW)
    assert staged["approved"] is False
    assert staged["status"] == "refused"
    assert staged["rules"] == {expected_rule: 2}
    assert staged["quarantined"] == 2
    assert catalog.manifest("d000_identifiers")["current"] == baseline["snapshot_id"]


@pytest.mark.parametrize(
    ("bad_lei", "reason"),
    [
        ("506700GE1G29325QX364", "off-by-one check digit"),
        ("506700GE1G29325QX300", "zeroed check digits"),
        ("HWUPKR0MPOU8FGXBT395", "corrupted Apple LEI checksum"),
        ("506700GE1G29325QX36", "too short (19 chars)"),
        ("506700GE1G29325QX3630", "too long (21 chars)"),
        ("506700ge1g29325qx363", "lowercase letters"),
        ("506700GE1G29325QX3AA", "non-digit check characters"),
        ("506700-E1G29325QX363", "punctuation inside LEI"),
    ],
)
def test_malformed_lei_checksum_or_length_quarantines_cleanly(tmp_path, bad_lei: str, reason: str) -> None:
    catalog = Catalog(tmp_path / "lake")
    baseline = build(_write_batch(tmp_path, _clean_rows(), "baseline.csv"), catalog, now=NOW)

    bad_rows = _clean_rows()
    bad_rows[0]["lei"] = bad_lei
    bad_asset = _write_batch(tmp_path, bad_rows, "bad_lei.csv")

    staged = stage(bad_asset, catalog, "trial", now=TOMORROW)
    assert staged["approved"] is False, reason
    assert staged["status"] == "refused", reason
    assert staged["rules"] == {"lei:invalid_lei": 1}, reason
    assert staged["quarantined"] == 1
    qfile = catalog.root / staged["quarantine"]["file"]
    assert duckdb.execute(f"SELECT violated_rule_id, lei FROM read_parquet('{qfile}')").fetchall() == [
        ("lei:invalid_lei", bad_lei)
    ]

    with pytest.raises(Refused, match=r"lei:invalid_lei \(1\)"):
        build(bad_asset, catalog, now=TOMORROW)
    assert catalog.manifest("d000_identifiers")["current"] == baseline["snapshot_id"]


def test_randomized_lei_mod97_sabotage_and_valid_parity(tmp_path) -> None:
    rng = random.Random(204)
    alphabet = string.ascii_uppercase + string.digits
    valid_rows = []
    for idx in range(30):
        prefix = "".join(rng.choices(alphabet, k=18))
        lei = _make_lei(prefix)
        valid_rows.append(
            {
                "entity_id": f"ent_rand_{idx:03d}",
                "entity_kind": "organization",
                "canonical_name": f"Entity {idx}",
                "wikidata_qid": f"Q{1000 + idx}",
                "lei": lei,
                "ror_id": "",
                "iso_3166": "DE",
                "purl": "",
                "source_authority": "gleif",
                "released_at": "2026-12-01T00:00:00Z",
            }
        )

    catalog = Catalog(tmp_path / "lake")
    published = build(_write_batch(tmp_path, valid_rows, "valid_30.csv"), catalog, now=NOW)
    assert published["approved"] is True and published["rows"] == 30

    # Flip the last check digit on 5 random rows -> all 5 quarantine cleanly.
    corrupted = [dict(r) for r in valid_rows]
    for idx in rng.sample(range(30), 5):
        lei = corrupted[idx]["lei"]
        flipped = str((int(lei[-1]) + 1) % 10)
        corrupted[idx]["lei"] = lei[:-1] + flipped
        assert not valid_lei(corrupted[idx]["lei"])

    staged = stage(_write_batch(tmp_path, corrupted, "corrupted_5.csv"), catalog, "sabotage", now=TOMORROW)
    assert staged["approved"] is False
    assert staged["rules"] == {"lei:invalid_lei": 5}
    assert catalog.manifest("d000_identifiers")["current"] == published["snapshot_id"]


@pytest.mark.parametrize(
    ("column", "bad_value", "expected_rule"),
    [
        ("wikidata_qid", "Q0123", "wikidata_qid:invalid_format"),
        ("wikidata_qid", "P31", "wikidata_qid:invalid_format"),
        ("ror_id", "https://ror.org/123456789", "ror_id:invalid_format"),
        ("ror_id", "http://ror.org/05a28rw58", "ror_id:invalid_format"),
        ("iso_3166", "DEU", "iso_3166:invalid_format"),
        ("iso_3166", "de", "iso_3166:invalid_format"),
        ("purl", "pypi/duckdb", "purl:invalid_format"),
        ("entity_kind", "unknown_kind", "entity_kind:invalid_format"),
        ("released_at", "2027-01-01T00:00:00Z", "released_at:in_the_future"),
    ],
)
def test_invalid_authority_formats_and_future_timestamps_quarantine(
    tmp_path, column: str, bad_value: str, expected_rule: str
) -> None:
    catalog = Catalog(tmp_path / "lake")
    rows = _clean_rows()
    rows[0][column] = bad_value
    staged = stage(_write_batch(tmp_path, rows, f"bad_{column}.csv"), catalog, "trial", now=NOW)
    assert staged["approved"] is False
    assert staged["status"] == "refused"
    assert staged["rules"] == {expected_rule: 1}
    assert catalog.manifest("d000_identifiers") is None


def test_match_toml_validates_and_resolves_auto_merge_and_review_band(tmp_path) -> None:
    matchers = matcher.load(ASSET_DIR)
    assert len(matchers) == 1
    spec = matchers[0]
    assert spec["id"] == "d000_identifiers"
    assert spec["asset"] == "d000_identifiers"
    assert spec["review_band_min"] == 0.75
    assert spec["auto_merge"] == 0.92
    assert ["wikidata_qid"] in spec["blocking"]
    assert ["lei"] in spec["blocking"]
    assert ["ror_id"] in spec["blocking"]
    assert ["purl"] in spec["blocking"]
    assert any("iso_3166" in rule and "canonical_name" in " ".join(rule) for rule in spec["blocking"])

    # Exercise the matcher end-to-end on a published snapshot with:
    # 1. Exact-name + country near-duplicate (auto-merge >= 0.92)
    # 2. Fuzzy name + country pair in [0.75, 0.92) (routed to review)
    # 3. Conflicting non-null LEIs with identical name + country (neither merged nor reviewed)
    rows = [
        {
            "entity_id": "ent_merge_a",
            "entity_kind": "organization",
            "canonical_name": "Alpine Energy Holdings",
            "wikidata_qid": "",
            "lei": "506700GE1G29325QX363",
            "ror_id": "",
            "iso_3166": "AT",
            "purl": "",
            "source_authority": "gleif",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_merge_b",
            "entity_kind": "organization",
            "canonical_name": "Alpine Energy Holdings",
            "wikidata_qid": "Q12345",
            "lei": "",
            "ror_id": "",
            "iso_3166": "AT",
            "purl": "",
            "source_authority": "wikidata",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_review_a",
            "entity_kind": "organization",
            "canonical_name": "Danube Logistics Group",
            "wikidata_qid": "",
            "lei": "549300DTUYXVMJXZNY75",
            "ror_id": "",
            "iso_3166": "DE",
            "purl": "",
            "source_authority": "gleif",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_review_b",
            "entity_kind": "organization",
            "canonical_name": "Danube Logistics AG",
            "wikidata_qid": "Q67890",
            "lei": "",
            "ror_id": "",
            "iso_3166": "DE",
            "purl": "",
            "source_authority": "wikidata",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_conflict_a",
            "entity_kind": "organization",
            "canonical_name": "Nordic Bank Corp",
            "wikidata_qid": "",
            "lei": "HWUPKR0MPOU8FGXBT394",
            "ror_id": "",
            "iso_3166": "SE",
            "purl": "",
            "source_authority": "gleif",
            "released_at": "2026-12-01T00:00:00Z",
        },
        {
            "entity_id": "ent_conflict_b",
            "entity_kind": "organization",
            "canonical_name": "Nordic Bank Corp",
            "wikidata_qid": "",
            "lei": "INR2EJN1ERAN0W5ZP974",
            "ror_id": "",
            "iso_3166": "SE",
            "purl": "",
            "source_authority": "gleif",
            "released_at": "2026-12-01T00:00:00Z",
        },
    ]
    catalog = Catalog(tmp_path / "lake")
    build(_write_batch(tmp_path, rows, "match_input.csv"), catalog, now=NOW)
    found = matcher.match(spec, ASSET_DIR, catalog)
    assert found["records"] == 6

    clusters = dict(
        duckdb.execute(
            f"SELECT record_key, cluster_id FROM '{catalog.path('d000_identifiers_clusters')}'"
        ).fetchall()
    )
    assert clusters["ent_merge_a"] == clusters["ent_merge_b"] == "ent_merge_a"
    assert clusters["ent_review_a"] != clusters["ent_review_b"]
    assert clusters["ent_conflict_a"] != clusters["ent_conflict_b"]

    review = duckdb.execute(
        f"SELECT left_key, right_key, score FROM '{catalog.path('d000_identifiers_review')}'"
    ).fetchall()
    assert [(left, right) for left, right, _ in review] == [("ent_review_a", "ent_review_b")]
    assert 0.75 <= review[0][2] < 0.92


@pytest.mark.parametrize(
    ("col_spec", "match_msg"),
    [
        ({"name": "code", "type": "integer", "pattern": "^[0-9]+$"}, "requires a text column"),
        ({"name": "code", "type": "text", "pattern": "["}, "not a valid regular expression"),
        ({"name": "code", "type": "integer", "checksum": "iso_17442_lei"}, "requires a text column"),
        ({"name": "code", "type": "text", "checksum": "md5"}, "checksum on code is one of"),
    ],
)
def test_invalid_column_constraints_fail_closed(tmp_path, col_spec, match_msg) -> None:
    raw = {
        "id": "bad_constraints",
        "title": "Bad",
        "version": 1,
        "key": ["id"],
        "source": {"path": "rows.csv", "format": "csv"},
        "columns": [{"name": "id", "type": "text", "required": True}, col_spec],
    }
    with pytest.raises(ContractError, match=match_msg):
        define(raw, None, tmp_path, tmp_path / "asset.toml")
