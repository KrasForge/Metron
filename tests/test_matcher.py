"""The shared matcher: what is compared, what is merged, what a person has to look at."""

import json
import random
import shutil
from pathlib import Path

import duckdb
import pytest

from metron import matcher, packs
from metron.catalog import Catalog
from metron.contract import ContractError, load
from metron.refinery import build

DEMO = Path(__file__).parent / "fixtures/demo_pack/areas/demo"
TOML = 'id = "people"\ntitle = "x"\nversion = 1\nkey = ["id"]\n[source]\npath = "rows.parquet"\nformat = "parquet"\n' + "".join(
    f'[[columns]]\nname = "{name}"\ntype = "{kind}"\n' for name, kind in
    [("id", "text"), ("name", "text"), ("town", "text"), ("size", "number")])
NAME = {"column": "name", "method": "jaro_winkler", "weight": 1}


def rule(**more):
    return {"id": "same", "asset": "people", "blocking": [["town"]], "compare": [NAME], "auto_merge": 0.95,
            "review_band_min": 0.8} | more


def people(home, sql):
    (home / "a").mkdir(exist_ok=True)
    duckdb.execute(f"COPY ({sql}) TO '{home / 'a/rows.parquet'}' (FORMAT parquet)")
    (home / "a/asset.toml").write_text(TOML)
    lake = Catalog(home / "lake")
    build(load(home / "a"), lake)
    return lake


def rows(*values):
    return "SELECT * FROM (VALUES " + ", ".join(map(str, values)) + ") t(id, name, town, size)"


def read(lake, name):
    return duckdb.execute(f"SELECT * FROM '{lake.path('same_' + name)}' ORDER BY ALL").fetchall()


def test_the_demo_pack(tmp_path):
    shutil.copytree(DEMO, tmp_path / "demo")
    pack, lake = packs.read(tmp_path / "demo"), Catalog(tmp_path / "lake")
    build(pack.assets[0], lake)
    found = matcher.match(pack.matchers[0], pack.directory, lake, commit="abc")
    clusters = dict(duckdb.execute(f"SELECT record_key, cluster_id FROM '{lake.path('demo_same_firms_clusters')}'").fetchall())
    assert clusters == {"F1": "F1", "F2": "F2", "F3": "F3", "F4": "F3", "F5": "F5", "F6": "F6"}
    review = duckdb.execute(f"SELECT * FROM '{lake.path('demo_same_firms_review')}'").fetchall()
    assert [row[:2] for row in review] == [("F1", "F2")]  # one word differs, all else agrees
    assert json.loads(review[0][3]) == {"name:token_set": 0.5, "name:initials": 1.0, "revenue:relative_tolerance": 1.0,
                                        "vat_id:exact_non_null": 1.0}
    assert found["pairs"] == 7 and lake.manifest("demo_same_firms_review")["pack_commit_sha"] == "abc"
    receipt = json.loads((lake.path("demo_same_firms_review").parent / "receipt.json").read_text())
    assert receipt["definition"]["source"]["matched"]["snapshot_id"] == lake.snapshot("demo_firms")["snapshot_id"]


def test_clusters_are_transitive_and_named_after_the_smallest_key(tmp_path):
    lake = people(tmp_path, rows(("c", "abcdefghij", "x", 1), ("b", "abcdefghik", "x", 1), ("a", "abcdefghkk", "x", 1),
                                 ("d", "abcdefghij", "y", 1)))
    matcher.match(rule(auto_merge=0.955, review_band_min=0.9), tmp_path, lake)
    assert read(lake, "clusters") == [("a", "a", 3), ("b", "a", 3), ("c", "a", 3), ("d", "d", 1)]
    assert read(lake, "review") == []  # a and c alone are in the band, but they are together through b


def test_the_band_begins_and_ends_where_it_says(tmp_path):
    lake = people(tmp_path, rows(("a", "one two", "x", 100), ("b", "one three", "x", 100)))
    compare = [{"column": "name", "method": "token_set", "weight": 3}, {"column": "size", "method": "exact_non_null", "weight": 1}]
    score = 0.5  # (3 * 1/3 + 1 * 1) / 4
    for merge, low, merged, review in [(score, 0.1, 1, 0), (0.51, score, 0, 1), (0.6, 0.51, 0, 0)]:
        found = matcher.match(rule(compare=compare, auto_merge=merge, review_band_min=low), tmp_path, lake)
        assert (found["merged_pairs"], found["review"]) == (merged, review)


@pytest.mark.parametrize(("missing", "clusters"), [("disagree", 2), ("ignore", 1)])
def test_a_missing_value_is_no_evidence(tmp_path, missing, clusters):
    lake = people(tmp_path, rows(("a", "one", "x", 1), ("b", "one", "x", "NULL")).replace("'NULL'", "NULL"))
    size = {"column": "size", "method": "relative_tolerance", "tolerance": 0.1, "weight": 1, "when_missing": missing}
    assert matcher.match(rule(compare=[NAME, size]), tmp_path, lake)["clusters"] == clusters


def test_nothing_known_merges_nothing(tmp_path):
    lake = people(tmp_path, rows(("a", "one", "x", "NULL"), ("b", "one", "x", "NULL")).replace("'NULL'", "NULL"))
    size = {"column": "size", "method": "exact_non_null", "weight": 1, "when_missing": "ignore"}
    assert matcher.match(rule(compare=[size]), tmp_path, lake)["clusters"] == 2


def test_large_blocks_are_passed_over_and_named_and_too_many_pairs_stop(tmp_path):
    lake = people(tmp_path, "SELECT 'k' || i AS id, 'n' || i AS name, CASE WHEN i < 30 THEN 'big' ELSE 't' || (i // 2) END "
                            "AS town, 1 AS size FROM range(40) t(i)")
    found = matcher.match(rule(max_block_size=10), tmp_path, lake)
    assert found["pairs"] == 5 and found["skipped_blocks"] == [{"rule": ["town"], "blocks": 1, "rows": 30}]
    assert "1 blocks with 30 rows are too large" in matcher.words(found)
    with pytest.raises(ContractError, match="440 pairs, max_pairs is 100"):
        matcher.match(rule(max_pairs=100), tmp_path, lake)


def test_a_hook_has_to_give_a_share(tmp_path):
    lake = people(tmp_path, rows(("a", "one", "x", 1), ("b", "two", "x", 1)))
    (tmp_path / "hooks.py").write_text("def much(a, b):\n    return 7\n")
    hook = {"column": "name", "method": "hook", "function": "much", "weight": 1}
    with pytest.raises(ContractError, match="gave 7"):
        matcher.match(rule(compare=[hook]), tmp_path, lake)
    assert lake.assets() == ["people"]


def test_a_hundred_thousand_rows_in_little_memory(tmp_path):
    """80,000 firms, 20,000 of them twice with a letter exchanged."""
    dice = random.Random(1)
    letters = "abcdefghijklmnopqrstuvwxyz"
    names = ["".join(dice.choices(letters, k=14)) for _ in range(80_000)]
    lines = [f"r{n:06},{name},t{n % 4000},{n}" for n, name in enumerate(names)]
    for n in range(20_000):
        spot = dice.randrange(5, 13)
        name = names[n][:spot] + names[n][spot + 1] + names[n][spot] + names[n][spot + 2:]
        lines.append(f"s{n:06},{name},t{n % 4000},{n}")
    dice.shuffle(lines)
    (tmp_path / "rows.csv").write_text("id,name,town,size\n" + "\n".join(lines))
    lake = people(tmp_path, f"SELECT * FROM read_csv('{tmp_path / 'rows.csv'}')")
    compare = [NAME | {"weight": 3}, {"column": "size", "method": "exact_non_null", "weight": 1}]
    blocks = rule(blocking=[["town", "left(name, 1)"], ["left(name, 4)"]], compare=compare, auto_merge=0.95)
    first = matcher.match(blocks, tmp_path, lake, memory="512MB", threads=2)  # a fifth of the compact profile
    assert first["records"] == 100_000 and first["clusters"] == 80_000 and first["pairs"] < 500_000
    before = lake.snapshot("same_clusters")["snapshot_id"]
    assert matcher.match(blocks, tmp_path, lake, memory="512MB", threads=2) == first
    assert lake.snapshot("same_clusters")["snapshot_id"] == before
