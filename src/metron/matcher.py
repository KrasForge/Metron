"""Which rows of a table mean the same thing: the matcher that all packs share, set up by ``match.toml``.

    [[matchers]]
    id = "firms"                      # publishes firms_clusters and firms_review
    asset = "registry"
    blocking = [["country", "left(lower(name), 4)"], ["vat_id"]]
    auto_merge = 0.92                 # from here on two rows are the same
    review_band_min = 0.75            # from here on a person should look
    [[matchers.compare]]
    column = "name"
    method = "jaro_winkler"
    weight = 3

**Blocking.** Only rows that agree in every expression of at least one rule are compared. A block of more than
``max_block_size`` rows is passed over and reported: its key says too little. More than ``max_pairs`` stop the run.

**Comparing.** Each comparator gives 0 to 1, and the score is their weighted mean:

    exact_non_null       1 if equal
    jaro_winkler         of the lower-case texts
    token_set            the words both have, as a share of the words either has
    relative_tolerance   1 if two numbers differ by no more than ``tolerance``, as a share of the larger one
    hook                 a function of hooks.py, see packs/code.py

If a value is missing on one side the comparator gives 0, so that little evidence never merges anything. With
``when_missing = "ignore"`` it does not count, and neither does its weight.

**Result.** ``<id>_clusters`` has each row of the table with its cluster, which is named after its smallest key.
Clusters are transitive: a and c are together if both match b. ``<id>_review`` has the pairs in the band that are not
together anyway. Both pass the usual gate and become current at once.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
from collections.abc import Iterator, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

import duckdb

from . import refinery
from .catalog import Catalog, CatalogError, write_json
from .contract import Asset, ContractError, define
from .integrations import NoesisSink
from .orchestrator import wave
from .packs import code
from .wap.receipts import file_sha256
from .wap.rows import literal, quote, session

HOME = "_matches"
CLUSTERS_PARQUET = "entity_clusters.parquet"
REVIEW_PARQUET = "match_review_candidates.parquet"
MAX_BLOCK, MAX_PAIRS = 500, 20_000_000
WORDS = "list_distinct(regexp_extract_all(lower({}), '[\\p{{L}}\\p{{N}}]+'))"
COLUMNS = {
    "clusters": [("record_key", "text", True), ("cluster_id", "text", True), ("cluster_size", "integer", True)],
    "review": [("left_key", "text", True), ("right_key", "text", True), ("score", "number", True),
               ("evidence", "text", True)],
}
KEYS = {"clusters": ["record_key"], "review": ["left_key", "right_key"]}


def check(matcher: Mapping[str, Any], pack: Path) -> None:
    """What the schema of match.toml cannot say."""
    if not matcher["review_band_min"] <= matcher["auto_merge"]:
        raise ContractError(f"{pack}: {matcher['id']}: review_band_min is not above auto_merge")
    if any(one["method"] == "hook" for one in matcher["compare"]) and not (pack / "hooks.py").is_file():
        raise ContractError(f"{pack}: {matcher['id']} names a function of hooks.py, which is not there")


def load(path: Path) -> tuple[dict[str, Any], ...]:
    """Read and validate ``match.toml`` (accepts either the file or its containing directory)."""
    file = path / "match.toml" if path.is_dir() else path
    from .packs import document

    matchers = tuple(document(file, "metron.match-v1")["matchers"])
    for one in matchers:
        check(one, file.parent)
    return matchers


def digest(matcher: Mapping[str, Any], pack: Path) -> str:
    hooks = file_sha256(pack / "hooks.py") if any(c["method"] == "hook" for c in matcher["compare"]) else ""
    return hashlib.sha256(json.dumps([matcher, hooks], sort_keys=True).encode()).hexdigest()


def last(catalog: Catalog, name: str) -> dict[str, Any]:
    """What the last run was made from, and what it found."""
    path = catalog.root / HOME / f"{name}.json"
    found: dict[str, Any] = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    return found


def due(matcher: Mapping[str, Any], pack: Path, catalog: Catalog) -> bool:
    manifest = catalog.manifest(matcher["asset"])
    if manifest is None:
        return False
    before = last(catalog, matcher["id"])
    return (before.get("snapshot_id"), before.get("digest")) != (manifest["current"], digest(matcher, pack))


def match(matcher: Mapping[str, Any], pack: Path, catalog: Catalog, *, commit: str | None = None, memory: str = "2.5GB",
          threads: int = 3, area: str | None = None, noesis: NoesisSink | None = None) -> dict[str, Any]:
    """Match the current snapshot and publish the result. Returns what was found."""
    name, table = matcher["id"], matcher["asset"]
    entry = catalog.snapshot(table)
    file = catalog.directory(table) / "snapshots" / entry["snapshot_id"] / "data.parquet"
    (catalog.root / HOME).mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".match-", dir=catalog.root / HOME) as temporary:
        work = Path(temporary)
        with session(memory, threads, work / "spill") as db:
            try:
                found = _find(db, matcher, pack, file, entry["schema"], work)
            except duckdb.OutOfMemoryException:
                raise CatalogError(f"{name}: the pairs do not fit into {memory}; make the blocking stricter") from None
        origin = {"asset": table, "snapshot_id": entry["snapshot_id"], "data_sha256": entry["data_sha256"]}
        _publish(catalog, matcher, work, origin, commit, memory, threads)
        _export_aliases(catalog, name, work)
    found |= {"snapshot_id": entry["snapshot_id"], "digest": digest(matcher, pack)}
    write_json(catalog.root / HOME / f"{name}.json", found)
    sink = noesis if noesis is not None else NoesisSink.from_environment()
    if sink is not None:
        resolved_area = area or pack.name
        items = review_items(catalog, name, area=resolved_area, asset=table, snapshot_id=entry["snapshot_id"])
        sink.push_review_items(name, resolved_area, items, snapshot_id=entry["snapshot_id"])
    return found


def export_paths(catalog: Catalog, matcher_id: str) -> dict[str, Path]:
    """Spec-compatible Parquet export paths beside each matcher table's manifest."""
    return {
        "entity_clusters": catalog.directory(f"{matcher_id}_clusters") / CLUSTERS_PARQUET,
        "match_review_candidates": catalog.directory(f"{matcher_id}_review") / REVIEW_PARQUET,
    }


def _export_aliases(catalog: Catalog, matcher_id: str, work: Path) -> None:
    """Atomically export ``entity_clusters.parquet`` and ``match_review_candidates.parquet``."""
    paths = export_paths(catalog, matcher_id)
    for src_name, target in (("clusters.parquet", paths["entity_clusters"]),
                             ("review.parquet", paths["match_review_candidates"])):
        target.parent.mkdir(parents=True, exist_ok=True)
        staging = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        shutil.copy2(work / src_name, staging)
        os.replace(staging, target)


def review_items(
    catalog: Catalog,
    matcher_id: str,
    *,
    area: str | None = None,
    asset: str | None = None,
    snapshot_id: str | None = None,
) -> list[dict[str, Any]]:
    """Read review-band candidates as structured Noesis ``review_items`` records."""
    candidates = export_paths(catalog, matcher_id)["match_review_candidates"]
    parquet = candidates if candidates.is_file() else catalog.path(f"{matcher_id}_review")
    meta = last(catalog, matcher_id)
    snap = snapshot_id or meta.get("snapshot_id")
    with duckdb.connect() as db:
        rows = db.execute(
            "SELECT left_key, right_key, score, evidence FROM read_parquet(?) ORDER BY score DESC, left_key, right_key",
            [str(parquet)],
        ).fetchall()
    return [
        {
            "kind": "entity_match_review",
            "area": area,
            "subject": f"{matcher_id}:{left_key}:{right_key}",
            "priority": float(score),
            "payload": {
                "matcher_id": matcher_id,
                **({"asset": asset} if asset else {}),
                **({"snapshot_id": snap} if snap else {}),
                "left_key": str(left_key),
                "right_key": str(right_key),
                "score": float(score),
                "evidence": json.loads(evidence) if isinstance(evidence, str) else evidence,
            },
        }
        for left_key, right_key, score, evidence in rows
    ]


def words(found: Mapping[str, Any]) -> str:
    text = (f"{found['records']} rows, {found['pairs']} pairs compared, {found['clusters']} clusters, "
            f"{found['review']} pairs to review")
    for one in found["skipped_blocks"]:
        text += f"; {one['blocks']} blocks with {one['rows']} rows are too large to compare by {', '.join(one['rule'])}"
    return text


def _find(db: duckdb.DuckDBPyConnection, matcher: Mapping[str, Any], pack: Path, file: Path, schema: dict[str, Any],
          work: Path) -> dict[str, Any]:
    name, compare = matcher["id"], matcher["compare"]
    if unknown := sorted({one["column"] for one in compare} - {c["name"] for c in schema["columns"]}):
        raise ContractError(f"{name}: {matcher['asset']} has no column {', '.join(unknown)}")
    keys = [f"CAST({quote(column)} AS VARCHAR)" for column in schema["key"]]
    key = keys[0] if len(keys) == 1 else f"CAST(to_json([{', '.join(keys)}]) AS VARCHAR)"
    # Numbered in the order of the keys, so the smallest number of a cluster has its smallest key.
    db.execute(f"CREATE TEMP TABLE records AS SELECT row_number() OVER (ORDER BY {key}) - 1 AS n, {key} AS record_key, * "
               f"FROM read_parquet({literal(file)})")
    pairs, skipped = _pairs(db, matcher)
    for number, one in enumerate(compare):
        if one["method"] == "hook":
            rows = _stream(db, f"SELECT p.a, p.b, CAST(l.{quote(one['column'])} AS VARCHAR), "
                               f"CAST(r.{quote(one['column'])} AS VARCHAR) FROM pairs p JOIN records l ON l.n = p.a "
                               "JOIN records r ON r.n = p.b")
            # One number for the pair: there are fewer than 2**31 records.
            scores = code.compare(pack / "hooks.py", one["function"], ((a << 31 | b, x, y) for a, b, x, y in rows),
                                  work / f"hook{number}")
            db.execute(f"CREATE TEMP TABLE hook{number} AS SELECT * FROM read_csv(?, header = false, auto_detect = false, "
                       "columns = {'pair': 'BIGINT', 'score': 'DOUBLE'})", [str(scores)])
    joins = "".join(f" LEFT JOIN hook{n} ON hook{n}.pair = (p.a << 31) | p.b"
                    for n, one in enumerate(compare) if one["method"] == "hook")
    values = ", ".join(f"CAST({_score(one, n)} AS DOUBLE) AS s{n}" for n, one in enumerate(compare))
    top = " + ".join(f"{float(one['weight'])} * coalesce(s{n}, 0)" for n, one in enumerate(compare))
    below = " + ".join(f"CASE WHEN s{n} IS NULL THEN 0 ELSE {float(one['weight'])} END"
                       if one.get("when_missing") == "ignore" else str(float(one["weight"]))
                       for n, one in enumerate(compare))
    # Only what is above the band is kept, so most pairs are never stored with their scores.
    db.execute(f"CREATE TEMP TABLE scored AS SELECT * FROM (SELECT *, round(coalesce(({top}) / nullif({below}, 0), 0), 6) "
               f"AS score FROM (SELECT p.a, p.b, {values} FROM pairs p JOIN records l ON l.n = p.a "
               f"JOIN records r ON r.n = p.b{joins})) WHERE score >= {float(matcher['review_band_min'])}")
    merges, limit = 0, float(matcher["auto_merge"])
    parent = list(range(db.execute("SELECT count(*) FROM records").fetchall()[0][0]))
    for a, b in _stream(db, f"SELECT a, b FROM scored WHERE score >= {limit}"):
        merges += 1
        a, b = _root(parent, a), _root(parent, b)
        parent[max(a, b)] = min(a, b)
    with open(work / "roots.csv", "w", encoding="ascii") as stream:
        stream.writelines(f"{n},{_root(parent, n)}\n" for n in range(len(parent)))
    db.execute("CREATE TEMP TABLE roots AS SELECT * FROM read_csv(?, header = false, auto_detect = false, "
               "columns = {'n': 'BIGINT', 'root': 'BIGINT'})", [str(work / "roots.csv")])
    evidence = ", ".join(f"{literal(_label(one))}: round(s{n}, 4)" for n, one in enumerate(compare))
    outputs = {
        "clusters": "SELECT r.record_key, c.record_key AS cluster_id, count(*) OVER (PARTITION BY root) AS cluster_size "
                    "FROM records r JOIN roots USING (n) JOIN records c ON c.n = root ORDER BY 1",
        "review": "SELECT l.record_key AS left_key, r.record_key AS right_key, score, "
                  f"CAST(to_json({{{evidence}}}) AS VARCHAR) AS evidence FROM scored JOIN records l ON l.n = a "
                  "JOIN records r ON r.n = b JOIN roots x ON x.n = a JOIN roots y ON y.n = b "
                  f"WHERE score < {limit} AND x.root <> y.root ORDER BY 1, 2"}
    for kind, sql in outputs.items():
        db.execute(f"COPY ({sql}) TO {literal(work / f'{kind}.parquet')} (FORMAT parquet, COMPRESSION zstd)")
    clusters = len({_root(parent, n) for n in range(len(parent))})
    review = db.execute(f"SELECT count(*) FROM read_parquet({literal(work / 'review.parquet')})").fetchall()[0][0]
    return {"records": len(parent), "pairs": pairs, "merged_pairs": merges, "clusters": clusters, "review": review,
            "skipped_blocks": skipped}


def _pairs(db: duckdb.DuckDBPyConnection, matcher: Mapping[str, Any]) -> tuple[int, list[dict[str, Any]]]:
    """Make the table ``pairs``. Returns how many there are, and the blocks that were passed over, by rule."""
    largest, most = matcher.get("max_block_size", MAX_BLOCK), matcher.get("max_pairs", MAX_PAIRS)
    skipped, rules, expected = [], [], 0
    for number, rule in enumerate(matcher["blocking"]):
        parts = [f"nullif(CAST(({sql}) AS VARCHAR), '')" for sql in rule]
        db.execute(f"CREATE TEMP TABLE block{number} AS SELECT n, block, count(*) OVER (PARTITION BY block) AS size FROM "
                   f"(SELECT n, [{', '.join(parts)}] AS block FROM records WHERE "
                   f"{' AND '.join(f'{part} IS NOT NULL' for part in parts)})")
        blocks, rows, pairs = db.execute(
            f"SELECT count(*) FILTER (size > {largest}), coalesce(sum(size) FILTER (size > {largest}), 0), "
            f"coalesce(sum(size * (size - 1) / 2) FILTER (size <= {largest}), 0) "
            f"FROM (SELECT DISTINCT block, size FROM block{number})").fetchall()[0]
        if blocks:
            skipped.append({"rule": rule, "blocks": blocks, "rows": int(rows)})
        expected += int(pairs)
        rules.append(f"SELECT x.n AS a, y.n AS b FROM block{number} x JOIN block{number} y ON x.block = y.block "
                     f"AND x.n < y.n WHERE x.size <= {largest}")
    if expected > most:
        raise ContractError(f"{matcher['id']}: the blocking gives {expected} pairs, max_pairs is {most}")
    db.execute(f"CREATE TEMP TABLE pairs AS {' UNION '.join(rules)}" if len(rules) > 1 else
               f"CREATE TEMP TABLE pairs AS {rules[0]}")
    return db.execute("SELECT count(*) FROM pairs").fetchall()[0][0], skipped


def _score(one: Mapping[str, Any], number: int) -> str:
    """SQL for how alike ``l`` and ``r`` are; NULL if a value is missing."""
    if one["method"] == "hook":
        return f"hook{number}.score"
    a, b = (f"nullif(CAST({side}.{quote(one['column'])} AS VARCHAR), '')" for side in "lr")
    if one["method"] == "jaro_winkler":
        return f"jaro_winkler_similarity(lower({a}), lower({b}))"
    if one["method"] == "token_set":
        x, y = WORDS.format(a), WORDS.format(b)
        return f"len(list_intersect({x}, {y})) / nullif(len(list_distinct(list_concat({x}, {y}))), 0)"
    if one["method"] == "relative_tolerance":
        x, y = f"TRY_CAST({a} AS DOUBLE)", f"TRY_CAST({b} AS DOUBLE)"
        return f"CAST(abs({x} - {y}) <= {float(one['tolerance'])} * greatest(abs({x}), abs({y})) AS INTEGER)"
    return f"CAST({a} = {b} AS INTEGER)"


def _label(one: Mapping[str, Any]) -> str:
    return f"{one['column']}:{one.get('function', one['method'])}"


def _stream(db: duckdb.DuckDBPyConnection, sql: str) -> Iterator[tuple[Any, ...]]:
    result = db.execute(sql)
    while rows := result.fetchmany(50_000):
        yield from rows


def _root(parent: list[int], n: int) -> int:
    while parent[n] != n:
        parent[n] = parent[parent[n]]
        n = parent[n]
    return n


def outputs(matcher: Mapping[str, Any], directory: Path = Path(), origin: Mapping[str, str] | None = None) -> list[Asset]:
    """The two tables a matcher publishes."""
    return [define({
        "id": f"{matcher['id']}_{kind}", "title": f"{kind.capitalize()} of {matcher['asset']}, by {matcher['id']}",
        "version": matcher.get("version", 1), "key": KEYS[kind],
        "columns": [{"name": n, "type": t, "required": r} for n, t, r in columns],
        "source": {"path": f"{kind}.parquet", "format": "parquet", **({"matched": dict(origin)} if origin else {})},
        # Keys may look like anything; the table they come from has passed these checks. Its size decides the size.
        "checks": {"min_rows": 0, "max_shrink_ratio": 1, "max_growth_ratio": 1e9, "max_drift": 1,
                   "may_contain": ["random_text", "personal_data"]},
    }, None, directory, directory / "match.toml") for kind, columns in COLUMNS.items()]


def _publish(catalog: Catalog, matcher: Mapping[str, Any], work: Path, origin: dict[str, str], commit: str | None,
             memory: str, threads: int) -> None:
    branch = wave.fresh_branch(catalog, f"match:{matcher['id']}")
    try:
        for asset in outputs(matcher, work, origin):
            receipt = refinery.stage(replace(asset, commit=commit), catalog, branch, memory=memory, threads=threads)
            if not receipt["approved"]:
                raise CatalogError(f"{asset.id} was not published: " + "; ".join(receipt["problems"]))
        wave.promote(catalog, branch)
    finally:
        if branch in catalog.branches():
            catalog.drop(branch)
