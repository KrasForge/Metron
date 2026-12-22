"""Sabotage: spoiled tables are never published, and clean ones always are."""

from __future__ import annotations

import random
from datetime import timedelta

import duckdb
import pytest
from shapes import BASE62, LOOKALIKES, NOW, SHAPES, clean, everything_written, token, write

from metron.catalog import Catalog
from metron.contract import load
from metron.refinery import Refused, build, stage
from metron.wap import hygiene

CASES = range(15)
LOOSE = "max_quarantine_ratio = 0.9"
TOMORROW = NOW + timedelta(days=1)


def duplicate_key(shape, rng, rows):
    twin = dict(rng.choice(rows))
    for name in SHAPES[shape].texts:  # the same key, not the same row
        twin[name] = "other"
    rows.insert(rng.randrange(len(rows) + 1), twin)
    return "key:repeated"


def look_ahead(shape, rng, rows):
    row, name = rng.choice(rows), SHAPES[shape].event_time
    later = NOW + timedelta(days=rng.randrange(1, 4000), seconds=1)
    row[name] = later.isoformat() if name == "at" else str(later.date())
    return f"{name}:in_the_future"


def null_spike_in_a_required_column(shape, rng, rows):
    name = SHAPES[shape].event_time
    for row in rng.sample(rows, max(1, len(rows) * rng.randrange(1, 90) // 100)):
        row[name] = ""
    return f"{name}:missing"


def api_token(shape, rng, rows):
    kind, secret = token(rng)
    numbers = [n for n, t, _ in SHAPES[shape].columns if t in ("integer", "number")]
    name = rng.choice([*SHAPES[shape].texts, *numbers])  # also where a number was expected
    rng.choice(rows)[name] = rng.choice(["", "see ", '{"x": "']) + secret + rng.choice(["", " ", '"'])
    return f"{name}:secret_{kind}", secret


@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("sabotage", [duplicate_key, look_ahead, null_spike_in_a_required_column, api_token])
def test_sabotage_is_never_published(tmp_path, shape, sabotage) -> None:
    catalog = Catalog(tmp_path / "lake")
    first = build(write(tmp_path / "asset", shape, clean(shape, random.Random(0), 80)), catalog, now=NOW)
    for case in CASES:
        rng = random.Random(f"{sabotage.__name__} {shape} {case}")
        rows = clean(shape, rng, rng.randrange(60, 200))
        rule, *secret = expected if isinstance(expected := sabotage(shape, rng, rows), tuple) else (expected,)
        for checks in ("", 'on_row_violation = "fail_closed"'):
            receipt = stage(write(tmp_path / "asset", shape, rows, checks), catalog, "trial", now=TOMORROW)
            assert receipt["approved"] is False and receipt["status"] == "refused", (case, rule)
            assert rule in receipt["rules"], (case, rule, receipt["rules"])
        loose = write(tmp_path / "asset", shape, rows, LOOSE + "\nmax_shrink_ratio = 1")
        if secret:  # no ratio lets a secret pass, and nobody repeats it
            with pytest.raises(Refused, match="looks like a secret") as refused:
                build(loose, catalog, now=TOMORROW)
            assert secret[0] not in str(refused.value) + everything_written(catalog.root), (case, rule)
        assert catalog.manifest("demo")["current"] == first["snapshot_id"]


@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("sabotage", [duplicate_key, look_ahead, null_spike_in_a_required_column])
def test_an_allowed_ratio_publishes_the_good_rows_only(tmp_path, shape, sabotage) -> None:
    for case in CASES[:5]:
        rng = random.Random(f"loose {sabotage.__name__} {shape} {case}")
        rows, catalog = clean(shape, rng, 60), Catalog(tmp_path / str(case))
        rule = sabotage(shape, rng, rows)
        receipt = build(write(tmp_path / "asset", shape, rows, LOOSE), catalog, now=TOMORROW - timedelta(days=1))
        assert receipt["rules"].keys() == {rule} and receipt["rows"] == len(rows) - receipt["rules"][rule]
        key = ", ".join(SHAPES[shape].key)
        time = SHAPES[shape].event_time
        assert duckdb.execute(f'SELECT count(*), count(DISTINCT ({key})), count("{time}"), max("{time}") <= ? '
                              f"FROM '{catalog.path('demo')}'", [NOW.replace(tzinfo=None)]).fetchall() == [
                                  (receipt["rows"], receipt["rows"], receipt["rows"], True)]


@pytest.mark.parametrize("shape", SHAPES)
def test_a_null_spike_in_an_optional_column(tmp_path, shape) -> None:
    catalog, name = Catalog(tmp_path / "lake"), SHAPES[shape].optional
    build(write(tmp_path / "asset", shape, clean(shape, random.Random(0), 100)), catalog, now=NOW)
    for case in CASES:
        rng = random.Random(f"optional {shape} {case}")
        rows = clean(shape, rng, rng.randrange(80, 200))
        for row in rng.sample(rows, len(rows) * rng.randrange(35, 101) // 100):
            row[name] = ""
        receipt = stage(write(tmp_path / "asset", shape, rows), catalog, "trial", now=TOMORROW)
        assert not receipt["approved"] and receipt["checks"][f"null_rise:{name}"]["passed"] is False, case
    limited = SHAPES[shape].toml().replace(f'name = "{name}"\n', f'name = "{name}"\nmax_null_ratio = 0.01\n')
    write(tmp_path / "asset", shape, rows)
    (tmp_path / "asset/asset.toml").write_text(limited)
    receipt = stage(load(tmp_path / "asset"), Catalog(tmp_path / "new"), "trial", now=NOW)  # also without a snapshot before
    assert receipt["checks"][f"nulls:{name}"]["passed"] is False


@pytest.mark.parametrize("shape", SHAPES)
def test_a_slip_of_the_unit_is_drift(tmp_path, shape) -> None:
    catalog, name = Catalog(tmp_path / "lake"), SHAPES[shape].optional
    build(write(tmp_path / "asset", shape, clean(shape, random.Random(0), 100)), catalog, now=NOW)
    for case in CASES:
        rows = clean(shape, random.Random(f"drift {shape} {case}"), 100)
        for row in rows:
            row[name] = row[name] and str(float(row[name]) * 100).removesuffix(".0")
        receipt = stage(write(tmp_path / "asset", shape, rows), catalog, "trial", now=TOMORROW)
        assert receipt["checks"][f"drift:{name}"]["passed"] is False, case
        assert len(receipt["problems"]) == 1


@pytest.mark.parametrize("shape", SHAPES)
def test_clean_tables_are_published(tmp_path, shape) -> None:
    """Of every size, new, grown, revised and a little shorter: a false alarm is a failure too."""
    for case in range(25):
        rng = random.Random(f"clean {shape} {case}")
        catalog, size = Catalog(tmp_path / str(case)), rng.choice([1, 2, 5, 12, 30, 100, 400])
        rows = clean(shape, rng, size)
        history = [rows, rows + clean(shape, rng, max(1, size * rng.randrange(1, 60) // 100), size)]
        history.append(clean(shape, rng, size))  # all values drawn again
        history.append(history[-1][size // 5:])
        for day, table in enumerate(history):
            try:
                build(write(tmp_path / "asset", shape, table), catalog, now=NOW + timedelta(days=day))
            except Refused as refused:
                pytest.fail(f"case {case}, day {day}, {size} rows: {refused}")


def test_every_known_form_of_a_token_is_found_and_no_lookalike() -> None:
    rng = random.Random(4)
    for _ in range(5000):
        kind, secret = token(rng)
        assert hygiene.found_in(f"note: {secret}") == f"secret_{kind}"
        assert secret not in hygiene.scrub(f"could not read {secret}!")
    assert [text for text in LOOKALIKES if hygiene.found_in(text)] == []


def test_random_text_is_a_good_guess_not_a_proof() -> None:
    rng = random.Random(5)
    for length, share in ((32, 0.98), (40, 0.985), (64, 0.995)):
        words = ["".join(rng.choices(BASE62, k=length)) for _ in range(5000)]
        assert sum(hygiene.found_in(word) == "secret_random_text" for word in words) >= share * len(words)
        assert not any(map(hygiene.found_in, (rng.randbytes(length // 2).hex() for _ in range(5000))))


@pytest.mark.parametrize(("text", "rule"), [
    ("write to jane.doe@example.org", "personal_email"), ("DE89 3704 0044 0532 0130 00", "personal_iban"),
    ("GB82WEST12345698765432", "personal_iban"), ("card 4111 1111 1111 1111", "personal_card_number"),
    ("DE88 3704 0044 0532 0130 00", None), ("4111 1111 1111 1112", None), ("4111111111111111", None),
])
def test_personal_data(text, rule) -> None:
    assert hygiene.found_in(text) == rule
    assert hygiene.found_in(text, ["personal_data"]) is None


def test_what_may_be_there_is_switched_on_by_asset_or_column(tmp_path) -> None:
    rows = clean("events", random.Random(0), 20)
    rows[3]["note"], rows[4]["note"] = "jane.doe@example.org", "".join(random.Random(1).choices(BASE62, k=64))
    asset = write(tmp_path / "asset", "events", rows)
    assert stage(asset, Catalog(tmp_path / "a"), "trial", now=NOW)["rules"] == {
        "note:personal_email": 1, "note:secret_random_text": 1}
    for number, toml in enumerate((
            SHAPES["events"].toml('may_contain = ["personal_data", "random_text"]'),
            SHAPES["events"].toml().replace('"note"\n', '"note"\nmay_contain = ["personal_data", "random_text"]\n'))):
        (tmp_path / "asset/asset.toml").write_text(toml)
        assert stage(load(tmp_path / "asset"), Catalog(tmp_path / str(number)), "trial", now=NOW)["approved"]
