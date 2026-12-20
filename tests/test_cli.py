from __future__ import annotations

from pathlib import Path

from test_refinery import ASSET, GOOD

from metron.cli import find, main

REPOSITORY = Path(__file__).resolve().parents[1]


def test_the_assets_here_are_readable() -> None:
    assets, wrong = find([REPOSITORY / "assets"])
    assert not wrong
    assert "eurostat_unemployment" in assets


def test_one_broken_asset_does_not_stop_the_others(tmp_path, capsys) -> None:
    for name, text in (("good", ASSET.format(version=1, type="number", unit="EUR", ratio=0, amount="amount")),
                       ("bad", "id = 1")):
        (tmp_path / "a" / name).mkdir(parents=True)
        (tmp_path / "a" / name / "asset.toml").write_text(text)
        (tmp_path / "a" / name / "data.csv").write_text(GOOD)
    common = ["--assets", str(tmp_path / "a"), "--root", str(tmp_path / "out")]
    assert main([*common, "build"]) == 0
    assert "published, 3 rows" in capsys.readouterr().out
    assert main([*common, "path", "demo"]) == 0
    assert capsys.readouterr().out.strip().endswith("data.parquet")
    assert main([*common, "quarantine", "demo"]) == 0
    assert main([*common, "doctor"]) == 1  # it names the broken definition
    assert "1 assets, 1 published, 1 problems" in capsys.readouterr().out
