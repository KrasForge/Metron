"""An asset is built after the table its foreign key points to."""

from dataclasses import replace

import pytest

from metron.compiler import downstream, order
from metron.contract import Asset, Column, ContractError, ForeignKey


def asset(key, points_to=None):
    made = Asset(id=key, title=key, directory=None, version=1, columns=(Column("k", "text"),), key=("k",), source={"path": "x"})
    return replace(made, foreign_keys=(ForeignKey(("k",), points_to, ("k",)),)) if points_to else made


def test_the_table_a_foreign_key_points_to_comes_first():
    assets = {"a_fact": asset("a_fact", "z_dimension"), "z_dimension": asset("z_dimension")}
    assert order(assets) == ["z_dimension", "a_fact"]
    assert downstream(assets, ["z_dimension"]) == ["z_dimension", "a_fact"]
    with pytest.raises(ContractError, match="nowhere"):
        order({"a_fact": asset("a_fact", "nowhere")})
