"""Contract tests for the ``load_cfb_player_war`` dataset loader.

Mirrors ``test_cfb_loaders_recruiting.py``: the codegen suite covers URL shape and
loader rendering; these pin the loader's declared returns-schema to what
``cfb_player_war`` emits (the producer, cfbfastR-cfb-data's ``cfb_model_publish
player-war``, writes that frame unchanged), so a schema change in sdv-py cannot
silently leave the published returns-table lying.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import yaml

from sportsdataverse.cfb.cfb_player_war import CFB_PLAYER_WAR_SCHEMA

_ROOT = Path(__file__).resolve().parents[2]
_CODEGEN = _ROOT / "tools" / "codegen"


def _declared_schema() -> list[dict]:
    return yaml.safe_load((_CODEGEN / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))[
        "load_cfb_player_war"
    ]


def _loader_entry() -> dict:
    loaders = yaml.safe_load((_CODEGEN / "endpoints" / "releases.yaml").read_text(encoding="utf-8"))["loaders"]
    return next(ld for ld in loaders if ld["fn"] == "load_cfb_player_war")


def test_declared_schema_matches_cfb_player_war_output() -> None:
    """Column order and dtype both: the published parquet is the function's frame as written."""
    declared = _declared_schema()

    assert [c["name"] for c in declared] == list(CFB_PLAYER_WAR_SCHEMA)
    for col in declared:
        assert getattr(pl, col["type"]) == CFB_PLAYER_WAR_SCHEMA[col["name"]], col["name"]


def test_every_column_has_a_description() -> None:
    described = yaml.safe_load((_CODEGEN / "manual_column_descriptions.yaml").read_text(encoding="utf-8"))[
        "load_cfb_player_war"
    ]

    assert set(described) == set(CFB_PLAYER_WAR_SCHEMA)


def test_loader_entry_points_at_the_published_tag_and_floor() -> None:
    entry = _loader_entry()

    assert entry["tag"] == "cfb_player_war"
    assert entry["base"] == "sdv_releases"
    # what cfb_model_publish's player-war builder writes: cfb_player_war_{season}.parquet
    assert entry["url"] == "cfb_player_war/cfb_player_war_{season}.parquet"
    # the espn_cfb_pbp floor; 2004-2013 rate QBs only (model_set "qb")
    assert entry["min_season"] == 2004
    # the ids already ship as Int64, so no loader-boundary cast is declared
    assert "id_int64" not in entry


def test_loader_is_exported() -> None:
    from sportsdataverse.cfb import load_cfb_player_war

    assert callable(load_cfb_player_war)
