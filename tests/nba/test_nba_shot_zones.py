"""Test shot-zone classification."""

from __future__ import annotations

import json
import pathlib

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_shot_zones import SHOT_ZONES, add_shot_zones
from tests.conftest import skip_if_no_nba_stats_live

FX = pathlib.Path("tests/fixtures/nba_engine/0022200001")
FXROOT = pathlib.Path("tests/fixtures/nba_engine")


def _enh() -> pl.DataFrame:
    return enhanced_pbp_from_payload(json.loads((FX / "playbyplayv3.json").read_text()))


def test_shot_zone_classification() -> None:
    """Test that shot zones are classified correctly per pbpstats rules."""
    df = add_shot_zones(_enh())

    # zone is set exactly on FG attempts, null elsewhere
    fg = df.filter(pl.col("is_field_goal") == 1)
    assert fg.height > 0
    assert fg["shot_zone"].null_count() == 0
    assert (
        df.filter(pl.col("is_field_goal") != 1)["shot_zone"].null_count()
        == df.filter(pl.col("is_field_goal") != 1).height
    )
    assert set(fg["shot_zone"].unique().to_list()).issubset(set(SHOT_ZONES))

    # every 3 is a 3-zone
    threes = fg.filter(pl.col("shot_value") == 3)
    assert threes["shot_zone"].is_in(["corner_3", "above_the_break_3"]).all()


# ---------------------------------------------------------------------------
# Task 4: offline monkeypatch tests for the public nba_shot_zones() fetcher
# ---------------------------------------------------------------------------


def test_nba_shot_zones_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """nba_shot_zones() offline: monkeypatch _fetch_pbp to committed fixture.

    Asserts:
    - Returns non-empty polars frame filtered to FG rows.
    - shot_zone column is present and non-null on every row.
    - return_as_pandas=True returns a pandas DataFrame.
    """
    import sportsdataverse.nba.nba_shot_zones as SZ

    g = "0022200001"
    monkeypatch.setattr(SZ, "_fetch_pbp", lambda gid, lg: json.loads((FXROOT / g / "playbyplayv3.json").read_text()))

    df = SZ.nba_shot_zones(g)

    # Must be a polars DataFrame
    assert isinstance(df, pl.DataFrame)

    # Non-empty — the fixture game has field-goal attempts
    assert df.height > 0, "nba_shot_zones() returned empty frame for fixture game"

    # shot_zone column present
    assert "shot_zone" in df.columns, "shot_zone column missing from result"

    # Every row is a field-goal attempt (the function filters to is_field_goal == 1)
    assert (df["is_field_goal"] == 1).all(), "Non-FG rows found in nba_shot_zones() output"

    # No null shot zones on FG rows
    assert df["shot_zone"].null_count() == 0, "Null shot_zone values on FG rows"

    # All zones are valid
    assert set(df["shot_zone"].unique().to_list()).issubset(set(SHOT_ZONES))

    # return_as_pandas=True
    df_pd = SZ.nba_shot_zones(g, return_as_pandas=True)
    assert isinstance(df_pd, pd.DataFrame), f"Expected pd.DataFrame, got {type(df_pd)}"
    assert len(df_pd) > 0


# ---------------------------------------------------------------------------
# Task 4: gated live smoke test for nba_shot_zones()
# ---------------------------------------------------------------------------


@skip_if_no_nba_stats_live
def test_nba_shot_zones_live() -> None:
    """Live smoke: nba_shot_zones() returns non-empty frame with valid zones.

    Gated behind SDV_PY_NBA_STATS_LIVE=1 — stats.nba.com hangs on datacenter
    IPs; run only from a residential IP.
    """
    from sportsdataverse.nba.nba_shot_zones import nba_shot_zones

    g = "0022200001"
    df = nba_shot_zones(g)

    assert isinstance(df, pl.DataFrame)
    assert df.height > 0, "Live nba_shot_zones() returned empty frame"
    assert "shot_zone" in df.columns
    assert (df["is_field_goal"] == 1).all(), "Non-FG rows in live nba_shot_zones() output"
    assert df["shot_zone"].null_count() == 0
    assert set(df["shot_zone"].unique().to_list()).issubset(set(SHOT_ZONES))


def test_an_unlocated_two_reads_the_whole_foot_distance_then_the_type() -> None:
    # no coordinates: a 2-foot jumper is at the rim by its whole-foot distance; with no distance, a dunk is by its type
    shots = pl.DataFrame(
        {
            "is_field_goal": [1, 1, 1],
            "shot_value": [2, 2, 2],
            "shot_distance": [2, None, 12],
            "x_legacy": [None, None, None],
            "y_legacy": [None, None, None],
            "sub_type": ["Jump Shot", "Dunk Shot", "Jump Shot"],
        },
        schema_overrides={"x_legacy": pl.Int64, "y_legacy": pl.Int64},
    )
    assert add_shot_zones(shots)["shot_zone"].to_list() == ["restricted_area", "restricted_area", "mid_range"]


@pytest.mark.parametrize(("gid", "action", "abs_x"), [("1022400001", 170, 219), ("1022400003", 551, 218)])
def test_a_wnba_corner_three_inside_22_feet_is_a_corner_three(
    monkeypatch: pytest.MonkeyPatch, gid: str, action: int, abs_x: int
) -> None:
    """Observed: each game has 12 corner threes, one of them under the NBA's 22 ft line (11 with that line)."""
    import sportsdataverse.nba.nba_shot_zones as SZ

    raw = json.loads((pathlib.Path("tests/fixtures/wnba_engine") / gid / "playbyplayv3.json").read_text())
    monkeypatch.setattr(SZ, "_fetch_pbp", lambda game, lg: raw)

    def corners(league_id: str) -> pl.DataFrame:
        return SZ.nba_shot_zones(gid, league_id).filter(pl.col("shot_zone") == "corner_3")

    wnba, nba = corners("10"), corners("00")
    assert (wnba.height, nba.height) == (12, 11)
    near = wnba.join(nba, on="action_number", how="anti")
    assert near["action_number"].to_list() == [action]
    assert near["x_legacy"].abs().to_list() == [abs_x]


def test_nba_shot_zones_rejects_an_unknown_league() -> None:
    from sportsdataverse.nba.nba_shot_zones import nba_shot_zones

    with pytest.raises(ValueError, match="league_id must be one of"):
        nba_shot_zones("0022200001", "99")


def test_shot_zones_check_raw_game_actions(monkeypatch):
    from sportsdataverse.nba import nba_stats
    from sportsdataverse.nba.nba_shot_zones import nba_shot_zones

    raw = json.loads((FX / "playbyplayv3.json").read_text())
    monkeypatch.setattr(nba_stats, "nba_stats_playbyplayv3", lambda **kw: raw)
    actions = raw["game"]["actions"]
    box = json.loads((FX / "boxscoretraditionalv3.json").read_text())["boxScoreTraditional"]
    attempts = sum(box[t]["statistics"]["fieldGoalsAttempted"] for t in ("homeTeam", "awayTeam"))
    assert nba_shot_zones(FX.name).height == attempts == sum(a["isFieldGoal"] for a in actions)
    for action in actions:
        if action["isFieldGoal"]:
            action["xLegacy"] = action["yLegacy"] = None
    assert nba_shot_zones(FX.name).height == attempts
    raw["game"]["actions"] = actions[0]
    with pytest.raises(TypeError, match="actions"):
        nba_shot_zones(FX.name)
    raw["game"].pop("actions")
    assert nba_shot_zones(FX.name).is_empty()
