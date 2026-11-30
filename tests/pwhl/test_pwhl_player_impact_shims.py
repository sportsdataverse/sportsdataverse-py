"""Offline tests for the PWHL by-reference player-impact shims."""

from __future__ import annotations

import functools
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nhl.nhl_gsax import nhl_goalie_gsax
from sportsdataverse.nhl.nhl_rapm import nhl_skater_rapm
from sportsdataverse.nhl.nhl_special_teams import nhl_special_teams_value
from sportsdataverse.nhl.nhl_unit_ratings import nhl_unit_ratings
from sportsdataverse.nhl.nhl_war import nhl_skater_war
from sportsdataverse.nhl.nhl_xg import nhl_xg
from sportsdataverse.pwhl._impact_contract import adapt_pwhl_pbp
from sportsdataverse.pwhl.pwhl_player_impact import (
    pwhl_goalie_gsax,
    pwhl_skater_rapm,
    pwhl_skater_war,
    pwhl_special_teams_value,
    pwhl_unit_ratings,
    pwhl_xg,
)

FIX = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact"
MODELS = FIX / "xg_models"


def test_pwhl_xg_is_a_league_pwhl_partial_of_nhl_xg():
    assert isinstance(pwhl_xg, functools.partial)
    assert pwhl_xg.func is nhl_xg
    assert pwhl_xg.keywords.get("league") == "pwhl"


def test_pwhl_goalie_gsax_passes_nhl_shaped_input_to_nhl_goalie_gsax():
    # NHL-shaped input skips the HockeyTech adapter and is scored with the borrowed boosters
    pbp = pl.read_parquet(FIX / "pbp_sample.parquet")
    got = pwhl_goalie_gsax(pbp, pl.DataFrame(), model_dir=MODELS)
    want = nhl_goalie_gsax(pbp, pl.DataFrame(), model_dir=MODELS, league="pwhl")
    assert got.height > 0
    assert got.sort("player_id").equals(want.sort("player_id"))


def test_pwhl_xg_runs_on_a_pwhl_shaped_synthetic_frame_via_borrowed_nhl_boosters():
    pbp = pl.read_parquet(FIX / "pbp_sample.parquet")
    out = pwhl_xg(pbp, model_dir=MODELS)
    assert out.filter(pl.col("xg").is_not_null()).height > 0


def test_pwhl_rapm_family_returns_documented_empty_frame_on_empty_shifts(capsys):
    empty_pbp, empty_shifts = pl.DataFrame(), pl.DataFrame()
    with pytest.warns(UserWarning, match=r"pwhl_skater_rapm: insufficient PWHL shift-chart coverage"):
        rapm = pwhl_skater_rapm(empty_pbp, empty_shifts)
    assert rapm.height == 0
    assert set(rapm.columns) == set(nhl_skater_rapm(pl.DataFrame(), pl.DataFrame()).columns)

    with pytest.warns(UserWarning, match=r"pwhl_unit_ratings: insufficient PWHL shift-chart coverage"):
        units = pwhl_unit_ratings(empty_pbp, empty_shifts)
    assert units.height == 0
    assert set(units.columns) == set(nhl_unit_ratings(pl.DataFrame(), pl.DataFrame()).columns)

    with pytest.warns(UserWarning, match=r"pwhl_special_teams_value: insufficient PWHL shift-chart coverage"):
        st = pwhl_special_teams_value(empty_pbp, empty_shifts)
    assert st.height == 0
    assert set(st.columns) == set(nhl_special_teams_value(pl.DataFrame(), pl.DataFrame()).columns)

    with pytest.warns(UserWarning, match=r"pwhl_skater_war: insufficient PWHL shift-chart coverage"):
        war = pwhl_skater_war(empty_pbp, empty_shifts)
    assert war.height == 0
    assert set(war.columns) == set(nhl_skater_war(pl.DataFrame(), pl.DataFrame()).columns)


def test_pwhl_rapm_family_runs_when_shifts_coverage_is_sufficient():
    pbp = pl.read_parquet(FIX / "pbp_sample.parquet")
    shifts = pl.read_parquet(FIX / "shifts_sample.parquet")
    rapm = pwhl_skater_rapm(pbp, shifts, model_dir=MODELS)
    assert rapm.height > 0


def test_hockeytech_adapter_rejects_a_raw_canvas_frame():
    pbp = pl.read_parquet(
        Path(__file__).parent.parent / "fixtures" / "pwhl_player_impact" / "play_by_play_2025_slice.parquet"
    )
    raw = pbp.with_columns(x_coord=pl.col("x_coord") * 3 + 300)  # the 0-600 HockeyTech canvas
    with pytest.raises(ValueError, match="RAW HockeyTech feed scale"):
        adapt_pwhl_pbp(raw)
