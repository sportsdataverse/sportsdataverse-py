"""Tests for :mod:`sportsdataverse.nhl.nhl_player_props` (Phase 4)."""

from __future__ import annotations

import importlib

import numpy as np
import polars as pl
from polars.testing import assert_frame_equal

from sportsdataverse.nhl.nhl_player_props import _eb_shrink, _p_over, nhl_player_props

# The module sportsdataverse.nhl.nhl_player_props exports a same-named public
# function (nhl_player_props); once sportsdataverse.nhl's __init__ imports
# that function, the dotted attribute sportsdataverse.nhl.nhl_player_props
# resolves to the FUNCTION, not the module -- so monkeypatch.setattr with a
# string path silently patches the wrong object. Resolve the actual module
# via importlib and patch its attributes directly instead.
_props_mod = importlib.import_module("sportsdataverse.nhl.nhl_player_props")


def test_shrinkage_from_debut_to_full_seasons():
    from pathlib import Path

    seasons = Path(__file__).parents[1] / "fixtures/nhl_player_projection/skater_seasons_2010_2027.parquet"
    box = pl.read_parquet(seasons)
    const = _props_mod.get_constants("nhl")
    for position in ("F", "D"):
        group = box.filter(pl.col("position_group") == position)
        games = group["gp"].to_numpy().astype(float)
        assert games.min() == 1 and games.max() >= 82
        for stat, totals in [("shots", group["shots_on_goal"]), ("points", group["goals"] + group["assists"])]:
            prior = const.pos_priors[stat][position]
            kappa = const.prop_kappa[stat]
            rates = totals.to_numpy() / games
            expected = (totals.to_numpy() + kappa * prior) / (games + kappa)
            result = _eb_shrink(games, rates, prior, kappa)
            assert result.dtype == np.float64
            np.testing.assert_allclose(result, expected, atol=1e-14, rtol=0)
            np.testing.assert_allclose(_eb_shrink(np.zeros_like(games), rates, prior, kappa), prior, atol=1e-14, rtol=0)


def test_eb_shrink_matches_formula():
    n = np.array([1.0, 10.0, 100.0])
    rate = np.array([5.0, 2.0, 2.5])
    prior = 2.2
    kappa = 6.0
    expected = (n * rate + kappa * prior) / (n + kappa)
    out = _eb_shrink(n, rate, prior, kappa)
    assert np.allclose(out, expected)


def test_eb_shrink_low_n_pulls_toward_prior():
    out = _eb_shrink(np.array([1.0]), np.array([10.0]), prior=2.0, kappa=6.0)
    high_n = _eb_shrink(np.array([100.0]), np.array([10.0]), prior=2.0, kappa=6.0)
    assert abs(out[0] - 2.0) < abs(high_n[0] - 2.0)


def test_p_over_is_poisson_survival_not_gaussian():
    # X ~ Poisson(mean); p_over(line) = P(X > line). Unlike a Gaussian
    # Phi((line-mean)/sd), this is NOT ~0.5 when line == mean (count data is
    # discrete and right-skewed) -- verified against scipy.stats.poisson directly.
    from scipy.stats import poisson

    mean = 3.0
    line = 3.0
    expected = 1.0 - poisson.cdf(3, mean)
    assert abs(_p_over(mean=mean, line=line) - expected) < 1e-9
    assert expected < 0.5  # Poisson(3) has real mass exactly at 3


def test_p_over_monotonic_in_line():
    p_low_line = _p_over(mean=3.0, line=1.0)
    p_high_line = _p_over(mean=3.0, line=5.0)
    assert p_low_line > 0.5 > p_high_line


def _mini_boxscores():
    # TOR hosts BOS on 2024-10-10 (game 1), then hosts NYR on 2024-10-12 (game 2).
    # Star Forward (TOR, C) plays both; a low-sample Rookie D also plays both.
    # Opponent goalies/teams "BOS"/"NYR" are present only as placeholders so
    # the opponent self-join has a row to match against.
    return pl.DataFrame(
        {
            "season": [2024] * 6,
            "game_id": [1, 1, 2, 2, 1, 2],
            "game_date": ["2024-10-10", "2024-10-10", "2024-10-12", "2024-10-12", "2024-10-10", "2024-10-12"],
            "player_id": [100, 900, 100, 900, 200, 200],
            "player_name": [
                "Star Forward",
                "Opp Placeholder",
                "Star Forward",
                "Opp Placeholder2",
                "Rookie D",
                "Rookie D",
            ],
            "team_abbrev": ["TOR", "BOS", "TOR", "NYR", "TOR", "TOR"],
            "position": ["C", "C", "C", "C", "D", "D"],
            "shots_on_goal": [4, 2, 6, 3, 1, 2],
            "goals": [1, 0, 2, 1, 0, 0],
            "assists": [1, 0, 0, 0, 1, 0],
            "points": [2, 0, 2, 1, 1, 0],
        }
    )


def _mini_ratings(seasons, **kwargs):
    return pl.DataFrame(
        {
            "season": [2024, 2024, 2024],
            "team": ["TOR", "BOS", "NYR"],
            "adj_xgf": [2.6, 2.5, 2.4],
            "adj_xga": [2.4, 1.8, 2.6],  # BOS is a below-average-xga (tougher) defense
        }
    )


def test_eb_shrinkage_and_matchup(monkeypatch):
    monkeypatch.setattr(_props_mod, "load_nhl_skater_boxscores", lambda seasons: _mini_boxscores())
    monkeypatch.setattr(_props_mod, "nhl_team_ratings", _mini_ratings)
    out = nhl_player_props(2024, stats=("shots",))
    assert out.height > 0
    assert out.schema["player_id"] == out.schema["game_id"] == pl.Int64
    assert out.schema["team"] == pl.Utf8

    # Rookie D's game-2 projection (as-of only game 1's single shot) should be
    # shrunk much closer to the position prior than the raw 1-game rate (2.0).
    rookie_g2 = out.filter((pl.col("player_id") == 200) & (pl.col("game_id") == 2) & (pl.col("stat") == "shots"))
    assert rookie_g2.height == 1
    assert rookie_g2["proj_mean"][0] != 1.0  # not the naive single-game rate


def test_first_game_has_no_prior_history_but_still_projects(monkeypatch):
    monkeypatch.setattr(_props_mod, "load_nhl_skater_boxscores", lambda seasons: _mini_boxscores())
    monkeypatch.setattr(_props_mod, "nhl_team_ratings", _mini_ratings)
    out = nhl_player_props(2024, stats=("shots",))
    star_g1 = out.filter((pl.col("player_id") == 100) & (pl.col("game_id") == 1) & (pl.col("stat") == "shots"))
    assert star_g1.height == 1
    assert star_g1["proj_mean"][0] > 0


def test_empty_seasons_returns_documented_schema(monkeypatch):
    monkeypatch.setattr(_props_mod, "load_nhl_skater_boxscores", lambda seasons: pl.DataFrame())
    out = nhl_player_props(2099)
    assert out.height == 0
    assert out.columns == [
        "season",
        "game_id",
        "player_id",
        "team",
        "opp_team",
        "stat",
        "proj_mean",
        "proj_sd",
        "p_over",
        "line",
    ]


def test_props_join_the_nhl_parser_frames_on_player_id(monkeypatch):
    """R986-3: props ``player_id`` was a Utf8 pin, so it could not join a ``parse_nhl_web_*`` frame (Int64). Built from
    the real 2024 SCF game-7 boxscore capture; the join key dtypes agree and every skater matches."""
    from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_boxscore
    from tests.conftest import load_fixture

    raw = load_fixture("nhl_api_web", "boxscore_2024_scf_g7")
    box = parse_nhl_web_boxscore(raw).filter(pl.col("position") != "G")
    abbrev = {"home": raw["homeTeam"]["abbrev"], "away": raw["awayTeam"]["abbrev"]}
    skaters = box.select(
        pl.lit(int(str(raw["season"])[4:])).alias("season"),
        pl.lit(raw["id"]).alias("game_id"),
        pl.lit(raw["gameDate"]).alias("game_date"),
        "player_id",
        pl.col("home_away").replace_strict(abbrev).alias("team_abbrev"),
        "position",
        pl.col("sog").alias("shots_on_goal"),
        "points",
    )
    ratings = pl.DataFrame(
        {"season": [2024] * 2, "team": list(abbrev.values()), "adj_xgf": [2.6, 2.5], "adj_xga": [2.4, 2.5]}
    )
    monkeypatch.setattr(_props_mod, "load_nhl_skater_boxscores", lambda seasons: skaters)
    monkeypatch.setattr(_props_mod, "nhl_team_ratings", lambda seasons, **kw: ratings)
    props = nhl_player_props(2024, stats=("shots",))
    assert props.schema["player_id"] == box.schema["player_id"] == pl.Int64
    assert props.schema["game_id"] == pl.Int64
    joined = props.join(box.select("player_id", "sog"), on="player_id", how="inner")
    assert joined.height == props.height == box.height


def test_each_game_reads_its_own_seasons_ratings(monkeypatch):
    """The PWHL's ratings hold a row per team and season: the last season asked for used to win for every game."""
    monkeypatch.setattr(_props_mod, "load_nhl_skater_boxscores", lambda seasons: _mini_boxscores())
    now = _mini_ratings(2024)
    other = now.with_columns(season=pl.lit(2025, dtype=pl.Int64), adj_xga=pl.col("adj_xga").reverse() + 1)
    monkeypatch.setattr(_props_mod, "nhl_team_ratings", lambda seasons, **kw: now)
    want = nhl_player_props(2024, stats=("shots",))
    monkeypatch.setattr(_props_mod, "nhl_team_ratings", lambda seasons, **kw: pl.concat([now, other]))
    assert_frame_equal(nhl_player_props([2024, 2025], stats=("shots",)), want)
    # the NHL's boxes write the season with both years, its ratings with the ending one
    both_years = _mini_boxscores().with_columns(season=pl.lit(20232024, dtype=pl.Int64))
    monkeypatch.setattr(_props_mod, "load_nhl_skater_boxscores", lambda seasons: both_years)
    got = nhl_player_props([2024, 2025], stats=("shots",))
    assert got["season"].unique().to_list() == [20232024]
    assert_frame_equal(got.drop("season"), want.drop("season"))
