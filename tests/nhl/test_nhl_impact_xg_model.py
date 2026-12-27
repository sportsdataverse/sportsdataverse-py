"""``xg_model`` on the player-impact functions: which scorer runs, what it is measured against, and who may ask.

``xg_v2_models`` was trained by the real trainer with few trees (``test_nhl_shot_quality.py``), so these tests check the
wiring on real games, not the model's quality.
"""

from __future__ import annotations

from functools import lru_cache
from importlib import import_module
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.nhl.nhl_gsax import nhl_goalie_gsax
from sportsdataverse.nhl.nhl_player_impact_constants import LEAGUE_CONSTANTS, get_constants
from sportsdataverse.nhl.nhl_rapm import build_stints, nhl_skater_rapm
from sportsdataverse.nhl.nhl_shot_quality import nhl_shot_quality
from sportsdataverse.nhl.nhl_shot_value import nhl_shot_value
from sportsdataverse.nhl.nhl_special_teams import nhl_special_teams_value
from sportsdataverse.nhl.nhl_unit_ratings import nhl_unit_ratings
from sportsdataverse.nhl.nhl_war import nhl_skater_war
from sportsdataverse.nhl.nhl_xg import nhl_xg

FIX = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact"
V1, V2 = FIX / "xg_models", FIX / "xg_v2_models"
FUNCTIONS = [nhl_skater_rapm, nhl_special_teams_value, nhl_unit_ratings, nhl_skater_war, nhl_goalie_gsax]


@pytest.fixture(autouse=True)
def _no_downloads(monkeypatch):
    # a v2 call that scored with v1 would look for v1 boosters in the v2 folder, download them there and pass
    def refuse(url, *a, **k):
        raise AssertionError(f"tried to download {url}")

    # by module: the package exports a function of the same name
    monkeypatch.setattr(import_module("sportsdataverse.nhl.nhl_xg"), "download", refuse)


@lru_cache
def _games() -> tuple[pl.DataFrame, pl.DataFrame]:
    return pl.read_parquet(FIX / "pbp_sample.parquet"), pl.read_parquet(FIX / "shifts_sample.parquet")


@lru_cache
def _players() -> pl.DataFrame:
    return pl.read_parquet(FIX / "sample_players.parquet")


@lru_cache
def _scored_v2() -> pl.DataFrame:
    return nhl_shot_quality(_games()[0], _players(), model_dir=V2)


@pytest.mark.parametrize("fn", FUNCTIONS, ids=lambda f: f.__name__)
def test_v2_scores_with_the_v2_model(fn):
    pbp, shifts = _games()
    # with the players a unit is a real line, so all three calls get them
    own = fn(pbp, shifts, model_dir=V2, xg_model="v2", players=_players())
    given = fn(_scored_v2(), shifts, xg_scored=True, xg_model="v2", players=_players())
    assert own.height > 0
    assert_frame_equal(own, given)
    assert not own.equals(fn(pbp, shifts, model_dir=V1, xg_model="v1", players=_players()))


def _check_capture(result: pl.DataFrame, name: str, model: str) -> None:
    """Compare with the matching pre-switch scorer, independently of today's routing and rates."""
    rows = pl.read_parquet(FIX / "pre_2070" / f"{name}.parquet")
    expected = rows.filter(pl.col("model") == model).drop("model")
    keys = {"unit_ratings": ["team", "unit_ids"], "shot_value": ["game_id", "event_id"]}.get(name, ["player_id"])
    assert expected.height > 0
    if name == "skater_war":  # captured at 6.596 goals per win, before the refit of 2026-12-27
        assert_frame_equal(expected.select(war=pl.col("gar") / 6.596), expected.select("war"))
        expected = expected.with_columns(war=pl.col("gar") / get_constants("nhl").goals_per_win)
    assert_frame_equal(result.sort(keys), expected.sort(keys))


@pytest.mark.parametrize("fn", FUNCTIONS, ids=lambda f: f.__name__)
def test_v2_is_the_default_and_scored_shots_name_their_own_model(fn):
    pbp, shifts = _games()
    named = {m: fn(pbp, shifts, model_dir=d, xg_model=m, players=_players()) for m, d in (("v1", V1), ("v2", V2))}
    for model, result in named.items():
        # Only one line reaches the 20-minute default on these three games. Check all 275.
        if fn is nhl_unit_ratings:
            scored = _scored_v2() if model == "v2" else nhl_xg(pbp, model_dir=str(V1))
            result = fn(scored, shifts, min_toi=0.0, xg_scored=True, players=_players())
        _check_capture(result, fn.__name__.removeprefix("nhl_"), model)
    assert_frame_equal(fn(pbp, shifts, model_dir=V2, players=_players()), named["v2"])
    # shots that come scored are measured against the rates of the model that scored them
    assert_frame_equal(fn(_scored_v2(), shifts, xg_scored=True, players=_players()), named["v2"])
    first = nhl_xg(pbp, model_dir=str(V1))
    assert_frame_equal(fn(first, shifts, xg_scored=True, players=_players()), named["v1"])


@pytest.mark.parametrize("fn", FUNCTIONS, ids=lambda f: f.__name__)
def test_shots_scored_again_with_v1_are_read_as_v1(fn):
    # the second model's columns must not outlive its xg: x_on_goal is what names the model of scored shots
    pbp, shifts = _games()
    again = nhl_xg(_scored_v2(), model_dir=str(V1))
    assert_frame_equal(again, nhl_xg(pbp, model_dir=str(V1)))
    assert_frame_equal(
        fn(again, shifts, xg_scored=True, players=_players()),
        fn(pbp, shifts, model_dir=V1, xg_model="v1", players=_players()),
    )


def test_plays_without_a_shot_to_score_lose_the_v2_columns_too():
    faceoffs = _scored_v2().filter(pl.col("event_type") == "FACEOFF")
    for plays in (faceoffs, faceoffs.clear()):
        again = nhl_xg(plays, model_dir=str(V1))
        assert again.height == plays.height and again["xg"].is_null().all()
        assert not [c for c in again.columns if c.startswith("x_") and c not in _games()[0].columns]


def test_shot_value_scores_with_v2_unless_told_otherwise():
    pbp, _ = _games()
    shots = nhl_shot_value(pbp, model_dir=V2, players=_players())
    assert_frame_equal(shots, nhl_shot_value(_scored_v2(), xg_scored=True))
    assert shots["x_rebound"].drop_nulls().len() > 0
    first = nhl_shot_value(pbp, model_dir=V1, xg_model="v1")
    assert_frame_equal(first, nhl_shot_value(nhl_xg(pbp, model_dir=str(V1)), xg_scored=True))
    assert first["x_rebound"].is_null().all()
    _check_capture(first, "shot_value", "v1")
    _check_capture(shots, "shot_value", "v2")


@pytest.mark.parametrize("fn", FUNCTIONS, ids=lambda f: f.__name__)
@pytest.mark.parametrize(("league", "model"), [("pwhl", "v2"), ("nhl", "v3")])
def test_a_model_the_league_lacks_is_an_error(fn, league, model):
    pbp, shifts = _games()
    with pytest.raises(ValueError, match="shot model"):
        fn(pbp, shifts, league=league, xg_model=model, xg_scored=True)
    with pytest.raises(ValueError, match="shot model"):  # an empty season does not hide the mistake
        fn(pbp.clear(), shifts.clear(), league=league, xg_model=model, xg_scored=True)


def test_v2_changes_only_the_rates_on_the_xg_scale():
    v1, v2 = get_constants("nhl", "v1"), get_constants("nhl", "v2")
    moved = {k for k in vars(v1) if getattr(v1, k) != getattr(v2, k)}
    assert v1 is LEAGUE_CONSTANTS["nhl"]
    assert get_constants("nhl") is v2 and get_constants("pwhl") is get_constants("pwhl", "v1")
    assert moved == {
        "replacement_ev_off",
        "replacement_ev_def",
        "league_xg_rate_ev",
        "league_xg_rate_pp",
        "league_xg_rate_pk",
    }
    # tools/fit_nhl_replacement_level.py --xg-model v2: the pool's own level, off -0.0446 and def -0.0160
    assert v2.replacement_rapm() == pytest.approx((-0.0446, -0.0160), abs=0.002)


def test_special_teams_v2_is_measured_against_the_v2_rate():
    # the same scored shots: a power play's value moves by the difference of the two league rates, shared by its skaters
    pbp, shifts = _games()
    st = {
        m: nhl_special_teams_value(_scored_v2(), shifts, xg_scored=True, xg_model=m).sort("player_id")
        for m in ("v1", "v2")
    }
    gap = get_constants("nhl", "v2").league_xg_rate_pp - get_constants("nhl", "v1").league_xg_rate_pp
    assert gap == pytest.approx(0.02)
    lost = st["v1"]["pp_value"].sum() - st["v2"]["pp_value"].sum()
    assert lost > 0
    # 36 power-play seconds of 2024020003 have no penalty killers on the shift chart, so nobody is credited with them
    gained = st["v2"]["pk_value"].sum() - st["v1"]["pk_value"].sum()
    assert gained == pytest.approx(lost - 36 * gap / 3600, rel=1e-6)


def test_war_v2_is_measured_against_the_v2_rates():
    # the same stints: even strength moves by the difference of the two replacement levels, special teams by the rates
    pbp, shifts = _games()
    stints = build_stints(shifts, _scored_v2())
    war = nhl_skater_war(pbp, shifts, xg_model="v1", _stints=stints).join(
        nhl_skater_war(pbp, shifts, xg_model="v2", _stints=stints), on="player_id", suffix="_v2", validate="1:1"
    )
    ev = nhl_skater_rapm(pbp, shifts, strength_states=["5v5"], _stints=stints).select("player_id", "toi_minutes")
    st = nhl_special_teams_value(pbp, shifts, xg_model="v2", _stints=stints).select("player_id", "pp_value", "pk_value")
    both = war.join(ev, on="player_id", how="left").join(st, on="player_id", how="left").fill_null(0.0)
    assert both["toi_minutes"].sum() > 0 and both["pp_value"].abs().sum() > 0
    v1, v2 = get_constants("nhl", "v1").replacement_rapm(), get_constants("nhl", "v2").replacement_rapm()
    for col, old, new in zip(("ev_off", "ev_def"), v1, v2, strict=True):
        assert abs(old - new) > 1e-3
        moved = both[f"{col}_v2"] - both[col]
        assert moved.to_list() == pytest.approx((both["toi_minutes"] / 60 * (old - new)).to_list(), abs=1e-9)
    assert both["pp_v2"].to_list() == pytest.approx(both["pp_value"].to_list(), abs=1e-12)
    assert both["pk_v2"].to_list() == pytest.approx(both["pk_value"].to_list(), abs=1e-12)


def test_war_scores_and_builds_stints_once(monkeypatch):
    import sportsdataverse.nhl.nhl_war as war_mod

    pbp, shifts = _games()
    calls = {"score": 0, "stints": 0}

    def _count(name, fn):
        def run(*a, **k):
            calls[name] += 1
            return fn(*a, **k)

        return run

    monkeypatch.setattr(war_mod, "score_shots", _count("score", war_mod.score_shots))
    monkeypatch.setattr(war_mod, "build_stints", _count("stints", build_stints))
    war = nhl_skater_war(pbp, shifts, model_dir=V1, xg_model="v1")
    assert calls == {"score": 1, "stints": 1}
    stints = build_stints(shifts, _scored_v2())
    assert_frame_equal(
        nhl_skater_war(pbp, shifts, xg_model="v2", _stints=stints),
        nhl_skater_war(pbp, shifts, model_dir=V2, xg_model="v2", players=_players()),
    )
    assert war.height > 0


def test_unit_ratings_keep_team_names_when_the_stints_are_given():
    pbp, shifts = _games()
    scored = _scored_v2()
    stints = build_stints(shifts, scored)
    rapm = nhl_skater_rapm(pl.DataFrame(), pl.DataFrame(), strength_states=["5v5"], _stints=stints)
    given = nhl_unit_ratings(scored, shifts, min_toi=0.0, _stints=stints, _rapm=rapm)
    assert_frame_equal(given, nhl_unit_ratings(scored, shifts, min_toi=0.0, xg_scored=True))
    assert not {"home", "away"} & set(given["team"].to_list())
