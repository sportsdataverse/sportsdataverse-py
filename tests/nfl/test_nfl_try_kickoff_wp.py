"""Regulation try and kickoff WP: the port of nflfastR's PAT and kickoff fixes (``add_wp_variables``).

nflfastR scores ``wp`` / ``vegas_wp`` with its WP models and then overwrites regulation tries (the value of the
other team's first snap after the try, weighted by the make probability) and kickoffs (the receiving team's first
snap at the season's typical start), ``helper_add_ep_wp.R`` master ``fd2334e9``. sdv-py ports both in
``ep_wp._apply_try_kickoff_wp_overlay``.

What is pinned
--------------
* With nflfastR's own naive WP booster (``wp_fastrmodels.ubj``, exported by ``export_wp_fastrmodels.R``) in place
  of sdv-py's ``wp_naive.ubj``, ``enrich_nfl_pbp`` reproduces live nflverse ``wp`` and ``wpa`` on **every** row of
  eleven whole 2023-2025 games (``try_kickoff_games.parquet``) to 1e-6: tries, tries known only from their
  formation, defensive two point returns, kickoffs, kickoffs re-kicked after a no-play penalty, notes nflfastR scores
  as kickoffs (its ``lead_ko``), onside kicks and free kicks after a safety. The booster swap holds the model fixed,
  so what is compared is the ported method. ``vegas_wp`` is not pinned: nflfastR 7.0 values
  it with a different spread model (``wp_vegas_predict()``) that sdv-py does not port.
* Each piece is needed: without the overlay, without nflfastR's ``lead_ko`` rows, or without keeping the
  formation-only tries' own value, the gate fails.
* With sdv-py's own boosters the try and kickoff rows move toward live nflverse (the fit difference remains).
* Overtime rows (the overtime model's) and every other regulation row keep their values; spring football is
  untouched.
"""

from __future__ import annotations

import tempfile
import warnings
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nfl import _ot_wp, ep_wp
from sportsdataverse.nfl.ep_wp import calculate_win_probability, enrich_nfl_pbp

_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nfl_ep_wp"
_GAMES = _FIXTURES / "try_kickoff_games.parquet"
_OT_GAMES = _FIXTURES / "overtime_games.parquet"
_BOOSTER = _FIXTURES / "wp_fastrmodels.ubj"
_TOL = 1e-6
_DROP = ("ep", "epa", "wp", "vegas_wp", "wpa", "vegas_wpa", "home_wp", "away_wp", "def_wp", "air_wpa", "yac_wpa")
_LIVE = ("wp", "vegas_wp", "wpa")


def _read(path: Path) -> pl.DataFrame:
    if not path.exists():  # pragma: no cover - fixtures ship with the repo
        pytest.skip(f"missing fixture {path}")
    return pl.read_parquet(path)


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    return _read(_GAMES)


def _enrich(frame: pl.DataFrame) -> pl.DataFrame:
    base = frame.drop([c for c in _DROP if c in frame.columns])
    with tempfile.TemporaryDirectory() as td, warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return enrich_nfl_pbp(base, method="lead_diff", add_fourth_down=False, models_dir=td)


def _with_live(out: pl.DataFrame, games: pl.DataFrame) -> pl.DataFrame:
    live = games.select("game_id", "play_id", *[pl.col(c).alias(f"nv_{c}") for c in _LIVE])
    joined = out.join(live, on=["game_id", "play_id"], how="inner", maintain_order="left")
    assert joined.height == games.height
    return joined


@pytest.fixture
def nflfastr_booster(monkeypatch):
    """sdv-py's naive WP booster swapped for nflfastR's ``fastrmodels::wp_model``."""
    from xgboost import Booster

    if not _BOOSTER.exists():  # pragma: no cover - fixtures ship with the repo
        pytest.skip(f"missing fixture {_BOOSTER}")
    booster = Booster()
    booster.load_model(str(_BOOSTER))
    load = ep_wp._load_model
    monkeypatch.setattr(
        ep_wp,
        "_load_model",
        lambda name, models_dir=None: booster if name == "wp_naive.ubj" else load(name, models_dir),
    )


def _kinds(frame: pl.DataFrame) -> pl.DataFrame:
    """The row kinds of the fixture: regulation kickoffs (``lead_ko`` rows included), one and two point tries."""
    ko, pat, two = _ot_wp._try_kinds(frame)
    lead = frame.select(ep_wp._lead_kickoff_expr(frame)).to_series().to_numpy()
    reg = (frame["qtr"] <= 4).to_numpy()
    return pl.DataFrame({"ko": (ko | lead) & reg, "pat": pat & reg, "two": two & reg, "lead_ko": lead & reg})


def _diff(joined: pl.DataFrame, col: str, mask: np.ndarray | None = None) -> np.ndarray:
    got = joined[col].cast(pl.Float64).to_numpy().astype(np.float64)
    exp = joined[f"nv_{col}"].cast(pl.Float64).to_numpy().astype(np.float64)
    if mask is not None:
        got, exp = got[mask], exp[mask]
    assert (np.isnan(got) == np.isnan(exp)).all(), col
    both = ~np.isnan(got)
    return np.abs(got[both] - exp[both])


# ---------------------------------------------------------------------------
# parity with live nflverse, model held fixed
# ---------------------------------------------------------------------------


def test_fixture_covers_every_row_kind(games):
    kinds = _kinds(games)
    assert games["game_id"].n_unique() == 11 and sorted(games["season"].unique().to_list()) == [2023, 2024, 2025]
    assert kinds["pat"].sum() >= 40 and kinds["two"].sum() >= 9 and kinds["ko"].sum() >= 80
    formation = games["desc"].str.contains(r"^\((Pass|Kick) formation\)") & games["down"].is_null()
    assert int(formation.fill_null(False).sum()) >= 4
    assert int((games["defensive_two_point_attempt"] == 1).sum()) >= 3
    rekick = (games["play_type"] == "kickoff") & (games["kickoff_attempt"] == 0)
    assert int(rekick.fill_null(False).sum()) >= 2
    # nflfastR's lead_ko notes: the 2024_19_WAS_TB skycam-wire replay and the 2025_01_CAR_JAX delay note
    notes = games.filter(pl.Series(_kinds(games)["lead_ko"]) & pl.col("play_type").is_null())
    assert sorted(notes["game_id"].to_list()) == ["2024_19_WAS_TB", "2025_01_CAR_JAX"]
    assert (games["qtr"] <= 4).all()


@pytest.mark.usefixtures("nflfastr_booster")
def test_enrich_matches_nflverse_wp_and_wpa_on_every_row(games):
    joined = _with_live(_enrich(games), games)
    for col in ("wp", "wpa"):
        assert _diff(joined, col).max() < _TOL, col


@pytest.mark.usefixtures("nflfastr_booster")
@pytest.mark.parametrize(
    "stub",
    [
        pytest.param(("_apply_try_kickoff_wp_overlay", lambda df, **_: df), id="no-overlay"),
        pytest.param(("_lead_kickoff_expr", lambda df: pl.lit(False)), id="no-lead-ko"),
        pytest.param(
            ("_wp_valued_expr", lambda df: ep_wp._is_real_play_expr(df).fill_null(False)), id="no-formation-tries"
        ),
    ],
)
def test_each_piece_is_needed(games, monkeypatch, stub):
    name, fn = stub
    monkeypatch.setattr(ep_wp, name, fn)
    joined = _with_live(_enrich(games), games)
    assert max(_diff(joined, "wp").max(), _diff(joined, "wpa").max()) > 1e-3


# ---------------------------------------------------------------------------
# sdv-py's own boosters
# ---------------------------------------------------------------------------


def test_own_boosters_move_tries_and_kickoffs_toward_nflverse(games, monkeypatch):
    kinds = _kinds(games)
    rows = (kinds["ko"] | kinds["pat"] | kinds["two"]).to_numpy()
    after = _with_live(_enrich(games), games)
    monkeypatch.setattr(ep_wp, "_apply_try_kickoff_wp_overlay", lambda df, **_: df)
    before = _with_live(_enrich(games), games)
    for col in ("wp", "vegas_wp"):
        mae_after, mae_before = _diff(after, col, rows).mean(), _diff(before, col, rows).mean()
        assert mae_after < 0.7 * mae_before, (col, mae_after, mae_before)


# ---------------------------------------------------------------------------
# scope: only regulation tries and kickoffs change
# ---------------------------------------------------------------------------


def test_overlay_changes_only_regulation_tries_and_kickoffs(games):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        scored = calculate_win_probability(games.drop([c for c in _DROP if c in games.columns]), overtime=False)
    out = ep_wp._apply_try_kickoff_wp_overlay(scored)
    kinds = _kinds(scored)
    rows = (kinds["ko"] | kinds["pat"] | kinds["two"]).to_numpy()
    for col in ("wp", "vegas_wp"):
        before, after = scored[col].to_numpy(), out[col].to_numpy()
        assert np.array_equal(before[~rows], after[~rows], equal_nan=True), col
        assert (before[rows] != after[rows]).mean() > 0.95, col
    assert out.columns == scored.columns and out.height == scored.height


def test_overtime_rows_are_untouched():
    """Overtime tries and kickoffs belong to the overtime model: every ``qtr > 4`` value is unchanged."""
    games = _read(_OT_GAMES)
    with_overlay = _enrich(games)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(ep_wp, "_apply_try_kickoff_wp_overlay", lambda df, **_: df)
        without = _enrich(games)
    ot = (with_overlay["qtr"] > 4).to_numpy()
    assert ot.sum() >= 90
    for col in ("wp", "vegas_wp", "wpa", "vegas_wpa", "home_wp", "air_wpa", "yac_wpa"):
        a, b = with_overlay[col].to_numpy()[ot], without[col].to_numpy()[ot]
        assert np.array_equal(a, b, equal_nan=True), col
    assert not np.array_equal(with_overlay["wp"].to_numpy()[~ot], without["wp"].to_numpy()[~ot], equal_nan=True)


def test_the_overlay_leaves_overtime_kickoffs_and_tries_alone():
    """Before the overtime model runs, the overlay itself changes no ``qtr > 4`` row (its kickoffs and tries included)."""
    games = _read(_OT_GAMES)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        scored = calculate_win_probability(games.drop([c for c in _DROP if c in games.columns]), overtime=False)
    out = ep_wp._apply_try_kickoff_wp_overlay(scored)
    ot = (scored["qtr"] > 4).to_numpy()
    ko, pat, two = _ot_wp._try_kinds(scored)
    assert ((ko | pat | two) & ot).sum() >= 5  # the overtime kickoffs and tries are there to leave alone
    for col in ("wp", "vegas_wp"):
        assert np.array_equal(scored[col].to_numpy()[ot], out[col].to_numpy()[ot], equal_nan=True), col


def test_spring_football_is_untouched(games):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        scored = calculate_win_probability(games.drop([c for c in _DROP if c in games.columns]), overtime=False)
    assert ep_wp._apply_try_kickoff_wp_overlay(scored, league="xfl").equals(scored)


def test_missing_column_warns_and_keeps_model_values(games):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        scored = calculate_win_probability(games.drop([c for c in _DROP if c in games.columns]), overtime=False)
    frame = scored.drop("away_team")
    with pytest.warns(RuntimeWarning, match="away_team"):
        out = ep_wp._apply_try_kickoff_wp_overlay(frame)
    assert out.equals(frame)


def test_scenario_flips_the_teams(games):
    """``pat_data``: the other team has the ball, 1st and 10 at the kickoff start, the score seen from its side."""
    rows = (
        games.filter(pl.col("extra_point_result").is_not_null())
        .head(4)
        .with_columns(home=(pl.col("posteam") == pl.col("home_team")).cast(pl.Int32), receive_2h_ko=pl.lit(0.0))
    )
    two = ep_wp._try_scenario(rows, 2.0)
    assert (two["posteam"] != rows["posteam"]).all()
    assert (two["home"] == 1 - rows["home"]).all()
    assert (two["score_differential"] == -rows["score_differential"].cast(pl.Float64) - 2).all()
    assert (two["posteam_timeouts_remaining"] == rows["defteam_timeouts_remaining"]).all()
    assert (two["down"] == 1).all() and (two["ydstogo"] == 10).all()
    assert (
        two["yardline_100"].to_numpy() == _ot_wp._wp_kickoff_start(rows["season"].cast(pl.Float64).to_numpy())
    ).all()
