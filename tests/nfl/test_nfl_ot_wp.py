"""Overtime WP: the port of nflfastR's overtime model (``R/helper_add_ot_wp.R``, nflverse/nflfastR #644).

nflfastR does not score overtime with its WP boosters. Since #644 it values every overtime state with a
rule-aware model: an xgboost drive-outcome model and a drive-duration model feed a dynamic program over
(possession phase, score, spread, clock), solved per rule key ``rule|period length|kickoff regime``
(sudden death, modified sudden death, both teams possess; 15- or 10-minute periods; five kickoff-spot
regimes). sdv-py ships the two boosters and the solved tables (``models/ot_wp_*``, exported by
``tools/models/nfl_ot_wp/``) and ports the per-play valuation (``sportsdataverse/nfl/_ot_wp.py``).

What is pinned
--------------
* the rule key and season type of a game, as nflfastR's own tests expect them;
* ``wp`` / ``vegas_wp`` / ``air_wpa`` / ``yac_wpa`` on 28 real overtimes from 2010 to 2025
  (``overtime_wp_rows.parquet``, live nflverse values, every rule key), to 1e-6, and the same through
  ``enrich_nfl_pbp`` on five whole games (``overtime_games.parquet``), and through
  ``calculate_win_probability`` on every overtime snap;
* nflfastR's own values of 12 constructed states (``overtime_states_oracle.csv``) for the branches
  no live play reaches;
* a no-op overlay fails the parity gate;
* regulation rows are untouched, row order is kept, and a frame without a model input or outside
  the NFL gets null overtime WP rather than a wrong number.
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
_LIVE = _FIXTURES / "overtime_wp_rows.parquet"
_GAMES = _FIXTURES / "overtime_games.parquet"
_STATES = _FIXTURES / "overtime_states_oracle.csv"
_CALC = _FIXTURES / "overtime_calculator_oracle.csv"
_TOL = 1e-6


def _read(path: Path) -> pl.DataFrame:
    if not path.exists():  # pragma: no cover - fixtures ship with the repo
        pytest.skip(f"missing fixture {path}")
    return pl.read_parquet(path)


@pytest.fixture(scope="module")
def live() -> pl.DataFrame:
    return _read(_LIVE)


def _max_diff(got: np.ndarray, exp: np.ndarray) -> float:
    both = ~np.isnan(got) & ~np.isnan(exp)
    return float(np.abs(got[both] - exp[both]).max())


def _f64(s: pl.Series) -> np.ndarray:
    return s.cast(pl.Float64).to_numpy().astype(np.float64)


# ---------------------------------------------------------------------------
# rule keys (nflfastR tests/testthat/test-helper_add_ot_wp.R)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("season", "post", "key"),
    [
        (2011, False, "SD|900"),
        (2012, False, "MSD|900"),
        (2017, False, "MSD|600"),
        (2024, False, "MSD|600"),
        (2025, False, "BOTH|600"),
        (2009, True, "SD|900"),
        (2010, True, "MSD|900"),
        (2021, True, "MSD|900"),
        (2022, True, "BOTH|900"),
    ],
)
def test_rule_key_follows_the_rule_changes(season, post, key):
    got = _ot_wp._ot_rule_key(np.array([float(season)]), np.array([post]))[0]
    assert got.rsplit("|", 1)[0] == key


@pytest.mark.parametrize(
    ("season", "kick"), [(2010, 1), (2011, 2), (2015, 2), (2016, 3), (2023, 3), (2024, 4), (2025, 5), (2030, 5)]
)
def test_kickoff_regime_of_the_rule_key(season, kick):
    assert _ot_wp._ot_rule_key(np.array([float(season)]), np.array([False]))[0].endswith(f"|{kick}")


def test_every_rule_key_has_a_solved_table():
    seasons = np.arange(1999.0, 2031.0)
    keys = {k for post in (False, True) for k in _ot_wp._ot_rule_key(seasons, np.full(seasons.size, post))}
    assert keys <= set(_ot_wp._tables().dp)
    assert _ot_wp._ot_rule_key(np.array([np.nan]), np.array([False]))[0] is None


@pytest.mark.parametrize(
    ("game_id", "season", "kind"),
    [("2019_17_GB_CHI", 2019, "REG"), ("2019_18_GB_CHI", 2019, "POST"), ("2021_18_GB_CHI", 2021, "REG"),
     ("2021_19_GB_CHI", 2021, "POST")],
)  # fmt: skip
def test_season_type_from_the_game_id(game_id, season, kind):
    assert _ot_wp._ot_season_type(pl.Series([game_id]), np.array([float(season)]))[0] == kind


def test_tempo_never_makes_finishing_a_possession_harder_with_more_time():
    secs = np.arange(1.0, 901.0)
    tempo = _ot_wp._ot_tempo(secs)
    assert (np.diff(tempo / secs) <= 1e-12).all()  # tempo per second left never rises
    assert _ot_wp._ot_tempo(np.array([600.0]))[0] == 1.0
    assert tempo.min() >= 0.17


# ---------------------------------------------------------------------------
# parity with live nflverse (nflfastR #644)
# ---------------------------------------------------------------------------


def test_fixture_covers_every_rule(live):
    season = _f64(live["season"])
    post = (live["season_type"] == "POST").to_numpy()
    keys = {k.rsplit("|", 1)[0] for k in _ot_wp._ot_rule_key(season, post)}
    assert keys == {"SD|900", "MSD|900", "MSD|600", "BOTH|600", "BOTH|900"}
    assert live["game_id"].n_unique() == 28
    assert live.filter(pl.col("two_point_attempt") == 1).height >= 3


def test_overtime_wp_matches_nflverse(live):
    wp, vegas = _ot_wp.ot_win_probability(live)
    valued = ~np.isnan(wp)
    assert valued.sum() >= 470
    assert (np.isnan(vegas) == ~valued).all()
    for got, col in ((wp, "wp"), (vegas, "vegas_wp")):
        exp = _f64(live[col])
        assert not np.isnan(exp[valued]).any(), col
        assert _max_diff(got, exp) < _TOL, col
    # the spread moves vegas_wp off wp, as nflverse publishes it
    assert np.abs(wp[valued] - vegas[valued]).max() > 0.01
    # unvalued rows are the no-down markers between plays (timeouts, period ends); enrich fills them
    skipped = live.filter(pl.Series(~valued))
    assert skipped.height > 0 and skipped["down"].null_count() == skipped.height
    assert set(skipped["play_type"].drop_nulls().to_list()) <= {"no_play"}


def test_answering_two_point_try_wins_if_made(live):
    """2025 both-possess: down one after its touchdown, the answering team's two-point try wins if made."""
    wp, vegas = _ot_wp.ot_win_probability(live)
    tries = (live["two_point_attempt"] == 1).fill_null(False).to_numpy()
    assert tries.sum() == 3
    assert (live.filter(pl.Series(tries))["score_differential"] == -1).all()
    np.testing.assert_allclose(wp[tries], _ot_wp.TWO_POINT_PROB_FROM_2, atol=1e-12)
    np.testing.assert_allclose(vegas[tries], _f64(live.filter(pl.Series(tries))["vegas_wp"]), atol=_TOL)


def test_possession_number_reads_drive_not_fixed_drive(live):
    """nflfastR adds wp before fixed_drive exists, so its possession number reads ``drive``; on 2015_06_DEN_CLE
    the two columns differ on valued overtime rows, and only ``drive`` reproduces nflverse."""
    game = live.filter(pl.col("game_id") == "2015_06_DEN_CLE")
    assert (game["drive"] != game["fixed_drive"]).any()
    exp = _f64(game["wp"])
    assert _max_diff(_ot_wp.ot_win_probability(game)[0], exp) < _TOL
    swapped = game.with_columns(drive=pl.col("fixed_drive"))
    assert _max_diff(_ot_wp.ot_win_probability(swapped)[0], exp) > 0.01
    # without drive, fixed_drive is the fallback
    assert not np.isnan(_ot_wp.ot_win_probability(game.drop("drive"))[0]).all()


def test_constructed_states_match_nflfastr():
    """12 states for the branches no live play in the fixture reaches (a touchdown that leaves the team down
    one, a tying kick on the second possession, must-score, the kick options, the postseason clock, the
    spread clamp, a kickoff), against nflfastR's own ot_wp_states() (record_overtime_states_oracle.R)."""
    if not _STATES.exists():  # pragma: no cover - fixtures ship with the repo
        pytest.skip(f"missing fixture {_STATES}")
    states = pl.read_csv(_STATES, null_values="NA")
    st = {
        "season": _f64(states["season"]),
        "post": (states["season_type"] == "POST").to_numpy(),
        "kind": np.array(states["kind"].to_list(), dtype=object),
        **{c: _f64(states[c]) for c in ("yardline_100", "down", "ydstogo", "secs", "d", "spread", "phase")},
        "p_make": _f64(states["p_make"]),
        "p_fg": _f64(states["p_fg"]),
    }
    assert states.height == 12
    np.testing.assert_allclose(_ot_wp._ot_wp_states(st, use_spread=False), _f64(states["r_wp"]), atol=1e-12)
    np.testing.assert_allclose(_ot_wp._ot_wp_states(st, use_spread=True), _f64(states["r_vegas_wp"]), atol=1e-12)


def _calc_oracle() -> pl.DataFrame:
    if not _CALC.exists():  # pragma: no cover - fixtures ship with the repo
        pytest.skip(f"missing fixture {_CALC}")
    return pl.read_csv(_CALC, null_values="NA", schema_overrides={"play_id": pl.Float64})


def _assert_same(got: np.ndarray, exp: np.ndarray, label: str) -> None:
    assert (np.isnan(got) == np.isnan(exp)).all(), f"{label}: null mismatch"
    # 1e-7: the oracle was recorded on Windows and Linux agrees with it to about 7e-9 (float32 boosters)
    assert _max_diff(got, exp) < 1e-7, label


def test_calculator_matches_nflfastr_calculator(live):
    """calculate_win_probability values every overtime snap like nflfastR's calculator
    (calculate_ot_win_probability, record_overtime_calculator_oracle.R): rows without a down or a team
    get null, and the possession number reads fixed_drive when present, else drive."""
    oracle = _calc_oracle()
    assert oracle["game_id"].to_list() == live["game_id"].to_list()
    assert (oracle["play_id"] == live["play_id"].cast(pl.Float64)).all()
    out = calculate_win_probability(live)
    _assert_same(_f64(out["wp"]), _f64(oracle["r_wp"]), "wp")
    _assert_same(_f64(out["vegas_wp"]), _f64(oracle["r_vegas_wp"]), "vegas_wp")
    no_fd = calculate_win_probability(live.drop("fixed_drive"))
    _assert_same(_f64(no_fd["wp"]), _f64(oracle["r_wp_drive"]), "wp without fixed_drive")
    _assert_same(_f64(no_fd["vegas_wp"]), _f64(oracle["r_vegas_wp_drive"]), "vegas_wp without fixed_drive")
    # the two drive columns give different answers on 2015_06_DEN_CLE, so the column choice is tested
    assert _max_diff(_f64(oracle["r_wp"]), _f64(oracle["r_wp_drive"])) > 0.01
    # on drive the calculator equals published nflverse, which comes from the pbp path
    snap = (live["down"].is_not_null() & live["posteam"].is_not_null()).to_numpy()
    assert _max_diff(_f64(no_fd["wp"])[snap], _f64(live["wp"])[snap]) < _TOL


def test_calculator_overtime_inputs(live):
    """A supplied possession number stands in for the drives; without either the rows are null with a
    warning; without a home team there is no spread, so vegas_wp equals wp; overtime=False keeps the
    regulation boosters."""
    oracle = _calc_oracle()
    phase = _ot_wp.ot_possession_number(live, prefer_fixed_drive=True)
    supplied = calculate_win_probability(live.drop("drive", "fixed_drive").with_columns(ot_possession=pl.Series(phase)))
    _assert_same(_f64(supplied["wp"]), _f64(oracle["r_wp"]), "wp from ot_possession")
    with pytest.warns(RuntimeWarning, match="without a possession number"):
        none = calculate_win_probability(live.drop("drive", "fixed_drive"))
    assert np.isnan(_f64(none["wp"])).all()
    with pytest.raises(ValueError, match="season"):
        _ot_wp.ot_calculator_win_probability(live.drop("season"))
    no_home = calculate_win_probability(live.with_columns(home_team=pl.lit(None, dtype=pl.Utf8)))
    valued = ~np.isnan(_f64(no_home["wp"]))
    assert valued.sum() >= 400
    np.testing.assert_array_equal(_f64(no_home["vegas_wp"])[valued], _f64(no_home["wp"])[valued])
    reg = calculate_win_probability(live.drop("drive", "fixed_drive"), overtime=False)
    assert reg["wp"].null_count() == 0
    assert _max_diff(_f64(reg["wp"]), _f64(live["wp"])) > 0.01


def test_pbp_paths_read_drive_not_fixed_drive(live):
    """nflfastR's pbp path adds wp and air WPA before fixed_drive exists, so both read drive: scrambling
    fixed_drive changes neither, while the calculator (which prefers fixed_drive) moves."""
    scrambled = live.with_columns(fixed_drive=pl.int_range(pl.len(), dtype=pl.Int64).cast(live["fixed_drive"].dtype))
    np.testing.assert_array_equal(_ot_wp.ot_win_probability(scrambled)[0], _ot_wp.ot_win_probability(live)[0])
    passes = live.filter(pl.col("air_yards").is_not_null() & (pl.col("play_type") == "pass"))
    base = ep_wp._derive_air_yac_wpa(live)
    moved = ep_wp._derive_air_yac_wpa(scrambled)
    assert passes.height >= 205
    np.testing.assert_array_equal(_f64(moved["air_wpa"]), _f64(base["air_wpa"]))
    calc = calculate_win_probability(scrambled)
    assert _max_diff(_f64(calc["wp"]), _f64(calculate_win_probability(live)["wp"])) > 0.05


def test_overlay_writes_nflverse_values_and_bites(live, monkeypatch):
    src = live.with_columns(wp=pl.lit(0.5), vegas_wp=pl.lit(0.5))
    out = ep_wp._apply_ot_wp_overlay(src)
    exp = _f64(live["wp"])
    got = _f64(out["wp"])
    assert _max_diff(got, exp) < _TOL
    assert out["wp"].null_count() == int(np.isnan(_ot_wp.ot_win_probability(live)[0]).sum())
    # a no-op overlay fails the same gate
    monkeypatch.setattr(_ot_wp, "ot_win_probability", lambda df: (np.full(df.height, 0.5), np.full(df.height, 0.5)))
    stub = _f64(ep_wp._apply_ot_wp_overlay(src)["wp"])
    assert _max_diff(stub, exp) > 0.3


def test_overtime_air_and_yac_wpa_match_nflverse(live):
    """Overtime passes take the overtime model's value of the state the ball reaches (``add_ot_air_wp``)."""
    out = ep_wp._derive_air_yac_wpa(live.rename({"air_wpa": "nv_air_wpa", "yac_wpa": "nv_yac_wpa"}))
    passes = out.filter(pl.col("air_yards").is_not_null() & (pl.col("play_type") == "pass"))
    assert passes.height >= 205
    for col in ("air_wpa", "yac_wpa"):
        got, exp = _f64(passes[col]), _f64(passes[f"nv_{col}"])
        assert (np.isnan(got) == np.isnan(exp)).all(), col
        assert _max_diff(got, exp) < _TOL, col
    # the rare branches are in the fixture: turnovers on downs (one lost on the second possession) and a gun throw
    to = passes.filter((pl.col("down") == 4) & (pl.col("air_yards") < pl.col("ydstogo")))
    assert to.height == 5
    assert ((to["nv_air_wpa"] + to["wp"]).abs() < 1e-12).sum() >= 1  # air WP 0: the trailing team turned it over
    assert passes.filter((pl.col("game_seconds_remaining") < 6) & (pl.col("season_type") == "REG")).height >= 2


def test_overtime_pass_with_a_null_two_point_flag_keeps_its_air_wpa(live):
    """nflfastR blanks overtime passes only at which(two_point_attempt == 1), so a null flag keeps the value
    there; in regulation fifelse() turns a null flag into NA."""
    passes = live.filter(pl.col("air_yards").is_not_null() & (pl.col("play_type") == "pass")).head(20)
    nulled = passes.with_columns(two_point_attempt=pl.lit(None, dtype=pl.Float64))
    ot = ep_wp._derive_air_yac_wpa(nulled)
    assert ot["air_wpa"].null_count() == 0
    np.testing.assert_allclose(_f64(ot["air_wpa"]), _f64(passes["air_wpa"]), atol=_TOL)
    reg = ep_wp._derive_air_yac_wpa(nulled.with_columns(qtr=pl.lit(4, dtype=passes["qtr"].dtype)))
    zero_yac = (reg["penalty"] == 0) & (reg["yards_after_catch"] == 0) & (reg["complete_pass"] == 1)
    assert reg.filter(~zero_yac.fill_null(False))["air_wpa"].null_count() == int((~zero_yac.fill_null(False)).sum())


def test_overtime_air_wp_without_the_overtime_inputs_is_null(live):
    passes = live.filter(pl.col("air_yards").is_not_null() & (pl.col("play_type") == "pass")).drop(
        "drive", "fixed_drive"
    )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = ep_wp._derive_air_yac_wpa(passes)
    # no air WP: null air WPA, except a zero-YAC completion, where nflfastR sets air WPA to the play's WPA
    zero_yac = (out["penalty"] == 0) & (out["yards_after_catch"] == 0) & (out["complete_pass"] == 1)
    assert out.filter(~zero_yac)["air_wpa"].null_count() == passes.height - int(zero_yac.sum())
    assert out.filter(zero_yac)["air_wpa"].to_list() == out.filter(zero_yac)["wpa"].to_list()


def test_enrich_matches_nflverse_on_whole_games(live):
    """The production path: ``enrich_nfl_pbp`` over five whole games, joined to live nflverse."""
    games = _read(_GAMES)
    base = games.drop([c for c in ("ep", "epa", "wp", "vegas_wp", "wpa", "air_wpa", "yac_wpa") if c in games.columns])
    with tempfile.TemporaryDirectory() as td, warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = enrich_nfl_pbp(base, method="lead_diff", add_fourth_down=False, models_dir=td)
    cols = ("wp", "vegas_wp", "wpa", "air_wpa", "yac_wpa")
    joined = out.filter(pl.col("qtr") > 4).join(
        live.select("game_id", "play_id", *[pl.col(c).alias(f"nv_{c}") for c in cols]),
        on=["game_id", "play_id"],
        how="inner",
    )
    assert joined.height >= 100 and joined["game_id"].n_unique() == 5
    for col in cols:
        got, exp = _f64(joined[col]), _f64(joined[f"nv_{col}"])
        assert (np.isnan(got) == np.isnan(exp)).all(), col
        assert _max_diff(got, exp) < _TOL, col


# ---------------------------------------------------------------------------
# frame handling
# ---------------------------------------------------------------------------


def _mixed(live: pl.DataFrame) -> pl.DataFrame:
    """Two overtimes plus made-up regulation rows ahead of them."""
    ot = live.filter(pl.col("game_id").is_in(["2019_01_DET_ARI", "2025_02_NYG_DAL"]))
    reg = ot.head(6).with_columns(qtr=pl.lit(4, dtype=ot["qtr"].dtype), wp=pl.lit(0.123), vegas_wp=pl.lit(0.456))
    return pl.concat([reg, ot])


def test_regulation_rows_are_untouched_and_order_is_kept(live):
    df = _mixed(live).reverse()
    out = ep_wp._apply_ot_wp_overlay(df)
    assert out["play_id"].to_list() == df["play_id"].to_list()
    reg = out.filter(pl.col("qtr") <= 4)
    assert reg["wp"].to_list() == [0.123] * 6 and reg["vegas_wp"].to_list() == [0.456] * 6


def test_frame_without_overtime_is_returned_unchanged(live):
    df = _mixed(live).filter(pl.col("qtr") <= 4)
    assert ep_wp._apply_ot_wp_overlay(df).equals(df)


@pytest.mark.parametrize("league", ["xfl", "ufl"])
def test_spring_football_overtime_wp_is_null(live, league):
    out = ep_wp._apply_ot_wp_overlay(_mixed(live), league=league)
    assert out.filter(pl.col("qtr") > 4)["wp"].null_count() == out.filter(pl.col("qtr") > 4).height
    assert out.filter(pl.col("qtr") <= 4)["wp"].to_list() == [0.123] * 6


@pytest.mark.parametrize("missing", ["score_differential", "game_seconds_remaining", "season", "drive"])
def test_missing_input_warns_and_nulls_overtime(live, missing):
    df = _mixed(live).drop(missing, *(["fixed_drive"] if missing == "drive" else []))
    with pytest.warns(RuntimeWarning, match="overtime WP: missing"):
        out = ep_wp._apply_ot_wp_overlay(df)
    assert out.filter(pl.col("qtr") > 4)["wp"].null_count() == out.filter(pl.col("qtr") > 4).height


def test_season_type_falls_back_to_the_game_id(live):
    post = live.filter(pl.col("season_type") == "POST")
    with_type = _ot_wp.ot_win_probability(post)[0]
    without = _ot_wp.ot_win_probability(post.drop("season_type"))[0]
    np.testing.assert_array_equal(with_type, without)
    # a null cell also falls back to the game_id week (nflfastR's pbp path reads only the week)
    null_cells = _ot_wp.ot_win_probability(post.with_columns(season_type=pl.lit(None, dtype=pl.Utf8)))[0]
    np.testing.assert_array_equal(with_type, null_cells)
    assert _max_diff(_ot_wp.ot_win_probability(post.with_columns(season_type=pl.lit("REG")))[0], with_type) > 0.01


def test_nan_quarter_is_not_overtime(live):
    """R's qtr > 4 is NA for a NaN quarter and which() drops it; polars would call NaN > 4 true."""
    nan_q = live.with_columns(qtr=pl.lit(float("nan")), wp=pl.lit(0.3), vegas_wp=pl.lit(0.3))
    out = ep_wp._apply_ot_wp_overlay(nan_q)
    assert out["wp"].to_list() == nan_q["wp"].to_list()
