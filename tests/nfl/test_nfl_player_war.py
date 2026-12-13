"""nfl_player_war: parity with nflWAR (R) on real 2017 play-by-play, and the REML fitter against lme4.

The golden CSVs are nflWAR's own output (``record_golden.R``) on the same fixture play-by-play; see the
fixture README for provenance. Counts, the player set and the replacement flags must match exactly. The
per-play intercepts are REML estimates from a numerical optimizer, so they match within 1e-6 (measured
max 3e-7) and WAR within 1e-4 (measured max 2e-5).
"""

from __future__ import annotations

import sys
from dataclasses import replace
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.football.varying_intercepts import fit_varying_intercepts
from sportsdataverse.nfl.nfl_player_war import (
    NFL_PLAYER_WAR_SCHEMA,
    PBP_COLUMNS,
    _league_replacement,
    _model_frames,
    _positions_frame,
    _resample,
    nfl_player_war,
)

FIXTURES = Path(__file__).parent / "fixtures" / "nfl_player_war"
IPA_TOL = 1e-6
WAR_TOL = 1e-4


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "model_pbp_2017_w01_06.parquet")


@pytest.fixture(scope="module")
def rosters() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "rosters_2017.parquet")


@pytest.fixture(scope="module")
def war(pbp: pl.DataFrame, rosters: pl.DataFrame) -> pl.DataFrame:
    return nfl_player_war(pbp, rosters)


@pytest.fixture(scope="module")
def joined(war: pl.DataFrame) -> pl.DataFrame:
    golden = pl.read_csv(FIXTURES / "golden_nflwar_2017_w01_06.csv", null_values="NA").rename(
        {"Player_ID_Name": "player_id"}
    )
    assert golden["player_id"].dtype == war["player_id"].dtype == pl.String
    return golden.join(war, on=["player_id", "position"], how="full", coalesce=True)


def test_schema(war: pl.DataFrame) -> None:
    assert war.schema == pl.Schema(NFL_PLAYER_WAR_SCHEMA)
    assert war.height == 450
    assert war["player_id"].is_unique().all()
    assert war["n_boot"].unique().to_list() == [0]
    assert war["war_sd"].is_null().all()


def test_same_players_as_nflwar(joined: pl.DataFrame) -> None:
    assert joined.filter(pl.col("war").is_null()).height == 0, "players only nflWAR rated"
    assert joined.filter(pl.col("total_WAR").is_null()).height == 0, "players only the port rated"


@pytest.mark.parametrize(
    ("r_col", "py_col"),
    [
        ("Pass_Attempts", "pass_attempts"),
        ("Rush_Attempts", "rush_attempts"),
        ("Sacks", "sacks"),
        ("Targets", "targets"),
    ],
)
def test_counts_match(joined: pl.DataFrame, r_col: str, py_col: str) -> None:
    rows = joined.filter(pl.col(r_col).is_not_null())
    assert rows.height > 0
    assert rows.filter(pl.col(r_col) != pl.col(py_col)).height == 0


@pytest.mark.parametrize(
    ("r_col", "py_col", "positions"),
    [
        ("Replacement_Level", "replacement_passer", ["QB"]),
        ("Replacement_Level_Receiver", "replacement_receiver", ["RB", "WR", "TE"]),
        ("Replacement_Level_Rusher", "replacement_rusher", ["RB", "WR", "TE"]),
    ],
)
def test_replacement_flags_match(joined: pl.DataFrame, r_col: str, py_col: str, positions: list[str]) -> None:
    rows = joined.filter(pl.col("position").is_in(positions) & pl.col(r_col).is_not_null())
    assert rows.height > 0
    assert rows.filter((pl.col(r_col) == 1) != pl.col(py_col)).height == 0
    assert rows[py_col].sum() > 0, "no replacement players: the flag is not being exercised"


@pytest.mark.parametrize(
    ("r_col", "py_col", "tol"),
    [
        ("air_iPA", "air_ipa", IPA_TOL),
        ("yac_iPA", "yac_ipa", IPA_TOL),
        ("rush_iPA", "rush_ipa", IPA_TOL),
        ("air_WAR", "air_war", WAR_TOL),
        ("yac_WAR", "yac_war", WAR_TOL),
        ("rush_WAR", "rush_war", WAR_TOL),
        ("total_WAR", "war", WAR_TOL),
    ],
)
def test_values_match(joined: pl.DataFrame, r_col: str, py_col: str, tol: float) -> None:
    diff = joined.select((pl.col(r_col) - pl.col(py_col)).abs().max()).item()
    assert joined[py_col].abs().max() > 100 * tol, "values too small for the tolerance to mean anything"
    assert diff < tol


def test_reml_fitter_matches_lme4(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    """The QB-rush model's REML criterion and SDs equal lme4's on the same frame."""
    from sportsdataverse.nfl.nfl_player_war import _relabel, _replacement, _position_tables, _with_team_rates

    pass_df, rush_df = _with_team_rates(*_model_frames(pbp, _positions_frame(rosters)))
    pass_df, rush_df = _relabel(pass_df, rush_df, _replacement(pass_df, rush_df, _position_tables(pass_df, rush_df)))
    qb = rush_df.filter(pl.col("rusher_position") == "QB")
    X = np.column_stack(
        [np.ones(qb.height)]
        + [qb[c].to_numpy().astype(float) for c in ("home", "shotgun", "no_huddle", "pass_epa_att")]
    )
    codes = []
    for g in ("rusher_level", "defteam"):
        levels = sorted(qb[g].unique().to_list())
        codes.append(np.searchsorted(levels, qb[g].to_numpy()))
    fit = fit_varying_intercepts(qb["wpa"].to_numpy(), X, codes)
    ref = pl.read_csv(FIXTURES / "golden_nflwar_2017_w01_06_models.csv").filter(pl.col("model") == "qb_rush_model")
    sd = dict(zip(ref["term"], ref["sd"]))
    assert fit.n_obs == ref["nobs"][0] == 867
    assert fit.reml == pytest.approx(ref["reml"][0], abs=1e-6)
    # the criterion is nearly flat in the tiny defense SD (1% of the residual SD), so lme4 and this fitter
    # stop a hair apart there; both SDs agree within 0.1% of the residual SD
    assert fit.sd == pytest.approx([sd["Rusher_ID_Name"], sd["DefensiveTeam"]], abs=1e-3 * sd["Residual"])
    assert fit.sigma == pytest.approx(sd["Residual"], abs=1e-8)
    assert fit.converged


def test_fitter_recovers_simulated_effects() -> None:
    rng = np.random.default_rng(1)
    n, k = 4000, 40
    g = rng.integers(0, k, n)
    true = rng.normal(0, 0.5, k)
    x = rng.normal(size=n)
    y = 1.0 + 0.3 * x + true[g] + rng.normal(0, 1.0, n)
    fit = fit_varying_intercepts(y, np.column_stack([np.ones(n), x]), [g])
    assert fit.beta[1] == pytest.approx(0.3, abs=0.05)
    assert np.corrcoef(fit.effects[0], true)[0, 1] > 0.95
    assert fit.sd[0] == pytest.approx(0.5, rel=0.3)


def test_fitter_drops_collinear_column() -> None:
    rng = np.random.default_rng(2)
    n = 500
    g = rng.integers(0, 10, n)
    x = rng.normal(size=n)
    fit = fit_varying_intercepts(rng.normal(size=n), np.column_stack([np.ones(n), x, 2 * x]), [g])
    assert np.isnan(fit.beta[2]) and np.isfinite(fit.beta[:2]).all()


def _play(**kw: object) -> dict[str, object]:
    base: dict[str, object] = dict.fromkeys(PBP_COLUMNS)
    base.update(
        game_id="g1", play_id=1.0, season=2017, season_type="REG", week=1, posteam="AAA", defteam="BBB",
        home_team="AAA", fixed_drive=1.0, sack=0.0, two_point_attempt=0.0, complete_pass=0.0, qb_hit=0.0,
        shotgun=0.0, no_huddle=0.0, epa=0.1, wpa=0.01,
    )  # fmt: skip
    base.update(kw)
    return base


def test_model_frames_play_mapping() -> None:
    """Sacks become QB rushes, scrambles stay rushes; two-pointers, the postseason, passes of unknown
    completion and non-skill players drop out."""
    rows = [
        _play(play_id=1.0, play_type="pass", sack=1.0, passer_player_id="QB1"),
        _play(play_id=2.0, play_type="run", rusher_player_id="QB1"),  # scramble
        _play(play_id=3.0, play_type="run", rusher_player_id="RB1", two_point_attempt=1.0),
        _play(play_id=4.0, play_type="run", rusher_player_id="RB1", season_type="POST"),
        _play(play_id=5.0, play_type="run", rusher_player_id="RB1"),
        _play(play_id=6.0, play_type="pass", passer_player_id="QB1", receiver_player_id="WR1", pass_location="left",
              air_epa=0.2, yac_epa=0.0, air_wpa=0.02, yac_wpa=0.0, complete_pass=1.0),
        _play(play_id=7.0, play_type="pass", passer_player_id="QB1", receiver_player_id="WR1", pass_location="left",
              air_epa=0.2, yac_epa=0.0, air_wpa=0.02, yac_wpa=0.0, complete_pass=None),
        _play(play_id=8.0, play_type="run", rusher_player_id="P1"),  # a punter's fake
    ]  # fmt: skip
    pbp = pl.DataFrame(
        rows,
        schema_overrides={c: pl.Float64 for c in ("air_yards", "air_epa", "yac_epa", "complete_pass")},
    )
    roster = pl.DataFrame(
        {
            "season": [2017] * 5,
            "gsis_id": ["QB1", "RB1", "WR1", "WR1", "P1"],
            "position": ["QB", "RB", "WR", "WR", "P"],
        }
    )
    pass_df, rush_df = _model_frames(pbp, _positions_frame(roster))
    assert sorted(rush_df["play_id"].to_list()) == [1.0, 2.0, 5.0]
    assert rush_df.filter(pl.col("play_id") == 1.0)["rusher_id"].item() == "QB1"
    assert rush_df.filter(pl.col("play_id") == 1.0)["is_sack"].item() == 1
    assert pass_df["play_id"].to_list() == [6.0]
    assert pass_df["air_wpa_result"].item() == 0.02


def test_position_is_most_listed_skill_position() -> None:
    roster = pl.DataFrame(
        {
            "season": [2017] * 5,
            "gsis_id": ["X", "X", "X", "Y", "Y"],
            "position": ["TE", "WR", "TE", "OL", "OL"],
        }
    )
    assert _positions_frame(roster).select(["player_id", "position"]).rows() == [("X", "TE")]


@pytest.mark.parametrize(("n", "expected"), [(10, set()), (32, set()), (33, {"p32"})])
def test_league_replacement_depth_edge(n: int, expected: set[str]) -> None:
    """Players past depth x 32 are replacement level; with no more than that, none is (nflWAR marks the last)."""
    table = pl.DataFrame({"player_id": [f"p{i}" for i in range(n)], "targets": list(range(n, 0, -1))})
    assert set(_league_replacement(table.with_row_index("_order"), "targets", 1)) == expected


def test_position_without_replacement_level_is_null(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    """One week has too few TEs for a replacement level: their WAR is null, not measured against 0."""
    out = nfl_player_war(pbp.filter(pl.col("week") == 1), rosters)
    te = out.filter((pl.col("position") == "TE") & (pl.col("targets") > 0))
    assert te.height > 0 and not te["replacement_receiver"].any()
    assert te["air_war"].is_null().all() and te["war"].is_null().all()
    assert te["air_ipa"].is_not_null().all()
    qb = out.filter(pl.col("position") == "QB")
    assert qb["replacement_passer"].any() and qb["air_war"].is_not_null().all()


def test_resample_keeps_drives_whole_and_teams_apart(pbp: pl.DataFrame) -> None:
    pbp = pbp.with_columns(
        pl.when(pl.col("play_id") == pbp["play_id"][0]).then(None).otherwise(pl.col("posteam")).alias("posteam")
    )
    drawn = _resample(pbp, np.random.default_rng(7))
    key = ["posteam", "game_id", "fixed_drive"]
    assert drawn["posteam"].null_count() == 0, "a play without a team was resampled"
    size = pbp.drop_nulls("posteam").group_by(key).len()
    # every drawn drive carries a whole multiple of its plays, under its own team
    mult = drawn.group_by(key).len().join(size, on=key, how="left", suffix="_orig")
    assert mult["len_orig"].null_count() == 0
    assert (mult["len"] % mult["len_orig"] == 0).all()
    drives = lambda df: df.select(key).unique().group_by("posteam").len()  # noqa: E731
    # drawn with replacement within each team, so a team's distinct drives can only shrink
    both = drives(drawn).join(drives(pbp.drop_nulls("posteam")), on="posteam", suffix="_orig")
    assert both.height == 32 and both.filter(pl.col("len") > pl.col("len_orig")).height == 0
    total = drawn.select(key).unique().height
    assert total < size.height, "nothing was drawn twice"


def test_bootstrap_interval(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    sub = pbp.filter(pl.col("week") <= 2)
    with pytest.warns(UserWarning, match="n_boot=3"):
        a = nfl_player_war(sub, rosters, n_boot=3, seed=11)
    with pytest.warns(UserWarning, match="n_boot=3"):
        b = nfl_player_war(sub, rosters, n_boot=3, seed=11)
    assert a.equals(b), "same seed, different result"
    assert a["n_boot"].unique().to_list() == [3]
    rated = a.filter(pl.col("war").is_not_null())
    assert rated["war_sd"].is_not_null().all()
    assert (rated["war_lower"] <= rated["war_upper"]).all()
    assert rated.select(pl.col("war_sd") > 0).to_series().sum() > rated.height / 2
    # the point estimate is the full-sample fit, untouched by the resampling
    assert a.select(["player_id", "war"]).equals(nfl_player_war(sub, rosters).select(["player_id", "war"]))


def test_unconverged_fit_warns(pbp: pl.DataFrame, rosters: pl.DataFrame, monkeypatch: pytest.MonkeyPatch) -> None:
    # the package re-exports the function under the module's name, so reach the module itself
    mod = sys.modules["sportsdataverse.nfl.nfl_player_war"]
    real = mod.fit_varying_intercepts
    monkeypatch.setattr(
        mod,
        "fit_varying_intercepts",
        lambda *a, **k: replace(real(*a, **k), converged=False),
    )
    with pytest.warns(RuntimeWarning, match="did not converge"):
        nfl_player_war(pbp.filter(pl.col("week") == 1), rosters)


def test_bad_inputs(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="n_boot"):
        nfl_player_war(pbp, rosters, n_boot=-1)
    with pytest.raises(ValueError, match="air_wpa"):
        nfl_player_war(pbp.drop("air_wpa"), rosters)
    with pytest.raises(ValueError, match="gsis_id"):
        nfl_player_war(pbp, rosters.drop("gsis_id"))
    with pytest.raises(ValueError, match="must be String"):
        nfl_player_war(pbp.with_columns(pl.lit(1).alias("passer_player_id")), rosters)


def test_no_regular_season_is_empty(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    out = nfl_player_war(pbp.with_columns(pl.lit("POST").alias("season_type")), rosters)
    assert out.height == 0 and out.schema == pl.Schema(NFL_PLAYER_WAR_SCHEMA)


def test_pandas_return(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    out = nfl_player_war(pbp.filter(pl.col("week") <= 3), rosters, return_as_pandas=True)
    assert list(out.columns) == list(NFL_PLAYER_WAR_SCHEMA)
