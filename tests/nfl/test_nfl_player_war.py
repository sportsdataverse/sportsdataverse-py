"""nfl_player_war: parity with nflWAR (R) on real play-by-play, and the REML fitter against lme4.

The golden CSVs are nflWAR's own output (``record_golden.R``) on the same fixture play-by-play; see the
fixture README for provenance. Three cases: 2017 weeks 1-6 and 1-2 (part seasons, where lme4 sets some
player SDs to 0) and all of 2015 (every SD positive, so every position and component carries a value).
Counts, the player set and the replacement flags must match exactly. The per-play intercepts are REML
estimates from a numerical optimizer, so they match within 1e-6 (measured max 3e-7) and WAR within 1e-4
(measured max 2e-5). These tolerances were measured, not tuned: never loosen one to make a test pass.
"""

from __future__ import annotations

import logging
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import pytest

from sportsdataverse.football import player_war as core
from sportsdataverse.football.varying_intercepts import VaryingInterceptFit, fit_varying_intercepts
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
# the package re-exports the function under the module's name, so reach the module itself
MODULE = sys.modules["sportsdataverse.nfl.nfl_player_war"]
#: golden tag -> (pbp fixture, roster fixture, last week kept, players rated)
CASES = {
    "2017_w01_06": ("model_pbp_2017_w01_06", "rosters_2017", 6, 450),
    "2017_w01_02": ("model_pbp_2017_w01_06", "rosters_2017", 2, 362),
    "2015": ("model_pbp_2015", "rosters_2015", 17, 555),
}
#: lme4 VarCorr term -> this port's grouping factor, per model, in the port's fit order
MODEL_TERMS = {
    "air_model": ["Passer_ID_Name", "Receiver_ID_Name", "DefensiveTeam"],
    "yac_model": ["Passer_ID_Name", "Receiver_ID_Name", "DefensiveTeam"],
    "qb_rush_model": ["Rusher_ID_Name", "DefensiveTeam"],
    "main_rush_model": ["Team_Side_Gap", "Rusher_ID_Name", "DefensiveTeam"],
}


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"{name}.parquet")


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return _read("model_pbp_2017_w01_06")


@pytest.fixture(scope="module")
def rosters() -> pl.DataFrame:
    return _read("rosters_2017")


@pytest.fixture(scope="module", params=list(CASES))
def case(request: pytest.FixtureRequest) -> dict[str, object]:
    """One golden case: the port's output, every REML fit behind it, and the join with nflWAR's tables."""
    tag = request.param
    pbp_name, roster_name, last_week, players = CASES[tag]
    fits: list[VaryingInterceptFit] = []

    def spy(*a: object, **k: object) -> VaryingInterceptFit:
        fits.append(fit_varying_intercepts(*a, **k))  # type: ignore[arg-type]
        return fits[-1]

    reports: list[tuple[str, str, pl.DataFrame, int, VaryingInterceptFit]] = []

    def record(name: str, response: str, frame: pl.DataFrame, levels: int, fit: VaryingInterceptFit) -> None:
        reports.append((name, response, frame, levels, fit))

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(core, "_report_passer_fit", record)
        mp.setattr(MODULE, "fit_varying_intercepts", spy)
        war = nfl_player_war(_read(pbp_name).filter(pl.col("week") <= last_week), _read(roster_name))
    golden = pl.read_csv(FIXTURES / f"golden_nflwar_{tag}.csv", null_values="NA").rename(
        {"Player_ID_Name": "player_id"}
    )
    assert golden["player_id"].dtype == war["player_id"].dtype == pl.String
    joined = golden.join(war, on=["player_id", "position"], how="full", coalesce=True)
    models = pl.read_csv(FIXTURES / f"golden_nflwar_{tag}_models.csv")
    return {
        "reports": reports,
        "tag": tag,
        "war": war,
        "joined": joined,
        "fits": fits,
        "models": models,
        "players": players,
    }


def test_schema(case: dict[str, object]) -> None:
    war = case["war"]
    assert isinstance(war, pl.DataFrame)
    assert war.schema == pl.Schema(NFL_PLAYER_WAR_SCHEMA)
    assert war.height == case["players"]
    assert war["player_id"].is_unique().all()
    assert war["n_boot"].unique().to_list() == [0]
    assert war["war_sd"].is_null().all()


def test_same_players_as_nflwar(case: dict[str, object]) -> None:
    joined = case["joined"]
    assert isinstance(joined, pl.DataFrame)
    assert joined.filter(pl.col("season").is_null()).height == 0, "players only nflWAR rated"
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
def test_counts_match(case: dict[str, object], r_col: str, py_col: str) -> None:
    joined = case["joined"]
    assert isinstance(joined, pl.DataFrame)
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
def test_replacement_flags_match(case: dict[str, object], r_col: str, py_col: str, positions: list[str]) -> None:
    joined = case["joined"]
    assert isinstance(joined, pl.DataFrame)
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
def test_values_match(case: dict[str, object], r_col: str, py_col: str, tol: float) -> None:
    joined = case["joined"]
    assert isinstance(joined, pl.DataFrame)
    assert joined.filter(pl.col(r_col).is_null() != pl.col(py_col).is_null()).height == 0, "null on one side"
    diff = joined.select((pl.col(r_col) - pl.col(py_col)).abs().max()).item()
    assert diff < tol
    if case["tag"] != "2015" and joined[r_col].abs().max() == 0:
        return  # a singular part-season fit: 0 on both sides; the 2015 case carries this column's values
    assert joined[py_col].abs().max() > 100 * tol, "values too small for the tolerance to mean anything"


@pytest.mark.parametrize("position", ["QB", "RB", "WR", "TE"])
@pytest.mark.parametrize("component", ["air", "yac", "rush"])
def test_every_cell_carries_a_value(case: dict[str, object], position: str, component: str) -> None:
    """In the full season every lme4 SD is positive, so each position's value in each component is a real
    number to match, not 0 on both sides (a broken relabel or level map would then show)."""
    if case["tag"] != "2015":
        pytest.skip("part seasons have singular fits, so some cells are 0 on both sides")
    joined = case["joined"]
    assert isinstance(joined, pl.DataFrame)
    rows = joined.filter(pl.col("position") == position)
    if (position, component) == ("TE", "rush"):
        # WR and TE rushers share one 1 x 32 depth, so in 2015 almost every TE is a replacement-level
        # rusher carrying the pooled intercept (small but not 0): TE rushing WAR is ~0 by construction
        pooled = rows.filter(pl.col("replacement_rusher"))
        assert pooled.height >= rows.height - 2
        assert pooled["rush_iPA"].abs().max() > 10 * IPA_TOL
        return
    for r_col, tol in ((f"{component}_iPA", IPA_TOL), (f"{component}_WAR", WAR_TOL)):
        assert rows[r_col].abs().max() > 100 * tol, f"{position} {r_col} is ~0 in nflWAR's own output"


def test_reml_fits_match_lme4(case: dict[str, object]) -> None:
    """Each of the four models: rows fit, the REML criterion and every SD equal lme4's on the same frame."""
    fits, models = case["fits"], case["models"]
    assert isinstance(fits, list) and isinstance(models, pl.DataFrame)
    assert len(fits) == 4
    for fit, (model, terms) in zip(fits, MODEL_TERMS.items(), strict=True):
        ref = models.filter(pl.col("model") == model)
        sd = dict(zip(ref["term"], ref["sd"], strict=True))
        assert fit.n_obs == ref["nobs"][0], model
        assert fit.reml == pytest.approx(ref["reml"][0], abs=1e-6), model
        # the criterion is nearly flat in a tiny SD, so lme4 and this fitter can stop a hair apart there;
        # every SD agrees within 0.1% of the residual SD
        assert fit.sd == pytest.approx([sd[t] for t in terms], abs=1e-3 * sd["Residual"]), model
        # measured over all 12 fits: max 2.5e-8 (a part-season main-rush fit); 1e-8 held for QB rushing alone
        assert fit.sigma == pytest.approx(sd["Residual"], abs=1e-7), model
        assert fit.converged, model


def test_part_season_without_replacement_level(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    """Week 1 has no more targeted RBs, WRs or TEs, nor RB rushers, than their depths x 32 (only the shared
    WR+TE rush pool is deeper). nflWAR's slice then counts down and marks each such pool's last player
    replacement level; the port marks none and leaves that component's
    WAR (and the total) null. Every other cell matches nflWAR's own week-1 output."""
    war = nfl_player_war(pbp.filter(pl.col("week") == 1), rosters)
    golden = pl.read_csv(FIXTURES / "golden_nflwar_2017_w01_01.csv", null_values="NA").rename(
        {"Player_ID_Name": "player_id"}
    )
    joined = golden.join(war, on=["player_id", "position"], how="full", coalesce=True)
    assert joined.height == war.height == golden.height == 288
    for r_col, py_col in (("air_iPA", "air_ipa"), ("yac_iPA", "yac_ipa"), ("rush_iPA", "rush_ipa")):
        assert joined[py_col].null_count() == 0
        assert joined.select((pl.col(r_col) - pl.col(py_col)).abs().max()).item() < IPA_TOL, r_col
    # (component, positions sharing one replacement pool, nflWAR's flag, the port's flag)
    pools = [
        (("air", "yac"), ["RB"], "Replacement_Level_Receiver", "replacement_receiver"),
        (("air", "yac"), ["WR"], "Replacement_Level_Receiver", "replacement_receiver"),
        (("air", "yac"), ["TE"], "Replacement_Level_Receiver", "replacement_receiver"),
        (("rush",), ["RB"], "Replacement_Level_Rusher", "replacement_rusher"),
        (("rush",), ["WR", "TE"], "Replacement_Level_Rusher", "replacement_rusher"),
    ]
    seen: dict[str, list[str]] = {"null": [], "match": []}
    for components, positions, r_flag, py_flag in pools:
        rows = joined.filter(pl.col("position").is_in(positions))
        if rows[py_flag].any():
            seen["match"].append(f"{'/'.join(positions)} {components[0]}")
            for c in components:
                assert rows[f"{c}_war"].null_count() == 0
                assert rows.select((pl.col(f"{c}_WAR") - pl.col(f"{c}_war")).abs().max()).item() < WAR_TOL
        else:
            seen["null"].append(f"{'/'.join(positions)} {components[0]}")
            assert rows[r_flag].sum() == 1, f"nflWAR should mark only the last {positions} player"
            plays = "targets" if r_flag.endswith("Receiver") else "rush_attempts"
            for c in components:
                # null for every player with such plays; 0 for one without, whatever the baseline
                assert rows.filter(pl.col(plays) > 0)[f"{c}_war"].is_null().all(), (positions, c)
                assert (rows.filter(pl.col(plays) == 0)[f"{c}_war"] == 0).all(), (positions, c)
    # week 1: every receiving pool and the RB rushing pool are at or under depth; the WR+TE rush pool is not
    assert seen == {"null": ["RB air", "WR air", "TE air", "RB rush"], "match": ["WR/TE rush"]}
    parts = pl.col("air_war").is_null() | pl.col("yac_war").is_null() | pl.col("rush_war").is_null()
    assert joined.filter(pl.col("war").is_null() != parts).height == 0
    qb = joined.filter(pl.col("position") == "QB")
    for c in ("air", "yac", "rush"):
        assert qb[f"{c}_war"].null_count() == 0
        assert qb.select((pl.col(f"{c}_WAR") - pl.col(f"{c}_war")).abs().max()).item() < WAR_TOL, f"QB {c}"
    rated = joined.filter(pl.col("war").is_not_null())
    assert rated.height > 0 and rated.select((pl.col("total_WAR") - pl.col("war")).abs().max()).item() < WAR_TOL
    # the nulls sort last
    n_null = war["war"].null_count()
    assert war.tail(n_null)["war"].null_count() == n_null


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


@pytest.mark.parametrize(
    ("y", "X", "g", "match"),
    [
        (np.ones(4), np.ones(4), np.array([0, 0, 1, 1]), "2-D"),
        (np.ones((4, 1)), np.ones((4, 1)), np.array([0, 0, 1, 1]), "1-D"),
        (np.arange(4.0), np.ones((4, 1)), np.array([0, 0, 1, 50_000_000]), "no rows"),
        (np.arange(4.0), np.ones((4, 1)), np.array([[0, 0, 1, 1]]), "shape"),
    ],
)
def test_fitter_rejects_bad_shapes(y: np.ndarray, X: np.ndarray, g: np.ndarray, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        fit_varying_intercepts(y, X, [g])


def test_fitter_is_shift_invariant_for_a_large_mean() -> None:
    # a mean of 2**30 cancels the penalized RSS subtraction; the fit must match the centered one
    rng = np.random.default_rng(3)
    g: np.ndarray = np.repeat(np.arange(20), 10)
    y = rng.normal(size=200) + rng.normal(size=20)[g]
    small = fit_varying_intercepts(y, np.ones((200, 1)), [g])
    big = fit_varying_intercepts(y + 2.0**30, np.ones((200, 1)), [g])
    np.testing.assert_allclose(big.effects[0], small.effects[0], atol=1e-6)
    assert big.sigma == pytest.approx(small.sigma, rel=1e-6)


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

    def drives(df: pl.DataFrame) -> pl.DataFrame:
        return df.select(key).unique().group_by("posteam").len()

    # drawn with replacement within each team, so a team's distinct drives can only shrink
    both = drives(drawn).join(drives(pbp.drop_nulls("posteam")), on="posteam", suffix="_orig")
    assert both.height == 32 and both.filter(pl.col("len") > pl.col("len_orig")).height == 0
    total = drawn.select(key).unique().height
    assert total < size.height, "nothing was drawn twice"


def test_bootstrap_interval(pbp: pl.DataFrame, rosters: pl.DataFrame, monkeypatch: pytest.MonkeyPatch) -> None:
    sub = pbp.filter(pl.col("week") <= 2)
    with pytest.warns(UserWarning, match="n_boot=3"):
        a = nfl_player_war(sub, rosters, n_boot=3, seed=11)
    # replicates redraw drives (one _resample each) and keep the full-season replacement assignment
    # (one _replacement per season, never per replicate)
    calls = {"_resample": 0, "_replacement": 0}
    for name in calls:
        real = getattr(MODULE, name)

        def counted(*args: object, _real: object = real, _name: str = name) -> object:
            calls[_name] += 1
            return _real(*args)  # type: ignore[operator]

        monkeypatch.setattr(MODULE, name, counted)
    with pytest.warns(UserWarning, match="n_boot=3"):
        b = nfl_player_war(sub, rosters, n_boot=3, seed=11)
    assert calls == {"_resample": 3, "_replacement": 1}
    assert a.equals(b), "same seed, different result"
    assert a["n_boot"].unique().to_list() == [3]
    rated = a.filter(pl.col("war").is_not_null())
    assert rated["war_sd"].is_not_null().all()
    assert (rated["war_lower"] <= rated["war_upper"]).all()
    assert rated.select(pl.col("war_sd") > 0).to_series().sum() > rated.height / 2
    # the point estimate is the full-sample fit, untouched by the resampling
    assert a.select(["player_id", "war"]).equals(nfl_player_war(sub, rosters).select(["player_id", "war"]))


def test_bootstrap_seeded_per_season(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    """A season's interval does not depend on which other seasons are passed with it."""
    p17 = pbp.filter(pl.col("week") == 1)
    p15 = _read("model_pbp_2015").filter(pl.col("week") == 1)
    both_rosters = pl.concat([_read("rosters_2015"), rosters])
    with pytest.warns(UserWarning, match="n_boot=2"):
        alone = nfl_player_war(p17, rosters, n_boot=2, seed=5)
    with pytest.warns(UserWarning, match="n_boot=2"):
        together = nfl_player_war(pl.concat([p15, p17]), both_rosters, n_boot=2, seed=5)
    assert together["season"].unique().sort().to_list() == [2015, 2017]
    assert together.filter(pl.col("season") == 2017).equals(alone)


def test_unconverged_fit_warns(pbp: pl.DataFrame, rosters: pl.DataFrame, monkeypatch: pytest.MonkeyPatch) -> None:
    real = MODULE.fit_varying_intercepts
    monkeypatch.setattr(
        MODULE,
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
    one_game = pbp.filter(pl.col("game_id") == pbp["game_id"].drop_nulls().min())
    with pytest.raises(ValueError, match="REML needs more rows"):
        nfl_player_war(one_game, rosters)
    with pytest.raises(ValueError, match="no pass plays left"):
        nfl_player_war(pbp, rosters.with_columns(pl.lit("x").alias("gsis_id")))


def test_thin_resample_is_dropped_and_null_war_has_no_interval(
    pbp: pl.DataFrame, rosters: pl.DataFrame, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="sportsdataverse.football.player_war")
    real = MODULE._season_war
    calls = []

    def flaky(*a: Any, **k: Any) -> Any:  # call 1 is the point fit; call 3 (the second resample) is "too thin"
        calls.append(1)
        if len(calls) == 3:
            raise ValueError("too thin")
        return real(*a, **k)

    monkeypatch.setattr(MODULE, "_season_war", flaky)
    with pytest.warns(UserWarning, match="n_boot=3"), pytest.warns(UserWarning, match="1 of 3 2017 resamples"):
        war = nfl_player_war(pbp.filter(pl.col("week") == 1), rosters, n_boot=3, seed=1)
    assert len(calls) == 4
    reports = [r for r in caplog.messages if "passer fit" in r]
    assert len(reports) == 2
    for response, line in zip(("air", "yac"), reports, strict=True):
        assert f"season=2017 response={response}_wpa_result" in line
        assert "nonzero_effects=" in line and "theta=" in line and "reml=" in line
    assert war["n_boot"].unique().to_list() == [2]
    undefined = war.filter(pl.col("war").is_null())
    assert undefined.height > 0  # week 1 has positions without a replacement level
    assert undefined["war_lower"].null_count() == undefined.height
    defined = war.filter(pl.col("war").is_not_null())
    assert defined.height > 0
    # two resamples survive and an undrawn player scores 0, so every defined WAR gets an interval
    for c in ("war_sd", "war_lower", "war_upper"):
        assert defined[c].null_count() == 0, c


def test_every_resample_too_thin_keeps_point_estimates(
    pbp: pl.DataFrame, rosters: pl.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = MODULE._season_war

    def point_only(pass_df: pl.DataFrame, rush_df: pl.DataFrame, repl: Any) -> Any:
        if repl is not None:  # every resample (they pass the fit's replacement sets)
            raise ValueError("too thin")
        return real(pass_df, rush_df, repl)

    monkeypatch.setattr(MODULE, "_season_war", point_only)
    week1 = pbp.filter(pl.col("week") == 1)
    with pytest.warns(UserWarning, match="n_boot=2"), pytest.warns(UserWarning, match="2 of 2 2017 resamples"):
        war = nfl_player_war(week1, rosters, n_boot=2)
    assert war.equals(nfl_player_war(week1, rosters).with_columns(pl.lit(0, dtype=pl.Int64).alias("n_boot")))


def test_no_regular_season_is_empty(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    out = nfl_player_war(pbp.with_columns(pl.lit("POST").alias("season_type")), rosters)
    assert out.height == 0 and out.schema == pl.Schema(NFL_PLAYER_WAR_SCHEMA)


@pytest.mark.parametrize("missing", [None, float("nan"), float("inf")])
def test_sparse_air_wpa_season_is_skipped(pbp: pl.DataFrame, rosters: pl.DataFrame, missing: float | None) -> None:
    # 2003 in the release: air WPA on 3 plays. Keep it on a few completions only; NaN and inf count as missing.
    sparse = pbp.with_columns(
        pl.when(pl.int_range(pl.len()) < 50)
        .then(pl.col("air_wpa"))
        .otherwise(pl.lit(missing, pl.Float64))
        .alias("air_wpa")
    )
    assert sparse["air_wpa"].is_not_null().sum() > 0
    with pytest.warns(UserWarning, match="under half its completions"):
        out = nfl_player_war(sparse, rosters)
    assert out.height == 0


def test_pandas_return(pbp: pl.DataFrame, rosters: pl.DataFrame) -> None:
    out = nfl_player_war(pbp.filter(pl.col("week") <= 3), rosters, return_as_pandas=True)
    assert list(out.columns) == list(NFL_PLAYER_WAR_SCHEMA)


def test_passer_fit_evidence(case: dict[str, object], caplog: pytest.LogCaptureFixture) -> None:
    """Replay diagnostics on the same captured model frames checked against lme4."""
    reports = case["reports"]
    assert isinstance(reports, list)
    assert len(reports) == 2
    with caplog.at_level(logging.INFO, logger=core.__name__):
        for name, response, frame, levels, fit in reports:
            core._report_passer_fit(name, response, frame, levels, fit)
            record = caplog.records[-1]
            assert f"nonzero_effects={np.count_nonzero(fit.effects[0])}" in record.message
            assert f"rows={fit.n_obs}/{frame.height}" in record.message
            assert f"omitted_levels={frame['passer_level'].n_unique() - levels}" in record.message
            if not np.any(fit.effects[0]):
                assert record.levelno == logging.WARNING
