"""cfb_player_war on real ESPN CFB fixtures (``tests/cfb/fixtures/cfb_player_war/README.md``)."""

from __future__ import annotations

import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_player_war import CFB_PLAYER_WAR_SCHEMA, REPLACEMENT_SHARE, cfb_player_war
from sportsdataverse.cfb.cfb_wp_overtime import ot_forced_two_point, ot_possession_over_wp, tie_value
from sportsdataverse.football.player_war import NO_TARGET
from sportsdataverse.football.varying_intercepts import fit_varying_intercepts

# the package re-exports the function under the module's name, so reach the module itself
MODULE = sys.modules["sportsdataverse.cfb.cfb_player_war"]
CORE = sys.modules["sportsdataverse.football.player_war"]

FIXTURES = Path(__file__).parent / "fixtures" / "cfb_player_war"
TAGS = {"2008_w01_04": "qb", "2024_w01_04": "pass", "2026_w01_04": "split"}
#: Per-level intercepts against lme4's ``ranef``: the NFL's ``IPA_TOL`` (tests/nfl/test_nfl_player_war.py). Measured
#: max over all 10 CFB fits: 9.2e-7 (the 2026 fixture's fit 1, after the touchdown and depth changes).
#: Measured, not tuned: never loosen it.
RANEF_TOL = 1e-6


def _inputs(tag: str, max_week: int | None = None) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    pbp = pl.read_parquet(FIXTURES / f"pbp_{tag}.parquet")
    if max_week is not None:
        pbp = pbp.filter(pl.col("week") <= max_week)
    return (
        pbp,
        pl.read_parquet(FIXTURES / f"rosters_{tag}.parquet"),
        pl.read_parquet(FIXTURES / f"schedule_{tag}.parquet"),
    )


def _run(tag: str, **kw: object) -> tuple[pl.DataFrame, list]:
    """The fixture's WAR and every REML fit behind it, in call order."""
    fits: list = []
    real = MODULE.fit_varying_intercepts

    def spy(*a: object, **k: object):  # noqa: ANN202
        fits.append(real(*a, **k))  # type: ignore[arg-type]
        return fits[-1]

    with pytest.MonkeyPatch.context() as mp, warnings.catch_warnings():
        warnings.simplefilter("ignore")
        mp.setattr(MODULE, "fit_varying_intercepts", spy)
        war = cfb_player_war(*_inputs(tag), **kw)  # type: ignore[arg-type]
    return war, fits


@pytest.fixture(scope="module")
def runs() -> dict[str, tuple[pl.DataFrame, list]]:
    return {tag: _run(tag) for tag in TAGS}


@pytest.fixture(scope="module")
def prepared_2026() -> pl.DataFrame:
    pbp, _, sched = _inputs("2026_w01_04")
    pbp = pbp.select(*MODULE.PBP_COLUMNS, "fixed_drive").with_row_index("_row")
    return MODULE._prepare(pbp, MODULE._fbs_flags(sched))


def _assert_lme4(fit: object, tag: str, i: int) -> None:
    """One fit against lme4's ``lmer`` on the same frame (``record_golden.R``).

    The gates are the NFL's (``tests/nfl/test_nfl_player_war.py``, measured over nflWAR's 12 fits), except that the
    REML criterion's band is one-sided here:

    - the REML criterion at most 1e-6 above lme4's (never a worse optimum) and at most 1e-4 below it. Both fit
      the same criterion (``varying_intercepts`` reports lme4's REMLcrit), so a value below lme4's is a better
      optimum, not a miss: 2024 weeks 1-4 fit 2 lands 2.0e-6 below, 2026 weeks 1-4 fit 0 1.1e-5 below on Linux
      CI. The 1e-4 (5e-9 of that criterion, 4e-8 of the smallest golden) only catches a different objective,
      such as ML for REML, which moves it by far more. The NFL holds a symmetric 1e-6;
    - the residual SD within 1e-7;
    - every SD within 0.1% of the residual SD (``1e-3 * Residual``: the criterion is nearly flat in a tiny SD,
      so lme4 and this fitter can stop a hair apart there, which moves no intercept by more than
      :data:`RANEF_TOL`);
    - every level's intercept within :data:`RANEF_TOL`.

    Never lower a gate to make a fit pass: a miss is a fitter bug (the lower REML bound moved only for fits on
    the better side). The goldens fit lme4 on frames this package dumps, so they catch fitter bugs, not frame
    bugs (a wrong frame fits the same in both).
    """
    models = pl.read_csv(FIXTURES / f"golden_lme4_{tag}_models.csv")
    ranef = pl.read_csv(FIXTURES / f"golden_lme4_{tag}_ranef.csv")
    ref = models.filter(pl.col("fit") == i)
    sd = dict(zip(ref["term"], ref["sd"], strict=True))
    assert fit.n_obs == ref["nobs"][0], i  # type: ignore[attr-defined]
    assert fit.reml <= ref["reml"][0] + 1e-6, i  # type: ignore[attr-defined]  # minimized: never worse than lme4
    assert fit.reml >= ref["reml"][0] - 1e-4, i  # type: ignore[attr-defined]  # far below lme4 = a different objective
    want = [sd[f"g{k}"] for k in range(len(fit.sd))]  # type: ignore[attr-defined]
    assert fit.sd == pytest.approx(want, abs=1e-3 * sd["Residual"]), i  # type: ignore[attr-defined]
    assert fit.sigma == pytest.approx(sd["Residual"], abs=1e-7), i  # type: ignore[attr-defined]
    assert fit.converged, i  # type: ignore[attr-defined]
    for k, effects in enumerate(fit.effects):  # type: ignore[attr-defined]
        lv = ranef.filter((pl.col("fit") == i) & (pl.col("group") == f"g{k}")).sort("level")
        assert lv["level"].to_list() == list(range(len(effects))), (i, k)
        assert np.abs(effects - lv["value"].to_numpy()).max() <= RANEF_TOL, (i, k)


@pytest.mark.parametrize("tag", list(TAGS))
def test_reml_fits_match_lme4(runs: dict, tag: str) -> None:
    """Every fit equals lme4's (:func:`_assert_lme4`): 3 in ``pass``, 2 in ``qb`` and 6 in ``split`` (air, yac,
    QB rush and other rush, then the QBs' pass and QB rush on the pass frame)."""
    _, fits = runs[tag]
    n = pl.read_csv(FIXTURES / f"golden_lme4_{tag}_models.csv")["fit"].n_unique()
    assert len(fits) == n == {"qb": 2, "pass": 3, "split": 6}[TAGS[tag]]
    for i, fit in enumerate(fits):
        _assert_lme4(fit, tag, i)


def test_large_fit_matches_lme4() -> None:
    """Above 1,500 levels: the 2026 weeks 1-4 air model over every FBS offense (15,909 plays; 1,688 passer,
    receiver and defense levels; about 25 s), dumped from the release (fixture README)."""
    frame = pl.read_parquet(FIXTURES / "frame_2026_all_w01_04_air.parquet")
    xs = [c for c in frame.columns if c.startswith("x")]
    gs = [c for c in frame.columns if c.startswith("g")]
    fit = fit_varying_intercepts(frame["y"].to_numpy(), frame.select(xs).to_numpy(), [frame[g].to_numpy() for g in gs])
    assert sum(len(e) for e in fit.effects) > 1500
    _assert_lme4(fit, "2026_all_w01_04_air", 0)


def test_output_schema_and_model_sets(runs: dict) -> None:
    for tag, model_set in TAGS.items():
        war, _ = runs[tag]
        assert war.schema == pl.Schema(CFB_PLAYER_WAR_SCHEMA)
        assert war["model_set"].unique().to_list() == [model_set]
        assert war["n_teams"].n_unique() == 1 and war["war"].null_count() == 0
        positions = set(war["position"].unique())
        assert positions == ({"QB"} if model_set == "qb" else {"QB", "RB", "WR", "TE"}), tag
        assert war.filter(pl.col("player_id").is_null()).height == 0
        # the air / yac split exists only for split receivers; their pass_war is the sum, a QB's is the pass model's
        qb, rec = war.filter(pl.col("position") == "QB"), war.filter(pl.col("position") != "QB")
        assert qb["air_war"].null_count() == qb["yac_war"].null_count() == qb.height, tag
        assert qb["pass_ipa"].null_count() == qb["pass_war"].null_count() == 0, tag
        split = rec.select(pl.col("air_war").null_count() + pl.col("yac_war").null_count()).item()
        assert (rec.height > 0 and split == 0) == (model_set == "split"), tag
        if model_set == "split":
            assert rec["pass_ipa"].null_count() == rec.height
            assert rec["pass_war"].to_numpy() == pytest.approx((rec["air_war"] + rec["yac_war"]).to_numpy())
        assert war["war"].to_numpy() == pytest.approx((war["pass_war"] + war["rush_war"]).to_numpy())


def test_split_rates_qbs_from_the_pass_model(runs: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """In ``split`` every QB row equals a ``model_set="pass"`` run of the same pbp (the QB fit uses the pass
    frame, its pools and depth; the split frame drops 593 of 49,661 2026 passes, mostly completions without air
    yards), and every other row equals a split run that rates QBs from the split models."""
    war = runs["2026_w01_04"][0]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        one = cfb_player_war(*_inputs("2026_w01_04"), model_set="pass")  # type: ignore[arg-type]
        monkeypatch.setattr(MODULE, "_QBS_FROM_PASS_MODEL", False)
        off = cfb_player_war(*_inputs("2026_w01_04"))  # type: ignore[arg-type]
    key = ["position", "player_id"]
    qb = war.filter(pl.col("position") == "QB").sort(key)
    want = one.filter(pl.col("position") == "QB").sort(key)
    assert qb.height > 100 and qb["player_id"].to_list() == want["player_id"].to_list()
    for c in ("pass_attempts", "sacks", "rush_attempts", "replacement_passer"):
        assert qb[c].to_list() == want[c].to_list(), c
    for c in ("pass_ipa", "pass_war", "rush_ipa", "rush_war", "war"):
        np.testing.assert_allclose(qb[c].to_numpy(), want[c].to_numpy(), rtol=0, atol=1e-12, err_msg=c)
    assert qb["pass_war"].std() > 0  # the pass model is fit, not a constant
    rec = war.filter(pl.col("position") != "QB").sort(key)
    assert rec.height > 100 and rec.equals(off.filter(pl.col("position") != "QB").sort(key))
    # switched off, the QBs come from the split models and differ
    assert off.filter(pl.col("position") == "QB")["air_war"].null_count() == 0


def test_auto_one_model_set_per_season_and_explicit_raises() -> None:
    parts = [_inputs(tag, max_week=1) for tag in TAGS]
    pbp = pl.concat([p[0] for p in parts], how="diagonal_relaxed")
    rosters = pl.concat([p[1] for p in parts], how="vertical_relaxed")
    sched = pl.concat([p[2] for p in parts], how="vertical_relaxed")
    with pytest.warns(UserWarning) as rec:
        war = cfb_player_war(pbp, rosters, sched)
    sets = dict(war.group_by("season").agg(pl.col("model_set").unique()).iter_rows())
    assert sets == {2008: ["qb"], 2024: ["pass"], 2026: ["split"]}
    msgs = [str(w.message) for w in rec if "cfb_player_war:" in str(w.message)]
    assert len(msgs) == 2 and "2008" in msgs[0] and "2024" in msgs[1]
    with pytest.raises(ValueError, match="2024 cannot fit model_set='split'"):
        cfb_player_war(*_inputs("2024_w01_04", max_week=1), model_set="split")
    with pytest.raises(ValueError, match="2008 cannot fit model_set='pass'"):
        cfb_player_war(*_inputs("2008_w01_04", max_week=1), model_set="pass")


def test_float_ids_raise() -> None:
    pbp, rosters, sched = _inputs("2024_w01_04", max_week=1)
    with pytest.raises(ValueError, match="must be integer"):
        cfb_player_war(pbp.with_columns(pl.col("passer_player_id").cast(pl.Float64)), rosters, sched)
    with pytest.raises(ValueError, match="must be integer"):
        cfb_player_war(pbp.with_columns(pl.col("homeTeamId").cast(pl.Float64)), rosters, sched)
    with pytest.raises(ValueError, match="not Float64"):
        cfb_player_war(pbp, rosters.with_columns(pl.col("athlete_id").cast(pl.Float64)), sched)
    with pytest.raises(ValueError, match="schedule id column"):
        cfb_player_war(pbp, rosters, sched.with_columns(pl.col("home_id").cast(pl.Float64)))
    with pytest.raises(ValueError, match="does not match the schedule"):
        cfb_player_war(pbp, rosters, sched.with_columns(pl.col("game_id").cast(pl.Int32)))
    # a drive id the cast would null would merge the game's drives into one resampling cluster
    with pytest.raises(ValueError, match="drive.id has"):
        cfb_player_war(pbp.with_columns(("d" + pl.col("drive.id").cast(pl.String)).alias("drive.id")), rosters, sched)


def test_bad_inputs_and_empty() -> None:
    pbp, rosters, sched = _inputs("2024_w01_04", max_week=1)
    with pytest.raises(ValueError, match="n_boot"):
        cfb_player_war(pbp, rosters, sched, n_boot=-1)
    with pytest.raises(ValueError, match="model_set"):
        cfb_player_war(pbp, rosters, sched, model_set="air")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="lacks column"):
        cfb_player_war(pbp.drop("EPA"), rosters, sched)
    post = cfb_player_war(pbp.with_columns(pl.lit(True).alias("is_postseason")), rosters, sched)
    assert post.is_empty() and post.schema == pl.Schema(CFB_PLAYER_WAR_SCHEMA)


def test_no_target_interception_lowers_its_passer(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pass with no target (every CFB interception) stays in the pass frame under ``No_target`` and is
    charged to its passer: his ``pass_ipa`` is lower than in a copy of the model frame without that play.
    (Dropping the pbp row would not test it: the chained WPA hands the swing to the play before.) 2026 weeks
    1-4: the pass model's passer SD is 0 over weeks 1-2."""
    pbp, rosters, sched = _inputs("2026_w01_04")
    prepared = MODULE._prepare(pbp.select(MODULE.PBP_COLUMNS).with_row_index("_row"), MODULE._fbs_flags(sched))
    split = MODULE._derive_air_yac_wpa(prepared)
    pass_df, rush_df = MODULE._model_frames(split, MODULE._positions_frame(rosters), "split")
    picks = pass_df.filter((pl.col("receiver_id") == NO_TARGET) & pl.col("type.text").str.contains("Interception"))
    assert picks.height > 0
    # the costliest one: a garbage-time pick near 0 WPA is less costly than the No_target average
    row, passer = picks.sort("wpa").select("_row", "passer_player_id").row(0)
    real = MODULE._model_frames

    def without_pick(*a: object) -> tuple[pl.DataFrame, pl.DataFrame]:
        p, r = real(*a)  # type: ignore[arg-type]
        assert p.filter(pl.col("_row") == row).height == 1
        return p.filter(pl.col("_row") != row), r

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        base = cfb_player_war(pbp, rosters, sched)
        monkeypatch.setattr(MODULE, "_model_frames", without_pick)
        dropped = cfb_player_war(pbp, rosters, sched)
    before = base.filter(pl.col("player_id") == passer)["pass_ipa"].item()
    after = dropped.filter(pl.col("player_id") == passer)["pass_ipa"].item()
    assert after > before
    # nobody is credited with a target for it, and its passer with an attempt
    tables = CORE._position_tables(pass_df, rush_df, "split")
    for position in ("RB", "WR", "TE"):
        assert NO_TARGET not in tables[position]["player_id"].to_list(), position
    attempts = tables["QB"].filter(pl.col("player_id") == str(passer))["pass_attempts"].item()
    assert attempts == pass_df.filter(pl.col("passer_id") == str(passer)).height


def _catch(**over: float) -> dict[str, float]:
    row = {
        "air_yards": 12.0,
        "start.distance": 5.0,
        "start.yardsToEndzone": 60.0,
        "start.down": 3.0,
        "period": 2.0,
        "pos_score_diff_start": 3.0,
        "start.is_home": 1.0,
        "start.pos_team_receives_2H_kickoff": 0.0,
        "start.posTeamTimeouts": 2.0,
        "start.defPosTeamTimeouts": 1.0,
        "start.TimeSecsRem": 1200.0,
        "start.adj_TimeSecsRem": 2100.0,
        "season": 2026.0,
    } | over
    frame = pl.DataFrame({k: [v] for k, v in row.items()}).with_columns(pl.lit(None, pl.Boolean).alias("_ot_second"))
    out = MODULE._catch_state(frame).row(0, named=True)
    assert out.pop("second") is None
    return out


def test_catch_state_branches() -> None:
    """Hand-checked: the state where the pass arrives, for each branch."""
    clock = {"half_secs": 1200 - 5.0972, "game_secs": 2100 - 5.0972, "period": 2.0, "season": 2026.0}
    # 3rd & 5 at the opponent's 60, 12 air yards: a first down at the 48
    assert _catch() == pytest.approx(
        {
            "r2k": 0.0,
            "score_diff": 3.0,
            "down": 1.0,
            "distance": 10.0,
            "ytg": 48.0,
            "home": 1.0,
            "pos_to": 2.0,
            "def_to": 1.0,
            "flip": False,
            "ot_over": False,
            "ot_td": False,
            **clock,
        }
    )
    # 2nd & 10, 4 air yards: 3rd & 6
    assert _catch(**{"start.down": 2.0, "start.distance": 10.0, "air_yards": 4.0})["down"] == 3.0
    # 4th & 8 at the 50, 3 air yards: turnover on downs, the defense takes over 53 yards from its goal
    assert _catch(**{"start.down": 4.0, "start.distance": 8.0, "start.yardsToEndzone": 50.0, "air_yards": 3.0}) == (
        pytest.approx(
            {
                "r2k": 1.0,
                "score_diff": -3.0,
                "down": 1.0,
                "distance": 10.0,
                "ytg": 53.0,
                "home": 0.0,
                "pos_to": 1.0,
                "def_to": 2.0,
                "flip": True,
                "ot_over": False,
                "ot_td": False,
                **clock,
            }
        )
    )
    # caught 5 yards deep in the end zone: a touchdown, the defense receives at its 25 down 3 + 6.92
    assert _catch(**{"start.yardsToEndzone": 20.0, "air_yards": 25.0}) == pytest.approx(
        {
            "r2k": 1.0,
            "score_diff": -9.92,
            "down": 1.0,
            "distance": 10.0,
            "ytg": 75.0,
            "home": 0.0,
            "pos_to": 1.0,
            "def_to": 2.0,
            "flip": True,
            "ot_over": False,
            "ot_td": False,
            **clock,
        }
    )
    # in overtime a turnover on downs ends the possession: no flip, valued by the overtime rules
    ot = _catch(**{"start.down": 4.0, "start.distance": 8.0, "air_yards": 3.0, "period": 5.0})
    assert ot["ot_over"] is True and ot["flip"] is False
    # an overtime catch in the end zone is a touchdown valued by the overtime rules: no flip, no kickoff
    ot_ez = _catch(**{"start.yardsToEndzone": 20.0, "air_yards": 25.0, "period": 5.0})
    assert ot_ez["ot_td"] is True and ot_ez["flip"] is False and ot_ez["ot_over"] is False
    # the game clock stays in the first half, the half clock at 0 or above
    late = _catch(**{"start.TimeSecsRem": 3.0, "start.adj_TimeSecsRem": 1803.0})
    assert late["half_secs"] == 0.0 and late["game_secs"] == 1800.0


def test_air_yac_sums_to_wpa(prepared_2026: pl.DataFrame) -> None:
    """On 2026 completions ``air_wpa + yac_wpa == wpa``; a clean zero-YAC catch is all air."""
    out = MODULE._derive_air_yac_wpa(prepared_2026.filter(pl.col("fbs_offense")))
    done = out.filter(pl.col("air_wpa").is_not_null() & pl.col("wpa").is_not_null())
    assert done.height > 4000
    assert (done["air_wpa"] + done["yac_wpa"]).to_numpy() == pytest.approx(done["wpa"].to_numpy(), abs=1e-12)
    zero = done.filter(
        (pl.col("completion") == True)
        & (pl.col("penalty_flag") == False)  # noqa: E712
        & (pl.col("yards_after_catch") == 0)
    )
    assert zero.height > 0 and (zero["yac_wpa"] == 0).all()
    assert done["air_wpa"].is_between(-1, 1).all()


def test_chained_wpa_sums_to_result(prepared_2026: pl.DataFrame) -> None:
    """Per complete game with every WP present, the home WPA plus the tries it leaves out (``try_wpa``, on no
    player) sums to the result minus the opening WP: the touchdowns' WPA misses the result by exactly the tries."""
    real = prepared_2026.filter(pl.col("type.text") != "Timeout")
    sign = pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId")).then(1.0).otherwise(-1.0)
    games = (
        real.group_by("game_id")
        .agg(
            (sign * pl.col("wpa")).sum().alias("wpa"),
            (sign * pl.col("try_wpa")).sum().alias("tries"),
            (pl.col("wpa").is_null() & pl.col("try_wpa").is_null()).sum().alias("nulls"),
            pl.col("home_wp_before_naive").null_count().alias("wp_nulls"),
            pl.col("home_wp_before_naive").sort_by("_row").first().alias("open"),
            pl.when(pl.col("homeFinalScore").first() > pl.col("awayFinalScore").first())
            .then(1.0)
            .otherwise(0.0)
            .alias("result"),
        )
        .filter((pl.col("nulls") == 0) & (pl.col("wp_nulls") == 0))
    )
    assert games.height >= 90
    total = (games["wpa"] + games["tries"]).to_numpy()
    assert total == pytest.approx((games["result"] - games["open"]).to_numpy(), abs=1e-9)
    assert (games["tries"].abs() > 1e-3).sum() > 50  # the leftover is real, not a rounding


def test_try_goes_on_no_player() -> None:
    """A made and a failed try after the same touchdown give the scorer the same WPA: the touchdown is valued
    before its try, and the try's WP change is left in ``try_wpa``. The failed try is built from the made one:
    one point fewer on the touchdown row and the WP after it lowered for the scorer."""
    pbp, _, sched = _inputs("2026_w01_04")
    pbp = pbp.select(MODULE.PBP_COLUMNS).with_row_index("_row")
    td = pbp.filter(pl.col("type.text") == "Passing Touchdown").row(0, named=True)
    game = pbp.filter(pl.col("game_id") == td["game_id"])
    home_scored = td["start.pos_team.id"] == td["homeTeamId"]
    later = pl.col("game_play_number") > td["game_play_number"]
    shift = -0.03 if home_scored else 0.03
    score = "end.homeScore" if home_scored else "end.awayScore"
    failed = game.with_columns(
        pl.when(pl.col("_row") == td["_row"]).then(pl.col(score) - 1).otherwise(pl.col(score)).alias(score),
        pl.when(later).then(pl.col("home_wp_before_naive") + shift).otherwise(pl.col("home_wp_before_naive")),
    )
    flags = MODULE._fbs_flags(sched)
    made_row, failed_row = (
        MODULE._prepare(g, flags).filter(pl.col("_row") == td["_row"]).row(0, named=True) for g in (game, failed)
    )
    assert made_row["wpa"] == pytest.approx(failed_row["wpa"], abs=1e-12)
    # the chained value (touchdown and try together) differs by the failed try, which lands in try_wpa
    assert failed_row["try_wpa"] - made_row["try_wpa"] == pytest.approx(-0.03, abs=1e-9)


def _moved() -> pl.Expr:
    """The offense's score change over a row (end margin minus ``pos_score_diff_start``)."""
    margin = (pl.col("end.homeScore") - pl.col("end.awayScore")).cast(pl.Float64)
    home = pl.col("start.pos_team.id") == pl.col("homeTeamId")
    return pl.when(home).then(margin).otherwise(-margin) - pl.col("pos_score_diff_start").cast(pl.Float64)


@pytest.mark.parametrize(("types", "moved", "n_min"), [("offense", 7.0, 500), ("defense", -7.0, 20)])
def test_made_kick_touchdown_leaves_no_try(prepared_2026: pl.DataFrame, types: str, moved: float, n_min: int) -> None:
    """A touchdown with its kick made (the score moved 7) is valued at the kickoff up :data:`_TD_POINTS`, so its
    ``try_wpa`` is about 0 (``try_wpa = wpa - td_wpa`` holds for any kickoff state; this pins the state).
    Regulation, 2026 weeks 1-4: offense n 595, median |try_wpa| 1.8e-8, p95 0.0150; defense n 25, median
    1.6e-8, p95 6.0e-5. The 2026 regular season: offense n 5,118, median 1.7e-8, p95 0.0152; defense n 196,
    median 1.3e-8, p95 0.0093."""
    tds = MODULE._TD_OFFENSE if types == "offense" else MODULE._TD_DEFENSE
    made = prepared_2026.filter(
        pl.col("type.text").is_in(tds) & (_moved() == moved) & (pl.col("period") <= 4) & pl.col("try_wpa").is_not_null()
    )
    tries = made["try_wpa"].abs()
    assert made.height >= n_min
    assert tries.median() < 1e-6 and tries.quantile(0.95, "linear") < 0.02


def test_score_without_a_touchdown_goes_on_no_player(prepared_2026: pl.DataFrame) -> None:
    """A scrimmage row whose score moves 6-8 points without a touchdown type (ESPN's score catching up after a
    touchdown row that never moved it) carries no ``wpa``: its chained WPA is in ``try_wpa``. Touchdown rows keep
    theirs."""
    untyped = ~pl.col("type.text").is_in(MODULE._TD_OFFENSE + MODULE._TD_DEFENSE).fill_null(False)
    stray = prepared_2026.filter(untyped & _moved().abs().is_between(6, 8) & pl.col("scrimmage_play").fill_null(False))
    assert stray.height >= 3
    assert stray["wpa"].null_count() == stray.height and stray["try_wpa"].null_count() == 0
    tds = prepared_2026.filter(~untyped & pl.col("wp_before_naive").is_not_null())
    # a touchdown without a try_wpa has no wpa either, or ends regulation (test_game_ending_touchdown_keeps_the_result)
    kept = tds.filter(pl.col("try_wpa").is_null() & pl.col("wpa").is_not_null())
    assert ((kept["period"] == 4) & (kept["end.TimeSecsRem"] <= 0)).all()


def test_touchdown_with_null_wpa_stays_null(prepared_2026: pl.DataFrame) -> None:
    """A touchdown whose chained WPA is null (the last row of a truncated feed) is not revalued."""
    row = prepared_2026.filter(pl.col("type.text") == "Rushing Touchdown")["_row"][0]
    frame = prepared_2026.drop("try_wpa").with_columns(
        pl.when(pl.col("_row") == row).then(None).otherwise(pl.col("wpa")).alias("wpa")
    )
    out = MODULE._touchdown_wpa(frame).filter(pl.col("_row") == row)
    assert out["wpa"].null_count() == 1 and out["try_wpa"].null_count() == 1


def _td_rows(prepared: pl.DataFrame, **over: object) -> pl.DataFrame:
    """One offensive touchdown row of ``prepared`` with ``over`` set, as :func:`_touchdown_value` reads it."""
    td = prepared.filter(pl.col("type.text") == "Passing Touchdown").head(1).with_columns(pl.lit(True).alias("_td_off"))
    return td.with_columns(
        pl.lit(v).cast(td.schema[k] if k in td.schema else pl.Boolean).alias(k) for k, v in over.items()
    )


def test_overtime_defensive_touchdown_ends_the_game(prepared_2026: pl.DataFrame) -> None:
    """In overtime a defensive touchdown ends the game (NCAA): the offense's WP after it is 0, whatever the margin;
    an offensive one is the try's expected value, strictly between 0 and 1 from a tie."""
    for margin in (0, -7, 7):
        ot = dict(period=5, pos_score_diff_start=margin, _ot_second=False)
        assert MODULE._touchdown_value(_td_rows(prepared_2026, **ot, _td_off=False))[0] == 0.0
    v = MODULE._touchdown_value(_td_rows(prepared_2026, period=5, pos_score_diff_start=0, _ot_second=False))[0]
    assert 0.0 < v < 1.0


def test_touchdown_at_the_half_is_valued_at_the_second_half_kickoff(prepared_2026: pl.DataFrame) -> None:
    """A second-quarter touchdown at 0:00 is followed by the second-half kickoff, not a kickoff to the side scored
    on: its value is the WP at the second half's opening snap (30:00, 3 timeouts each) of the team receiving it,
    which may be the scorer."""
    half = {"period": 2, "pos_score_diff_start": 0, "end.TimeSecsRem": 0, "end.adj_TimeSecsRem": 1800}
    for receives in (True, False):
        td = _td_rows(prepared_2026, **half, **{"start.pos_team_receives_2H_kickoff": receives})
        home = float(td["start.is_home"][0])
        snap = pl.DataFrame(
            {
                "r2k": [0.0],
                "half_secs": [1800.0],
                "game_secs": [1800.0],
                "score_diff": [MODULE._TD_POINTS if receives else -MODULE._TD_POINTS],
                "down": [1.0],
                "distance": [10.0],
                "ytg": [MODULE._KICKOFF_YTG],
                "home": [home if receives else 1.0 - home],
                "pos_to": [3.0],
                "def_to": [3.0],
                "period": [3.0],
                "season": [2026.0],
            }
        )
        wp = MODULE._naive_wp(snap)[0]
        want = wp if receives else 1.0 - wp
        assert MODULE._touchdown_value(td)[0] == pytest.approx(want, abs=1e-12), receives


def test_chained_wpa_follows_play_order() -> None:
    """Rows shuffled across and within games give every play the same chained WPA: the chain follows
    ``game_play_number``, not the frame's row order. (The sum test telescopes in any order.)"""
    pbp, _, _ = _inputs("2026_w01_04")

    def wpa(frame: pl.DataFrame) -> pl.DataFrame:
        out = MODULE._chained_naive_wpa(frame.select(MODULE.PBP_COLUMNS).with_row_index("_row"))
        return out.select("game_id", "game_play_number", "wpa")

    base = wpa(pbp)
    shuffled = wpa(pbp.sample(fraction=1.0, shuffle=True, seed=3))
    joined = base.join(shuffled, on=["game_id", "game_play_number"], suffix="_s", validate="1:1")
    assert joined.height == pbp.height and joined["wpa"].null_count() < pbp.height
    assert joined.select(pl.col("wpa").eq_missing(pl.col("wpa_s")).all()).item()
    # a game with some play numbers missing cannot be ordered: it raises (one with none keeps row order)
    gap = pbp.with_columns(
        pl.when(pl.int_range(pl.len()) == 5).then(None).otherwise(pl.col("game_play_number")).alias("game_play_number")
    )
    with pytest.raises(ValueError, match="lack game_play_number"):
        wpa(gap)
    none = pbp.filter(pl.col("game_id") == pbp["game_id"][0]).with_columns(
        pl.lit(None, pl.Int64).alias("game_play_number")
    )
    assert wpa(none).height == none.height


def test_overtime_catch_state(prepared_2026: pl.DataFrame) -> None:
    """Two 2026 overtime throws (game 401858224), pinned. A first-and-10 in the second overtime, the first
    team's snap: valued by the overtime rules for the team with the ball, so who is second matters. A 4th-and-15
    throw of 10 yards: the possession ends at the catch, valued at the snap's margin."""
    rows = prepared_2026.filter(pl.col("_row").is_in([7623, 7636])).sort("_row")
    assert rows["period"].to_list() == [6, 6] and rows["_ot_second"].to_list() == [False, True]
    out = MODULE._derive_air_yac_wpa(rows)
    assert out["air_wpa"].to_list() == pytest.approx([-0.053480, -0.158484], abs=1e-5)
    toggled = MODULE._derive_air_yac_wpa(rows.with_columns(~pl.col("_ot_second")))
    assert abs(toggled["air_wpa"][0] - out["air_wpa"][0]) > 0.1
    end = rows.row(1, named=True)
    assert (end["start.down"], end["start.distance"], end["air_yards"]) == (4, 15, 10)
    over = ot_possession_over_wp(
        np.array([end["pos_score_diff_start"]], dtype=float),
        tie_value(None, n=1),
        np.array([True]),
        ot_forced_two_point(np.array([2026.0]), np.array([6.0])),
    )[0]
    assert out["air_wpa"][1] == pytest.approx(over - end["wp_before_naive"], abs=1e-12)


def test_null_sack_keeps_the_pass(prepared_2026: pl.DataFrame) -> None:
    """A null ``sack`` reads False: the pass keeps its air WPA, and the season still counts its air yards."""
    no_sack = prepared_2026.with_columns(pl.lit(None, pl.Boolean).alias("sack"))
    passes = no_sack.filter((pl.col("pass_attempt") == True) & pl.col("air_yards").is_not_null()).head(50)  # noqa: E712
    assert MODULE._derive_air_yac_wpa(passes)["air_wpa"].null_count() == 0
    assert MODULE._supported(2026, no_sack)[0] == "split"


def test_catch_state_meets_the_next_snap(prepared_2026: pl.DataFrame) -> None:
    """The catch state's WP, before the zero-YAC override, on clean zero-YAC catches in regulation is the next
    snap's: the ball is dead where it was caught. Measured on 787 such catches: median gap 3.5e-5 against a
    median |WPA| of 0.012. And deeper throws gain more: air WPA rises with air yards (measured r = 0.55)."""
    passes = prepared_2026.filter(
        (pl.col("fbs_offense") == True)  # noqa: E712
        & (pl.col("pass_attempt") == True)  # noqa: E712
        & (pl.col("sack").fill_null(False) == False)  # noqa: E712
        & pl.col("air_yards").is_not_null()
        & pl.col("wpa").is_not_null()
    )
    state = MODULE._catch_state(passes)
    wp = MODULE._naive_wp(state.drop("flip", "ot_over", "ot_td", "second"), state["second"].to_numpy())
    raw = np.where(state["flip"].to_numpy(), 1.0 - wp, wp) - passes["wp_before_naive"].to_numpy()
    passes = passes.with_columns(pl.Series("raw", raw))
    clean = passes.filter(
        (pl.col("completion") == True)  # noqa: E712
        & (pl.col("penalty_flag") == False)  # noqa: E712
        & (pl.col("yards_after_catch") == 0)
        & (pl.col("period") <= 4)
    )
    assert clean.height > 500
    gap = (clean["raw"] - clean["wpa"]).abs().median()
    assert gap < 1e-3 and gap < 0.1 * clean["wpa"].abs().median()  # type: ignore[operator]
    assert np.corrcoef(passes["raw"].to_numpy(), passes["air_yards"].to_numpy())[0, 1] > 0.4


def test_resample_keeps_drives_whole(prepared_2026: pl.DataFrame) -> None:
    spec = MODULE._spec("split", 84, {})
    drawn = MODULE._resample(prepared_2026, np.random.default_rng(7), spec)
    key = ["pos_team_id", "game_key", "drive_key"]
    size = prepared_2026.drop_nulls("pos_team_id").group_by(key).len()
    mult = drawn.group_by(key).len().join(size, on=key, how="left", suffix="_orig")
    assert mult["len_orig"].null_count() == 0 and (mult["len"] % mult["len_orig"] == 0).all()
    assert drawn.select(key).unique().height < size.height


def test_2004_penalty_guard() -> None:
    """2004's feed has no penalty wording: penalties are only ``type.text == "Penalty"`` rows, and none of
    them reaches a model frame. If a reprocess adds the wording, the first assert fails: revisit the filter."""
    pbp, _, sched = _inputs("2004_w01_02")
    assert pbp.filter(pl.col("penalty_no_play") | pl.col("penalty_declined")).height == 0
    pen = pbp.filter(pl.col("type.text") == "Penalty")
    assert pen.height > 0
    assert pen.select(pl.any_horizontal("scrimmage_play", "pass", "rush").any()).item() is False
    prepared = MODULE._prepare(pbp.select(MODULE.PBP_COLUMNS).with_row_index("_row"), MODULE._fbs_flags(sched))
    pass_df, rush_df = MODULE._model_frames(prepared, MODULE._infer_qbs(MODULE._plays(prepared)), "qb")
    assert pass_df.height > 0 and rush_df.height > 0
    for frame in (pass_df, rush_df):
        assert frame.filter(pl.col("type.text") == "Penalty").height == 0


def test_fitted_constants() -> None:
    # tools/models/cfb_player_war/fit_catch_clock.py, catch_clock_report.md
    assert pytest.approx(5.0972, abs=1e-4) == MODULE._CFB_PASS_TIME_ELAPSED
    # the NFL calibration's mean coverage per key, as tools/models/cfb_player_war/depth_report.md prints it
    report = (Path(__file__).parents[2] / "tools/models/cfb_player_war/depth_report.md").read_text(encoding="utf-8")
    nfl_depth = {"rb_targets": 3, "wr_targets": 4, "te_targets": 2, "rb_rushes": 3, "wr_te_rushes": 1, "rec_targets": 9}
    for key, share in REPLACEMENT_SHARE.items():
        assert f"| {key} | {nfl_depth[key]} | {share:.3f} (" in report, key
    assert REPLACEMENT_SHARE == {
        "rb_targets": 0.957,
        "wr_targets": 0.921,
        "te_targets": 0.902,
        "rb_rushes": 0.965,
        "wr_te_rushes": 0.683,
        "rec_targets": 0.935,
    }


def _usage_share(table: pl.DataFrame, stat: str, k: int) -> float:
    ranked = table.sort([stat, "_order"], descending=[True, False])[stat]
    return float(ranked.head(k).sum() / ranked.sum())


def test_coverage_depth(prepared_2026: pl.DataFrame) -> None:
    """Each pool's depth is the fewest players whose usage reaches its share: the top k reach it, the top k - 1
    do not. Concentrating the usage (every RB target moved to the most-targeted RB) lowers the depth."""
    _, rosters, _ = _inputs("2026_w01_04")
    pass_df, rush_df = MODULE._model_frames(prepared_2026, MODULE._positions_frame(rosters), "pass")
    n = pl.concat([pass_df["posteam"], rush_df["posteam"]]).n_unique()
    depth = MODULE._coverage_depth(pass_df, rush_df, "pass", n)
    tables = CORE._position_tables(pass_df, rush_df, "pass")
    wr_te = pl.concat([tables["TE"], tables["WR"].with_columns(pl.col("_order") + tables["TE"].height)])
    pools = {
        "rb_targets": (tables["RB"], "targets"),
        "wr_targets": (tables["WR"], "targets"),
        "te_targets": (tables["TE"], "targets"),
        "rb_rushes": (tables["RB"], "rush_attempts"),
        "wr_te_rushes": (wr_te, "rush_attempts"),
    }
    for key, (table, stat) in pools.items():
        k = round(depth[key] * n)
        assert 1 < k < table.height, key
        assert _usage_share(table, stat, k) >= REPLACEMENT_SHARE[key] > _usage_share(table, stat, k - 1), key
        # the shared cut keeps exactly those k players above replacement
        assert len(CORE.league_replacement(table, stat, depth[key], n)) == table.height - k, key
    top = tables["RB"].sort(["targets", "_order"], descending=[True, False])["player_id"][0]
    rb = pass_df["receiver_position"].is_in(["RB", "FB"])
    piled = pass_df.with_columns(pl.when(rb).then(pl.lit(top)).otherwise(pl.col("receiver_id")).alias("receiver_id"))
    assert MODULE._coverage_depth(piled, rush_df, "pass", n)["rb_targets"] < depth["rb_targets"]
    qb = MODULE._coverage_depth(pass_df, rush_df, "qb", n)
    assert set(qb) == {"rec_targets"} and qb["rec_targets"] > depth["wr_targets"]


def test_pandas_return() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = cfb_player_war(*_inputs("2008_w01_04", max_week=1), return_as_pandas=True)
    assert isinstance(out, pd.DataFrame) and list(out.columns) == list(CFB_PLAYER_WAR_SCHEMA)


def _two_weeks() -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    return _inputs("2026_w01_04", max_week=2)


@pytest.fixture(scope="module")
def point_2026() -> pl.DataFrame:
    """2026 weeks 1-2 without resampling (spec section 8's slice for the interval tests)."""
    return cfb_player_war(*_two_weeks())


@pytest.fixture(scope="module")
def boot_2026() -> pl.DataFrame:
    with pytest.warns(UserWarning, match="n_boot=2"):
        return cfb_player_war(*_two_weeks(), n_boot=2, seed=11)


def test_interval_seeded_and_point_estimate_untouched(
    boot_2026: pl.DataFrame, point_2026: pl.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One drive resample per draw, the replacement pools found once per fit (split's, then the QBs' pass fit);
    the same seed gives the same result;
    ``war`` is the full-sample fit; every rated player has a ``war_sd``."""
    calls = {"_resample": 0, "_replacement": 0}
    for name in calls:
        real = getattr(MODULE, name)

        def counted(*args: object, _real: object = real, _name: str = name) -> object:
            calls[_name] += 1
            return _real(*args)  # type: ignore[operator]

        monkeypatch.setattr(MODULE, name, counted)
    with pytest.warns(UserWarning, match="n_boot=2"):
        again = cfb_player_war(*_two_weeks(), n_boot=2, seed=11)
    assert calls == {"_resample": 2, "_replacement": 2}
    assert boot_2026.equals(again), "same seed, different result"
    assert boot_2026["n_boot"].unique().to_list() == [2]
    rated = boot_2026.filter(pl.col("war").is_not_null())
    assert rated.height > 0 and rated["war_sd"].null_count() == 0
    assert (rated["war_lower"] <= rated["war_upper"]).all()
    assert boot_2026.select(["player_id", "war"]).equals(point_2026.select(["player_id", "war"]))


def test_interval_seeded_per_season(boot_2026: pl.DataFrame) -> None:
    """A season's interval does not depend on which other seasons are passed with it."""
    pbp, rosters, sched = _two_weeks()
    p24, r24, s24 = _inputs("2024_w01_04", max_week=1)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        together = cfb_player_war(
            pl.concat([p24, pbp], how="diagonal_relaxed"),
            pl.concat([r24, rosters], how="vertical_relaxed"),
            pl.concat([s24, sched], how="vertical_relaxed"),
            n_boot=2,
            seed=11,
        )
    assert together["season"].unique().sort().to_list() == [2024, 2026]
    assert together.filter(pl.col("season") == 2026).equals(boot_2026)


def test_thin_resample_is_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    real = MODULE._season_war
    calls = []

    # split fits twice per sample (split, then the QBs' pass fit): calls 1-2 are the point fit, call 3 opens the
    # first resample and is "too thin", so that resample stops there and the other two make 4 more calls
    def flaky(*a: object, **k: object) -> object:
        calls.append(1)
        if len(calls) == 3:
            raise ValueError("too thin")
        return real(*a, **k)  # type: ignore[arg-type]

    monkeypatch.setattr(MODULE, "_season_war", flaky)
    with pytest.warns(UserWarning, match="n_boot=3"), pytest.warns(UserWarning, match="1 of 3 2026 resamples"):
        war = cfb_player_war(*_two_weeks(), n_boot=3, seed=1)
    assert len(calls) == 7 and war["n_boot"].unique().to_list() == [2]
    defined = war.filter(pl.col("war").is_not_null())
    for c in ("war_sd", "war_lower", "war_upper"):
        assert defined[c].null_count() == 0, c


def test_every_resample_too_thin_keeps_point_estimates(
    point_2026: pl.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = MODULE._season_war

    def point_only(pass_df: pl.DataFrame, rush_df: pl.DataFrame, repl: object, spec: object) -> object:
        if repl is not None:  # every resample (they pass the fit's replacement pools)
            raise ValueError("too thin")
        return real(pass_df, rush_df, repl, spec)  # type: ignore[arg-type]

    monkeypatch.setattr(MODULE, "_season_war", point_only)
    with pytest.warns(UserWarning, match="n_boot=2"), pytest.warns(UserWarning, match="2 of 2 2026 resamples"):
        war = cfb_player_war(*_two_weeks(), n_boot=2)
    assert war.equals(point_2026.with_columns(pl.lit(0, dtype=pl.Int64).alias("n_boot")))


def test_unconverged_fit_warns(monkeypatch: pytest.MonkeyPatch) -> None:
    from dataclasses import replace

    real = MODULE.fit_varying_intercepts
    monkeypatch.setattr(MODULE, "fit_varying_intercepts", lambda *a, **k: replace(real(*a, **k), converged=False))
    with pytest.warns(RuntimeWarning, match="did not converge"):
        cfb_player_war(*_two_weeks())


def test_fractional_drive_id_raises() -> None:
    """A drive id whose Int64 cast changes it (1.5 truncates to 1) raises rather than merge two drives into one
    resampling cluster; a NaN reads null and whole floats pass."""
    with pytest.raises(ValueError, match="not integer ids"):
        MODULE._int_ids(pl.DataFrame({"d": [1.0, 1.5]}), "d")
    ok = pl.DataFrame({"d": [1.0, float("nan"), 2.0]})
    assert ok.select(MODULE._int_ids(ok, "d")).to_series().to_list() == [1, None, 2]


def test_game_ending_touchdown_keeps_the_result(prepared_2026: pl.DataFrame) -> None:
    """A touchdown on the game's last play at 0:00 of the fourth quarter that decides the game has no try (NCAA
    8-3-2-a): it keeps its chained WPA, the result minus its WP. One the try could still change (the scorer one
    point down after the six) is valued before the try as any other. 2026: 11 touchdowns end regulation, 10 of
    them decided."""
    real = pl.col("type.text").fill_null("") != "Timeout"
    last = prepared_2026.filter(real).group_by("game_id").agg(pl.col("_seq").max().alias("_seq"))
    row = (
        prepared_2026.join(last, on=["game_id", "_seq"])
        .filter(pl.col("wpa").is_not_null() & pl.col("wp_before_naive").is_not_null())
        .sort("game_id")
        .row(0, named=True)
    )
    game = prepared_2026.filter(pl.col("game_id") == row["game_id"]).drop("try_wpa")
    at = pl.col("_seq") == row["_seq"]

    def ending(trailing_by: int) -> dict:
        frame = game.with_columns(
            pl.when(at).then(pl.lit("Passing Touchdown")).otherwise(pl.col("type.text")).alias("type.text"),
            pl.when(at).then(4).otherwise(pl.col("period")).cast(game.schema["period"]).alias("period"),
            pl.when(at)
            .then(0)
            .otherwise(pl.col("end.TimeSecsRem"))
            .cast(game.schema["end.TimeSecsRem"])
            .alias("end.TimeSecsRem"),
            pl.when(at)
            .then(-trailing_by)
            .otherwise(pl.col("pos_score_diff_start"))
            .cast(game.schema["pos_score_diff_start"])
            .alias("pos_score_diff_start"),
        )
        return MODULE._touchdown_wpa(frame).filter(at).row(0, named=True)

    won = ending(3)
    assert won["wpa"] == row["wpa"] and won["try_wpa"] is None
    tied = ending(7)
    assert tied["try_wpa"] is not None and tied["wpa"] != pytest.approx(row["wpa"], abs=1e-9)


def test_sack_touchdown_is_a_sack(prepared_2026: pl.DataFrame) -> None:
    """A "Sack Touchdown" row is a sack in the models even when ``cfb_pbp``'s ``sack`` flag misses it (its
    ``sack_vec`` counts the type). No 2004-2026 release carries the type yet."""
    sack = prepared_2026.filter(pl.col("sack").fill_null(False) & pl.col("fbs_offense")).head(1)
    st = sack.with_columns(pl.lit(False).alias("sack"), pl.lit("Sack Touchdown").alias("type.text"))
    assert MODULE._plays(st)["_play"].to_list() == ["sack"]


def test_sack_touchdown_is_valued_as_a_defensive_touchdown(prepared_2026: pl.DataFrame) -> None:
    """A "Sack Touchdown" row is valued like any defensive touchdown, not cleared as a score with no touchdown
    type (which would drop the sack from the rush model)."""
    row = prepared_2026.filter(pl.col("type.text") == "Interception Return Touchdown")["_row"][0]
    frame = prepared_2026.drop("try_wpa")
    relabeled = frame.with_columns(
        pl.when(pl.col("_row") == row).then(pl.lit("Sack Touchdown")).otherwise(pl.col("type.text")).alias("type.text")
    )
    cols = ["wpa", "try_wpa"]
    want, got = (MODULE._touchdown_wpa(f).filter(pl.col("_row") == row).select(cols) for f in (frame, relabeled))
    assert got["wpa"].null_count() == 0
    assert got.equals(want)


def test_split_needs_air_yards_and_direction(prepared_2026: pl.DataFrame) -> None:
    """``auto`` picks ``split`` only when at least half the completions carry both what the split frame keeps a
    completion on (air yards and a pass direction); without directions it falls to ``pass``, and an explicit
    ``split`` raises."""
    assert MODULE._supported(2026, prepared_2026)[0] == "split"
    no_dir = prepared_2026.with_columns(
        pl.lit(None, dtype=prepared_2026.schema["pass_direction"]).alias("pass_direction")
    )
    assert MODULE._supported(2026, no_dir) == (
        "pass",
        "it has air yards and a pass direction on under half its completions",
    )
    pbp, rosters, sched = _two_weeks()
    pbp = pbp.with_columns(pl.lit(None, dtype=pbp.schema["pass_direction"]).alias("pass_direction"))
    with pytest.raises(ValueError, match="cannot fit model_set='split'"):
        cfb_player_war(pbp, rosters, sched, model_set="split")


def test_labels_come_from_the_frames_each_player_was_fit_on() -> None:
    """In ``split`` a receiver's name and team come from the split frames and a QB's from the pass frames."""

    def frames(team: str) -> tuple[pl.DataFrame, pl.DataFrame]:
        p = pl.DataFrame(
            {
                "passer_id": ["Q1"],
                "passer_player_name": [f"QB {team}"],
                "receiver_id": ["R1"],
                "receiver_player_name": [f"WR {team}"],
                "posteam": [team],
            }
        )
        r = pl.DataFrame(
            {
                "rusher_id": ["Q1"],
                "rusher_player_name": [f"QB {team}"],
                "passer_player_name": [None],
                "is_sack": [0],
                "posteam": [team],
            },
            schema_overrides={"passer_player_name": pl.String},
        )
        return p, r

    war = pl.DataFrame({"player_id": ["Q1", "R1"], "position": ["QB", "WR"]})
    got = MODULE._labels([frames("SPLIT"), frames("PASS")], war).sort("player_id")
    assert got.select("player_id", "team").rows() == [("Q1", "PASS"), ("R1", "SPLIT")]
    assert MODULE._labels([frames("PASS")], war).sort("player_id")["team"].to_list() == ["PASS", "PASS"]
