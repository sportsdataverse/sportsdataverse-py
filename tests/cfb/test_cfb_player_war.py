"""cfb_player_war on real ESPN CFB fixtures (``tests/cfb/fixtures/cfb_player_war/README.md``)."""

from __future__ import annotations

import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_player_war import CFB_PLAYER_WAR_SCHEMA, REPLACEMENT_DEPTH, cfb_player_war
from sportsdataverse.football.player_war import NO_TARGET

# the package re-exports the function under the module's name, so reach the module itself
MODULE = sys.modules["sportsdataverse.cfb.cfb_player_war"]

FIXTURES = Path(__file__).parent / "fixtures" / "cfb_player_war"
TAGS = {"2008_w01_04": "qb", "2024_w01_04": "pass", "2026_w01_04": "split"}


def _inputs(tag: str, max_week: int | None = None) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    season = int(tag[:4])
    pbp = pl.read_parquet(FIXTURES / f"pbp_{tag}.parquet")
    if max_week is not None:
        pbp = pbp.filter(pl.col("week") <= max_week)
    return (
        pbp,
        pl.read_parquet(FIXTURES / f"rosters_{season}.parquet"),
        pl.read_parquet(FIXTURES / f"schedule_{season}.parquet"),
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


@pytest.mark.parametrize("tag", list(TAGS))
def test_reml_fits_match_lme4(runs: dict, tag: str) -> None:
    """Every fit (3 in ``pass``, 4 in ``split``, 2 in ``qb``): rows fit, the REML criterion and every SD equal
    lme4's ``lmer`` on the same frame (``record_golden.R``)."""
    _, fits = runs[tag]
    models = pl.read_csv(FIXTURES / f"golden_lme4_{tag}_models.csv")
    assert len(fits) == models["fit"].n_unique() == {"qb": 2, "pass": 3, "split": 4}[TAGS[tag]]
    for i, fit in enumerate(fits):
        ref = models.filter(pl.col("fit") == i)
        sd = dict(zip(ref["term"], ref["sd"], strict=True))
        assert fit.n_obs == ref["nobs"][0], i
        assert fit.reml == pytest.approx(ref["reml"][0], abs=1e-6), i
        want = [sd[f"g{k}"] for k in range(len(fit.sd))]
        assert fit.sd == pytest.approx(want, abs=1e-3 * sd["Residual"]), i
        assert fit.sigma == pytest.approx(sd["Residual"], abs=1e-7), i
        assert fit.converged, i


def test_output_schema_and_model_sets(runs: dict) -> None:
    for tag, model_set in TAGS.items():
        war, _ = runs[tag]
        assert war.schema == pl.Schema(CFB_PLAYER_WAR_SCHEMA)
        assert war["model_set"].unique().to_list() == [model_set]
        assert war["n_teams"].n_unique() == 1 and war["war"].null_count() == 0
        positions = set(war["position"].unique())
        assert positions == ({"QB"} if model_set == "qb" else {"QB", "RB", "WR", "TE"}), tag
        assert war.filter(pl.col("player_id").is_null()).height == 0
        # the air / yac split exists only in split; pass_war is the sum there
        split = war.select(pl.col("air_war").null_count() + pl.col("yac_war").null_count()).item()
        assert (split == 0) == (model_set == "split")
        if model_set == "split":
            assert war["pass_war"].to_numpy() == pytest.approx((war["air_war"] + war["yac_war"]).to_numpy())
        assert war["war"].to_numpy() == pytest.approx((war["pass_war"] + war["rush_war"]).to_numpy())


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
    with pytest.raises(ValueError, match="not Float64"):
        cfb_player_war(pbp, rosters.with_columns(pl.col("athlete_id").cast(pl.Float64)), sched)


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
    charged to its passer: his ``air_ipa`` is lower than in a copy of the model frame without that play.
    (Dropping the pbp row would not test it: the chained WPA hands the swing to the play before.) 2026,
    where every passer SD is positive."""
    pbp, rosters, sched = _inputs("2026_w01_04", max_week=2)
    prepared = MODULE._prepare(pbp.select(MODULE.PBP_COLUMNS).with_row_index("_row"), MODULE._fbs_flags(sched))
    split = MODULE._derive_air_yac_wpa(prepared)
    pass_df, _ = MODULE._model_frames(split, MODULE._positions_frame(rosters), "split")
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
    before = base.filter(pl.col("player_id") == passer)["air_ipa"].item()
    after = dropped.filter(pl.col("player_id") == passer)["air_ipa"].item()
    assert after > before
    # nobody is credited with a target for it
    assert NO_TARGET not in base["player_id"].cast(pl.String).to_list()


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
    return MODULE._catch_state(pl.DataFrame({k: [v] for k, v in row.items()})).row(0, named=True)


def test_catch_state_branches() -> None:
    """Hand-checked: the state where the pass arrives, for each branch."""
    clock = {"half_secs": 1200 - 5.2546, "game_secs": 2100 - 5.2546, "period": 2.0, "season": 2026.0}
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
            **clock,
        }
    )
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
    """Per complete game with every WP present, the home chained WPA sums to the result minus the opening WP."""
    real = prepared_2026.filter(pl.col("type.text") != "Timeout")
    home = pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId")).then(pl.col("wpa")).otherwise(-pl.col("wpa"))
    games = (
        real.group_by("game_id")
        .agg(
            home.sum().alias("total"),
            pl.col("wpa").null_count().alias("nulls"),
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
    assert games["total"].to_numpy() == pytest.approx((games["result"] - games["open"]).to_numpy(), abs=1e-9)


def test_resample_keeps_drives_whole(prepared_2026: pl.DataFrame) -> None:
    spec = MODULE._spec("split", 84)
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
    assert pytest.approx(5.2546, abs=1e-4) == MODULE._CFB_PASS_TIME_ELAPSED
    # tools/models/cfb_player_war/derive_depth.py, depth_report.md
    assert {
        "rb_targets": 3.0,
        "wr_targets": 4.55,
        "te_targets": 1.51,
        "rb_rushes": 3.57,
        "wr_te_rushes": 0.77,
        "rec_targets": pytest.approx(9.06),
    } == REPLACEMENT_DEPTH


def test_pandas_return() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        out = cfb_player_war(*_inputs("2008_w01_04", max_week=1), return_as_pandas=True)
    assert isinstance(out, pd.DataFrame) and list(out.columns) == list(CFB_PLAYER_WAR_SCHEMA)
