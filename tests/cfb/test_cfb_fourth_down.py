"""Offline artifact-gated tests for the cfb4th 4th-down decision surface.

These run against the bundled EP / WP-spread / fd models (+ the bundled punt
distribution) on synthetic 4th-down rows -- no network. The field-goal
assertions are gated on ``FG_MODEL_AVAILABLE`` so the suite stays green whether
or not the cfb4th GAM has been converted + bundled.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
import pytest

from sportsdataverse.cfb.cfb_fourth_down import (
    FG_MODEL_AVAILABLE,
    _load_fd_model,
    get_4th_down_probs,
    get_fg_wp,
    get_go_wp,
    get_punt_wp,
)

# The fourth-down yards model is download-on-demand (~16 MB, not bundled); the
# go / combiner / pipeline tests need it. Gate them so the suite stays green
# offline (no cache + no network).
try:
    _load_fd_model()
    FD_MODEL_AVAILABLE = True
# Any load failure (offline, no cache, no xgboost) skips these tests.
except Exception:  # pragma: no cover  # noqa: BLE001 -- any load failure skips
    FD_MODEL_AVAILABLE = False

requires_fd = pytest.mark.skipif(
    not FD_MODEL_AVAILABLE, reason="fd_model unavailable (download-on-demand; offline + no cache)"
)

PROB_COLS = [
    "go_wp",
    "first_down_prob",
    "wp_succeed",
    "wp_fail",
    "punt_wp",
    "fg_wp",
    "fg_make_prob",
    "make_fg_wp",
    "miss_fg_wp",
]


def _row(
    down=4,
    dist=2,
    ytg=45,
    sd=0,
    tsr=900,
    adj=900,
    period=2,
    home=1.0,
    recv=1.0,
    pto=3,
    dto=3,
    season=2022,
    ou=55.5,
    hsp=-3.0,
    spread=-3.0,
):
    return {
        "start.down": down,
        "start.distance": dist,
        "start.yardsToEndzone": ytg,
        "start.pos_team_spread": spread,
        "pos_score_diff_start": sd,
        "start.TimeSecsRem": tsr,
        "start.adj_TimeSecsRem": adj,
        "start.pos_team_receives_2H_kickoff": recv,
        "start.posTeamTimeouts": pto,
        "start.defPosTeamTimeouts": dto,
        "start.is_home": home,
        "period": period,
        "season": season,
        "overUnder": ou,
        "homeTeamSpread": hsp,
    }


@pytest.fixture()
def fourth_down_rows():
    return pl.DataFrame(
        [
            _row(4, 2, 45, sd=0),  # midfield 4th & 2, tied
            _row(4, 1, 2, sd=-3),  # 4th & goal at 2, down 3
            _row(4, 8, 25, sd=7),  # 4th & 8 at opp 25 (FG range), up 7
            _row(4, 5, 80, sd=0),  # 4th & 5 at own 20
            _row(4, 1, 5, sd=0),  # 4th & 1 at opp 5
        ]
    )


def _assert_prob_bounds(df):
    for c in PROB_COLS:
        if c not in df.columns:
            continue
        v = df[c].to_numpy().astype(float)
        finite = v[np.isfinite(v)]
        if len(finite):
            assert finite.min() >= -1e-9, (c, finite.min())
            assert finite.max() <= 1 + 1e-9, (c, finite.max())


@requires_fd
def test_go_wp_columns_present_and_bounded(fourth_down_rows):
    out = get_go_wp(fourth_down_rows)
    for c in ("go_wp", "first_down_prob", "wp_succeed", "wp_fail"):
        assert c in out.columns
    # go_wp is always defined
    assert np.isfinite(out["go_wp"].to_numpy()).all()
    _assert_prob_bounds(out)


def test_punt_wp_bounded_and_unsupported_is_nan(fourth_down_rows):
    out = get_punt_wp(fourth_down_rows)
    assert "punt_wp" in out.columns
    _assert_prob_bounds(out)
    # punt distribution covers yards_to_goal 31..99; goal-line plays (ytg < 31)
    # have no support and must be NaN (matches cfb4th left-join NA).
    ytg = fourth_down_rows["start.yardsToEndzone"].to_numpy()
    punt = out["punt_wp"].to_numpy().astype(float)
    assert np.isnan(punt[ytg < 31]).all()
    assert np.isfinite(punt[ytg >= 31]).all()


@requires_fd
def test_go_wp_tracks_first_down_prob():
    # same yard line, increasing distance: first_down_prob falls monotonically
    # and go_wp tracks it (positive correlation) in a tied game.
    rows = pl.DataFrame([_row(4, d, 50, sd=0) for d in (1, 2, 5, 10, 15)])
    g = get_go_wp(rows)
    fdp = g["first_down_prob"].to_numpy()
    assert np.all(np.diff(fdp) <= 1e-6), "first_down_prob should decrease with distance"
    corr = np.corrcoef(g["first_down_prob"].to_numpy(), g["go_wp"].to_numpy())[0, 1]
    assert corr > 0.5, f"go_wp should track first_down_prob (corr={corr:.3f})"


@requires_fd
def test_get_4th_down_probs_recommendation_membership(fourth_down_rows):
    out = get_4th_down_probs(fourth_down_rows)
    for c in (
        "go_wp",
        "punt_wp",
        "fg_wp",
        "fourth_down_recommendation",
        "go_wp_diff",
        "punt_wp_diff",
        "fg_wp_diff",
        "go_boost",
    ):
        assert c in out.columns
    _assert_prob_bounds(out)
    recs = out["fourth_down_recommendation"].dropna().unique().tolist()
    assert set(recs) <= {"go", "punt", "field_goal"}, recs
    # the recommended option's *_wp_diff is 0 (it is the argmax); others <= 0.
    for _, r in out.iterrows():
        rec = r["fourth_down_recommendation"]
        if rec is None or (isinstance(rec, float) and np.isnan(rec)):
            continue
        diff = {"go": r["go_wp_diff"], "punt": r["punt_wp_diff"], "field_goal": r["fg_wp_diff"]}[rec]
        assert abs(diff) < 1e-9, (rec, diff)
        for k, v in (("go", r["go_wp_diff"]), ("punt", r["punt_wp_diff"]), ("field_goal", r["fg_wp_diff"])):
            if np.isfinite(v):
                assert v <= 1e-9, (k, v)


def test_empty_input_returns_empty_decision_cols():
    empty = pl.DataFrame(schema={k: pl.Float64 for k in _row().keys()})
    out = get_4th_down_probs(empty)
    assert len(out) == 0
    assert "fourth_down_recommendation" in out.columns


@pytest.mark.skipif(not FG_MODEL_AVAILABLE, reason="cfb4th FG model not bundled")
def test_fg_make_prob_decreases_with_distance():
    # fg_make_prob should fall as the kick gets longer (yards_to_goal grows).
    rows = pl.DataFrame([_row(4, 10, ytg) for ytg in (3, 10, 17, 25, 33)])
    fg = get_fg_wp(rows)
    p = fg["fg_make_prob"].to_numpy().astype(float)
    assert np.all(np.diff(p) <= 1e-6), f"fg_make_prob should decrease with distance: {p}"


@pytest.mark.skipif(not FG_MODEL_AVAILABLE, reason="cfb4th FG model not bundled")
@pytest.mark.parametrize("era", range(4))
def test_bundled_fg_model_never_rises_with_distance(era):
    """Every yard 1-55 in every era (#1632): the 2026-12-01 booster rose at 33 and 44 yards in every era, 56 in the current one."""
    from xgboost import DMatrix

    from sportsdataverse.cfb import cfb_fourth_down

    booster = cfb_fourth_down.fg_model
    feats = list(booster.feature_names)
    assert feats == ["yards_to_goal", "era0", "era1", "era2", "era3"]
    grid = np.zeros((55, 5))
    grid[:, 0], grid[:, 1 + era] = np.arange(1, 56), 1.0
    p = booster.predict(DMatrix(grid, feature_names=feats))
    assert np.isfinite(p).all()
    rises = [int(y) + 17 for y, d in zip(range(2, 56), np.diff(p)) if d > 0]
    assert not rises, f"era{era}: make probability rises at kick distances {rises}"


@pytest.mark.skipif(not FG_MODEL_AVAILABLE, reason="cfb4th FG model not bundled")
def test_bundled_fg_model_was_fit_with_min_child_weight_5():
    """Leaf hessian cover is >= min_child_weight, and the booster keeps no training params (#1632).

    The smallest leaf is 5.19 here and was 30.23 at the 2026-12-01 min_child_weight 30, so [5, 10)
    pins 5 against 10 or more.
    """
    import re

    from sportsdataverse.cfb import cfb_fourth_down

    dump = "".join(cfb_fourth_down.fg_model.get_dump(with_stats=True))
    covers = [float(c) for c in re.findall(r"leaf=[^,]+,cover=([0-9.eE+-]+)", dump)]
    assert covers and 5 <= min(covers) < 10


@pytest.mark.skipif(not FG_MODEL_AVAILABLE, reason="cfb4th FG model not bundled")
def test_fg_make_prob_is_float64():
    # xgboost predicts float32; kept as float32, the 0.9 clamp and fg_wp's (1 - make_prob) round in
    # float32 too (NumPy 2 scalar promotion), ~3e-8 that go_boost multiplies by 100.
    rows = pl.DataFrame([_row(4, 10, ytg) for ytg in (10, 36, 45)])
    fg = get_fg_wp(rows)
    for c in ("fg_make_prob", "fg_wp"):
        assert fg[c].dtype == np.float64, c


@pytest.mark.skipif(FG_MODEL_AVAILABLE, reason="FG model present; null-path test only when absent")
def test_fg_columns_null_when_model_absent(fourth_down_rows):
    fg = get_fg_wp(fourth_down_rows)
    for c in ("fg_make_prob", "make_fg_wp", "miss_fg_wp", "fg_wp"):
        assert fg[c].isna().all(), c


@requires_fd
def test_cfb_play_process_add_fourth_down_probs_synthetic(monkeypatch):
    """The CFBPlayProcess method writes decision columns onto 4th-down rows.

    Drives a minimal synthetic processed-plays state through
    ``add_fourth_down_probs`` without touching the network: we set
    ``self.plays_json`` directly and mark the pipeline as already run.
    """
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    proc = CFBPlayProcess(gameId=1)
    proc.ran_pipeline = True
    proc.json = {"plays": []}
    proc.plays_json = [
        _row(4, 2, 45, sd=0),
        _row(1, 10, 60, sd=0),  # not 4th down -> decision cols null
        _row(4, 5, 80, sd=0),
    ]
    out = proc.add_fourth_down_probs()
    assert "fourth_down_recommendation" in out.columns
    assert "go_wp" in out.columns
    fourth = out.filter(pl.col("start.down") == 4)
    non_fourth = out.filter(pl.col("start.down") != 4)
    assert fourth.height == 2
    # 4th-down rows have a finite go_wp; non-4th rows are null
    assert fourth["go_wp"].is_not_null().all()
    assert non_fourth["go_wp"].is_null().all()
    recs = fourth["fourth_down_recommendation"].drop_nulls().unique().to_list()
    assert set(recs) <= {"go", "punt", "field_goal"}


@requires_fd
def test_add_fourth_down_probs_idempotent_after_pipeline():
    """run_processing_pipeline() appends the decision columns by default, so the
    documented run_processing_pipeline(); add_fourth_down_probs() flow re-enters
    with them already present. The re-score must overwrite cleanly (no suffixed
    ``*_right`` duplicate columns) and expose ``go_boost`` (schema parity with the
    integrated pipeline path)."""
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    proc = CFBPlayProcess(gameId=1)
    proc.ran_pipeline = True
    proc.json = {"plays": []}
    # a 4th-down row already carrying (stale) decision columns, as if the pipeline ran
    stale = {**_row(4, 2, 45, sd=0)}
    for c in CFBPlayProcess._FOURTH_DOWN_DECISION_COLS:
        stale[c] = "punt" if c == "fourth_down_recommendation" else 0.123
    proc.plays_json = [stale, _row(1, 10, 60, sd=0)]
    out = proc.add_fourth_down_probs()
    assert [c for c in out.columns if c.endswith("_right")] == [], "stale decision cols not overwritten cleanly"
    assert "go_boost" in out.columns
    # the 4th-down row was actually re-scored, not left at the stale sentinel
    assert out.filter(pl.col("start.down") == 4)["go_wp"][0] != 0.123


@pytest.mark.skipif(not FG_MODEL_AVAILABLE, reason="FG model absent")
def test_fg_make_prob_requires_season_when_era_aware():
    """The era-aware fg_model must fail loudly (not silently zero the era dummies)
    when ``season`` is missing from the input frame."""
    from sportsdataverse.cfb.cfb_fourth_down import fg_model

    fnames = fg_model.feature_names or []
    if not any(str(f).startswith("era") for f in fnames):
        pytest.skip("bundled fg_model is not era-aware")
    rows = pl.DataFrame([_row(4, 2, 45)]).drop("season")
    with pytest.raises(ValueError, match="season"):
        get_fg_wp(rows)


# --------------------------------------------------------------------------- #
# End-game clamp perspective (#395)
#
# cfb4th applies end_game_fn to the ALREADY-FLIPPED frame, so the rule reads
# "the team now holding the ball leads, and the team it took the ball from is
# out of timeouts, so whoever is asking loses". Feeding the pre-play team's own
# columns inverts it and pins the team that is AHEAD to zero.
#
# None of these raise when inverted -- they return a confident wrong number, so
# each is asserted directionally rather than against a fixture value.
# --------------------------------------------------------------------------- #


def _late(**kw):
    """A Q4 row with a minute left, the possessing team out of timeouts."""
    base = dict(period=4, tsr=60, adj=60, pto=0, dto=3)
    base.update(kw)
    return pl.DataFrame([_row(**base)])


def test_punt_clamp_pins_the_trailing_team_not_the_leading_one():
    # Punting team out of timeouts, 60s left in Q4. Trailing: you punt, they
    # kneel it out, you lose. Leading: you are still winning.
    trailing = get_punt_wp(_late(dist=10, ytg=50, sd=-3))["punt_wp"].to_numpy()[0]
    leading = get_punt_wp(_late(dist=10, ytg=50, sd=3))["punt_wp"].to_numpy()[0]
    assert trailing < 0.01, trailing
    assert leading > 0.5, leading
    # The inverted form produced exactly this pair the other way round:
    # trailing 0.0999 (unclamped) and leading 0.0 (pinned).
    assert leading > trailing


def test_punt_clamp_does_not_fire_with_timeouts_or_outside_the_fourth():
    trailing_no_to = get_punt_wp(_late(dist=10, ytg=50, sd=-3))["punt_wp"].to_numpy()[0]
    # Timeouts in hand: still a game.
    with_to = get_punt_wp(_late(dist=10, ytg=50, sd=-3, pto=3))["punt_wp"].to_numpy()[0]
    assert with_to > trailing_no_to
    # cfb4th's end_game_fn is gated on period == 4.
    second_qtr = get_punt_wp(pl.DataFrame([_row(dist=10, ytg=50, sd=-3, period=2, tsr=60, adj=1860, pto=0)]))[
        "punt_wp"
    ].to_numpy()[0]
    assert second_qtr > trailing_no_to


@pytest.mark.skipif(not FG_MODEL_AVAILABLE, reason="fg_model not bundled")
def test_fg_clamp_does_not_zero_a_team_that_is_ahead():
    # A team kicking a field goal while up 3 with a minute left is not a team
    # with zero chance of winning. The inverted clamp collapsed BOTH branches
    # (make and miss) to 0, so fg_wp was 0 as well.
    leading = get_fg_wp(_late(dist=10, ytg=20, sd=3))
    assert leading["make_fg_wp"].to_numpy()[0] > 0.5
    assert leading["miss_fg_wp"].to_numpy()[0] > 0.5
    assert leading["fg_wp"].to_numpy()[0] > 0.5

    # Trailing by 3, a MISS hands it over to a team that can kneel it out.
    trailing = get_fg_wp(_late(dist=10, ytg=20, sd=-3))
    assert trailing["miss_fg_wp"].to_numpy()[0] < 0.01
    # ...but making it ties the game, so that branch must not be clamped.
    assert trailing["make_fg_wp"].to_numpy()[0] > 0.1


@requires_fd
def test_go_fail_clamp_pins_the_turnover_that_loses_the_lead():
    # After a turnover the resulting frame's differential is already negated, so
    # `> 0` means the team that just TOOK the ball leads. Reading it as `< 0`
    # pinned a team that turned it over WHILE AHEAD to a certain loss.
    #
    # The clamp needs the OFFENSE's own timeouts at 0: after the turnover
    # new_def_to is the offense's pre-play count. Setting dto=0 instead leaves
    # new_def_to == 3 and the clamp never fires at all -- a test written that
    # way passes with either sign.
    leading = get_go_wp(_late(dist=1, ytg=50, sd=3, pto=0, dto=3))
    trailing = get_go_wp(_late(dist=1, ytg=50, sd=-3, pto=0, dto=3))
    assert leading["wp_fail"].to_numpy()[0] > 0.5
    assert trailing["wp_fail"].to_numpy()[0] == pytest.approx(0.0, abs=1e-9)


def test_return_touchdown_keeps_the_punting_teams_own_lead():
    # cfb4th: -(flipped) - 7 == orig - 7. The double negation reduced to
    # -orig - 7, turning a 10-point lead into a 17-point deficit. Return-TD rows
    # carry <1% of the mass on average, so this is asserted on the arithmetic directly
    # rather than through an aggregate that would hide it.
    orig = np.array([10.0, -4.0, 0.0])
    flipped = -orig
    assert np.allclose(-flipped - 7.0, orig - 7.0)
    assert not np.allclose(-(-flipped) - 7.0, orig - 7.0)


# --------------------------------------------------------------------------- #
# Input contract (#395)
# --------------------------------------------------------------------------- #


def test_missing_required_column_names_itself():
    # _to_pandas used to substitute NaN for an absent column. The NaN poisoned
    # the turnover bucketing, the pivot came back missing a bucket, and the
    # caller died several frames later with "'float' object has no attribute
    # 'to_numpy'" -- naming neither the column nor the frame.
    frame = pl.DataFrame([_row()]).drop("start.distance")
    with pytest.raises(KeyError, match="start.distance"):
        get_go_wp(frame)


def test_optional_odds_columns_are_still_optional():
    # overUnder / homeTeamSpread have a documented fallback in _posteam_total,
    # so they must NOT be caught by the required-column check.
    frame = pl.DataFrame([_row()]).drop(["overUnder", "homeTeamSpread"])
    out = get_punt_wp(frame)
    assert "punt_wp" in out.columns


@requires_fd
def test_go_path_requires_season_like_the_fg_path_does():
    # The FG path has always raised here. The GO path fed the same NaN straight
    # into _era_onehot, so every era dummy came out 0 -- not a valid one-hot --
    # and fd_model scored against a rule era that never existed, returning a
    # plausible 76-class distribution with nothing to flag it.
    rows = pl.DataFrame([_row(4, 2, 45)]).drop("season")
    with pytest.raises(ValueError, match="season"):
        get_go_wp(rows)


def test_return_touchdown_rows_clamp_toward_a_win_not_a_loss():
    # A punt return TD hands the ball straight back, so on those rows `wp` is
    # already the punting team's and possession never changed. cfb4th clamps
    # every row to 0, which pins a punting team still LEADING after conceding
    # the score to a certain loss. Those rows must clamp to 1 instead.
    #
    # Asserted through the clamp helper directly: return-TD rows carry under
    # 1% of the punt distribution's mass, so an aggregate would hide the sign.
    from sportsdataverse.cfb.cfb_fourth_down import _end_game_clamp

    wp = np.array([0.5])
    lead, adj, period, def_to = (
        np.array([3.0]),
        np.array([60.0]),
        np.array([4.0]),
        np.array([0.0]),
    )
    assert _end_game_clamp(wp, lead, adj, period, def_to) == pytest.approx(0.0)
    assert _end_game_clamp(wp, lead, adj, period, def_to, value=1.0) == pytest.approx(1.0)
    # Trailing is not a kneel-out for anyone, whichever value is passed.
    trailing = np.array([-3.0])
    assert _end_game_clamp(wp, trailing, adj, period, def_to, value=1.0) == pytest.approx(0.5)


def test_punt_path_itself_routes_return_touchdowns_to_the_winning_clamp(monkeypatch):
    # The helper-level test above pins the clamp's arithmetic but never runs the
    # `return_td` selector inside get_punt_wp, so a regression to value=0.0
    # there would not fail it. Swap the empirical distribution for a certain
    # return touchdown: punt_wp is then decided entirely by that branch, and the
    # small-share problem that forced the helper-level test disappears.
    from sportsdataverse.cfb import cfb_fourth_down as m

    monkeypatch.setattr(
        m,
        "punt_distribution",
        pl.DataFrame({"yards_to_goal": [50], "yards_to_goal_end": [100], "pct": [1.0]}),
    )
    late = dict(period=4, tsr=60, adj=60, dist=10, ytg=50, dto=0)

    # Up 10, concede the return TD -> still up 3, and the receiving team has no
    # timeouts left to stop the clock, so the punting team kneels out a win.
    lead = get_punt_wp(pl.DataFrame([_row(sd=10, pto=3, **late)]))
    assert lead["punt_wp"].to_numpy()[0] == pytest.approx(1.0)

    # Up only 3, the same return TD puts them behind, so nothing is clamped.
    behind = get_punt_wp(pl.DataFrame([_row(sd=3, pto=3, **late)]))
    assert behind["punt_wp"].to_numpy()[0] < 1.0


@requires_fd
@pytest.mark.filterwarnings("error::RuntimeWarning")
def test_go_wp_is_nan_for_a_play_with_no_yard_line(fourth_down_rows):
    """A null yards_to_goal used to be cast to int64 (a garbage gain); the other plays are unchanged."""
    rows = pl.concat([fourth_down_rows, pl.DataFrame([_row(4, 2, None)], schema=fourth_down_rows.schema)])
    out = get_go_wp(rows)
    alone = get_go_wp(fourth_down_rows)
    for c in ("go_wp", "first_down_prob", "wp_succeed", "wp_fail"):
        assert np.isnan(out[c].iloc[-1]), c
        np.testing.assert_allclose(out[c].to_numpy()[:-1], alone[c].to_numpy(), err_msg=c)


# --------------------------------------------------------------------------- #
# cfb4th oracle (gap-C-124; ledger gate fourth-down-oracles-committed)
# --------------------------------------------------------------------------- #
# The committed slice is cfb4th 0.1.2 `add_4th_probs()` (R 4.6.1) on 500 seeded 2023
# fourth downs of cfbfastR::load_cfb_pbp(2023) (cfb4th_* columns), joined on the
# play-state key to the sdv-py `load_cfb_pbp([2023])` release inputs the Python
# surface reads (302 rows; 293 with a finite oracle); provenance in
# tests/cfb/fixtures/README.md. Floors are the values measured on the slice
# (2026-10-11, `get_4th_down_probs(slice)` vs the cfb4th columns), rounded to the
# safe side at 1e-4 and never lowered except on the owner's approval (the 2026-12-01 retrain, the R3 refit and the
# 2026-12-12 FG refit (#1632) re-baselined the bounds noted per row below; investigated and re-measured in #1449). The surface is spread-sign-critical (the
# live run: cfbfastR's opposite-sign `spread` collapses go_wp corr to 0.39), which a
# bounds-only test cannot see; the level floors also catch an affine bias that keeps
# the correlation at 1.0.
CFB4TH_SLICE = Path(__file__).resolve().parent / "fixtures" / "cfb4th_2023_slice.csv"
CFB4TH_FLOORS = {
    # column: (min corr, max MAE, max |diff|, min comparable rows)   measured corr / MAE / max
    # Measured 2026-12-01 on the retrained boosters (2004-2026), with the get_go_wp 2H-flag toggle fixed and the
    # slice's 2H-kickoff flag regenerated to the published definition (it carried the retired `1 - is_home`).
    # Every bound is the rule above (measured, safe side at 1e-4); all are tighter than before the retrain except
    # punt_wp max and go_boost MAE/max, re-baselined on the owner's approval for the full CFB retrain. Those three
    # are disagreement with cfb4th, not an input error: cfbfastR's flag (cfb4th's input) equals the regenerated
    # flag on 169 of 170 first-half rows but never resets at halftime (1 on 67 of 132 second-half rows).
    # pre-retrain bounds: go_wp 0.995 / 0.0171 / 0.1298, fg_wp 0.995 / 0.0183 / 0.1368,
    # punt_wp 0.995 / 0.0211 / 0.1517, go_boost 0.773 / 0.9097 / 6.7208
    # 2026-12-02 R3 fd refit (cfbfastR-cfb-data models/fourth_down/PREREG_fd_refit_r3.md; non-inferior to the previous
    # booster on the 2026 holdout): go_wp MAE, go_boost corr and go_boost MAE re-baselined on the owner's approval to
    # the values measured on the refit. This is parity with cfb4th's separate 2014-2020 R model, not a quality bound;
    # R3's holdout gate scores real outcomes. Before R3: go_wp 0.0142 MAE; go_boost 0.7815 corr / 0.9871 MAE.
    # 2026-12-12 fg_model refit (#1632, owner-approved: monotone in distance, min_child_weight 5): fg_wp MAE and
    # go_boost MAE re-baselined to the values measured on it (cfb4th scores FG with its own older model).
    # Before it: fg_wp 0.0157 MAE (0.015679), go_boost 0.9994 MAE (0.999372).
    # 2026-12-30 punt table (tools/fit_cfb_punt_distribution.py, owner-approved): punt_wp MAE and max, and go_boost corr
    # re-baselined to the values measured on it. cfb4th reads its own older table; on real 2026 punts the new one is
    # closer. Before it: punt_wp 0.0180 MAE (0.017954) and 0.1621 max (0.162050),
    # go_boost 0.7766 corr (0.77674).
    "go_wp": (0.9981, 0.0143, 0.1136, 290),  # 0.99815 / 0.014229 / 0.113066 (n=293, R3)
    "fg_wp": (0.9976, 0.0158, 0.1163, 290),  # 0.99769 / 0.015730 / 0.116208 (n=293, #1632 FG refit)
    "punt_wp": (0.9969, 0.0181, 0.1622, 215),  # 0.99691 / 0.018065 / 0.162112 (n=218)
    "go_boost": (0.7752, 1.0000, 6.8780, 290),  # 0.77526 / 0.997788 / 6.864600 (first difference, pct-pts)
}


@pytest.fixture(scope="module")
def cfb4th_scored():
    s = pl.read_csv(CFB4TH_SLICE, schema_overrides={"game_id": pl.Utf8, "id": pl.Utf8})
    assert s.height == 302 and (s["start.down"] == 4).all()
    return get_4th_down_probs(s)


@requires_fd
def test_fourth_down_options_follow_play_order_with_repeated_index(cfb4th_scored):
    """Use the same oracle plays through both backends, including an empty slice."""
    plays = pl.read_csv(CFB4TH_SLICE, schema_overrides={"game_id": pl.Utf8, "id": pl.Utf8})
    rows = plays.to_pandas()
    rows.index = rows["game_id"]
    assert rows.index.has_duplicates
    pd.testing.assert_frame_equal(get_4th_down_probs(rows), cfb4th_scored, check_exact=True)
    pd.testing.assert_frame_equal(get_4th_down_probs(rows.iloc[:0]), get_4th_down_probs(plays.head(0)))


@requires_fd
@pytest.mark.parametrize("col", list(CFB4TH_FLOORS))
def test_cfb4th_oracle_2023(cfb4th_scored, col):
    """Real 2023 fourth downs vs cfb4th: correlation AND level floors per component."""
    min_corr, max_mae, max_abs, min_n = CFB4TH_FLOORS[col]
    a = np.asarray(cfb4th_scored[col], dtype=float)
    b = np.asarray(cfb4th_scored[f"cfb4th_{col}"], dtype=float)
    k = np.isfinite(a) & np.isfinite(b)
    assert k.sum() >= min_n, f"{col}: only {k.sum()} comparable rows"
    d = np.abs(a[k] - b[k])
    corr = np.corrcoef(a[k], b[k])[0, 1]
    assert corr >= min_corr, f"{col} corr={corr:.5f} below {min_corr}"
    assert d.mean() <= max_mae, f"{col} MAE={d.mean():.6f} above {max_mae}"
    assert d.max() <= max_abs, f"{col} max|diff|={d.max():.6f} above {max_abs}"
    print("CFB4TH_ORACLE_OK", col, round(corr, 5), round(d.mean(), 6), round(d.max(), 6))


# --------------------------------------------------------------------------- #
# Kickoff touchback spot by season in the decision surfaces (plan task 3.11, R829-5)
# --------------------------------------------------------------------------- #
# Every post-score kickoff in the go / punt / fg / two-point states is a touchback at
# TOUCHBACK_YARDLINE_BY_SEASON: 80 to go through 2011, 75 from 2012 (cfb4th uses 75
# for every season). The spy records the yards_to_goal each state hands the EP model.


def _spy_ep(monkeypatch, module):
    seen = []
    real = module._predict_ep

    def spy(state):
        seen.append(state["yards_to_goal"].to_numpy(dtype=float).copy())
        return real(state)

    monkeypatch.setattr(module, "_predict_ep", spy)
    return seen


@pytest.mark.parametrize(("season", "spot"), [(2011, 80), (2012, 75)])
@pytest.mark.skipif(not FG_MODEL_AVAILABLE, reason="fg_model not bundled")
def test_fg_make_state_kicks_off_to_the_seasons_touchback(monkeypatch, season, spot):
    from sportsdataverse.cfb import cfb_fourth_down as m

    seen = _spy_ep(monkeypatch, m)
    get_fg_wp(pl.DataFrame([_row(4, 8, 25, season=season)]))
    assert seen[0].tolist() == [spot]  # the first EP call scores the made-FG kickoff state


@pytest.mark.parametrize(("season", "spot"), [(2011, 80), (2012, 75)])
def test_punt_return_touchdown_kicks_off_to_the_seasons_touchback(monkeypatch, season, spot):
    from sportsdataverse.cfb import cfb_fourth_down as m

    monkeypatch.setattr(
        m, "punt_distribution", pl.DataFrame({"yards_to_goal": [50], "yards_to_goal_end": [100], "pct": [1.0]})
    )
    seen = _spy_ep(monkeypatch, m)
    get_punt_wp(pl.DataFrame([_row(4, 10, 50, season=season)]))
    assert seen[0].tolist() == [spot]


@requires_fd
@pytest.mark.parametrize(("season", "spot"), [(2011, 80), (2012, 75)])
def test_go_touchdown_kicks_off_to_the_seasons_touchback(monkeypatch, season, spot):
    from sportsdataverse.cfb import cfb_fourth_down as m

    seen = _spy_ep(monkeypatch, m)
    get_go_wp(pl.DataFrame([_row(4, 1, 1, season=season)]))
    # 4th and goal at the 1: a gain is a touchdown (-> kickoff touchback), anything else a
    # turnover on downs at 89-100 to go, so every state under 85 is the touchback.
    kickoffs = {y for y in seen[0].tolist() if y < 85}
    assert kickoffs == {spot}


@requires_fd
@pytest.mark.parametrize(("period", "recv", "flipped_recv"), [(2, 0.0, 1.0), (2, 1.0, 0.0), (3, 0.0, 0.0)])
def test_go_branch_toggles_the_2h_kickoff_flag_for_the_new_offense(monkeypatch, period, recv, flipped_recv):
    """A first-half failed go (or a touchdown) hands the ball over, so the other team's flag is the
    opposite one; in the second half nobody is still waiting for that kickoff. Two sequential
    np.where calls flipped every 0 -> 1 straight back to 0 (2026-12-01 gate investigation)."""
    from sportsdataverse.cfb import cfb_fourth_down as m

    seen = []
    real = m._predict_wp

    def spy(state, ep):
        seen.append(state[["is_home", "pos_team_receives_2H_kickoff"]].to_numpy(dtype=float).copy())
        return real(state, ep)

    monkeypatch.setattr(m, "_predict_wp", spy)
    get_go_wp(pl.DataFrame([_row(4, 10, 50, period=period, home=1.0, recv=recv)]))
    rows = np.concatenate(seen)
    kept, flipped = rows[rows[:, 0] == 1.0], rows[rows[:, 0] == 0.0]
    assert len(kept) and len(flipped)  # conversions keep the ball, failures and touchdowns flip it
    assert set(kept[:, 1]) == {recv}
    assert set(flipped[:, 1]) == {flipped_recv}


@pytest.mark.parametrize(("season", "spot"), [(2011, 80), (2012, 75)])
def test_two_point_states_kick_off_to_the_seasons_touchback(monkeypatch, season, spot):
    from sportsdataverse.cfb import cfb_two_point as m

    seen = _spy_ep(monkeypatch, m)
    m.get_2pt_probs(pl.DataFrame([_row(sd=-2, tsr=120, adj=120, period=4, season=season)]))
    assert seen and all(s.tolist() == [spot] for s in seen)


def test_fd_model_fallback_reads_the_shared_bundle() -> None:
    # The trimmed-install fallback must fetch the model the package bundles: cfb_model_artifacts
    # (byte-identical to cfb/models/fd_model.ubj), not the retired espn_cfb_model_artifacts copy.
    from sportsdataverse.cfb import cfb_fourth_down

    assert "/releases/download/cfb_model_artifacts/fd_model.ubj" in cfb_fourth_down._FD_MODEL_URL


def test_fd_model_default_cache_skips_a_copy_from_the_retired_tag(monkeypatch, tmp_path) -> None:
    # A trimmed install that cached the old espn_cfb_model_artifacts model at <cache>/fd_model.ubj
    # must not keep loading it after the fallback moved to cfb_model_artifacts.
    from sportsdataverse.cfb import cfb_fourth_down as fd

    monkeypatch.delenv("SDV_PY_CFB_MODEL_DIR", raising=False)
    monkeypatch.setattr(fd.Path, "home", classmethod(lambda cls: tmp_path))
    stale = fd._cfb_model_cache_dir() / "fd_model.ubj"
    assert fd._fd_model_cache_path() != stale
    assert fd._fd_model_cache_path().parent.name == "cfb_model_artifacts"


def test_fd_model_explicit_dir_is_read_as_given(monkeypatch, tmp_path) -> None:
    from sportsdataverse.cfb import cfb_fourth_down as fd

    monkeypatch.setenv("SDV_PY_CFB_MODEL_DIR", str(tmp_path))
    assert fd._fd_model_cache_path() == tmp_path / "fd_model.ubj"


def test_kneel_out_limits_on_the_2023_slice():
    from sportsdataverse.cfb.cfb_fourth_down import _end_game_clamp

    plays = pl.read_csv(CFB4TH_SLICE, schema_overrides={"game_id": pl.Utf8, "id": pl.Utf8})
    wp = plays["cfb4th_go_wp"].to_numpy()
    margin = plays["pos_score_diff_start"].to_numpy()
    seconds = plays["start.adj_TimeSecsRem"].to_numpy()
    period = plays["period"].to_numpy()
    timeouts = plays["start.defPosTeamTimeouts"].to_numpy()
    limits = np.select([timeouts == 0, timeouts == 1, timeouts == 2], [120, 80, 40], default=-np.inf)
    clamped = (margin > 0) & (period == 4) & (seconds < limits)
    assert clamped.any() and not clamped.all()
    for value in (0.0, 1.0):
        actual = _end_game_clamp(wp, margin, seconds, period, timeouts, value=value)
        np.testing.assert_array_equal(actual, np.where(clamped, value, wp))
