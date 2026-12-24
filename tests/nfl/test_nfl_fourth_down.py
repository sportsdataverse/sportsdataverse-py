"""Tests for the nfl4th 4th-down decision surface.

The synthetic-input tests run against the bundled 2-pt model + FG grid + punt
distribution and the download-on-demand fd / wp models; they are gated on model
availability so the suite stays green offline (no cache + no network).  The
nfl4th oracle runs offline on the committed 2022 slice of nfl4th's shipped
``pre_computed_go_boost`` outputs: in CI on a 606-play subsample with the two
download-on-demand boosters replayed from recorded outputs, and locally on all
4,239 plays with the real boosters.
"""

from __future__ import annotations

from pathlib import Path

import warnings
import numpy as np
import polars as pl
import pytest

from sportsdataverse.nfl import _nfl_fourth_down_ot as ot_mod
from sportsdataverse.nfl.nfl_fourth_down import (
    FD_MODEL_AVAILABLE,
    WP_MODEL_AVAILABLE,
    get_2pt_wp,
    get_4th_down_probs,
    get_fg_wp,
    get_go_wp,
    get_punt_wp,
)

# fd + wp models are download-on-demand; the go / fg / punt / combiner paths all
# need them, so gate those tests on availability.
requires_models = pytest.mark.skipif(
    not (FD_MODEL_AVAILABLE and WP_MODEL_AVAILABLE),
    reason="fd_model / wp_model unavailable (download-on-demand; offline + no cache)",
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
    ydstogo: int = 2,
    yardline_100: int = 50,
    sd: int = 0,
    qtr: int = 2,
    qsr: int = 600,
    season: int = 2022,
    spread: float = -3.0,
    total: float = 45.0,
    home: bool = True,
    pto: int = 3,
    dto: int = 3,
    hok: int = 1,
    roof: str = "outdoors",
) -> dict:
    """One nflverse-shape 4th-down row (posteam = home when ``home``)."""
    posteam, defteam = ("KC", "BUF") if home else ("BUF", "KC")
    return {
        "game_id": "2022_01_BUF_KC",
        "play_id": float(np.random.randint(1, 5000)),
        "season": season,
        "week": 1,
        "season_type": "REG",
        "posteam": posteam,
        "defteam": defteam,
        "home_team": "KC",
        "away_team": "BUF",
        "roof": roof,
        "qtr": qtr,
        "quarter_seconds_remaining": qsr,
        "down": 4,
        "ydstogo": ydstogo,
        "yardline_100": yardline_100,
        "score_differential": sd,
        "posteam_timeouts_remaining": pto,
        "defteam_timeouts_remaining": dto,
        "home_opening_kickoff": hok,
        "spread_line": spread,
        "total_line": total,
    }


@pytest.fixture()
def fourth_down_rows() -> pl.DataFrame:
    return pl.DataFrame(
        [
            _row(2, 50, sd=0),  # midfield 4th & 2, tied
            _row(1, 2, sd=-3),  # 4th & goal at 2, down 3
            _row(8, 25, sd=7),  # 4th & 8 in FG range, up 7
            _row(5, 80, sd=0),  # 4th & 5 at own 20 (punt territory)
            _row(1, 5, sd=0),  # 4th & 1 at opp 5
        ]
    )


def _assert_prob_bounds(df) -> None:
    for c in PROB_COLS:
        if c not in df.columns:
            continue
        v = df[c].to_numpy().astype(float)
        finite = v[np.isfinite(v)]
        if len(finite):
            assert finite.min() >= -1e-9, (c, finite.min())
            assert finite.max() <= 1 + 1e-9, (c, finite.max())


@requires_models
def test_go_wp_columns_present_and_bounded(fourth_down_rows) -> None:
    out = get_go_wp(fourth_down_rows)
    for c in ("go_wp", "first_down_prob", "wp_succeed", "wp_fail"):
        assert c in out.columns
    assert np.isfinite(out["go_wp"].to_numpy()).all()
    _assert_prob_bounds(out)


@requires_models
def test_go_wp_tracks_first_down_prob() -> None:
    # same yard line, increasing distance -> first_down_prob falls monotonically.
    rows = pl.DataFrame([_row(d, 50, sd=0) for d in (1, 2, 5, 10, 15)])
    g = get_go_wp(rows)
    fdp = g["first_down_prob"].to_numpy()
    assert np.all(np.diff(fdp) <= 1e-6), f"first_down_prob should decrease with distance: {fdp}"


@requires_models
def test_punt_wp_bounded_and_unsupported_is_nan() -> None:
    rows = pl.DataFrame([_row(5, ytg, sd=0) for ytg in (5, 20, 35, 60, 90)])
    out = get_punt_wp(rows)
    assert "punt_wp" in out.columns
    _assert_prob_bounds(out)
    # punt distribution covers yardline_100 31..99; inside the 31 has no support
    # and must be NaN (matches nfl4th left-join NA).
    ytg = rows["yardline_100"].to_numpy()
    punt = out["punt_wp"].to_numpy().astype(float)
    assert np.isnan(punt[ytg < 31]).all()
    assert np.isfinite(punt[ytg >= 31]).all()


@requires_models
def test_fg_make_prob_decreases_with_distance() -> None:
    rows = pl.DataFrame([_row(10, ytg) for ytg in (3, 10, 17, 25, 33)])
    fg = get_fg_wp(rows)
    p = fg["fg_make_prob"].to_numpy().astype(float)
    assert np.all(np.diff(p) <= 1e-6), f"fg_make_prob should decrease with distance: {p}"
    # zeroed at/beyond the 45 (>= ~63-yard kicks)
    far = get_fg_wp(pl.DataFrame([_row(10, ytg) for ytg in (45, 50, 60)]))
    assert (far["fg_make_prob"].to_numpy() == 0).all()


@requires_models
def test_get_2pt_wp_columns() -> None:
    from sportsdataverse.nfl.nfl_fourth_down import _prepare

    td = _prepare(pl.DataFrame([_row(1, 2, sd=-6), _row(1, 1, sd=0)]).to_pandas())
    td = td.reset_index(drop=True)
    td["go_index"] = np.arange(len(td))
    out = get_2pt_wp(td)
    assert set(out.columns) == {"go_index", "yardline_100", "wp_td"}
    v = out["wp_td"].to_numpy().astype(float)
    finite = v[np.isfinite(v)]
    assert np.all((finite >= -1e-9) & (finite <= 1 + 1e-9))


@requires_models
def test_get_4th_down_probs_recommendation_membership(fourth_down_rows) -> None:
    out = get_4th_down_probs(fourth_down_rows)
    for c in (
        "go_wp",
        "punt_wp",
        "fg_wp",
        "go_boost",
        "go_wp_diff",
        "punt_wp_diff",
        "fg_wp_diff",
        "fourth_down_recommendation",
    ):
        assert c in out.columns
    _assert_prob_bounds(out)
    recs = out["fourth_down_recommendation"].dropna().unique().tolist()
    assert set(recs) <= {"go", "punt", "field_goal"}, recs
    # the recommended option's *_wp_diff is 0 (it is the argmax); the others <= 0.
    for _, r in out.iterrows():
        rec = r["fourth_down_recommendation"]
        if rec is None or (isinstance(rec, float) and np.isnan(rec)):
            continue
        diff = {"go": r["go_wp_diff"], "punt": r["punt_wp_diff"], "field_goal": r["fg_wp_diff"]}[rec]
        assert abs(diff) < 1e-9, (rec, diff)
        for k, v in (("go", r["go_wp_diff"]), ("punt", r["punt_wp_diff"]), ("field_goal", r["fg_wp_diff"])):
            if np.isfinite(v):
                assert v <= 1e-9, (k, v)


def test_empty_input_returns_empty_decision_cols() -> None:
    empty = pl.DataFrame(
        schema={
            k: pl.Float64
            if k not in ("game_id", "posteam", "defteam", "home_team", "away_team", "roof", "season_type")
            else pl.Utf8
            for k in _row().keys()
        }
    )
    out = get_4th_down_probs(empty)
    assert len(out) == 0
    assert "fourth_down_recommendation" in out.columns


# --------------------------------------------------------------------------- #
# nfl4th oracle (gap-C-125; ledger gate fourth-down-oracles-committed)
# --------------------------------------------------------------------------- #
# The committed slice is nfl4th's own published output for every 2022 fourth down
# (`nfl4th_infrastructure/pre_computed_go_boost.rds`, 4,239 rows: nfl4th_go_wp /
# nfl4th_fg_wp / nfl4th_punt_wp / nfl4th_go_boost) joined to the nflverse-data
# `play_by_play_2022` inputs on (game_id, play_id); provenance in
# tests/nfl/fixtures/README.md. Floors are measured values rounded to the safe side at
# 1e-4, never lowered without an owner decision (the 2026-12-03 re-baseline below is one). Correlation alone survives an affine bias (`go_wp + 0.02`,
# `go_wp * 0.98` keep r = 0.9986), so each component also carries a level floor: MAE
# and max |diff|.
#
# Two tests share the oracle:
# * test_nfl4th_oracle_replay_2022 runs EVERYWHERE, CI included: every 7th play (606)
#   with the two download-on-demand boosters replayed from their recorded outputs
#   (tests/nfl/_booster_replay.py; a feature row the recording never saw fails).
# * test_nfl4th_oracle_full_slice_local_only scores all 4,239 plays with the real
#   boosters; it needs them in the local model cache and is skipped elsewhere.
NFL4TH_SLICE = Path(__file__).resolve().parent / "fixtures" / "nfl4th_2022_slice.parquet"
NFL4TH_REPLAY_STRIDE = 7
NFL4TH_REPLAY_FLOORS = {
    # column: (min corr, max MAE, max |diff|, min comparable)   measured corr / MAE / max (n).
    # Re-baselined 2026-12-03 on the owner's decision ("Re-baseline floors") for the nfl-data refits now on
    # nfl_model_artifacts: fd a14f3e1e (R1, models/fourth_down/fd_wp_refit_r1.gate.json) and wp 912dacb9 (R2,
    # models/fourth_down/wp_refit_r2.gate.json). The new pair sits closer to nfl4th on average (corr up, wp MAE
    # down) and further on its worst plays (max |diff| up, go_boost MAE up); the floors for the old pair
    # (74020522 / 56444fc0) were go_wp 0.0126 / 0.0850, fg_wp 0.0133 / 0.0847, punt_wp 0.0124 / 0.0846 and
    # go_boost 0.9629 / 0.6741 / 5.7205. The wp corr floor stays at 0.995.
    # Two moved on 2026-12-23 on the owner's decision for the punt table fit on 2010-2025 (1325157d): the punt_wp
    # MAE (0.0109 -> 0.0110) and the go_boost corr (0.9656 -> 0.9652). The new table lands 1.9 yards from the real
    # 2026 punts on average, the old one 3.1; its go_boost MAE is lower on both slices.
    "go_wp": (0.995, 0.0110, 0.0987, 600),  # 0.998804 / 0.010939 / 0.098658 (606)
    "fg_wp": (0.995, 0.0121, 0.0984, 600),  # 0.998553 / 0.012031 / 0.098320 (606)
    "punt_wp": (0.995, 0.0110, 0.0982, 440),  # 0.998738 / 0.010918 / 0.098057 (443)
    "go_boost": (0.9652, 0.7053, 5.1466, 600),  # 0.965287 / 0.678273 / 5.146571 (pct-pts)
}
NFL4TH_FULL_FLOORS = {
    # go_wp passes on the new pair (0.998987 / 0.010461 / 0.098658) and keeps its floor, measured on the EP
    # refit with the old pair (the old EP gave 0.99862 / 0.012172 / 0.109654). The other three were
    # re-baselined 2026-12-03 as above; the old pair's floors were fg_wp 0.0130 / 0.1078, punt_wp 0.0125 /
    # 0.0949 and go_boost 0.9587 / 0.6759 / 6.5003.
    "go_wp": (0.995, 0.0122, 0.1061, 4200),  # 0.99863 / 0.012156 / 0.106019
    "fg_wp": (0.995, 0.0115, 0.1101, 4200),  # 0.998681 / 0.011464 / 0.110091
    "punt_wp": (0.995, 0.0104, 0.0982, 3000),  # 0.998928 / 0.010382 / 0.098057 (n=3,114 finite)
    "go_boost": (0.9615, 0.7158, 7.6850, 4200),  # 0.961574 / 0.685103 / 7.684905 (pct-pts)
}
#: sha256 of the boosters the replay was recorded from (nfl_model_artifacts release: the nfl-data R1 fd refit and
#: the R1 WP candidate that passed R2; recorded 2026-12-03)
NFL4TH_BOOSTER_SHA256 = {
    "fd_model.ubj": "a14f3e1e71fbed464efa2eb49c3ba1cddaa4591266f14ba956ac903a2c9f0052",
    "wp_model.ubj": "912dacb9d8c106faac271d600c42d8dc08014561599ee3ed0fc7b66c4b9de21c",
}
LOCAL_ONLY = pytest.mark.skipif(
    not (FD_MODEL_AVAILABLE and WP_MODEL_AVAILABLE),
    reason="LOCAL-ONLY: needs the nfl_model_artifacts fd/wp boosters (download-on-demand, not bundled, "
    "not cached in CI); CI runs test_nfl4th_oracle_replay_2022 instead",
)


def _check_oracle(scored, col: str, floors: dict) -> None:
    min_corr, max_mae, max_abs, min_n = floors[col]
    a = np.asarray(scored[col], dtype=float)
    b = np.asarray(scored[f"nfl4th_{col}"], dtype=float)
    k = np.isfinite(a) & np.isfinite(b)
    assert k.sum() >= min_n, f"{col}: only {k.sum()} comparable rows"
    d = np.abs(a[k] - b[k])
    corr = np.corrcoef(a[k], b[k])[0, 1]
    assert corr >= min_corr, f"{col} corr={corr:.5f} below {min_corr}"
    assert d.mean() <= max_mae, f"{col} MAE={d.mean():.6f} above {max_mae}"
    assert d.max() <= max_abs, f"{col} max|diff|={d.max():.6f} above {max_abs}"
    print("NFL4TH_ORACLE_OK", col, round(corr, 5), round(d.mean(), 6), round(d.max(), 6))


@pytest.fixture(scope="module")
def nfl4th_replay_scored():
    import hashlib
    import xgboost

    import sportsdataverse.nfl.nfl_fourth_down as fd
    from tests.nfl._booster_replay import MODELS, REPLAY, KeyedDMatrix, ReplayBooster

    # The two sample exceptions only apply to this punt fit. A new fit needs
    # a fresh review even if the general model inventory was updated.
    punt = fd._bundled_models_dir() / "punt_data.parquet"
    approved = "1325157d400287936768171243565cbf4d00aa084511e5ad17f1c3248d75bb3c"
    assert hashlib.sha256(punt.read_bytes()).hexdigest() == approved, "Review the 606-play punt limits"
    sub = pl.read_parquet(NFL4TH_SLICE).gather_every(NFL4TH_REPLAY_STRIDE)
    assert sub.height == 606 and (sub["down"] == 4).all()
    table = pl.read_parquet(REPLAY)
    boosters = {name: ReplayBooster(name, table) for name in MODELS}
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(xgboost, "DMatrix", KeyedDMatrix)
        mp.setattr(fd, "_try_load", lambda name: boosters.get(name))
        return get_4th_down_probs(sub)


@pytest.mark.parametrize("col", list(NFL4TH_REPLAY_FLOORS))
def test_nfl4th_oracle_replay_2022(nfl4th_replay_scored, col) -> None:
    """606 real 2022 fourth downs vs nfl4th's published values, boosters replayed: runs in CI."""
    _check_oracle(nfl4th_replay_scored, col, NFL4TH_REPLAY_FLOORS)


@pytest.fixture(scope="module")
def nfl4th_full_scored():
    s = pl.read_parquet(NFL4TH_SLICE)
    assert s.height == 4239 and (s["down"] == 4).all()
    return get_4th_down_probs(s)


@LOCAL_ONLY
@pytest.mark.parametrize("col", list(NFL4TH_FULL_FLOORS))
def test_nfl4th_oracle_full_slice_local_only(nfl4th_full_scored, col) -> None:
    """Every 2022 fourth down with the real boosters (local evidence; the replay above is the CI gate)."""
    _check_oracle(nfl4th_full_scored, col, NFL4TH_FULL_FLOORS)


@LOCAL_ONLY
def test_nfl4th_replay_was_recorded_from_the_cached_boosters_local_only() -> None:
    """A re-released booster must be re-recorded (tests/nfl/fixtures/record_nfl4th_replay.py)."""
    import hashlib

    from sportsdataverse.nfl.ep_wp import _model_cache_path

    for name, want in NFL4TH_BOOSTER_SHA256.items():
        assert hashlib.sha256(_model_cache_path(name).read_bytes()).hexdigest() == want, name


@pytest.mark.filterwarnings("error::pandas.errors.PerformanceWarning")
def test_go_wp_on_a_full_nflverse_frame_is_not_fragmented():
    """A "first" agg over every one of nflverse's ~370 columns fragmented the frame (3 warnings a call)."""
    from pathlib import Path

    from sportsdataverse.nfl import _ot_wp

    pbp = pl.read_parquet(Path(__file__).parents[1] / "fixtures" / "nfl_ep_wp" / "overtime_games.parquet")
    # the overtime possession number is counted on the whole game, before the fourth downs are picked out
    pbp = pbp.with_columns(
        pl.Series("ot_possession", _ot_wp.ot_possession_number(pbp, prefer_fixed_drive=True), dtype=pl.Float64)
    )
    fourth = pbp.filter((pl.col("down") == 4) & pl.col("ydstogo").is_not_null() & pl.col("yardline_100").is_not_null())
    out = get_go_wp(fourth)
    assert len(out) == fourth.height and out["go_wp"].notna().all()


# --------------------------------------------------------------------------- #
# PAT spot by season (rules/nfl.yaml#nfl-2015-pat-snap-from-15)
# --------------------------------------------------------------------------- #
def _real_try_rows() -> pl.DataFrame:
    """Real nflverse PAT / 2-pt try rows (2014 BUF-CHI, 2019 DET-ARI) from the committed
    overtime-games capture, in the post-touchdown state shape ``get_2pt_wp`` takes."""
    from pathlib import Path

    from sportsdataverse.nfl.nfl_fourth_down import _EPWP_IN

    pbp = pl.read_parquet(Path(__file__).parents[1] / "fixtures" / "nfl_ep_wp" / "overtime_games.parquet")
    keep = [c for c in _EPWP_IN if c not in ("half_seconds_remaining", "game_seconds_remaining", "down")]
    return (
        pbp.filter(
            ((pl.col("extra_point_attempt") == 1) | (pl.col("two_point_attempt") == 1))
            & pl.col("season").is_in([2014, 2019])
            & pl.col("posteam").is_not_null()
        )
        .select([*keep, *[c for c in ("play_id", "qtr", "quarter_seconds_remaining") if c not in keep]])
        .with_columns(pl.lit(4).alias("down"), pl.lit(2).alias("ydstogo"), pl.lit(2).alias("yardline_100"))
        .sort("season", "play_id")
    )


@requires_models
def test_pat_make_prob_scored_at_3_before_2015_and_15_after(monkeypatch) -> None:
    from sportsdataverse.nfl import nfl_fourth_down as mod
    from sportsdataverse.nfl.nfl_fourth_down import _prepare, _two_pt_components

    rows = _real_try_rows()
    assert rows["season"].unique().sort().to_list() == [2014, 2019]
    td = _prepare(rows.to_pandas()).reset_index(drop=True)
    td["go_index"] = np.arange(len(td))

    seen: dict = {}
    real = mod._fg_make_prob

    def _spy(yl, roof, era):
        seen["yl"] = np.asarray(yl)
        return real(yl, roof, era)

    monkeypatch.setattr(mod, "_fg_make_prob", _spy)
    out = _two_pt_components(td)
    assert out is not None
    season = td["season"].to_numpy()
    assert np.array_equal(seen["yl"][season < 2015], np.full(int((season < 2015).sum()), 3.0))
    assert np.array_equal(seen["yl"][season >= 2015], np.full(int((season >= 2015).sum()), 15.0))
    # A 21-yard kick converts more often than a 33-yard one: the pre-2015 PAT is the surer point.
    conv = out.set_index("go_index").loc[np.arange(len(td)), "conv_1pt"].to_numpy()
    assert conv[season < 2015].min() > conv[season >= 2015].max()


def test_prepare_era_one_hots_break_at_the_catalogued_cuts() -> None:
    """``_prepare`` reads model_vars.ERA_SEASON_CUTS (plan task 3.11): each cut season closes its era."""
    from sportsdataverse.nfl.nfl_fourth_down import _prepare

    seasons = [2001, 2002, 2005, 2006, 2013, 2014, 2017, 2018]
    d = _prepare(pl.DataFrame([_row(season=s) for s in seasons]).to_pandas())
    era = d[["era0", "era1", "era2", "era3", "era4"]].to_numpy().argmax(axis=1).tolist()
    assert era == [0, 1, 1, 2, 2, 3, 3, 4]


# --------------------------------------------------------------------------- #
# overtime: each branch is valued with nflfastR's overtime model (sportsdataverse.nfl._ot_wp)
# --------------------------------------------------------------------------- #
#: Every overtime row of the 2019-2025 games with an overtime fourth-down decision (tests/nfl/fixtures/README.md).
OT_FOURTH_DOWNS = Path(__file__).resolve().parent / "fixtures" / "overtime_fourth_downs.parquet"


def _ot_realized_branches():
    """Each overtime fourth-down decision of the fixture with its realized branch and the next valued snap.

    Returns ``(prepared, branch, next_snap)``: the decisions prepared as the surface prepares them (the
    possession number derived on the full overtime period, ``fixed_drive`` first, as ``enrich_nfl_pbp``
    does), the branch each one took (``_OT_*``), and the next row the overtime model values (``None`` when
    the play ended the game). Penalty snaps are left out: the spot and the down after them are the
    penalty's.
    """
    import pandas as pd

    from sportsdataverse.nfl import _ot_wp
    from sportsdataverse.nfl import nfl_fourth_down as mod

    fix = pl.read_parquet(OT_FOURTH_DOWNS).sort("game_id", "play_id")
    fix = fix.with_columns(
        pl.Series("ot_possession", _ot_wp.ot_possession_number(fix, prefer_fixed_drive=True), dtype=pl.Float64)
    )
    pdf = fix.to_pandas()
    dec = pdf[
        (pdf["down"] == 4) & pdf["play_type"].isin(["run", "pass", "punt", "field_goal"]) & (pdf["penalty"] != 1)
    ].reset_index(drop=True)
    branch, nxt = [], []
    for r in dec.itertuples():
        later = pdf[(pdf["game_id"] == r.game_id) & (pdf["play_id"] > r.play_id)]
        later = later[later["vegas_wp"].notna() & later["posteam"].notna()]
        nx = later.iloc[0] if len(later) else None
        if r.play_type == "field_goal":
            b = ot_mod._OT_FG if r.field_goal_result == "made" else ot_mod._OT_STOP
        elif r.touchdown == 1:
            b = ot_mod._OT_TD if r.td_team == r.posteam else ot_mod._OT_LOSS
        elif r.play_type == "punt" or r.fourth_down_failed == 1 or r.interception == 1 or r.fumble_lost == 1:
            b = ot_mod._OT_STOP
        else:
            assert r.fourth_down_converted == 1, (r.game_id, r.play_id)
            b = ot_mod._OT_KEEP
        if b == ot_mod._OT_STOP and nx is not None and nx["posteam"] == r.posteam:
            b = ot_mod._OT_RECOVER  # a muffed punt the punting team recovered
        branch.append(b)
        nxt.append(nx)
    return mod._prepare(pd.DataFrame(dec)), np.array(branch, dtype=object), nxt


def test_overtime_branches_match_the_overtime_model_at_the_next_snap() -> None:
    """Every overtime fourth-down branch, valued at the next snap's spot and clock, is nflverse's WP there.

    nflverse values overtime with nflfastR's overtime model (#644), which ``_ot_wp`` matches to 1e-6, so
    the next snap after a realized branch is a real check of how the surface builds that branch's state:
    the possession number (the same one on a conversion, the next one after a stop or a kick), whose lead,
    the clock (the overtime period's, not nfl4th's), the kickoff after a made field goal and the try after a
    touchdown. A play that ended the game is worth its result: 1 for a walk-off kick, 0 for a stop of a
    team that had to score or a return touchdown. Measured on the 2019-2025 fixture (166 decisions past
    the penalty snaps): 138 next snaps agree to 7e-9, and 25 of the 28 game-ending plays are worth 0 or 1
    (the other three ended tied on the clock).
    """
    prep, branch, nxt = _ot_realized_branches()
    me = prep["original_posteam"].to_numpy()
    compared = 0
    ended = {"won": 0, "lost": 0}
    for i, nx in enumerate(nxt):
        one = prep.iloc[[i]].copy()
        if nx is None:
            val = ot_mod._ot_branch_wp(one, branch[i : i + 1], np.array([np.nan]), np.array([10.0]))[0]
            if branch[i] == ot_mod._OT_FG and one["_ot_d0"].item() + 3 > 0:
                assert val == 1.0, (one["game_id"].item(), val)
                ended["won"] += 1
            elif branch[i] in (ot_mod._OT_LOSS, ot_mod._OT_STOP) and val in (0.0, 1.0):
                assert val == 0.0, (one["game_id"].item(), val)
                ended["lost"] += 1
            continue
        one["_ot_secs"] = float(nx["quarter_seconds_remaining"]) + ot_mod._OT_RUNOFF
        ref = nx["vegas_wp"] if nx["posteam"] == me[i] else 1.0 - nx["vegas_wp"]
        if branch[i] == ot_mod._OT_TD:
            kind = "twopt" if isinstance(nx["two_point_conv_result"], str) else "pat"
            val = ot_mod._ot_states(
                one,
                kind=np.array([kind], dtype=object),
                team=me[i : i + 1],
                phase=one["_ot_phase"].to_numpy(),
                lead=one["_ot_d0"].to_numpy() + 6.0,
                yardline=np.array([2.0 if kind == "twopt" else 15.0]),
                ydstogo=np.array([2.0]),
            )[0]
            assert val <= ot_mod._ot_branch_wp(one, branch[i : i + 1], np.array([np.nan]), np.array([2.0]))[0]
        else:
            ytg = float(nx["ydstogo"]) if np.isfinite(nx["ydstogo"]) else 10.0
            spot = np.array([float(nx["yardline_100"])])
            val = ot_mod._ot_branch_wp(one, branch[i : i + 1], spot, np.array([ytg]))[0]
        assert abs(val - ref) < 1e-6, (one["game_id"].item(), one["play_id"].item(), branch[i], val, ref)
        compared += 1
    assert compared >= 138  # measured
    assert set(branch) >= {ot_mod._OT_KEEP, ot_mod._OT_STOP, ot_mod._OT_FG, ot_mod._OT_TD}
    assert ended["won"] >= 15 and ended["lost"] >= 10  # measured: 15 walk-off kicks; 8 stops, 2 return TDs


def test_overtime_fourth_down_surface_uses_the_overtime_model(monkeypatch) -> None:
    """The public surface values overtime branches with the overtime model, not the regulation valuation.

    A made field goal's ``make_fg_wp`` at the kickoff's clock is nflverse's WP of that kickoff (or 1 when
    the kick won the game), and a miss by a team trailing on the second possession is worth 0. Offline:
    the regulation valuation (``_calc_wp``, the nfl4th booster averaged with the regulation WP) is an
    impossible constant (0.999) and the download-on-demand boosters a placeholder; the overtime rows use neither.
    """
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    prep, branch, nxt = _ot_realized_branches()
    rows = prep.drop(columns=[c for c in prep.columns if c.startswith("_ot")])
    # made kicks with a next snap, or that won the game (not a tying kick at the gun)
    lead = prep["_ot_d0"].to_numpy()
    fg = np.array([i for i in np.flatnonzero(branch == ot_mod._OT_FG) if nxt[i] is not None or lead[i] + 3 > 0])
    rows = rows.iloc[fg].copy()
    for j, i in enumerate(fg):
        if nxt[i] is not None:  # put the snap at the kickoff's clock (the surface takes 6 s off)
            rows.iloc[j, rows.columns.get_loc("quarter_seconds_remaining")] = (
                float(nxt[i]["quarter_seconds_remaining"]) + ot_mod._OT_RUNOFF
            )
    out = get_fg_wp(pl.from_pandas(rows))
    me = rows["posteam"].to_numpy()
    for j, i in enumerate(fg):
        nx = nxt[i]
        ref = 1.0 if nx is None else (nx["vegas_wp"] if nx["posteam"] == me[j] else 1.0 - nx["vegas_wp"])
        assert abs(out["make_fg_wp"].iloc[j] - ref) < 1e-6, (rows["game_id"].iloc[j], out["make_fg_wp"].iloc[j], ref)

    assert len(fg) >= 38  # measured: 38 made kicks with a next snap or that won

    # trailing on the second possession: a miss loses
    must = prep[(prep["_ot_phase"] == 2) & (prep["_ot_d0"] < 0)]
    must = must.drop(columns=[c for c in must.columns if c.startswith("_ot")])
    assert len(must) >= 20  # measured
    assert np.array_equal(get_fg_wp(pl.from_pandas(must))["miss_fg_wp"].to_numpy(), np.zeros(len(must)))


def test_enrich_derives_the_overtime_possession_number_on_the_whole_game(monkeypatch) -> None:
    """``enrich_nfl_pbp``'s decision step numbers overtime possessions on the whole game, then scores the subset.

    Numbered on the fourth downs alone, a possession with no fourth down drops out: DEN @ CIN 2024's third
    overtime punt is the fourth possession (nflverse ``fixed_drive``), not the third.
    """
    import pandas as pd

    from sportsdataverse.nfl import _ot_wp
    from sportsdataverse.nfl import nfl_fourth_down as mod
    from sportsdataverse.nfl.ep_wp import _add_fourth_down_decisions

    seen: list = []

    def record(df):
        seen.append(df)
        return pd.DataFrame({"game_id": df["game_id"].to_list(), "play_id": df["play_id"].to_list()})

    monkeypatch.setattr(mod, "get_4th_down_probs", record)
    fix = pl.read_parquet(OT_FOURTH_DOWNS).sort("game_id", "play_id")
    _add_fourth_down_decisions(fix)
    fourth = seen[0].filter(pl.col("qtr") > 4)
    whole = fix.with_columns(
        pl.Series("expected", _ot_wp.ot_possession_number(fix, prefer_fixed_drive=True), dtype=pl.Float64)
    )
    got = fourth.join(whole.select("game_id", "play_id", "expected"), on=["game_id", "play_id"])
    assert got.height == fourth.height > 150
    assert (got["ot_possession"] == got["expected"]).all()
    den_cin = got.filter(pl.col("game_id") == "2024_17_DEN_CIN").sort("play_id")["ot_possession"].to_list()
    assert den_cin == [1.0, 2.0, 4.0]


def _ot_rows_at_next_snap(prep, idx, nxt):
    """The decisions ``idx`` as raw rows with the snap moved to the next snap's clock (the surface takes 6 s off)."""
    rows = prep.drop(columns=[c for c in prep.columns if c.startswith("_ot")]).iloc[idx].copy()
    qsr = rows.columns.get_loc("quarter_seconds_remaining")
    for j, i in enumerate(idx):
        rows.iloc[j, qsr] = float(nxt[i]["quarter_seconds_remaining"]) + ot_mod._OT_RUNOFF
    return rows


def _next_snap_wp(nx, team) -> float:
    return float(nx["vegas_wp"] if nx["posteam"] == team else 1.0 - nx["vegas_wp"])


def test_overtime_go_for_it_is_valued_at_the_realized_spot(monkeypatch) -> None:
    """``get_go_wp`` builds each overtime go outcome's state and values it with the overtime model.

    With the yards distribution put entirely on the realized gain, ``go_wp`` of each 2019-2025 overtime
    conversion short of the end zone and each turnover on downs whose next snap is at that spot is
    nflverse's WP at the next snap: the
    spot after the gain, and the flip to the other team on a turnover, are the surface's own. Offline:
    the regulation valuation is an impossible constant (0.999) the overtime rows must not use.
    """
    import pandas as pd

    from sportsdataverse.nfl import nfl_fourth_down as mod

    prep, branch, nxt = _ot_realized_branches()
    went = (
        np.isin(branch, [ot_mod._OT_KEEP, ot_mod._OT_STOP])
        & prep["play_type"].isin(["run", "pass"]).to_numpy()
        & (prep["interception"] != 1).to_numpy()
        & (prep["fumble_lost"] != 1).to_numpy()
    )
    yl, gained = prep["yardline_100"].to_numpy(), prep["yards_gained"].to_numpy()

    def at_the_spot(i) -> bool:  # the next snap is where the gain puts it (nflverse moves a few by a yard)
        spot = yl[i] - gained[i] if branch[i] == ot_mod._OT_KEEP else 100 - (yl[i] - gained[i])
        return nxt[i] is not None and nxt[i]["yardline_100"] == spot

    idx = np.array([i for i in np.flatnonzero(went) if at_the_spot(i)])
    assert len(idx) >= 20  # measured: 14 conversions and 6 turnovers on downs (one more is spotted a yard off)
    rows = _ot_rows_at_next_snap(prep, idx, nxt)
    gain = rows["yards_gained"].to_numpy().astype(int)

    def realized(d):
        long = pd.DataFrame({"go_index": d["go_index"].to_numpy(), "gain": gain, "prob": 1.0})
        return long.merge(d, on="go_index", how="left")

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    monkeypatch.setattr(mod, "_fd_long_frame", realized)
    out = get_go_wp(pl.from_pandas(rows))
    me = rows["posteam"].to_numpy()
    for j, i in enumerate(idx):
        ref = _next_snap_wp(nxt[i], me[j])
        assert abs(out["go_wp"].iloc[j] - ref) < 1e-6, (rows["game_id"].iloc[j], branch[i], out["go_wp"].iloc[j], ref)


def test_overtime_punt_and_missed_kick_are_valued_at_the_realized_spot(monkeypatch) -> None:
    """``get_punt_wp`` / ``get_fg_wp`` hand the other team the next possession where the ball lands.

    With the punt landing distribution put entirely on the realized spot, each 2019-2025 overtime punt the
    other team fielded is worth nflverse's WP at its next snap; each missed kick whose next snap is at
    nfl4th's spot (8 yards behind the line, 8 of the 11 misses) is worth it too.
    """
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    prep, branch, nxt = _ot_realized_branches()
    me = prep["posteam"].to_numpy()
    punts = [
        i
        for i in np.flatnonzero((prep["play_type"] == "punt").to_numpy() & (branch == ot_mod._OT_STOP))
        if nxt[i] is not None and nxt[i]["posteam"] != me[i]
    ]
    assert len(punts) >= 82  # measured: 82 fielded overtime punts
    for i in punts:
        rows = _ot_rows_at_next_snap(prep, np.array([i]), nxt)
        land = pl.DataFrame(
            {
                "yardline_100": [float(rows["yardline_100"].iloc[0])],
                "yardline_after": [100.0 - float(nxt[i]["yardline_100"])],
                "pct": [1.0],
                "muff": [0],
            }
        )
        monkeypatch.setattr(mod, "_load_punt_data", lambda land=land: land)
        got = get_punt_wp(pl.from_pandas(rows))["punt_wp"].iloc[0]
        assert abs(got - _next_snap_wp(nxt[i], me[i])) < 1e-6, (rows["game_id"].iloc[0], got)

    yl = prep["yardline_100"].to_numpy()
    misses = [
        i
        for i in np.flatnonzero((prep["play_type"] == "field_goal").to_numpy() & (branch == ot_mod._OT_STOP))
        if nxt[i] is not None and nxt[i]["posteam"] != me[i] and nxt[i]["yardline_100"] == 100 - yl[i] - 8
    ]
    assert len(misses) >= 8  # measured
    rows = _ot_rows_at_next_snap(prep, np.array(misses), nxt)
    got = get_fg_wp(pl.from_pandas(rows))["miss_fg_wp"].to_numpy()
    ref = np.array([_next_snap_wp(nxt[i], me[i]) for i in misses])
    assert np.abs(got - ref).max() < 1e-6, list(zip(rows["game_id"], got, ref, strict=True))


def test_overtime_possessions_counted_on_fourth_downs_alone_warn() -> None:
    """A fourth-downs-only frame without ``ot_possession`` numbers its overtime possessions wrong; that warns.

    DEN @ CIN 2024's third overtime punt is the fourth possession; on its three punts alone it reads as the third.
    """
    from sportsdataverse.nfl.nfl_fourth_down import _prepare

    fix = pl.read_parquet(OT_FOURTH_DOWNS).filter(pl.col("game_id") == "2024_17_DEN_CIN").sort("play_id")
    fourth = fix.filter((pl.col("down") == 4) & pl.col("play_type").is_in(["run", "pass", "punt", "field_goal"]))
    with pytest.warns(RuntimeWarning, match="fourth downs alone"):
        d = _prepare(fourth.to_pandas())
    assert d["_ot_phase"].tolist() == [1.0, 2.0, 3.0]


def test_overtime_touchdowns_return_touchdowns_and_muffs_take_their_branch(monkeypatch) -> None:
    """The go and punt paths route a touchdown, a return touchdown and a muff to their own overtime branch.

    2025_09_JAX_LV and 2025_13_DEN_WAS went for it and scored: with the yards put on the realized gain,
    ``go_wp`` is the better try (``_ot_branch_wp``'s touchdown value, which test
    ``..._at_the_next_snap`` ties to nflverse's try snap). 2023_01_BUF_NYJ and 2023_14_LA_BAL punted and
    lost on the return: ``punt_wp`` is 0. 2022_06_DEN_LAC muffed a punt back to the punting team:
    ``punt_wp`` is nflverse's WP at that team's next snap.
    """
    import pandas as pd

    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    prep, branch, nxt = _ot_realized_branches()
    me = prep["posteam"].to_numpy()

    tds = np.flatnonzero((branch == ot_mod._OT_TD) & prep["play_type"].isin(["run", "pass"]).to_numpy())
    assert sorted(prep["game_id"].iloc[tds]) == ["2025_09_JAX_LV", "2025_13_DEN_WAS"]
    rows = _ot_rows_at_next_snap(prep, tds, nxt)
    gain = rows["yardline_100"].to_numpy().astype(int)  # the gain that reaches the end zone

    def realized(d):
        long = pd.DataFrame({"go_index": d["go_index"].to_numpy(), "gain": gain, "prob": 1.0})
        return long.merge(d, on="go_index", how="left")

    monkeypatch.setattr(mod, "_fd_long_frame", realized)
    got = get_go_wp(pl.from_pandas(rows))["go_wp"].to_numpy()
    want = ot_mod._ot_branch_wp(
        mod._prepare(rows), np.full(len(tds), ot_mod._OT_TD, dtype=object), np.zeros(len(tds)), np.full(len(tds), 2.0)
    )
    # DEN_WAS scored trailing by 7 on the second possession: going for two (0.49 from the 2) is its better try
    assert np.abs(got - want).max() < 1e-12 and (np.abs(want - 0.999) > 0.01).all(), (got, want)

    def punt_with(i, yardline_after, muff):
        rows = prep.drop(columns=[c for c in prep.columns if c.startswith("_ot")]).iloc[[i]].copy()
        if nxt[i] is not None:
            rows["quarter_seconds_remaining"] = float(nxt[i]["quarter_seconds_remaining"]) + ot_mod._OT_RUNOFF
        land = pl.DataFrame(
            {
                "yardline_100": [float(rows["yardline_100"].iloc[0])],
                "yardline_after": [yardline_after],
                "pct": [1.0],
                "muff": [muff],
            }
        )
        monkeypatch.setattr(mod, "_load_punt_data", lambda: land)
        return get_punt_wp(pl.from_pandas(rows))["punt_wp"].iloc[0]

    returned = np.flatnonzero(branch == ot_mod._OT_LOSS)
    assert sorted(prep["game_id"].iloc[returned]) == ["2023_01_BUF_NYJ", "2023_14_LA_BAL"]
    for i in returned:  # punt_data marks a return touchdown with yardline_after == 100
        assert punt_with(i, 100.0, 0) == 0.0

    muffed = np.flatnonzero(branch == ot_mod._OT_RECOVER)
    assert list(prep["game_id"].iloc[muffed]) == ["2022_06_DEN_LAC"]
    i = muffed[0]  # a muff leaves the ball with the punting team at yardline_after (its own frame)
    got = punt_with(i, float(nxt[i]["yardline_100"]), 1)
    assert abs(got - _next_snap_wp(nxt[i], me[i])) < 1e-6, got


def test_overtime_fourth_downs_without_a_possession_number_are_nan(monkeypatch) -> None:
    """An overtime fourth down the model can't value (no possession number) has no decision, never a 0.

    The go and punt options are probability-weighted sums over outcomes; an unknown outcome must leave the
    option unknown, not drop out as 0 (which recommended "go" on every such row).
    """
    import pandas as pd

    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))

    def even(d):  # an even yards distribution: every outcome counts
        gains = np.arange(-10, 66)
        long = pd.DataFrame(
            {
                "go_index": np.repeat(d["go_index"].to_numpy(), gains.size),
                "gain": np.tile(gains, len(d)),
                "prob": 1.0 / gains.size,
            }
        )
        return long.merge(d, on="go_index", how="left")

    monkeypatch.setattr(mod, "_fd_long_frame", even)
    fix = pl.read_parquet(OT_FOURTH_DOWNS).sort("game_id", "play_id")
    fourth = fix.filter(
        (pl.col("down") == 4)
        & pl.col("play_type").is_in(["run", "pass", "punt", "field_goal"])
        & (pl.col("penalty") != 1)
    ).drop("drive", "fixed_drive")
    with pytest.warns(RuntimeWarning, match="without a possession number"):
        out = get_4th_down_probs(fourth)
    for c in ("go_wp", "wp_succeed", "wp_fail", "fg_wp", "punt_wp", "go_boost"):
        assert out[c].isna().all(), c
    assert out["fourth_down_recommendation"].isna().all()


#: Every overtime row of the 2019-2025 games with an overtime try (tests/nfl/fixtures/README.md): 4 games, 7 tries,
#: all 2025 regular season (the first season a first-possession touchdown there no longer ends the game).
OT_TRIES = Path(__file__).resolve().parent / "fixtures" / "overtime_tries.parquet"


def _ot_try_rows():
    """The fixture's try rows, prepared, with the overtime snap columns numbered on the whole overtime."""
    from sportsdataverse.nfl import nfl_fourth_down as mod

    fix = pl.read_parquet(OT_TRIES).sort("game_id", "play_id")
    d = mod._prepare(mod._to_pandas(fix)).reset_index(drop=True)  # numbers the possessions on the whole overtime
    tries = ((d["extra_point_attempt"] == 1) | (d["two_point_attempt"] == 1)).to_numpy()
    return d[tries].reset_index(drop=True)


def test_overtime_try_values_reproduce_nflverse_on_every_try() -> None:
    """Each try outcome is the overtime model's value after it: weighted as nflfastR weights a try, it is nflverse's
    own ``vegas_wp`` on the try row (nflfastR #644) on all 7 overtime tries of 2025, to 1e-9."""
    from sportsdataverse.nfl import _ot_wp
    from sportsdataverse.nfl import nfl_fourth_down as mod

    sub = _ot_try_rows()
    assert len(sub) == 7
    v = mod._ot_try_values(sub)
    pm = _ot_wp.pat_make_prob(sub["season"].to_numpy().astype(float), sub["roof"].to_list())
    tp = _ot_wp._two_point_prob(sub["yardline_100"].to_numpy().astype(float))
    two = sub["two_point_attempt"].to_numpy() == 1
    ours = np.where(two, tp * v[:, 2] + (1 - tp) * v[:, 0], pm * v[:, 1] + (1 - pm) * v[:, 0])
    np.testing.assert_allclose(ours, sub["vegas_wp"].to_numpy(), atol=1e-9)
    # the answering team trails by one after its touchdown: a missed try loses, two points win
    trail = sub["score_differential"].to_numpy() == -1
    assert trail.sum() == 3 and (v[trail, 0] == 0).all() and (v[trail, 2] == 1).all()


def test_get_2pt_probs_values_overtime_tries_with_the_overtime_model(monkeypatch) -> None:
    """In overtime the try outcomes come from the overtime model, not the regulation booster's next-drive WP."""
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))  # the regulation path, if it leaked
    sub = _ot_try_rows()
    v = mod._ot_try_values(sub)
    out = mod.get_2pt_probs(sub)
    p2 = out["prob_2pt"].to_numpy()
    np.testing.assert_allclose(out["two_pt_wp"].to_numpy(), p2 * v[:, 2] + (1 - p2) * v[:, 0], atol=1e-12)
    assert not np.isclose(out["xp_wp"].to_numpy(), 0.999).any()
    trail = sub["score_differential"].to_numpy() == -1
    # trailing by one: a made two wins outright, so the option is worth the make probability itself
    np.testing.assert_allclose(out["two_pt_wp"].to_numpy()[trail], p2[trail], atol=1e-12)
    assert set(out["two_pt_recommendation"]) <= {"go_for_2", "kick_xp"}
    # get_2pt_wp folds the same outcome values
    wp_td = mod.get_2pt_wp(sub.assign(go_index=np.arange(len(sub))))["wp_td"].to_numpy()
    np.testing.assert_allclose(wp_td, np.fmax(out["two_pt_wp"].to_numpy(), out["xp_wp"].to_numpy()), atol=1e-12)


def test_an_overtime_touchdown_that_ends_the_game_has_no_try_decision(monkeypatch) -> None:
    """The same first-possession touchdowns in 2024 (modified sudden death) end the game: no try is played."""
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    sub = _ot_try_rows()
    first = sub[sub["score_differential"].to_numpy() == 6].reset_index(drop=True).assign(season=2024)
    assert len(first) == 4
    out = mod.get_2pt_probs(first)
    assert (out["two_pt_wp"] == 1).all() and (out["xp_wp"] == 1).all()
    assert out["two_pt_recommendation"].isna().all()


def test_overtime_tries_without_a_possession_number_are_nan(monkeypatch) -> None:
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    fix = (
        pl.read_parquet(OT_TRIES)
        .filter((pl.col("extra_point_attempt") == 1) | (pl.col("two_point_attempt") == 1))
        .drop("drive", "fixed_drive")
    )
    with pytest.warns(RuntimeWarning, match="overtime two-point tries without a possession number"):
        out = mod.get_2pt_probs(fix)
    assert out["two_pt_wp"].isna().all() and out["xp_wp"].isna().all()
    assert out["two_pt_recommendation"].isna().all()


def test_the_espn_pipeline_values_overtime_tries_with_the_overtime_model(monkeypatch) -> None:
    """ESPN 401772931 (2025_13_DEN_WAS): the try columns of both overtime touchdowns come from the overtime model,
    numbered on the whole game (no possession warning). Denver's opening touchdown leads by 6 with Washington still
    to answer; Washington's answering touchdown trails by 1, so a made two wins and the option is worth its make
    probability. The regulation next-drive WP is stubbed to 0.999 so a leak back to it shows."""
    import gzip
    import json
    import warnings

    from sportsdataverse.nfl import NFLPlayProcess
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object() if name == mod._WP_MODEL_FILE else None)
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    gz = Path(__file__).resolve().parent / "fixtures" / "overtime_tries" / "summary_401772931.json.gz"
    with gzip.open(gz, "rt", encoding="utf-8") as fh:
        summary = json.load(fh)
    # nflverse's line (WAS +6.5, total 43.5): the processor otherwise fetches one, which a hermetic test can't
    odds = {"gameSpread": 6.5, "overUnder": 43.5, "homeFavorite": False, "gameSpreadAvailable": True}
    proc = NFLPlayProcess(gameId=401772931, odds_override=odds)
    proc.espn_nfl_pbp(summary=summary)
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        proc.run_processing_pipeline()
    assert not [w for w in seen if "two-point tries without a possession number" in str(w.message)]
    ot = proc.plays_frame.filter((pl.col("period") > 4) & pl.col("two_pt_wp").is_not_null()).sort("game_play_number")
    assert ot.height == 2
    first, answer = ot.row(0, named=True), ot.row(1, named=True)
    assert first["xp_wp"] > first["two_pt_wp"] and first["two_pt_recommendation"] == "kick_xp"
    assert abs(first["xp_wp"] - 0.999) > 0.05
    assert answer["two_pt_wp"] == pytest.approx(answer["prob_2pt"], abs=1e-12)
    assert answer["two_pt_recommendation"] == "go_for_2"
    # ESPN's view of the two tries (possession number, lead, clock, season type, line) is nflverse's: same values
    sub = _ot_try_rows()
    nv = mod.get_2pt_probs(sub[sub["game_id"] == "2025_13_DEN_WAS"].reset_index(drop=True))
    for c in ("two_pt_wp", "xp_wp", "prob_2pt"):
        np.testing.assert_allclose(ot[c].to_numpy(), nv[c].to_numpy(), atol=1e-9, err_msg=c)


def test_overtime_try_outcomes_match_nflfastr_on_constructed_states() -> None:
    """Each outcome value against nflfastR's own ``ot_wp_states()`` (7.0.0 fd2334e9) on constructed try states that
    isolate it: a kick at ``p_make`` 0 or 1 is the value after a miss or a make, and a two-point try weighs the
    value after a made two. They reach what no 2025 try row can show on its own: a first-possession team up 8, an
    answering team level (the game goes on) or ahead, the postseason and modified sudden death."""
    import pandas as pd

    from sportsdataverse.nfl import _ot_wp
    from sportsdataverse.nfl import nfl_fourth_down as mod

    oracle = pd.read_csv(Path(__file__).parents[1] / "fixtures" / "nfl_ep_wp" / "overtime_try_states_oracle.csv")
    assert len(oracle) == 11
    d = pd.DataFrame(
        {
            "posteam": "A",
            "home_team": "A",
            "away_team": "B",
            "spread_line": oracle["spread"].astype(float),
            "score_differential": oracle["d"].astype(float),
            "season": oracle["season"].astype(float),
            "_ot_post": oracle["season_type"].eq("POST"),
            "_ot_secs": oracle["secs"].astype(float),
            "_ot_phase": oracle["phase"].astype(float),
        }
    )
    v = mod._ot_try_values(d)
    pat = oracle["kind"].eq("pat").to_numpy()
    pm = oracle["p_make"].to_numpy(dtype=float)
    tp = _ot_wp._two_point_prob(oracle["yardline_100"].to_numpy(dtype=float))
    ours = np.where(pat, pm * v[:, 1] + (1 - pm) * v[:, 0], tp * v[:, 2] + (1 - tp) * v[:, 0])
    np.testing.assert_allclose(ours, oracle["r_vegas_wp"].to_numpy(dtype=float), atol=1e-12)
    # the branches by themselves: up 8 after a made two on possession 1 is worth more than up 7, short of a win
    assert v[0, 0] < v[1, 1] < v[2, 2] < 1


def test_overtime_tries_numbered_on_the_tries_alone_warn_and_are_not_valued(monkeypatch) -> None:
    """The answering try alone numbers itself as the first possession: it trails after its own touchdown, which the
    first possession can't, so it is NaN and both warnings name the tries."""
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    fix = pl.read_parquet(OT_TRIES).filter(
        (pl.col("game_id") == "2025_13_DEN_WAS") & (pl.col("two_point_attempt") == 1)
    )
    assert fix.height == 1
    with pytest.warns(RuntimeWarning) as seen:
        out = mod.get_2pt_probs(fix)
    text = " ".join(str(w.message) for w in seen)
    assert "counted on the two-point tries alone" in text and "don't lead by six" in text
    assert out["two_pt_wp"].isna().all() and out["two_pt_recommendation"].isna().all()


@pytest.mark.parametrize(
    "possession, lead, valued",
    [(1, 6, True), (1, 3, False), (1, -1, False), (3, 6, True), (3, -1, False), (2, -1, True)],
)
def test_only_the_answering_try_may_lead_by_other_than_six(monkeypatch, possession, lead, valued) -> None:
    """Overtime and every later possession start level, so a touchdown there leads by six; a try that doesn't has the
    wrong possession number and used to get a confident answer (possession 1 up three: go for two)."""
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    fix = pl.read_parquet(OT_TRIES).filter(
        (pl.col("game_id") == "2025_13_DEN_WAS") & (pl.col("two_point_attempt") == 1)
    )
    row = fix.with_columns(ot_possession=pl.lit(possession), score_differential=pl.lit(float(lead)))
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        out = mod.get_2pt_probs(row)
    assert out["two_pt_wp"].notna().all() == valued
    assert any("don't lead by six" in str(w.message) for w in seen) != valued


def test_tries_cut_from_the_play_by_play_warn_whatever_their_down(monkeypatch) -> None:
    """A touchdown snap keeps its own down, so the down does not tell a frame of tries from a whole overtime."""
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    whole = pl.read_parquet(OT_TRIES)
    one = whole.filter((pl.col("game_id") == "2025_13_DEN_WAS") & (pl.col("two_point_attempt") == 1))
    cut = one.with_columns(down=pl.lit(2.0), score_differential=pl.lit(6.0))
    with pytest.warns(RuntimeWarning, match="counted on the two-point tries alone"):
        mod.get_2pt_probs(cut)
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        mod._prepare(mod._to_pandas(whole), what="two-point tries")  # the whole overtime numbers itself: no warning
    assert not [w for w in seen if "tries alone" in str(w.message)]


def test_a_postseason_first_possession_try_is_valued_by_the_answer(monkeypatch) -> None:
    """Postseason overtime is both-possess from 2022: a 2024 playoff opening touchdown still faces the answer."""
    from sportsdataverse.nfl import nfl_fourth_down as mod

    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.999))
    sub = _ot_try_rows()
    first = sub[sub["score_differential"].to_numpy() == 6].reset_index(drop=True)
    # the prepared rows carry the season type as _ot_post (from season_type, else the game_id week)
    post = first.assign(season=2024, _ot_post=True)
    reg = first.assign(season=2024, _ot_post=False)
    out_post, out_reg = mod.get_2pt_probs(post), mod.get_2pt_probs(reg)
    assert (out_post["xp_wp"] < 1).all() and out_post["two_pt_recommendation"].notna().all()
    assert (out_reg["xp_wp"] == 1).all() and out_reg["two_pt_recommendation"].isna().all()


@requires_models
def test_the_fourth_down_path_raises_no_try_warnings() -> None:
    """The try guard is for tries: the go-for-it path values the touchdowns of overtime fourth downs itself and
    stays silent (without the models the touchdown branch never runs, so this needs them)."""
    import warnings

    fix = pl.read_parquet(OT_FOURTH_DOWNS).sort("game_id", "play_id")
    fourth = fix.filter(
        (pl.col("down") == 4)
        & pl.col("play_type").is_in(["run", "pass", "punt", "field_goal"])
        & (pl.col("penalty") != 1)
    )
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        get_4th_down_probs(fourth)
    assert not [w for w in seen if "don't lead by six" in str(w.message) or "two-point tries" in str(w.message)]


@requires_models
@pytest.mark.filterwarnings("ignore::RuntimeWarning")  # overtime numbering warnings on this slice are not under test
def test_nflverse_play_by_play_is_prepared_even_with_posteam_spread(monkeypatch) -> None:
    """get_go_wp / get_punt_wp / get_fg_wp / get_2pt_probs decided "already prepared" by posteam_spread, which nflverse
    play-by-play can carry, and then raised KeyError (era3, era0, fg_roof, original_posteam); get_2pt_wp never
    prepared at all. Each public function runs on the raw rows, so reverting any one call site fails here."""
    from sportsdataverse.nfl import nfl_fourth_down as mod

    # regulation rows (qtr 4): overtime snaps are not post-touchdown states
    fix = pl.read_parquet(OT_FOURTH_DOWNS).filter(pl.col("down") == 4).head(20).with_columns(qtr=4).to_pandas()
    raw = fix.assign(posteam_spread=1.5)
    prepped = mod._prepared(raw)
    assert all(c in prepped.columns for c in mod._PREPARED_COLUMNS) and "era3" in prepped.columns
    assert mod._prepared(prepped) is prepped  # a prepared frame passes through untouched
    for fn in (mod.get_go_wp, mod.get_punt_wp, mod.get_fg_wp, mod.get_2pt_probs):
        assert len(fn(raw)) > 0, fn.__name__
    monkeypatch.setattr(mod, "_try_load", lambda name: object())
    monkeypatch.setattr(mod, "_calc_wp", lambda d: np.full(len(d), 0.5))
    out = mod.get_2pt_wp(fix)  # nflverse rows as they come: no go_index, no prepared columns
    assert len(out) == len(fix) and out["wp_td"].notna().all()


@pytest.mark.parametrize("season_type, expected", [(2, "REG"), (3, "POST"), (None, "REG")])
def test_espn_season_type_reaches_the_overtime_rules(season_type, expected) -> None:
    """No ESPN postseason overtime try exists yet, so the 3 -> POST mapping is pinned here."""
    from sportsdataverse.nfl.nfl_pbp import _espn_ot_context

    plays = pl.DataFrame(
        {"period": [4], "seasonType": [season_type]}, schema={"period": pl.Int64, "seasonType": pl.Int64}
    )
    src, exprs = _espn_ot_context(plays, 401000000)
    assert src.select(exprs)["season_type"].to_list() == [expected]
