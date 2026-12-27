"""Tests for the season win-probability enrichment (``mbb_win_prob``).

The helper enriches the pbp dataset **in place**: it appends two columns
(``pregame_home_prob``, ``home_win_prob``) to the ``load_mbb_pbp`` frame and
preserves every original column + dtype. ``home_win_prob`` is
:func:`mbb_in_game_win_prob`'s output unchanged, so the **reproduction gate**
below (byte parity for a game) transitively carries the model's holdout
gate (``tests/mbb/test_mbb_wp_model_cards.py``) over to the release column.
"""

from __future__ import annotations

import datetime

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.mbb.mbb_game_predict import mbb_in_game_win_prob, predict_margin, win_prob_from_margin
from sportsdataverse.mbb.mbb_win_prob import _WP_COLS, _compile_season_wp, build_mbb_season_wp

# synthetic play-by-play frames here carry no type_text / scoring_play / shooting_play, so the college
# possession input is unknown on every play; the warning is asserted in
# tests/mbb/test_mbb_home_possession.py::test_missing_play_columns_read_as_unknown
# The tiny synthetic slates and early as-of ratings here leave adj_net moving at the solver's cap, which warns
# RatingsConvergenceWarning. tests/common/test_ratings_iterative.py::test_cap_with_adj_net_still_moving_warns
# asserts that warning; the tests here check other things.
pytestmark = [
    pytest.mark.filterwarnings(r"ignore:home_possession\x3a no:UserWarning"),
    pytest.mark.filterwarnings(
        r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
    ),
]

_MON1 = datetime.date(2024, 1, 1)  # Monday
_MON3 = datetime.date(2024, 1, 15)  # two weeks later (Monday)


def _schedule() -> pl.DataFrame:
    """Two week-1 games (rating source) + one week-3 game (gets an as-of prob).

    Ids are ``Int32`` to mirror the raw ``load_mbb_schedule`` dtype (the trap
    ``_pregame_probs`` must cast past before calling ``mbb_predict_games``).
    """
    return pl.DataFrame(
        {
            "game_id": [1, 2, 3],
            "season": [2024, 2024, 2024],
            "date": [_MON1, _MON1, _MON3],
            "home_team_id": [1, 3, 1],
            "away_team_id": [2, 4, 3],
            "home_score": [75, 60, 80],
            "away_score": [70, 66, 62],
            "neutral_site": [False, False, False],
        },
        schema_overrides={
            "game_id": pl.Int32,
            "season": pl.Int32,
            "home_team_id": pl.Int32,
            "away_team_id": pl.Int32,
            "home_score": pl.Int32,
            "away_score": pl.Int32,
        },
    )


def _team_box() -> pl.DataFrame:
    """Two team rows per week-1 game (efficiency source for the as-of ratings)."""
    rows = []
    for gid, (h, a) in ((1, (1, 2)), (2, (3, 4))):
        for tid, sc in ((h, 75 if gid == 1 else 60), (a, 70 if gid == 1 else 66)):
            rows.append(
                {
                    "game_id": gid,
                    "season": 2024,
                    "game_date": _MON1,
                    "team_id": tid,
                    "field_goals_attempted": 60.0,
                    "offensive_rebounds": 10.0,
                    "turnovers": 12.0,
                    "free_throws_attempted": 20.0,
                    "team_score": float(sc),
                }
            )
    return pl.DataFrame(rows, schema_overrides={"game_id": pl.Int32, "season": pl.Int32, "team_id": pl.Int32})


def _pbp_game(gid: int, home: int, away: int, hname: str, aname: str, date: datetime.date) -> pl.DataFrame:
    """A tiny 3-play pbp frame in the ``load_mbb_pbp`` schema (Int32 ids)."""
    return pl.DataFrame(
        {
            "game_id": [gid, gid, gid],
            "season": [2024, 2024, 2024],
            "game_play_number": [1, 2, 3],
            "game_date": [date, date, date],
            "home_team_name": [hname, hname, hname],
            "away_team_name": [aname, aname, aname],
            "home_score": [0, 40, 80],
            "away_score": [0, 38, 62],
            "start_game_seconds_remaining": [2400, 1200, 20],
            "team_id": [home, away, home],
            "home_team_id": [home, home, home],
        },
        schema_overrides={
            "game_id": pl.Int32,
            "season": pl.Int32,
            "game_play_number": pl.Int32,
            "home_score": pl.Int32,
            "away_score": pl.Int32,
            "start_game_seconds_remaining": pl.Int32,
            "team_id": pl.Int32,
            "home_team_id": pl.Int32,
        },
    )


def _pbp() -> pl.DataFrame:
    # game 1 (week 1, no prior -> fallback anchor), game 3 (week 3, real as-of prob)
    return pl.concat([_pbp_game(1, 1, 2, "Aggies", "Bruins", _MON1), _pbp_game(3, 1, 3, "Aggies", "Cougars", _MON3)])


def test_enriches_pbp_in_place_preserving_columns_and_dtypes():
    src = _pbp()
    out = _compile_season_wp(src, _schedule(), _team_box())
    # every original pbp column preserved (name + dtype); exactly the 2 WP cols and the pace-prior flag added
    for col, dt in src.schema.items():
        assert out.schema[col] == dt, f"{col} dtype changed {dt} -> {out.schema[col]}"
    assert set(out.columns) - set(src.columns) == {*_WP_COLS, "wp_pace_prior"}
    assert out.schema["pregame_home_prob"] == pl.Float64
    assert out.schema["home_win_prob"] == pl.Float64
    # a box with turnovers is rated on its own possessions: no game is flagged
    assert out.schema["wp_pace_prior"] == pl.Boolean and not out["wp_pace_prior"].any()
    assert out.height == src.height  # one row per play, no drops


def test_sorted_by_game_then_play():
    out = _compile_season_wp(_pbp(), _schedule(), _team_box())
    assert out.select("game_id", "game_play_number").rows() == sorted(out.select("game_id", "game_play_number").rows())


def test_reproduces_in_game_win_prob_for_a_game():
    """GATE: per-play home_win_prob is exactly mbb_in_game_win_prob's output."""
    out = _compile_season_wp(_pbp(), _schedule(), _team_box())
    g = out.filter(pl.col("game_id") == 3).sort("game_play_number")
    p0 = g.get_column("pregame_home_prob")[0]
    expected = mbb_in_game_win_prob(_pbp_game(3, 1, 3, "Aggies", "Cougars", _MON3), p0)
    assert g.get_column("home_win_prob").to_list() == expected.get_column("home_win_prob").to_list()


def test_week3_game_gets_real_as_of_prob_not_fallback():
    out = _compile_season_wp(_pbp(), _schedule(), _team_box())
    fallback = win_prob_from_margin(predict_margin(0.0, 0.0, neutral=False), league="mens")
    p3 = out.filter(pl.col("game_id") == 3).get_column("pregame_home_prob")[0]
    assert abs(p3 - fallback) > 1e-9, "week-3 game should have an as-of rating-based prob, not the flat anchor"


def test_opening_week_game_uses_fallback_anchor():
    out = _compile_season_wp(_pbp(), _schedule(), _team_box())
    fallback = win_prob_from_margin(predict_margin(0.0, 0.0, neutral=False), league="mens")
    p1 = out.filter(pl.col("game_id") == 1).get_column("pregame_home_prob")[0]
    assert abs(p1 - fallback) < 1e-9, "opening-week game has no prior -> HFA-only fallback anchor"


def test_nan_pregame_anchor_coerced_to_fallback(monkeypatch):
    """A degenerate NaN as-of rating must never publish a NaN pregame_home_prob."""
    monkeypatch.setattr(
        "sportsdataverse.mbb.mbb_win_prob._pregame_probs",
        lambda schedule, team_box, *, league="mens", pace_prior_poss=None: pl.DataFrame(
            {"game_id": ["3"], "pregame_home_prob": [float("nan")]}
        ),
    )
    out = _compile_season_wp(_pbp(), _schedule(), _team_box())
    fallback = win_prob_from_margin(predict_margin(0.0, 0.0, neutral=False), league="mens")
    p3 = out.filter(pl.col("game_id") == 3).get_column("pregame_home_prob")[0]
    assert p3 == fallback
    assert out.get_column("pregame_home_prob").is_nan().sum() == 0
    assert out.get_column("home_win_prob").is_nan().sum() == 0


def test_empty_team_box_falls_back_without_crashing():
    """A season with pbp but no boxscores (empty team_box) must not crash."""
    out = _compile_season_wp(_pbp(), _schedule(), pl.DataFrame())
    fallback = win_prob_from_margin(predict_margin(0.0, 0.0, neutral=False), league="mens")
    assert out.height == _pbp().height
    assert out.get_column("pregame_home_prob").unique().to_list() == [fallback]
    assert out.get_column("home_win_prob").is_nan().sum() == 0


def test_empty_pbp_returns_unchanged():
    empty = pl.DataFrame()
    out = _compile_season_wp(empty, _schedule(), _team_box())
    assert out.height == 0


def test_return_as_pandas(monkeypatch):
    monkeypatch.setattr(
        "sportsdataverse.mbb.mbb_win_prob._load_league_frames",
        lambda season, league: (_pbp(), _schedule(), _team_box()),
    )
    monkeypatch.setattr("sportsdataverse.mbb.mbb_win_prob._season_projections", lambda *a, **k: None)
    out = build_mbb_season_wp(2024, return_as_pandas=True)
    assert isinstance(out, pd.DataFrame)
    assert set(_WP_COLS).issubset(out.columns)


# --- supp-013: compiled from a REAL season slice, scored against real outcomes ----------------------
# The tests above run on hand-built games. Here build_mbb_season_wp compiles the committed real 2023-24
# corpus (tests/fixtures/mbb_prediction/, README there): the first 400 games of pbp_sample_2024 (every
# 25th play; game_play_number = play order by clock), the full results_2024 schedule and team_box_2024.
# The oracle is each game's real result (`home_win`). Observed 2026-10-11: Brier in-game 0.14316,
# pregame 0.20503, base rate 0.23487 (the 2026-11 refit booster: in-game 0.14262). Floors rounded to the
# safe side, never raised.


@pytest.mark.filterwarnings(
    # one 2024 game has 0 under every turnover key; the warning is asserted by
    # tests/mbb/test_mbb_team_ratings.py::test_zero_turnover_game_is_dropped_with_a_warning
    "ignore:raw_game_efficiency.*0 turnovers under every turnover key:UserWarning"
)
def test_real_season_slice_compiles_and_scores_against_real_outcomes(monkeypatch):
    import importlib
    from pathlib import Path

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "mbb_prediction"
    pbp = pl.read_parquet(fix / "pbp_sample_2024.parquet")
    pbp = pbp.filter(pl.col("game_id").is_in(pbp["game_id"].unique().sort()[:400].implode())).with_columns(
        pl.int_range(pl.len())
        .over("game_id", order_by=-pl.col("start_game_seconds_remaining"))
        .alias("game_play_number")
    )
    sched, box = pl.read_parquet(fix / "results_2024.parquet"), pl.read_parquet(fix / "team_box_2024.parquet")
    core = importlib.import_module("sportsdataverse.mbb.mbb_win_prob")
    monkeypatch.setattr(core, "_load_league_frames", lambda season, league: (pbp, sched, box))
    out = build_mbb_season_wp(2024, pregame="weekly")
    assert out.height == pbp.height and set(pbp.columns) <= set(out.columns)
    y = out["home_win"].cast(pl.Float64)
    brier_wp = float(((out["home_win_prob"] - y) ** 2).mean())
    brier_pre = float(((out["pregame_home_prob"] - y) ** 2).mean())
    brier_base = float(((y.mean() - y) ** 2).mean())
    assert brier_wp <= 0.1432 and brier_pre <= 0.2051, (brier_wp, brier_pre)
    assert brier_wp < brier_pre < brier_base
    print("MBB_SEASON_WP_REAL_OK", round(brier_wp, 5), round(brier_pre, 5))


def test_release_wp_scores_overtime_on_the_game_page_clock(monkeypatch):
    """The enrichment scores each play as ``score_win_prob`` does, overtime included.

    ``ot_game_2022_401364358.parquet`` is one real overtime game from the 2022 release (README there),
    where overtime plays carry the game clock (0 and below), not the period clock: 35 rows that
    ``ot_adjusted_seconds`` re-clocks. Scored on the raw clock, each would read "game over at the
    current margin". The enrichment's prior is pinned to the one the game page used.
    """
    from pathlib import Path

    from sportsdataverse.mbb import mbb_win_prob
    from sportsdataverse.nba.nba_game_page import score_win_prob

    pbp = pl.read_parquet(
        Path(__file__).resolve().parents[1] / "fixtures" / "mbb_prediction" / "ot_game_2022_401364358.parquet"
    )
    page = score_win_prob(pbp, league="mbb")
    prior = float(page["pregame_home_prob"][0])
    monkeypatch.setattr(
        mbb_win_prob,
        "_pregame_probs",
        lambda *a, **k: pl.DataFrame({"game_id": ["401364358"], "pregame_home_prob": [prior]}),
    )
    release = _compile_season_wp(pbp, pl.DataFrame(), pl.DataFrame())
    unsettled = ~page["type_text"].is_in(["End Period", "End Game"]).fill_null(False)
    ot = (page["period_number"] > 2) & unsettled
    assert int(ot.sum()) > 30
    assert release["home_win_prob"].filter(unsettled).to_list() == page["home_win_prob"].filter(unsettled).to_list()


# --- the default anchor, the prior-blended projection, on the real 2023-24 season ---------------------
# preseason_prior_2024.parquet is load_preseason_prior(2024, ...), built from the 2022-23 release (README there).


def _real_2024():
    from pathlib import Path

    from sportsdataverse.mbb.mbb_pregame_projection import college_pregame_projections

    fix = Path(__file__).resolve().parents[1] / "fixtures" / "mbb_prediction"
    sched, box = pl.read_parquet(fix / "results_2024.parquet"), pl.read_parquet(fix / "team_box_2024.parquet")
    prior = pl.read_parquet(fix / "preseason_prior_2024.parquet")
    return fix, sched, box, college_pregame_projections(sched, box, prior=prior)


_REAL_2024_WARNINGS = "ignore:raw_game_efficiency.*0 turnovers under every turnover key:UserWarning"


@pytest.mark.filterwarnings(_REAL_2024_WARNINGS)
def test_projection_anchor_is_the_projection_scored_through_the_same_model(monkeypatch):
    """The default: each game's anchor is its ``rated_home_prob`` and nothing else differs from the weekly one.

    Observed 2026-12-24 on the same 400 real games as the weekly anchor's test above (teams with at least
    eight games, where the two anchors are closest): Brier pregame 0.2008 (weekly 0.2050), in-game 0.1416 (0.1425).
    """
    import importlib

    core = importlib.import_module("sportsdataverse.mbb.mbb_win_prob")
    fix, sched, box, proj = _real_2024()
    pbp = pl.read_parquet(fix / "pbp_sample_2024.parquet")
    pbp = pbp.filter(pl.col("game_id").is_in(pbp["game_id"].unique().sort()[:400].implode())).with_columns(
        pl.int_range(pl.len())
        .over("game_id", order_by=-pl.col("start_game_seconds_remaining"))
        .alias("game_play_number")
    )
    monkeypatch.setattr(core, "_load_league_frames", lambda season, league: (pbp, sched, box))
    prior = pl.read_parquet(fix / "preseason_prior_2024.parquet")
    calls = []
    monkeypatch.setattr(
        core, "load_preseason_prior", lambda season, schedule, *, league: calls.append((season, league)) or prior
    )

    weekly = build_mbb_season_wp(2024, pregame="weekly")
    assert calls == []  # the weekly anchor never reads the prior
    out = build_mbb_season_wp(2024)
    assert calls == [(2024, "mens")]
    assert build_mbb_season_wp(2024, pregame="projection").equals(out)

    assert out.columns == weekly.columns and out.schema == weekly.schema
    changed = {*_WP_COLS}
    assert out.drop(changed).equals(weekly.drop(changed))
    want = dict(zip(proj["game_id"].cast(pl.Utf8).to_list(), proj["rated_home_prob"].to_list(), strict=True))
    anchors = out.select(pl.col("game_id").cast(pl.Utf8), "pregame_home_prob").unique()
    assert anchors.height == 400  # one per game
    assert all(p == want[g] for g, p in anchors.iter_rows())
    one = out.filter(pl.col("game_id") == out["game_id"][0])
    rescored = mbb_in_game_win_prob(one, one["pregame_home_prob"][0])
    assert one["home_win_prob"].to_list() == rescored["home_win_prob"].to_list()

    y = out["home_win"].cast(pl.Float64)
    brier = {c: float(((out[c] - y) ** 2).mean()) for c in _WP_COLS}
    brier_weekly = {c: float(((weekly[c] - y) ** 2).mean()) for c in _WP_COLS}
    print("MBB_PROJECTION_ANCHOR", brier, brier_weekly)
    assert brier["pregame_home_prob"] < brier_weekly["pregame_home_prob"]
    assert brier["home_win_prob"] < brier_weekly["home_win_prob"]
    assert brier["pregame_home_prob"] <= 0.2009 and brier["home_win_prob"] <= 0.1417


@pytest.mark.filterwarnings(_REAL_2024_WARNINGS)
@pytest.mark.filterwarnings(
    r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
)
def test_projection_anchor_fixes_the_early_season_over_confidence():
    """Why the projection is the default: with a team under five games the weekly anchor is far too sure of itself.

    Observed 2026-12-24 on 660 real games: Brier 0.1418 with the projection, 0.2136 with the weekly anchor.
    """
    from sportsdataverse.mbb.mbb_win_prob import _pregame_probs

    _, sched, box, proj = _real_2024()
    g = (
        proj.filter(pl.min_horizontal("home_games", "away_games") < 5)
        .select(pl.col("game_id").cast(pl.Utf8), "rated_home_prob")
        .join(_pregame_probs(sched, box), on="game_id")
        .join(sched.select("game_id", y=(pl.col("home_score") > pl.col("away_score")).cast(pl.Float64)), on="game_id")
        .drop_nulls()
    )
    brier = {c: float(((g[c] - g["y"]) ** 2).mean()) for c in ("rated_home_prob", "pregame_home_prob")}
    print("MBB_EARLY_ANCHOR", g.height, brier)
    assert g.height > 400
    assert brier["rated_home_prob"] < brier["pregame_home_prob"] - 0.02


@pytest.mark.filterwarnings(
    r"ignore:iterative_opponent_adjust\x3a adj_net still moving:sportsdataverse.errors.RatingsConvergenceWarning"
)
@pytest.mark.parametrize("league", ["mens", "womens"])
def test_season_projections_are_the_published_projection(monkeypatch, league):
    """The anchor built from frames in hand is ``mbb_pregame_projections``' season, row for row (real 2026-27 slice).

    The play-by-play producers hold the frames; the game page loads them. Both must print one number. The prior
    is loaded with the schedule as released (``home_id``), which ``load_preseason_prior`` needs, not a renamed one.
    """
    from pathlib import Path

    from sportsdataverse.mbb import mbb_pregame_projection, mbb_win_prob

    fix = (
        Path(__file__).resolve().parents[1] / "fixtures" / ("mbb_prediction" if league == "mens" else "wbb_prediction")
    )
    sched, box, prior = (
        pl.read_parquet(fix / f"pregame_projection_{n}_2027.parquet") for n in ("schedule", "team_box", "prior")
    )

    def load_prior(season, schedule, *, league):
        assert season == 2027 and {"home_id", "away_id", "game_date"} <= set(schedule.columns)
        return prior

    monkeypatch.setattr(mbb_pregame_projection, "_league_loaders", lambda lg: (lambda s: sched, lambda s: box))
    for module in (mbb_pregame_projection, mbb_win_prob):
        monkeypatch.setattr(module, "load_preseason_prior", load_prior)
    got = mbb_win_prob._season_projections(2027, sched, box, league=league)
    assert got is not None and (got["prior_games"] > 0).all()
    assert got.equals(mbb_pregame_projection.mbb_pregame_projections(2027, league=league))


def test_a_season_with_no_schedule_or_box_takes_the_fallback_by_default(monkeypatch):
    """The empty, column-less frames of a season with pbp only still compile under the default anchor."""
    from sportsdataverse.mbb import mbb_win_prob

    monkeypatch.setattr(mbb_win_prob, "_load_league_frames", lambda *a: (_pbp(), pl.DataFrame(), pl.DataFrame()))
    monkeypatch.setattr(mbb_win_prob, "load_preseason_prior", lambda *a, **k: pl.DataFrame())
    out = build_mbb_season_wp(2024)
    fallback = win_prob_from_margin(predict_margin(0.0, 0.0, neutral=False), league="mens")
    assert out.get_column("pregame_home_prob").unique().to_list() == [fallback]


def test_unrated_projection_takes_the_fallback_anchor():
    proj = pl.DataFrame({"game_id": [1, 3], "rated_home_prob": [None, 0.8]}, schema_overrides={"game_id": pl.Int32})
    out = _compile_season_wp(_pbp(), _schedule(), _team_box(), projections=proj)
    fallback = win_prob_from_margin(predict_margin(0.0, 0.0, neutral=False), league="mens")
    got = dict(out.select("game_id", "pregame_home_prob").unique().iter_rows())
    assert got == {1: fallback, 3: 0.8}


def test_unknown_pregame_anchor_raises_before_loading(monkeypatch):
    monkeypatch.setattr("sportsdataverse.mbb.mbb_win_prob._load_league_frames", lambda *a: pytest.fail("loaded"))
    with pytest.raises(ValueError, match="pregame must be"):
        build_mbb_season_wp(2024, pregame="blended")  # type: ignore[arg-type]
