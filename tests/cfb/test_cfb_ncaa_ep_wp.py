"""EP / WP on the NCAA (stats.ncaa.org) cfbfastR frame: rules and ESPN parity."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb import add_ep_wp, to_cfbfastr
from sportsdataverse.cfb.cfb_ncaa_box import DRIVES_SCHEMA, LINESCORE_SCHEMA, SCORING_SUMMARY_SCHEMA
from sportsdataverse.cfb.cfb_ncaa_ep_wp import _state
from sportsdataverse.cfb.cfb_ncaa_pbp import DRIVE_TITLES_SCHEMA, PBP_SCHEMA

FIXTURES = Path(__file__).parent / "fixtures" / "ncaa_ep_wp"
ADDED = [
    "ep_before",
    "ep_after",
    "EPA",
    "wp_before",
    "wp_after",
    "wpa",
    "def_wp_before",
    "def_wp_after",
    "home_wp_before",
    "away_wp_before",
    "home_wp_after",
    "away_wp_after",
]

# ---------------------------------------------------------------- synthetic game
# (period, minutes, seconds, offense, down, distance, yards_to_goal, play_type, home score, away score),
# scores after the play. H is home; H kicks off to start the game, so A receives first.
_ROWS = [
    (1, 15, 0, "A", 1, 10, 65, "Kickoff", 0, 0),  # 0
    (1, 14, 55, "A", 1, 10, 75, "Rush", 0, 0),  # 1
    (1, 14, 20, "A", 2, 5, 70, "Pass Reception", 0, 0),  # 2
    (1, 13, 40, "A", 1, 10, 40, "Pass Reception", 0, 0),  # 3
    (1, 13, 0, "A", 1, 10, 15, "Passing Touchdown", 0, 6),  # 4
    (1, None, None, "A", 1, 0, 3, "Extra Point Good", 0, 7),  # 5
    (1, 12, 55, "H", 1, 10, 65, "Kickoff", 0, 7),  # 6
    (1, 12, 50, "H", 1, 10, 75, "Rush", 0, 7),  # 7
    (1, 12, 10, "H", 2, 4, 69, "Timeout", 0, 7),  # 8
    (1, 12, 10, "H", 2, 4, 69, "Pass Reception", 0, 7),  # 9
    (1, 11, 30, "H", 1, 10, 50, "Interception Return", 0, 7),  # 10
    (1, 11, 20, "A", 1, 10, 45, "Rush", 0, 7),  # 11
    (2, 0, 5, "A", 1, 10, 30, "Rush", 0, 7),  # 12
    (2, 0, 0, "A", 2, 6, 26, "End Period", 0, 7),  # 13
    (3, 15, 0, "H", 1, 10, 65, "Kickoff", 0, 7),  # 14
    (3, 14, 50, "H", 1, 10, 75, "Rush", 0, 7),  # 15
    (4, 0, 3, "H", 4, 2, 20, "Field Goal Good", 3, 7),  # 16
    (4, 0, 0, "H", 1, 10, 65, "End Period", 3, 7),  # 17
]


def _game(rows=_ROWS, season: int = 2024, game_id: int = 1, synth: tuple[int, ...] = ()) -> pl.DataFrame:
    recs = []
    for i, (p, m, s, off, dn, dist, ytg, pt, hs, as_) in enumerate(rows):
        home = off == "H"
        recs.append(
            {
                "game_id": game_id,
                "season": season,
                "period": p,
                "clock.minutes": m,
                "clock.seconds": s,
                "pos_team": off,
                "def_pos_team": "A" if home else "H",
                "home": "H",
                "away": "A",
                "down": dn,
                "distance": dist,
                "yards_to_goal": ytg,
                "pos_team_score": hs if home else as_,
                "def_pos_team_score": as_ if home else hs,
                "play_type": pt,
                "kickoff_play": pt.startswith("Kickoff"),
                "ot_synthesized": i in synth,
            }
        )
    return pl.DataFrame(recs).with_columns(
        pl.col("game_id", "season").cast(pl.Int64),
        pl.col("period", "clock.minutes", "clock.seconds", "down", "distance", "yards_to_goal").cast(pl.Int64),
    )


@pytest.fixture(scope="module")
def game() -> pl.DataFrame:
    return add_ep_wp(_game())


def test_adds_columns_as_float64_and_keeps_rows(game):
    assert game.height == len(_ROWS)
    for c in ADDED:
        assert game.schema[c] == pl.Float64, c
    assert game.select(pl.col(ADDED).null_count().sum()).row(0) == (0,) * len(ADDED)


def test_touchdown_with_separate_try_is_worth_six_point_nine_two(game):
    assert game["ep_after"][4] == pytest.approx(6.92)
    assert game["ep_before"][5] == pytest.approx(0.92)
    assert game["ep_after"][5] == pytest.approx(1.0)


def test_field_goal_ends_at_three(game):
    assert game["ep_after"][16] == pytest.approx(3.0)


def test_turnover_negates_the_next_offense_ep_and_wp(game):
    assert game["ep_after"][10] == pytest.approx(-game["ep_before"][11])
    assert game["wp_after"][10] == pytest.approx(1 - game["wp_before"][11])


def test_same_offense_reads_next_snap(game):
    assert game["ep_after"][1] == pytest.approx(game["ep_before"][2])
    assert game["wp_after"][1] == pytest.approx(game["wp_before"][2])


def test_end_of_half_ends_at_zero_ep_and_carries_wp_to_second_half(game):
    assert game["ep_after"][12] == 0.0
    # A had the ball at the half; H receives the second-half kickoff
    assert game["wp_after"][12] == pytest.approx(1 - game["wp_before"][14])


def test_last_play_of_game_settles_wp_on_final_score(game):
    # H kicks a field goal to trail 3-7 as time expires
    assert game["wp_after"][16] == 0.0
    assert game["home_wp_after"][16] == 0.0
    assert game["away_wp_after"][16] == 1.0


def test_dead_balls_carry_state_with_zero_epa_wpa(game):
    for i in (8, 13, 17):
        assert game["EPA"][i] == 0.0
        assert game["wpa"][i] == 0.0
    assert game["ep_before"][8] == pytest.approx(game["ep_before"][9])


def test_timeout_between_touchdown_and_try_is_skipped():
    rows = [*_ROWS[:5], (1, None, None, "A", 1, 0, 3, "Timeout", 0, 6), *_ROWS[5:]]
    out = add_ep_wp(_game(rows))
    assert out["ep_after"][4] == pytest.approx(6.92)
    assert out["EPA"][5] == 0.0
    assert out["wpa"][5] == 0.0


def test_kickoff_starts_from_the_touchback_spot():
    base = add_ep_wp(_game())
    moved = list(_ROWS)
    moved[6] = (*moved[6][:6], 40, *moved[6][7:])  # kickoff row's printed spot ignored
    assert add_ep_wp(_game(moved))["ep_before"][6] == pytest.approx(base["ep_before"][6])
    as_snap = list(_ROWS)
    as_snap[6] = (1, 12, 55, "H", 1, 10, 75, "Rush", 0, 7)  # 1st and 10 at the 25, same clock
    assert add_ep_wp(_game(as_snap))["ep_before"][6] == pytest.approx(base["ep_before"][6])
    # touchback at the 20 before 2012
    old = _game(season=2011)
    assert _state(old)["_ytg"][6] == 80
    assert _state(_game())["_ytg"][6] == 75


def test_try_wp_is_the_expected_board_at_the_ensuing_kickoff():
    good = add_ep_wp(_game())
    missed_rows = list(_ROWS)
    missed_rows[5] = (1, None, None, "A", 1, 0, 3, "Extra Point Missed", 0, 6)
    missed_rows[6:] = [(*r[:8], r[8], r[9] - 1) for r in _ROWS[6:]]
    missed = add_ep_wp(_game(missed_rows))
    w1, w0 = good["wp_after"][5], missed["wp_after"][5]
    assert w1 > w0
    board = 0.92 * w1 + 0.08 * w0
    assert good["wp_before"][5] == pytest.approx(board)
    assert missed["wp_before"][5] == pytest.approx(board)
    # the touchdown carries the try's expectation
    assert good["wp_after"][4] == pytest.approx(board)


def test_penalty_in_front_of_a_try_is_a_dead_ball():
    rows = [*_ROWS[:5], (1, None, None, "A", 1, 10, 15, "Penalty", 0, 6), *_ROWS[5:]]
    out = add_ep_wp(_game(rows))
    assert out["EPA"][5] == 0.0
    assert out["wpa"][5] == 0.0
    assert out["ep_after"][4] == pytest.approx(6.92)


def test_unknown_marker_lines_are_dead_balls():
    rows = [*_ROWS[:2], (1, None, None, "A", 2, 5, 70, "Unknown", 0, 0), *_ROWS[2:]]
    out = add_ep_wp(_game(rows))
    assert out["EPA"][2] == 0.0
    assert out["ep_after"][1] == pytest.approx(out["ep_before"][3])


def test_goal_to_go_distance_zero_reads_as_yards_to_goal():
    rows = list(_ROWS)
    rows[4] = (1, 13, 0, "A", 1, 0, 15, "Passing Touchdown", 0, 6)
    zero = add_ep_wp(_game(rows))
    rows[4] = (1, 13, 0, "A", 1, 15, 15, "Passing Touchdown", 0, 6)
    assert zero["ep_before"][4] == pytest.approx(add_ep_wp(_game(rows))["ep_before"][4])


def test_missing_clock_is_interpolated_within_the_period():
    rows = list(_ROWS)
    rows[2] = (1, None, None, "A", 2, 5, 70, "Pass Reception", 0, 0)
    clock = _state(_game(rows))["_clock"]
    assert clock[1] == 895  # 14:55
    assert clock[3] == 820  # 13:40
    assert clock[2] == pytest.approx((895 + 820) / 2)


def test_timeouts_imputed_three_per_half_and_one_in_overtime():
    rows = [
        *_ROWS[:16],
        (4, 0, 3, "H", 4, 2, 20, "Field Goal Good", 7, 7),
        (4, 0, 0, "H", 1, 10, 65, "End Period", 7, 7),
        (5, None, None, "A", None, None, None, "Uncategorized Touchdown", 7, 14),
        (5, None, None, "H", None, None, None, "Unknown", 7, 14),
    ]
    s = _state(_game(rows, synth=(18, 19)))
    assert s.filter(pl.col("period") <= 4)["_to"].unique().to_list() == [3]
    assert s.filter(pl.col("period") == 5)["_to"].unique().to_list() == [1]
    # overtime has no clock; a synthesized possession is 1st and 10 at the 25
    assert s.filter(pl.col("period") == 5).select("_tsr", "_adj", "_down", "_dist", "_ytg").unique().rows() == [
        (0, 0, 1, 10, 25)
    ]
    out = add_ep_wp(_game(rows, synth=(18, 19)))
    assert out["ep_after"][18] == pytest.approx(7.0)
    assert out["wp_after"][19] == 0.0  # H's overtime possession fails: final 7-14


def test_games_are_scored_independently():
    two = pl.concat([_game(game_id=1), _game(game_id=2)])
    out = add_ep_wp(two)
    one = add_ep_wp(_game())
    for c in ("ep_before", "ep_after", "wp_before", "wp_after"):
        np.testing.assert_allclose(out[c][: len(_ROWS)].to_numpy(), one[c].to_numpy())
        np.testing.assert_allclose(out[c][len(_ROWS) :].to_numpy(), one[c].to_numpy())


def test_pandas_in_and_out():
    out = add_ep_wp(_game().to_pandas(), return_as_pandas=True)
    assert list(out.columns[-len(ADDED) :]) == ADDED


def test_empty_frame_and_missing_columns():
    empty = add_ep_wp(_game().head(0))
    assert empty.height == 0
    assert set(ADDED) <= set(empty.columns)
    with pytest.raises(ValueError, match="kickoff_play"):
        add_ep_wp(_game().drop("kickoff_play"))


# ---------------------------------------------------------------- to_cfbfastr on real pages
def _next_snap_team(df: pl.DataFrame) -> pl.Series:
    snap = ~pl.col("play_type").is_in(["Timeout", "End Period", "Unknown", "Penalty"]) & ~pl.col("kickoff_play")
    return df.select(pl.when(snap).then(pl.col("pos_team")).shift(-1).backward_fill()).to_series()


def test_to_cfbfastr_numbers_overtime_periods_on_pages_that_print_ot_snaps():
    # Army at Michigan 2019 (2OT): one "Start of OT quarter" line, then four possessions
    plays = _ncaa(1735311)
    marker = plays["play_text"].str.contains("Start of OT quarter").arg_true()[0]
    ot = plays[marker:]
    assert (ot["period"] >= 5).all()
    assert plays[:marker]["period"].max() == 4
    assert ot["half"].unique().to_list() == [3]
    assert ot.select(pl.col("clock.minutes", "clock.seconds").unique()).rows() == [(0, 0)]
    assert ot["TimeSecsRem"].null_count() == ot.height
    firsts = (
        ot.filter(pl.col("down").is_not_null(), ~pl.col("play_type").is_in(["Unknown", "Timeout"]))
        .group_by("period", maintain_order=True)
        .agg(pl.col("pos_team").unique(maintain_order=True))
    )
    assert firsts.rows() == [(5, ["Army West Point", "Michigan"]), (6, ["Michigan", "Army West Point"])]


def test_to_cfbfastr_walks_printed_overtime_to_the_final_without_rebuilding_it():
    # Buffalo vs Stony Brook 2014, 26-23 in five overtimes: the page prints every OT snap but
    # titles the OT drives "0 - 0", and its scoring summary carries the OT running score
    plays = _ncaa(689482)
    assert not plays["ot_synthesized"].fill_null(False).any()  # nothing rebuilt a second time
    ot = plays.filter(pl.col("period") >= 5)
    assert ot["period"].unique().sort().to_list() == [5, 6, 7, 8, 9]
    last = plays.tail(1).row(0, named=True)
    assert (last["pos_team"], last["pos_team_score"], last["def_pos_team_score"]) == ("Buffalo", 26, 23)
    # the running score moves through overtime: 10-10 after regulation, 20-20 after two OTs
    fg = ot.filter(pl.col("play_type") == "Field Goal Good")
    assert fg.select("pos_team", "pos_team_score", "def_pos_team_score").rows()[:2] == [
        ("Stony Brook", 13, 10),
        ("Buffalo", 13, 13),
    ]


def test_to_cfbfastr_keeps_an_onside_kick_on_the_receiving_team():
    # Illinois vs Purdue 2024: both onside kicks are recovered by the team that kicked
    plays = _ncaa(5336765)
    plays = plays.with_columns(_next=_next_snap_team(plays))
    onside = plays.filter(pl.col("play_text").str.contains("(?i)onside"))
    assert onside["pos_team"].to_list() == ["Purdue", "Illinois"]
    assert onside["_next"].to_list() == ["Illinois", "Purdue"]
    assert onside["pos_team_score"].to_list() == [3, 40]  # the receiver's score, not the kicker's


def test_to_cfbfastr_scores_a_two_point_try_written_as_good():
    # Wisconsin vs Michigan 2019: "Patterson, Shea pass attempt to Black, Tarik good." (pages
    # through 2021 write a made try "good"; 2025 pages write "Successful")
    plays = _ncaa(1735920)
    i = plays["play_text"].str.contains("pass attempt to Black, Tarik good").arg_true()[0]
    assert plays["pos_team_score"][i] == 8
    after = plays[i + 1 :]
    # the 2 points were booked on Wisconsin's next punt, ten rows later
    assert after.filter(pl.col("pos_team") == "Michigan")["pos_team_score"].min() >= 8
    assert after.filter(pl.col("pos_team") == "Wisconsin")["def_pos_team_score"].min() >= 8


def test_onside_kick_recovered_by_the_kicker_flips_ep_and_wp():
    out = add_ep_wp(_ncaa(5336765)).with_row_index("i")
    for i in out.filter(pl.col("play_text").str.contains("(?i)onside"))["i"]:
        assert out["ep_after"][i] == pytest.approx(-out["ep_before"][i + 1])
        assert out["wp_after"][i] == pytest.approx(1 - out["wp_before"][i + 1])
        assert out["EPA"][i] < 0  # the receiving team lost the ball at the kicker's 40-something


# ---------------------------------------------------------------- ESPN parity
def _frame(rows, schema):
    if not rows:
        return pl.DataFrame(schema=schema)
    df = pl.DataFrame(rows, infer_schema_length=None)
    return df.cast({k: v for k, v in schema.items() if k in df.columns}).select([k for k in schema if k in df.columns])


def _ncaa(cid: int) -> pl.DataFrame:
    with gzip.open(FIXTURES / f"ncaa_{cid}.json.gz", "rt", encoding="utf-8") as fh:
        d = json.load(fh)
    drives = _frame(d.get("drives") or [], DRIVES_SCHEMA)
    return to_cfbfastr(
        _frame(d["pbp"], PBP_SCHEMA),
        season=d["season"],
        drives=drives,
        linescore=_frame(d.get("linescore") or [], LINESCORE_SCHEMA),
        drive_titles=_frame(d.get("drive_titles") or [], DRIVE_TITLES_SCHEMA),
        ot_drives=drives,
        scoring_summary=_frame(d.get("scoring_summary") or [], SCORING_SUMMARY_SCHEMA),
    )


def _goal(dist: str, ytg: str) -> pl.Expr:
    return pl.when(pl.col(dist) <= 0).then(pl.col(ytg)).otherwise(pl.col(dist)).cast(pl.Int64)


#: Nearest-clock match window. Many NCAA pages print the clock on only some snaps (the rest
#: are interpolated), so a snap's clock can sit minutes from ESPN's; the match rate stopped
#: rising at 180 s on every fixture game (2026-12-13).
_TOL = 180

#: Observed 2026-12-13 (sdv-py 37cdc64 + this module), each floored / ceiled at the next
#: hundredth (thousandth for correlations) so the gate holds what was measured:
#: (game, match rate, EP r, EP MAE, WP r, WP MAE).
#: 5336664: 0.938 / 1.0000 / 0.0005 / 1.0000 / 0.0013
#: 5336767: 0.921 / 0.9993 / 0.0296 / 0.9966 / 0.0122
#: 1735311 (2OT): 0.969 / 0.9990 / 0.0372 / 0.9862 / 0.0225
#: 1735920: 0.953 / 0.9993 / 0.0387 / 0.9997 / 0.0067
PARITY = {
    (5336664, 401628449): (0.93, 0.999, 0.001, 0.999, 0.002),
    (5336767, 401628538): (0.92, 0.999, 0.03, 0.996, 0.013),
    (1735311, 401112223): (0.96, 0.998, 0.04, 0.986, 0.023),
    (1735920, 401112224): (0.95, 0.999, 0.04, 0.999, 0.007),
}


def _parity(cid: int, gid: int, periods: pl.Expr) -> tuple[float, float, float, float, float]:
    """(match rate, EP r, EP MAE, WP r, WP MAE) of ``add_ep_wp`` against the ESPN processor."""
    plays = add_ep_wp(_ncaa(cid))
    n = (
        plays.with_columns(_clock=_state(plays)["_clock"].round(0))
        .filter(periods, pl.col("down").is_between(1, 4))
        .select(
            pl.col("period").cast(pl.Int64),
            (pl.col("pos_team") == pl.col("home")).alias("is_home"),
            pl.col("down").cast(pl.Int64),
            _goal("distance", "yards_to_goal").alias("distance"),
            pl.col("yards_to_goal").cast(pl.Int64),
            (pl.col("period") * 10_000 - pl.col("_clock")).cast(pl.Int64).alias("t"),
            "ep_before",
            "wp_before",
        )
        .drop_nulls("t")
        .sort("t")
    )
    e = (
        pl.read_parquet(FIXTURES / "espn_reference.parquet")
        .filter(pl.col("espn_game_id") == gid, periods, pl.col("down").is_between(1, 4))
        .with_row_index("erow")
        .select(
            "erow",
            pl.col("period").cast(pl.Int64),
            "is_home",
            pl.col("down").cast(pl.Int64),
            _goal("distance", "yards_to_goal").alias("distance"),
            pl.col("yards_to_goal").cast(pl.Int64),
            (pl.col("period") * 10_000 - 60 * pl.col("clock_minutes") - pl.col("clock_seconds"))
            .cast(pl.Int64)
            .alias("t"),
            pl.col("ep_before").alias("espn_ep"),
            pl.col("wp_before").alias("espn_wp"),
        )
        .sort("t")
    )
    assert n.schema["t"] == e.schema["t"] == pl.Int64
    m = (
        n.join_asof(
            e,
            on="t",
            by=["period", "is_home", "down", "distance", "yards_to_goal"],
            strategy="nearest",
            tolerance=_TOL,
            check_sortedness=False,  # both sides are sorted on t; polars cannot verify it per by-group
        )
        .drop_nulls("erow")
        .unique("erow", keep="first", maintain_order=True)
    )
    return (
        m.height / e.height,
        float(np.corrcoef(m["ep_before"], m["espn_ep"])[0, 1]),
        float((m["ep_before"] - m["espn_ep"]).abs().mean()),
        float(np.corrcoef(m["wp_before"], m["espn_wp"])[0, 1]),
        float((m["wp_before"] - m["espn_wp"]).abs().mean()),
    )


def _assert_gate(observed, gate) -> None:
    rate, ep_r, ep_mae, wp_r, wp_mae = observed
    rate_min, ep_r_min, ep_mae_max, wp_r_min, wp_mae_max = gate
    assert rate >= rate_min, observed
    assert ep_r >= ep_r_min, observed
    assert ep_mae <= ep_mae_max, observed
    assert wp_r >= wp_r_min, observed
    assert wp_mae <= wp_mae_max, observed


@pytest.mark.parametrize(("cid", "gid"), list(PARITY))
def test_ep_wp_parity_with_espn_processor(cid, gid):
    _assert_gate(_parity(cid, gid, pl.col("period") <= 4), PARITY[(cid, gid)])


#: Overtime snaps of 1735311 (2OT), the only fixture game whose page prints them. Observed
#: 2026-12-13 after NC18 numbered its overtime periods: 0.8947 (17 of 19 ESPN snaps) /
#: 1.0000 / 8e-8 / 1.0000 / 1e-8 (the matched snaps score exactly as ESPN's).
OT_PARITY = (0.89, 0.999, 0.001, 0.999, 0.001)


def test_ep_wp_parity_with_espn_processor_in_overtime():
    _assert_gate(_parity(1735311, 401112223, pl.col("period") >= 5), OT_PARITY)
