"""EP / WP on the NCAA (stats.ncaa.org) cfbfastR frame: rules and ESPN parity."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb import add_ep_wp, to_cfbfastr
from sportsdataverse.cfb.cfb_ncaa_cfbfastr import _two_point_good
from sportsdataverse.cfb.cfb_ncaa_box import DRIVES_SCHEMA, LINESCORE_SCHEMA, SCORING_SUMMARY_SCHEMA
from sportsdataverse.cfb.cfb_ncaa_ep_wp import _state
from sportsdataverse.cfb.cfb_ncaa_pbp import DRIVE_TITLES_SCHEMA, PBP_SCHEMA
from sportsdataverse.cfb.cfb_wp_overtime import ot_drive_ep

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


def _game(
    rows=_ROWS, season: int = 2024, game_id: int = 1, synth: tuple[int, ...] = (), completed: bool = True
) -> pl.DataFrame:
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
                "game_completed": completed,  # to_cfbfastr: the page printed "End of game"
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


def test_synthesized_overtime_possession_is_first_and_ten_at_the_25():
    rows = [
        *_ROWS[:16],
        (4, 0, 3, "H", 4, 2, 20, "Field Goal Good", 7, 7),
        (4, 0, 0, "H", 1, 10, 65, "End Period", 7, 7),
        (5, None, None, "A", None, None, None, "Uncategorized Touchdown", 7, 14),
        (5, None, None, "H", None, None, None, "Unknown", 7, 14),
    ]
    s = _state(_game(rows, synth=(18, 19)))
    # overtime has no clock; a synthesized possession is 1st and 10 at the 25
    assert s.filter(pl.col("period") == 5).select("_tsr", "_adj", "_down", "_dist", "_ytg").unique().rows() == [
        (0, 0, 1, 10, 25)
    ]
    out = add_ep_wp(_game(rows, synth=(18, 19)))
    assert out["ep_after"][18] == pytest.approx(7.0)
    assert out["wp_after"][19] == 0.0  # H's overtime possession fails: final 7-14


def _with_text(df: pl.DataFrame, texts: dict[int, str]) -> pl.DataFrame:
    return df.with_columns(play_text=pl.Series([texts.get(i) for i in range(df.height)], dtype=pl.Utf8))


def test_timeouts_counted_from_named_timeout_rows():
    # A's three first-half timeouts: one printed twice in a row (one timeout), a media stoppage
    # ("Other") and a fourth A timeout are not charged; the count resets at the half
    rows = [*_ROWS[:8]]
    rows += [(1, 12, 10, "H", 2, 4, 69, "Timeout", 0, 7)] * 2  # 8, 9: the same line twice
    rows += [
        (1, 12, 10, "H", 2, 4, 69, "Timeout", 0, 7),  # 10: Other
        (1, 12, 10, "H", 2, 4, 69, "Pass Reception", 0, 7),  # 11
        (1, 11, 50, "H", 1, 10, 50, "Timeout", 0, 7),  # 12: ARMY (A)
        (1, 11, 40, "H", 1, 10, 50, "Timeout", 0, 7),  # 13: H
        (1, 11, 30, "H", 1, 10, 50, "Timeout", 0, 7),  # 14: A
        (1, 11, 20, "H", 1, 10, 50, "Timeout", 0, 7),  # 15: A, a fourth
        (1, 11, 10, "H", 1, 10, 50, "Rush", 0, 7),  # 16
        *_ROWS[14:16],  # 17, 18: second half
    ]
    texts = {8: "Timeout ARMY, clock 12:10.", 9: "Timeout ARMY, clock 12:10.", 10: "Timeout Other, clock 12:10."}
    texts |= {12: "Timeout ARMY, clock 11:50.", 13: "Timeout Home U, clock 11:40.", 14: "Timeout Army, clock 11:30."}
    texts[15] = "Timeout ARMY, clock 11:20."
    g = _game(rows).with_columns(pl.col("pos_team", "def_pos_team").str.replace("^A$", "Army West Point"))
    g = _with_text(g.with_columns(pl.col("home").str.replace("^H$", "Home University")), texts)
    g = g.with_columns(pl.col("pos_team", "def_pos_team").str.replace("^H$", "Home University"))
    s = _state(g)
    assert s["_away_to"].to_list() == [3] * 9 + [2] * 3 + [2, 1, 1, 0, 0, 3, 3]
    assert s["_home_to"].to_list() == [3] * 14 + [2, 2, 2, 3, 3]
    # H has the ball after its own timeout: its WP features read 2 left, the defense 0
    assert (s["_to"][16], s["_to_def"][16]) == (2, 0)
    base = add_ep_wp(g.drop("play_text"))
    assert add_ep_wp(g)["wp_before"][16] != pytest.approx(base["wp_before"][16])


def test_overtime_timeouts_one_per_period_shared_from_the_third_overtime_in_2025():
    ot = [(p, None, None, "A", 1, 10, 25, t, 7, 7) for p in (5, 6, 7, 8) for t in ("Timeout", "Rush")]
    rows = [*_ROWS[:16], (4, 0, 3, "H", 4, 2, 20, "Field Goal Good", 7, 7), *ot]
    texts = {17 + 2 * k: "Timeout A, clock 15:00." for k in range(4)}
    used = {
        season: _state(_with_text(_game(rows, season=season), texts)).filter(pl.col("play_type") == "Rush")["_away_to"]
        for season in (2024, 2025)
    }
    assert used[2024].to_list()[-4:] == [0, 0, 0, 0]  # one per period, spent in each
    assert used[2025].to_list()[-4:] == [0, 0, 0, 0]
    rows_2025 = [*rows[:17], *[r for r in ot if r[0] in (5, 6, 7)], (8, None, None, "A", 1, 10, 25, "Rush", 7, 7)]
    s = _state(
        _with_text(
            _game(rows_2025, season=2025),
            {17: "Timeout A, clock 15:00.", 21: "Timeout A, clock 15:00.", 19: "Timeout A, clock 15:00."},
        )
    )
    # 2025: the third overtime's timeout is the one for the rest of the game, so period 8 has none left
    assert s["_away_to"][-1] == 0
    s24 = _state(
        _with_text(
            _game(rows_2025, season=2024),
            {17: "Timeout A, clock 15:00.", 21: "Timeout A, clock 15:00.", 19: "Timeout A, clock 15:00."},
        )
    )
    assert s24["_away_to"][-1] == 1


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
    # Buffalo vs Stony Brook 2013, 26-23 in five overtimes: the page prints every OT snap but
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


def _ncaa(cid: int, cut: int | None = None, periods: tuple[str, ...] = (), edit=None) -> pl.DataFrame:
    """A fixture game through ``to_cfbfastr``; ``cut`` keeps the first ``cut`` page lines and the
    linescore's ``periods``, as a page scraped during the game would be."""
    with gzip.open(FIXTURES / f"ncaa_{cid}.json.gz", "rt", encoding="utf-8") as fh:
        d = json.load(fh)
    if edit is not None:  # rewrite the page's lines
        d["pbp"] = edit(d["pbp"])
    if cut is not None:
        linescore = [r for r in d["linescore"] if r["period"] in periods]
        return to_cfbfastr(
            _frame(d["pbp"][:cut], PBP_SCHEMA), season=d["season"], linescore=_frame(linescore, LINESCORE_SCHEMA)
        )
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
_KEYS = ["period", "is_home", "kind", "down", "distance", "yards_to_goal"]
_VALUES = ["ep_before", "ep_after", "EPA", "wp_before", "wp_after", "wpa"]


def _ncaa_rows(cid: int, periods: pl.Expr) -> pl.DataFrame:
    """``add_ep_wp`` on a fixture game, a touchdown carrying the try on the row after it.

    ESPN files the try on the touchdown's own row (``EP_end`` 7 on a made kick); the NCAA page
    prints it on its own, so the touchdown takes on its try's EPA and WPA (its end state
    becomes the try's).
    """
    plays = add_ep_wp(_ncaa(cid))
    s = _state(plays)
    live = s["_live"]
    plays = plays.with_columns(_clock=s["_clock"].round(0), _kick=s["_kick"], _try=s["_try"], _live=live)
    nxt = {
        c: pl.when(pl.col("_live") == True).then(pl.col(c)).shift(-1).backward_fill()
        for c in ("_try", "ep_after", "wp_after", "EPA", "wpa")
    }
    td = (pl.col("_live") == True) & (pl.col("_try") == False) & (nxt["_try"] == True)
    # the deltas add_ep_wp returned: a touchdown's plus its try's
    return plays.with_columns(
        ep_after=pl.when(td).then(pl.col("ep_after") + nxt["EPA"]).otherwise(pl.col("ep_after")),
        wp_after=pl.when(td).then(nxt["wp_after"]).otherwise(pl.col("wp_after")),
        EPA=pl.when(td).then(pl.col("EPA") + nxt["EPA"]).otherwise(pl.col("EPA")),
        wpa=pl.when(td).then(pl.col("wpa") + nxt["wpa"]).otherwise(pl.col("wpa")),
    ).filter(
        periods,
        pl.col("_try") == False,
        pl.col("down").is_between(1, 4) | (pl.col("_kick") == True),
    )


def _kind(kick: pl.Expr) -> pl.Expr:
    """A row's kind for the match: a kickoff, a stoppage (a timeout or period marker carries the
    next snap's state), or a snap."""
    return (
        pl.when(kick.fill_null(False) == True)
        .then(pl.lit("kick"))
        .when(pl.col("play_type").is_in(["Timeout", "End Period", "Unknown"]))
        .then(pl.lit("stop"))
        .otherwise(pl.lit("snap"))
    )


def _keyed(df: pl.DataFrame, t: pl.Expr) -> pl.DataFrame:
    kick = pl.col("kind") == "kick"
    return df.with_columns(
        pl.col("period").cast(pl.Int64),
        # a kickoff is matched on its side and clock alone: the page prints no down on it
        *[
            pl.when(kick).then(0).otherwise(c).cast(pl.Int64).alias(n)
            for n, c in (
                ("down", pl.col("down")),
                ("distance", _goal("distance", "yards_to_goal")),
                ("yards_to_goal", pl.col("yards_to_goal")),
            )
        ],
        t.cast(pl.Int64).alias("t"),
    ).sort("t")


def _match(cid: int, gid: int, periods: pl.Expr) -> tuple[pl.DataFrame, pl.DataFrame]:
    """(matched pairs, unmatched ESPN rows) for one fixture game."""
    n = _keyed(
        _ncaa_rows(cid, periods).select(
            "period",
            (pl.col("pos_team") == pl.col("home")).alias("is_home"),
            _kind(pl.col("_kick")).alias("kind"),
            "down",
            "distance",
            "yards_to_goal",
            "_clock",
            *_VALUES,
        ),
        pl.col("period") * 10_000 - pl.col("_clock"),
    ).drop_nulls("t")
    e = _keyed(
        pl.read_parquet(FIXTURES / "espn_reference.parquet")
        .filter(pl.col("espn_game_id") == gid, periods)
        .with_columns(kind=_kind(pl.col("kickoff_play")))
        .filter(pl.col("down").is_between(1, 4) | (pl.col("kind") == "kick"))
        .with_row_index("erow")
        .rename({c: f"espn_{c}" for c in _VALUES}),
        pl.col("period") * 10_000 - 60 * pl.col("clock_minutes") - pl.col("clock_seconds"),
    ).with_columns(te=pl.col("t"))
    assert n.schema["t"] == e.schema["t"] == pl.Int64
    assert all(n.schema[k] == e.schema[k] for k in _KEYS), (n.schema, e.schema)
    m = (
        n.join_asof(
            e,
            on="t",
            by=_KEYS,
            strategy="nearest",
            tolerance=_TOL,
            check_sortedness=False,  # both sides are sorted on t; polars cannot verify it per by-group
        )
        .drop_nulls("erow")
        # several NCAA rows can find one ESPN row: keep the nearest clock
        .sort((pl.col("t") - pl.col("te")).abs(), "t")
        .unique("erow", keep="first", maintain_order=True)
    )
    return m, e.join(m.select("erow"), on="erow", how="anti")


def _unmatched(cid: int, gid: int, periods: pl.Expr) -> set[tuple[int, str, int, int, int]]:
    """ESPN rows with no NCAA match, as (period, clock, down, distance, yards to goal)."""
    return {
        (r["period"], f"{r['clock_minutes']}:{r['clock_seconds']:02d}", r["down"], r["distance"], r["yards_to_goal"])
        for r in _match(cid, gid, periods)[1].iter_rows(named=True)
    }


def _parity(cid: int, gid: int, periods: pl.Expr) -> dict[str, float]:
    """``add_ep_wp`` against the ESPN processor on the matched plays of one game."""
    m, e_un = _match(cid, gid, periods)
    out: dict[str, float] = {"n": m.height, "rate": m.height / (m.height + e_un.height)}
    for c in _VALUES:
        a, b = m[c].to_numpy(), m[f"espn_{c}"].to_numpy()
        out[f"{c}_r"] = float(np.corrcoef(a, b)[0, 1])
        out[f"{c}_mae"] = float(np.abs(a - b).mean())
    out["ep_bias"] = float((m["ep_before"] - m["espn_ep_before"]).mean())
    out["wp_bias"] = float((m["wp_before"] - m["espn_wp_before"]).mean())
    return out


def _assert_gate(observed: dict[str, float], gate: dict[str, float]) -> None:
    """``*_r``, ``rate`` and ``n`` are floors, ``*_mae`` ceilings; a ``*_bias`` gate bounds the
    observed bias's size (a 0 gate holds it at 0), and ``ep_bias`` keeps the gate's sign too (the
    WP bias, within 0.001 of 0 in every game, is gated by size only)."""
    for k, v in gate.items():
        o = observed[k]
        if k.endswith("_mae"):
            assert o <= v, (k, observed)
        elif k.endswith("_bias"):
            assert abs(o) <= (abs(v) or 1e-6), (k, observed)
            assert k != "ep_bias" or abs(o) <= 0.001 or o * v > 0, (k, observed)
        else:
            assert o >= v, (k, observed)


#: Observed 2026-12-13 (this branch, the reference re-captured with ESPN's end states), each
#: gate the measured value rounded toward the measured side at the thousandth: floors for the
#: match rate, the matched count and every correlation, ceilings for every MAE, and the
#: signed bias (its sign held, its size a ceiling).
PARITY: dict[tuple[int, int], dict[str, float]] = {
    (5336664, 401628449): {
        "n": 159,
        "rate": 0.981,
        "ep_before_r": 0.999,
        "ep_before_mae": 0.004,
        "ep_after_r": 0.997,
        "ep_after_mae": 0.019,
        "EPA_r": 0.99,
        "EPA_mae": 0.017,
        "wp_before_r": 0.999,
        "wp_before_mae": 0.001,
        "wp_after_r": 0.999,
        "wp_after_mae": 0.001,
        "wpa_r": 0.993,
        "wpa_mae": 0.001,
        "ep_bias": 0.004,
        "wp_bias": 0.001,
    },
    (5336767, 401628538): {
        "n": 160,
        "rate": 0.969,
        "ep_before_r": 0.996,
        "ep_before_mae": 0.051,
        "ep_after_r": 0.995,
        "ep_after_mae": 0.063,
        "EPA_r": 0.993,
        "EPA_mae": 0.05,
        "wp_before_r": 0.998,
        "wp_before_mae": 0.005,
        "wp_after_r": 0.998,
        "wp_after_mae": 0.005,
        "wpa_r": 0.971,
        "wpa_mae": 0.006,
        "ep_bias": -0.016,
        "wp_bias": 0.001,
    },
    (1735311, 401112223): {
        "n": 160,
        "rate": 0.993,
        "ep_before_r": 0.999,
        "ep_before_mae": 0.037,
        "ep_after_r": 0.996,
        "ep_after_mae": 0.06,
        "EPA_r": 0.991,
        "EPA_mae": 0.064,
        "wp_before_r": 0.998,
        "wp_before_mae": 0.004,
        "wp_after_r": 0.996,
        "wp_after_mae": 0.006,
        "wpa_r": 0.973,
        "wpa_mae": 0.006,
        "ep_bias": 0.013,
        "wp_bias": -0.001,
    },
    (1735920, 401112224): {
        "n": 169,
        "rate": 1.0,
        "ep_before_r": 0.999,
        "ep_before_mae": 0.037,
        "ep_after_r": 0.995,
        "ep_after_mae": 0.064,
        "EPA_r": 0.983,
        "EPA_mae": 0.074,
        "wp_before_r": 0.999,
        "wp_before_mae": 0.001,
        "wp_after_r": 0.999,
        "wp_after_mae": 0.002,
        "wpa_r": 0.936,
        "wpa_mae": 0.002,
        "ep_bias": 0.004,
        "wp_bias": -0.001,
    },
}
#: The ESPN rows with no NCAA match at capture, (period, clock, down, distance, yards to goal):
#: the page has that offense snapping in the window at another down, distance or spot (or, for
#: a 4th-down ESPN penalty row, no snap). A new unmatched row fails the test.
UNMATCHED: dict[tuple[int, int], set[tuple[int, str, int, int, int]]] = {
    (5336664, 401628449): {(2, "0:50", 1, 10, 7), (3, "5:51", 4, 10, 18), (4, "5:36", 1, 10, 51)},
    (5336767, 401628538): {
        (1, "11:25", 2, 10, 22),
        (1, "11:25", 3, 10, 22),
        (1, "3:09", 4, 7, 9),
        (3, "2:44", 4, 6, 7),
        (4, "10:14", 4, 14, 24),
    },
    (1735311, 401112223): {(2, "0:00", 4, 14, 38)},
    (1735920, 401112224): set(),
}


@pytest.mark.parametrize(("cid", "gid"), list(PARITY))
def test_ep_wp_parity_with_espn_processor(cid, gid):
    _assert_gate(_parity(cid, gid, pl.col("period") <= 4), PARITY[(cid, gid)])


@pytest.mark.parametrize(("cid", "gid"), list(UNMATCHED))
def test_unmatched_espn_plays_are_the_pinned_ones(cid, gid):
    assert _unmatched(cid, gid, pl.col("period") <= 4) <= UNMATCHED[(cid, gid)]


#: Overtime snaps of 1735311 (2OT), the only fixture game whose page prints them.
OT_PARITY: dict[str, float] = {
    "n": 18,
    "rate": 0.947,
    "ep_before_r": 0.999,
    "ep_before_mae": 0.001,
    "ep_after_r": 0.999,
    "ep_after_mae": 0.01,
    "EPA_r": 0.999,
    "EPA_mae": 0.01,
    "wp_before_r": 0.999,
    "wp_before_mae": 0.001,
    "wp_after_r": 0.999,
    "wp_after_mae": 0.001,
    "wpa_r": 0.999,
    "wpa_mae": 0.001,
    "ep_bias": 0.0,
    "wp_bias": 0.0,
}


def test_ep_wp_parity_with_espn_processor_in_overtime():
    periods = pl.col("period") >= 5
    _assert_gate(_parity(1735311, 401112223, periods), OT_PARITY)
    assert _unmatched(1735311, 401112223, periods) <= {(6, "0:00", 4, 10, 26)}


def _ot_possessions(cid: int, gid: int) -> pl.DataFrame:
    """Each synthesized overtime possession next to ESPN's: start (first non-timeout row) and end (last row)."""
    n = (
        add_ep_wp(_ncaa(cid))
        .filter(pl.col("ot_synthesized") == True)
        .select(
            pl.col("period").cast(pl.Int64),
            (pl.col("pos_team") == pl.col("home")).alias("is_home"),
            *_VALUES,
        )
    )
    e = (
        pl.read_parquet(FIXTURES / "espn_reference.parquet")
        .filter(
            pl.col("espn_game_id") == gid,
            pl.col("period") >= 5,
            pl.col("play_type") != "Timeout",
        )
        .group_by(pl.col("period").cast(pl.Int64), "is_home", maintain_order=True)
        .agg(
            pl.col("ep_before").first().alias("espn_ep_before"),
            pl.col("wp_before").first().alias("espn_wp_before"),
            pl.col("ep_after").last().alias("espn_ep_after"),
            pl.col("wp_after").last().alias("espn_wp_after"),
        )
    )
    return n.join(e, on=["period", "is_home"], how="inner")


# ---------------------------------------------------------------- round-1 review rules
def test_back_to_back_shootout_tries_value_their_own_attempt():
    # 2021: tied 7-7 into a two-point shootout; 3OT both miss, 4OT H scores and A misses
    rows = [
        *_ROWS[:6],
        (1, 12, 55, "H", 1, 10, 65, "Kickoff", 0, 7),
        (1, 12, 0, "H", 1, 10, 30, "Passing Touchdown", 6, 7),
        (1, None, None, "H", 1, 0, 3, "Extra Point Good", 7, 7),
        (1, 11, 0, "A", 1, 10, 65, "Kickoff", 7, 7),
        (4, 0, 1, "A", 1, 10, 75, "Rush", 7, 7),  # 10
        (7, None, None, "A", 1, 0, 3, "Two-Point Conversion Missed", 7, 7),  # 11
        (7, None, None, "H", 1, 0, 3, "Two-Point Conversion Missed", 7, 7),  # 12
        (8, None, None, "H", 1, 0, 3, "Two-Point Conversion Good", 9, 7),  # 13
        (8, None, None, "A", 1, 0, 3, "Two-Point Conversion Missed", 9, 7),  # 14
    ]
    out = add_ep_wp(_game(rows, season=2021))
    hb, ha = out["home_wp_before"].to_list(), out["home_wp_after"].to_list()
    assert ha[10] == pytest.approx(0.5)  # regulation ends tied: no shootout attempt read early
    assert hb[11] == pytest.approx(0.5) and ha[11] > 0.5  # A's miss helps H at once
    assert hb[12] == pytest.approx(ha[11]) and ha[12] == pytest.approx(0.5)  # H's miss: level again
    assert hb[13] == pytest.approx(0.5) and 0.5 < ha[13] < 1.0
    assert ha[14] == 1.0 and out["wpa"][14] == pytest.approx(-0.23, abs=0.005)  # the deciding attempt moves WP
    # a game in progress still values its latest attempt by the attempt's own result
    live_game = add_ep_wp(_game(rows[:12], season=2021), completed=False)
    assert live_game["home_wp_after"][11] == pytest.approx(ha[11])


def test_row_with_no_offense_leaves_score_and_wp_alone():
    f = _ncaa(1735311)
    # a home (Michigan) timeout while trailing 7-14, so a mis-booked score or view shows
    i = f.with_row_index("i").filter(
        pl.col("play_type") == "Timeout",
        pl.col("pos_team") == pl.col("home"),
        pl.col("pos_team_score") != pl.col("def_pos_team_score"),
    )["i"][0]
    g = f.with_columns(
        [
            pl.when(pl.int_range(pl.len()) == i).then(None).otherwise(pl.col(c)).alias(c)
            for c in ("pos_team", "def_pos_team")
        ]
    )
    a, b = add_ep_wp(f), add_ep_wp(g)
    cols = ["home_wp_before", "home_wp_after", "away_wp_before", "away_wp_after"]
    for j in (i - 1, i + 1):
        assert b.row(j, named=True) | {} == a.row(j, named=True), j
    assert b.select(cols).row(i) == pytest.approx(a.select(cols).row(i))  # home/away do not flip
    assert b["pos_team_score"].drop_nulls().len() == a["pos_team_score"].drop_nulls().len()
    s_a, s_b = _state(f), _state(g)
    assert s_b["_home_after"].to_list() == s_a["_home_after"].to_list()


def test_second_overtime_possession_reads_the_second_flag():
    # 689482 (2013, five overtimes): Stony Brook throws an interception, Buffalo takes over tied at its 25
    out = add_ep_wp(_ncaa(689482))
    row = out.filter(pl.col("period") == 7, pl.col("pos_team") == "Buffalo", pl.col("play_type") == "Rush").row(
        0, named=True
    )
    assert (row["down"], row["distance"], row["yards_to_goal"]) == (1, 10, 25)
    assert row["pos_team_score"] == row["def_pos_team_score"]
    assert row["wp_before"] == pytest.approx(0.89, abs=0.01)


@pytest.mark.parametrize(
    "text",
    [
        "Smith, Joe pass attempt to Doe, Jim intercepted by Good, Sam.",
        "Smith, Joe pass attempt to Doe, Jim incomplete, broken up by Good, Sam.",
        "Smith, Joe pass attempt to Doe, Jim intercepted by Good.",  # the miss words alone
        "Smith, Joe pass attempt to Doe, Jim broken up by Good, Sam.",  # the clause rule alone
    ],
)
def test_two_point_miss_naming_a_player_good_is_a_miss(text):
    assert _two_point_good(text) is False


def test_game_in_progress_is_not_settled():
    part = add_ep_wp(_game().head(10), completed=False)
    assert part["wp_after"][9] is None and part["ep_after"][9] is None
    assert part["wp_before"][9] == pytest.approx(add_ep_wp(_game())["wp_before"][9])
    settled = add_ep_wp(_game().head(10))
    assert settled["wp_after"][9] == 0.0 and settled["ep_after"][9] == 0.0


def test_second_half_receiver_falls_back_to_the_third_quarter_kickoff():
    # no first-quarter kickoff on the page: H receives the third-quarter kick, so H kicked first
    s = _state(_game([*_ROWS[1:6], *_ROWS[7:]]))
    assert s.filter(pl.col("pos_team") == "H", pl.col("period") <= 2)["_r2h"].unique().to_list() == [True]
    assert s.filter(pl.col("pos_team") == "A", pl.col("period") <= 2)["_r2h"].unique().to_list() == [False]


def test_finished_period_runs_down_to_zero():
    rows = [*_ROWS[:6], *_ROWS[12:]]  # period 1 ends on the try, its clock unprinted
    s = _state(_game(rows))
    assert s["_clock"][5] == 0.0
    assert s["_clock"][4] == 780.0


def test_synthesized_overtime_possessions_match_espn():
    # 5336767 (2024): the page prints no overtime snap, so each possession is one synthesized
    # row. Starts (the drive model's 4.67 at 1st and 10 from the 25), end WP and Purdue's failed
    # possession (0) match ESPN; Northwestern's walk-off touchdown with no try ends at 6 (ESPN
    # 6.92, its touchdown value).
    m = _ot_possessions(5336767, 401628538)
    assert m.height == 2
    for a in ("ep_before", "ep_after", "wp_before", "wp_after"):
        assert m[a].is_finite().fill_null(False).all() and m[f"espn_{a}"].is_finite().fill_null(False).all(), a
    for a in ("ep_before", "wp_before", "wp_after"):
        assert (m[a] - m[f"espn_{a}"]).abs().max() <= 0.001, a
    assert (m["ep_after"] - m["espn_ep_after"]).abs().mean() <= 0.46 + 1e-6  # ESPN stores the try as float32 6.92


# ---------------------------------------------------------------- round-2 review rules
def test_completion_is_decided_per_game_from_the_page():
    full, cut = _ncaa(5336664), _ncaa(1735311, cut=79, periods=("1", "2"))  # cut mid second quarter
    assert cut.select("pos_team", "down", "yards_to_goal", "pos_team_score").equals(
        _ncaa(1735311).head(cut.height).select("pos_team", "down", "yards_to_goal", "pos_team_score")
    )
    assert full["game_completed"].unique().to_list() == [True]
    assert cut["game_completed"].unique().to_list() == [False]
    both = add_ep_wp(pl.concat([full, cut], how="vertical_relaxed"))
    done = both.filter(pl.col("game_id") == full["game_id"][0])
    live = both.filter(pl.col("game_id") == cut["game_id"][0])
    assert done.select("ep_after", "wp_after").equals(add_ep_wp(full).select("ep_after", "wp_after"))
    assert done["wp_after"][-2] in (0.0, 1.0)  # the last snap settles (the last row is the marker)
    last = live.row(-1, named=True)
    assert last["ep_after"] is None and last["wp_after"] is None  # nothing on the page after it yet
    assert _state(cut)["_clock"][-1] > 0  # the clock stays where the page left it
    # an explicit bool still overrides the page
    forced = add_ep_wp(cut, completed=True).row(-1, named=True)
    assert forced["ep_after"] == 0.0 and forced["wp_after"] in (0.0, 0.5, 1.0)


def test_halftime_end_of_game_line_does_not_complete_the_game():
    # 2021+ pages print "End of game, clock 00:00." at halftime too (5336664 line 95)
    cut = _ncaa(5336664, cut=127, periods=("1", "2", "3"))
    assert cut["period"].max() == 3 and cut["game_completed"].unique().to_list() == [False]
    last = add_ep_wp(cut).row(-1, named=True)
    assert last["ep_after"] is None and last["EPA"] is None
    # cut on that line itself: "End of game, clock 00:00." in the second quarter
    assert _ncaa(5336664, cut=96, periods=("1", "2"))["game_completed"][0] is False


def _ended(last_row: tuple, completed: bool = False) -> pl.DataFrame:
    # a page with no "End of game" line: its last printed row is ``last_row``
    return _game([*_ROWS[:16], last_row], completed=completed)


def test_last_clock_zero_untied_in_the_fourth_completes_the_game():
    # 1520381: a walk-off field goal "... GOOD, clock 00:00." and no "End of game" line
    out = add_ep_wp(_ended((4, 0, 0, "H", 4, 2, 20, "Field Goal Good", 10, 7)))
    assert out["wp_after"][-1] == 1.0
    # tied at 0:00 of the fourth, overtime is still to come
    tied = add_ep_wp(_ended((4, 0, 0, "H", 4, 2, 20, "Field Goal Good", 7, 7)))
    assert tied["wp_after"][-1] is None
    # a walk-off touchdown at 0:00, then a try with no clock printed
    try_last = [*_ROWS[:16], (4, 0, 0, "H", 1, 10, 5, "Passing Touchdown", 9, 7)]
    try_last.append((4, None, None, "H", 1, 0, 3, "Extra Point Good", 10, 7))
    assert add_ep_wp(_game(try_last, completed=False))["wp_after"][-1] == 1.0
    # time left on the clock
    early = add_ep_wp(_ended((4, 0, 3, "H", 4, 2, 20, "Field Goal Good", 10, 7)))
    assert early["wp_after"][-1] is None
    # 0:00 of the third quarter is not the end
    q3 = add_ep_wp(_game([*_ROWS[:16], (3, 0, 0, "H", 4, 2, 20, "Field Goal Good", 3, 7)], completed=False))
    assert q3["wp_after"][-1] is None


def _end_line(text: str | None):
    """Rewrite the page's closing "End of game" line (``None`` drops it)."""

    def edit(pbp: list) -> list:
        out = [r for r in pbp if "end of game" not in (r["play_text"] or "").lower()]
        last = next(r for r in reversed(pbp) if "end of game" in (r["play_text"] or "").lower())
        return out + ([{**last, "play_text": text}] if text else [])

    return edit


def test_page_without_end_of_game_line_ends_on_a_zero_clock():
    # 1735920 (2019, regulation, 35-14): the corpus's other closing lines
    assert _ncaa(1735920, edit=_end_line("Clock 00:00."))["game_completed"][0] is True
    # the last clock printed is 0:00, a try with no clock after it
    walk_off = _end_line("Doe,John rush for 5 yards to the UTE0, TOUCHDOWN, clock 00:00.")
    tried = _ncaa(1735920, edit=lambda pbp: [*walk_off(pbp), {**pbp[-1], "play_text": "Roe,Rick kick attempt good."}])
    assert tried["game_completed"][0] is True
    assert _ncaa(1735920, edit=_end_line("End of half, clock 00:00."))["game_completed"][0] is True
    assert _ncaa(1735920, edit=_end_line(None))["game_completed"][0] is False  # last line has no clock
    # the line alone (no 0:00 clock on it), and written mid-sentence
    assert _ncaa(1735920, edit=_end_line("End of game."))["game_completed"][0] is True
    assert _ncaa(1735920, edit=_end_line("UTEP drive start at 00:00, end of game."))["game_completed"][0] is True
    # 1735311 ends regulation tied on "... MISSED - short, ..., clock 00:00.": overtime follows
    tied = _ncaa(1735311, cut=188, periods=("1", "2", "3", "4"))
    assert tied["period"].max() == 4 and tied["game_completed"][0] is False


def test_frame_without_the_flag_uses_the_clock_rule():
    # the release (load_ncaa_mfb_pbp_cfbfastr) carries no game_completed yet
    g = _game().drop("game_completed")  # ends 3-7 at 0:00 of the fourth
    assert add_ep_wp(g)["wp_after"][16] == 0.0
    cut = _game(_ROWS[:12]).drop("game_completed")
    assert add_ep_wp(cut)["wp_after"][11] is None
    assert add_ep_wp(cut, completed=True)["wp_after"][11] == 1.0  # A leads 7-0


def test_in_progress_period_keeps_its_last_clock():
    s = _state(_game(_ROWS[:6], completed=False))  # ends on the unclocked try
    assert s["_clock"][5] == 780.0
    assert _state(_game(_ROWS[:6]))["_clock"][5] == 0.0


def test_in_progress_carry_does_not_reach_past_an_unvalued_play():
    # the interception is the page's latest live play, so the timeout after it has no value yet
    out = add_ep_wp(_game([*_ROWS[:11], (1, 11, 25, "A", 1, 10, 45, "Timeout", 0, 7)], completed=False))
    t = out.row(-1, named=True)
    assert t["ep_before"] is None and t["ep_after"] is None
    assert t["home_wp_before"] is None and t["home_wp_after"] is None


def test_in_progress_frame_ending_on_a_try_values_the_touchdown():
    out = add_ep_wp(_game(_ROWS[:6], completed=False))
    assert out["wp_before"][5] is not None
    assert out["wp_after"][4] == pytest.approx(out["wp_before"][5])
    assert out["wp_after"][5] is None


def _shootout_rows(second_attempt_team: str) -> list:
    return [
        *_ROWS[:6],
        (1, 12, 55, "H", 1, 10, 65, "Kickoff", 0, 7),
        (1, 12, 0, "H", 1, 10, 30, "Passing Touchdown", 6, 7),
        (1, None, None, "H", 1, 0, 3, "Extra Point Good", 7, 7),
        (1, 11, 0, "A", 1, 10, 65, "Kickoff", 7, 7),
        (4, 0, 1, "A", 1, 10, 75, "Rush", 7, 7),
        (7, None, None, "A", 1, 0, 3, "Two-Point Conversion Missed", 7, 7),
        (7, None, None, second_attempt_team, 1, 0, 3, "Two-Point Conversion Missed", 7, 7),
    ]


def test_second_shootout_attempt_filed_under_the_first_team_is_the_other_teams():
    # the page files H's answering attempt under A; the ESPN processor reads it as H's
    filed = add_ep_wp(_game(_shootout_rows("A"), season=2021))
    right = add_ep_wp(_game(_shootout_rows("H"), season=2021))
    cols = ["home_wp_before", "home_wp_after"]
    assert filed.select(cols).row(-1) == pytest.approx(right.select(cols).row(-1))
    assert filed["home_wp_after"][-1] == pytest.approx(0.5)


def test_possession_overtime_try_is_valued_from_the_touchdown():
    from sportsdataverse.cfb.cfb_wp_overtime import ot_possession_over_wp, ot_touchdown_wp

    rows = [
        *_shootout_rows("H")[:11],
        (5, None, None, "A", 1, 10, 25, "Rush", 7, 7),
        (5, None, None, "A", 1, 10, 15, "Passing Touchdown", 7, 13),
        (5, None, None, "A", 1, 0, 3, "Extra Point Good", 7, 14),
        (5, None, None, "H", 1, 10, 25, "Rush", 7, 14),
    ]
    out = add_ep_wp(_game(rows, season=2019, completed=False))
    half, first = np.array([0.5]), np.array([False])
    assert out["wp_before"][13] == pytest.approx(ot_touchdown_wp(np.array([0.0]), half, first, first)[0])
    assert out["wp_after"][13] == pytest.approx(ot_possession_over_wp(np.array([7.0]), half, first, first)[0])


def test_timeout_naming_a_prefix_of_both_teams_is_not_charged():
    rows = [*_ROWS[:8], (1, 12, 10, "H", 2, 4, 69, "Timeout", 0, 7), _ROWS[9]]
    g = _with_text(_game(rows), {8: "Timeout Michigan, clock 12:10."}).with_columns(
        pl.col("pos_team", "def_pos_team", "home").replace({"H": "Michigan State", "A": "Michigan Tech"})
    )
    s = _state(g)
    assert s["_home_to"].to_list() == [3] * 10 and s["_away_to"].to_list() == [3] * 10


def test_two_point_miss_written_only_as_incomplete():
    assert _two_point_good("Jim Doe pass attempt to Bob Good incomplete.") is False


@pytest.mark.parametrize(
    "text",
    [
        "Jim Doe pass attempt to Bob Smith, broken up by Sam Good.",
        "Jim Doe pass attempt to Sam Good, broken up by Bob Smith.",
        "Jim Doe pass attempt to Bob Smith, deflected by Sam Good.",  # the " by " guard alone
    ],
)
def test_two_point_miss_with_first_last_names(text):
    assert _two_point_good(text) is False


def test_game_ending_tied_settles_at_one_half():
    out = add_ep_wp(_game(_shootout_rows("H")[:11]))  # regulation ends 7-7, game complete
    assert out["wp_after"][-1] == 0.5 and out["home_wp_after"][-1] == 0.5


# ---------------------------------------------------------------- round-4 / PR review rules
def test_tied_regulation_end_is_not_complete():
    # 1735311 prints "End of game" at regulation's end, tied 14-14, then plays overtime
    for cut in (189, 193):  # on the line, and one overtime snap in
        f = _ncaa(1735311, cut=cut, periods=("1", "2", "3", "4"))
        assert f["game_completed"][0] is False
        assert add_ep_wp(f)["wp_after"].drop_nulls().len() < f.height  # the latest play unsettled


def test_touchdown_waiting_on_its_try_is_not_complete():
    td = [*_ROWS[:16], (4, 0, 0, "H", 1, 10, 5, "Passing Touchdown", 9, 7)]
    assert add_ep_wp(_game(td, completed=False))["wp_after"][-1] is None
    # an overtime touchdown that wins it has no try
    ot = [
        *_ROWS[:16],
        (4, 0, 0, "H", 1, 10, 65, "End Period", 3, 3),
        (5, 0, 0, "H", 1, 10, 25, "Rushing Touchdown", 9, 3),
    ]
    assert add_ep_wp(_game(ot, completed=False))["wp_after"][-1] == 1.0

    def walkoff(pbp: list) -> list:
        # 5336765 (2024) ends regulation on a field goal at 0:00; make it a touchdown with no try yet
        pbp = [r for r in pbp if "end of game" not in (r["play_text"] or "").lower()]
        pbp[-1] = {
            **pbp[-1],
            "play_type": "rush",
            "is_touchdown": True,
            "fg_made": None,
            "play_text": "(00:00) Doe,John rush for 20 yards to the PUR0, TOUCHDOWN.",
        }
        return pbp

    page = _ncaa(5336765, cut=500, edit=walkoff)  # the page alone: no linescore, no overtime tabs
    assert page.select("touchdown", "pos_team_score", "def_pos_team_score").row(-1) == (True, 46, 43)
    assert page["game_completed"][0] is False
    # 5336767 (2024) ends on Northwestern's walk-off overtime touchdown, which has no try
    ot_page = _ncaa(5336767, edit=_end_line("Clock 00:00."))
    assert ot_page.select("period", "touchdown").row(-1) == (5, True)
    assert ot_page["game_completed"][0] is True


def test_clock_rule_reads_the_period_of_the_printed_clock():
    # a third quarter ending on a printed 0:00, then an unclocked fourth-quarter snap
    rows = [*_ROWS[:14], (3, 0, 0, "H", 1, 10, 65, "Rush", 0, 7), (4, None, None, "H", 2, 10, 60, "Rush", 0, 7)]
    out = add_ep_wp(_game(rows, completed=False))
    assert out["ep_after"][-1] is None and out["wp_after"][-1] is None

    def stale(pbp: list) -> list:
        pbp = [*pbp]
        pbp[149] = {**pbp[149], "play_text": pbp[149]["play_text"] + " clock 00:00."}
        pbp[150] = {**pbp[150], "play_text": "Start of 4th quarter."}
        return pbp

    assert _ncaa(1735920, cut=152, periods=("1", "2", "3", "4"), edit=stale)["game_completed"][0] is False


def test_leading_clock_of_the_2024_pages_counts():
    # 5336765 (2024) without its "End of game" line, and with the field goal's trailing
    # ", clock 00:00." cut: regulation's last printed clock is then only the leading "(00:00)" of
    # "Olano,David field goal ... GOOD" (tying it), and overtime decides it

    def lead_only(pbp: list) -> list:
        pbp = _end_line(None)(pbp)
        text = pbp[-1]["play_text"]
        assert text.startswith("(00:00) Olano") and text.endswith(", clock 00:00.")
        return [*pbp[:-1], {**pbp[-1], "play_text": text.removesuffix(", clock 00:00.")}]

    assert _ncaa(5336765, edit=lead_only)["game_completed"][0] is True


def test_two_point_ruling_not_its_replay_reprint():
    assert _two_point_good("Doe,John rush attempt Successful. (Original Play: Doe,John rush attempt failed.)")
    assert not _two_point_good("Doe,John rush attempt failed. (Original Play: Doe,John rush attempt Successful.)")


def test_onside_kick_the_kicker_recovers_ends_in_its_direction():
    # 5336765: Illinois's onside kick to the PUR25, Illinois snaps next; 1735920: Michigan's to the MICH44
    for cid, text, want in ((5336765, "Moczulski,Ethan onside", 25), (1735920, "Moody, Jake kickoff 9 yards", 56)):
        f = _ncaa(cid)
        assert f.filter(pl.col("play_text").str.contains(text, literal=True))["yards_to_goal_end"][0] == want


def test_printed_overtime_final_without_the_linescore():
    # 689482 (2013, five overtimes): Buffalo wins 26-23 with or without the optional linescore
    d = json.load(gzip.open(FIXTURES / "ncaa_689482.json.gz", "rt", encoding="utf-8"))
    drives = _frame(d["drives"], DRIVES_SCHEMA)
    f = to_cfbfastr(
        _frame(d["pbp"], PBP_SCHEMA),
        season=d["season"],
        drives=drives,
        ot_drives=drives,
        drive_titles=_frame(d["drive_titles"], DRIVE_TITLES_SCHEMA),
        scoring_summary=_frame(d["scoring_summary"], SCORING_SUMMARY_SCHEMA),
    )
    assert f.select("pos_team", "pos_team_score", "def_pos_team_score").row(-1) == ("Buffalo", 26, 23)
    assert f.height == _ncaa(689482).height  # no overtime row added twice


def test_overtime_possession_without_points_ends_at_zero_ep():
    # 689482: Stony Brook's third-overtime interception ends its possession; Buffalo's turn follows
    out = add_ep_wp(_ncaa(689482))
    pick = out.filter(pl.col("period") == 7, pl.col("play_type") == "Interception Return").row(0, named=True)
    drive = ot_drive_ep([pick["yards_to_goal"]], [pick["down"]], [pick["distance"]])[0]
    assert pick["ep_before"] == pytest.approx(drive)  # the overtime drive model, not the clockless EP model
    assert pick["ep_after"] == 0.0 and pick["EPA"] == pytest.approx(-pick["ep_before"])


def test_overtime_snaps_take_the_drive_model_and_a_touchdown_nets_seven_less_it():
    # 1735311 (2019, two overtimes): Army's first-overtime touchdown possession from the 25
    out = add_ep_wp(_ncaa(1735311))
    army = out.filter(pl.col("period") == 5, pl.col("pos_team") == "Army West Point")
    army = army.filter(pl.col("play_type") != "Unknown")  # the page's possession-change lines
    snaps = army.filter(~pl.col("play_type").str.contains("Extra Point"))
    first = snaps.row(0, named=True)
    assert (first["down"], first["distance"], first["yards_to_goal"]) == (1, 10, 25)
    assert first["ep_before"] == pytest.approx(4.669, abs=0.001)
    drive = ot_drive_ep(*(snaps[c].cast(pl.Float64).to_numpy() for c in ("yards_to_goal", "down", "distance")))
    assert snaps["ep_before"].to_numpy() == pytest.approx(drive)  # every snap at its own state
    # ep_after carries to the next snap, so the possession's EPA telescopes to points scored less 4.67
    assert army["EPA"].sum() == pytest.approx(7 - 4.669, abs=0.001)


def test_dead_ball_after_a_play_in_progress_has_zero_epa_wpa():
    rows = [*_ROWS[:8], (1, 12, 10, "H", 2, 4, 69, "Timeout", 0, 7)]
    out = add_ep_wp(_game(rows, completed=False))
    assert out["ep_after"][7] is None  # the rush's result is not on the page yet
    assert (out["EPA"][8], out["wpa"][8]) == (0.0, 0.0)


# ---------------------------------------------------------------- PR review, second pass
def _ending(*rows: dict):
    """5336765 (2024, 40-43 before regulation's last play) with that field goal and the "End of
    game" line replaced by ``rows`` (each a change to the field goal's record)."""

    def edit(pbp: list) -> list:
        pbp = [r for r in pbp if "end of game" not in (r["play_text"] or "").lower()]
        fg = pbp.pop()
        return pbp + [{**fg, "fg_made": None, **r} for r in rows]

    return edit


_TD = {
    "play_type": "rush",
    "is_touchdown": True,
    "play_text": "(00:00) Doe,John rush for 20 yards to the PUR0, TOUCHDOWN.",
}
_FLAG = {
    "play_type": "penalty",
    "no_play": True,
    "penalty_flag": True,
    "clock": None,
    "play_text": "PENALTY PUR Offside 1 yards from PUR03 to PUR02. NO PLAY.",
}
_KICK = {"play_type": "extra_point", "clock": None, "play_text": "Olano,David kick attempt good (H: Robertson,Hugh)."}


def _page(*rows: dict) -> pl.DataFrame:
    # the page and its regulation linescore (which names the home team), no overtime tabs
    return _ncaa(5336765, cut=500, periods=("1", "2", "3", "4"), edit=_ending(*rows))


def _flag_free_done(f: pl.DataFrame) -> bool:
    return _state(f.drop("game_completed"))["_done"][0]


def test_row_printing_both_clocks_ends_at_the_trailing_one():
    miss = {
        "clock": "00:03",
        "fg_made": False,
        "play_text": "(00:03) Olano,David field goal attempt from 38 yards NO GOOD, clock 00:00.",
    }
    f = _page(miss)
    assert f.select("pos_team_score", "def_pos_team_score", "clock.seconds").row(-1) == (40, 43, 3)
    assert f["game_completed"][0] is True and _flag_free_done(f) is True


def test_overturned_calls_reprinted_clock_is_not_the_final_clock():
    # a review restored 3 seconds: the reprinted original play's 0:00 is not the game clock
    run = {
        "clock": "00:03",
        "play_text": "Doe,John rush for 2 yards, clock 00:03. (Original Play: Doe,John rush for 4 yards, clock 00:00.)",
    }
    f = _page(run)
    assert f["game_completed"][0] is False and _flag_free_done(f) is False
    # the ruling prints no clock of its own: the reprint's 0:00 still does not count
    bare = {**run, "play_text": "Doe,John rush for 2 yards. (Original Play: Doe,John rush for 4 yards, clock 00:00.)"}
    f = _page(bare)
    assert f["game_completed"][0] is False and _flag_free_done(f) is False


def test_failed_try_on_the_touchdown_row_is_not_pending():
    f = _page({**_TD, "play_text": _TD["play_text"] + " Olano,David kick attempt failed."})
    assert f.select("pos_team_score", "def_pos_team_score").row(-1) == (46, 43)
    assert f["game_completed"][0] is True and _flag_free_done(f) is True
    assert add_ep_wp(f.drop("game_completed"))["wp_after"][-1] == 1.0


def test_penalty_between_touchdown_and_try_keeps_the_try_pending():
    for rows, over in (((_TD,), False), ((_TD, _FLAG), False), ((_TD, _FLAG, _KICK), True)):
        f = _page(*rows)
        assert f["game_completed"][0] is over and _flag_free_done(f) is over, [r["play_type"] for r in rows]
    assert _page(_TD, _FLAG, _KICK).select("pos_team_score", "def_pos_team_score").row(-1) == (47, 43)


def test_overtime_clock_is_not_a_printed_clock():
    # no "End of game": regulation's last printed clock is 0:01, then a go-ahead field goal in
    # overtime, where the converter writes 0:00 (overtime has no clock)
    rows = [
        *_ROWS[:16],
        (4, 0, 1, "H", 1, 10, 9, "Passing Touchdown", 6, 7),
        (4, None, None, "H", 1, 0, 3, "Extra Point Good", 7, 7),
        (5, 0, 0, "A", 4, 5, 8, "Field Goal Good", 7, 10),
    ]
    out = add_ep_wp(_game(rows, completed=False).drop("game_completed"))
    assert out["wp_after"][-1] is None
    texts = [None] * (len(rows) - 1) + ["Smith,Joe field goal attempt from 25 yards GOOD, clock 00:00."]
    timeout = _game(rows, completed=False).drop("game_completed").with_columns(play_text=pl.Series(texts))
    assert add_ep_wp(timeout)["wp_after"][-1] is None  # a clock printed in overtime is not the game clock


def test_first_quarter_kickoff_after_a_score_is_not_the_opener():
    # no opening kickoff; A scores, then H receives A's kickoff: H kicked first only by the Q3 rule
    s = _state(_game(_ROWS[1:]))
    assert s.filter(pl.col("pos_team") == "H", pl.col("period") <= 2)["_r2h"].unique().to_list() == [True]
    assert s.filter(pl.col("pos_team") == "A", pl.col("period") <= 2)["_r2h"].unique().to_list() == [False]


def test_finished_shootout_settles_on_the_final_score():
    # 2021: H's made attempt is on the page, A's answering miss is not, and the game is over
    rows = [
        *_ROWS[:6],
        (1, 12, 55, "H", 1, 10, 65, "Kickoff", 0, 7),
        (1, 12, 0, "H", 1, 10, 30, "Passing Touchdown", 6, 7),
        (1, None, None, "H", 1, 0, 3, "Extra Point Good", 7, 7),
        (1, 11, 0, "A", 1, 10, 65, "Kickoff", 7, 7),
        (4, 0, 1, "A", 1, 10, 75, "Rush", 7, 7),
        (7, None, None, "A", 1, 0, 3, "Two-Point Conversion Missed", 7, 7),
        (7, None, None, "H", 1, 0, 3, "Two-Point Conversion Missed", 7, 7),
        (8, None, None, "H", 1, 0, 3, "Two-Point Conversion Good", 9, 7),
    ]
    assert add_ep_wp(_game(rows, season=2021))["home_wp_after"][-1] == 1.0
    live = add_ep_wp(_game(rows, season=2021), completed=False)["home_wp_after"][-1]
    assert 0.5 < live < 1.0  # in progress: the attempt's own value


def test_overtime_page_clocks_are_not_the_game_clock():
    # 1735311 (2019, 2OT, Michigan 24-21): regulation ends "Clock 00:00." (no "End of game" line);
    # overtime rows then print "clock 15:00", which is no game clock
    def unmarked(pbp: list) -> list:
        assert pbp[188]["play_text"] == "End of game, clock 00:00."
        return [*pbp[:188], {**pbp[188], "play_text": "Clock 00:00."}, *pbp[189:]]

    f = _ncaa(1735311, edit=unmarked)
    assert f.filter(pl.col("period") >= 5)["play_text"].str.contains("clock 15:00").any()
    assert f["game_completed"][0] is True
