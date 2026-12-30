"""Tests for the college baseball/softball base-out-state substrate + RE24/WPA (T7.3, model 5)."""

import json

import polars as pl
import pytest

from sportsdataverse.baseball.college_baseball_constants import (
    BASE_STATES,
    get_college_baseball_constants,
)
from sportsdataverse.baseball.college_run_expectancy import (
    college_baseball_re24,
    college_baseball_state,
    college_baseball_wpa,
    run_value,
)


def _play_result(
    atbat_id: int,
    seq: int,
    *,
    inning: int,
    half: str,
    outs: int,
    away: int,
    home: int,
    on_first: bool = False,
    on_second: bool = False,
    on_third: bool = False,
    team_id: int = 10,
):
    participants = [{"type": "batter"}]
    if on_first:
        participants.append({"type": "onFirst"})
    if on_second:
        participants.append({"type": "onSecond"})
    if on_third:
        participants.append({"type": "onThird"})
    return {
        "type": {"text": "Play Result"},
        "atBatId": str(atbat_id),
        "sequenceNumber": str(seq),
        "outs": outs,
        "period": {"type": half, "number": inning},
        "team": {"$ref": f"http://sports.core.api.espn.com/v2/.../teams/{team_id}?lang=en"},
        "participants": participants,
        "awayScore": away,
        "homeScore": home,
    }


def _payload(items, event_id="999999"):
    return {
        "$ref": f"http://sports.core.api.espn.com/v2/sports/baseball/leagues/college-baseball/events/{event_id}/competitions/{event_id}/plays?lang=en",
        "count": len(items),
        "items": items,
    }


def _half_inning_payload():
    # Mirrors mlb_run_expectancy's synthetic half-inning fixture:
    #  PA0: bases empty, 0 out -> single (runner to 1st), 0 runs, 0 out after
    #  PA1: runner on 1st, 0 out -> HR (2 runs), bases empty after, 0 out after
    #  PA2: bases empty, 0 out -> strikeout, 0 runs, 1 out after
    return _payload(
        [
            _play_result(1001, 3, inning=1, half="Top", outs=0, away=0, home=0, on_first=True),
            _play_result(1002, 2, inning=1, half="Top", outs=0, away=2, home=0),
            _play_result(1003, 3, inning=1, half="Top", outs=1, away=2, home=0),
        ]
    )


def test_state_reconstruction_synthetic_half():
    out = college_baseball_state(_half_inning_payload(), league="college_baseball").sort("play_seq")
    rows = out.to_dicts()
    assert [r["base_state"] for r in rows] == ["___", "1__", "___"]
    assert [r["outs"] for r in rows] == [0, 0, 0]
    assert [r["runs_before"] for r in rows] == [0, 0, 2]
    assert [r["runs_after"] for r in rows] == [0, 2, 2]
    assert all(r["batting_team_id"] == "10" for r in rows)


def _two_halves_payload():
    #  top    PA0: away HR (away 1-0), 0 out after
    #  top    PA1: triple play stand-in, 3 outs after (a finished half ends on 3 in this layout)
    #  bottom PA2: home HR (tie 1-1), 0 out after  <- first PA of a new half
    #  bottom PA3: strikeout, 1 out after
    return _payload(
        [
            _play_result(2001, 1, inning=1, half="Top", outs=0, away=1, home=0),
            _play_result(2002, 1, inning=1, half="Top", outs=3, away=1, home=0),
            _play_result(2101, 1, inning=1, half="Bottom", outs=0, away=1, home=1),
            _play_result(2102, 1, inning=1, half="Bottom", outs=1, away=1, home=1),
        ]
    )


def test_cross_half_inning_score_carry_and_reset():
    rows = college_baseball_state(_two_halves_payload(), league="college_baseball").sort("play_seq").to_dicts()
    # runs_before carries the score across the half boundary: PA2 (bottom 1st,
    # first PA of the half) starts at 1 run total (the top half's HR), not 0.
    assert [r["runs_before"] for r in rows] == [0, 1, 1, 2]
    assert [r["runs_after"] for r in rows] == [1, 1, 2, 2]
    # base/outs reset at the half boundary (PA2 starts fresh at ___/0).
    assert [r["base_state"] for r in rows] == ["___", "___", "___", "___"]
    assert [r["outs"] for r in rows] == [0, 0, 0, 0]
    assert [r["score_diff"] for r in rows] == [0, -1, -1, 0]


def test_multi_row_atbat_takes_terminal_state():
    # A caught-stealing sub-event splits a second "Play Result" row off the
    # same atBatId as the batter's own result -- the row with the higher
    # (outs, sequenceNumber) must win as the PA's authoritative post-state.
    payload = _payload(
        [
            _play_result(3001, 5, inning=1, half="Top", outs=0, away=0, home=0, on_first=True),
            # same atBatId, a later sub-event row (runner caught stealing) with
            # higher outs and no participants left on base
            {
                **_play_result(3001, 6, inning=1, half="Top", outs=1, away=0, home=0),
            },
            _play_result(3002, 1, inning=1, half="Top", outs=1, away=0, home=0),
        ]
    )
    rows = college_baseball_state(payload, league="college_baseball").sort("play_seq").to_dicts()
    assert len(rows) == 2
    # PA 3002's pre-play state must reflect PA 3001's terminal (outs=1, no
    # runner) row, not its first ("Play Result") row (outs=0, runner on 1st).
    assert rows[1]["base_state"] == "___"
    assert rows[1]["outs"] == 1


def test_state_empty_payload_returns_typed_empty_frame():
    out = college_baseball_state(_payload([]), league="college_softball")
    assert out.height == 0
    assert set(out.columns) == {
        "game_id",
        "inning",
        "half",
        "base_state",
        "outs",
        "runs_before",
        "runs_after",
        "batting_team_id",
        "play_seq",
        "score_diff",
    }


def test_unknown_league_raises():
    with pytest.raises(ValueError):
        get_college_baseball_constants("college_hockey")
    with pytest.raises(ValueError):
        college_baseball_state(_payload([]), league="mlb")


@pytest.mark.parametrize(
    "league,fixture,expected_pa,expected_total_runs",
    [
        ("college_baseball", "tests/fixtures/league_ports/college_baseball_game_plays.json", 71, 7),
        ("college_softball", "tests/fixtures/league_ports/college_softball_game_plays.json", 59, 9),
    ],
)
def test_real_fixture_state_invariants(league, fixture, expected_pa, expected_total_runs):
    """Feasibility lock-in: the real ESPN capture reconstructs cleanly end to end."""
    with open(fixture) as f:
        raw = json.load(f)
    state = college_baseball_state(raw, league=league)
    assert state.height == expected_pa
    assert state.null_count().sum_horizontal()[0] == 0
    assert state["outs"].min() >= 0 and state["outs"].max() <= 2
    assert set(state["base_state"].unique().to_list()).issubset(set(BASE_STATES))
    # runs_after climbs monotonically within a game and tops out at the real final score.
    assert state.sort("play_seq")["runs_after"].is_sorted()
    assert state["runs_after"].max() == expected_total_runs


def _synthetic_multi_game_corpus() -> pl.DataFrame:
    """A larger synthetic corpus so the RE24 matrix has enough states/samples
    to exercise monotonicity meaningfully (the two real fixtures are single
    games -- correctness-only, not statistically powered; see the oracle
    test + progress ledger for that honest downscope)."""
    # Bases load one runner at a time (PA1-3, no runs yet) so that the 4th
    # PA's PRE-play state is genuinely bases-loaded/0-out; the grand slam
    # happens ON that 4th PA so its runs land in the "123"/0 state's own
    # runs-rest-of-inning (not the PA that merely loaded the bases).
    frames = []
    for g in range(1, 21):
        event_id = f"G{g}"
        items = [
            _play_result(g * 100 + 1, 1, inning=1, half="Top", outs=0, away=0, home=0, on_first=True),
            _play_result(g * 100 + 2, 1, inning=1, half="Top", outs=0, away=0, home=0, on_first=True, on_second=True),
            _play_result(
                g * 100 + 3,
                1,
                inning=1,
                half="Top",
                outs=0,
                away=0,
                home=0,
                on_first=True,
                on_second=True,
                on_third=True,
            ),
            _play_result(g * 100 + 4, 1, inning=1, half="Top", outs=0, away=4, home=0),  # grand slam, bases clear
            _play_result(g * 100 + 5, 1, inning=1, half="Top", outs=1, away=4, home=0),
            _play_result(g * 100 + 6, 1, inning=1, half="Top", outs=2, away=4, home=0),
            _play_result(g * 100 + 7, 1, inning=1, half="Top", outs=3, away=4, home=0),
        ]
        frames.append(college_baseball_state(_payload(items, event_id=event_id), league="college_baseball"))
    return pl.concat(frames)


def test_re24_monotone_in_outs_and_bases_loaded_beats_empty():
    state = _synthetic_multi_game_corpus()
    matrix = college_baseball_re24(league="college_baseball", state=state)
    assert matrix.height <= 24
    assert matrix["run_expectancy"].min() >= 0.0

    for bs in matrix["base_state"].unique().to_list():
        r = matrix.filter(pl.col("base_state") == bs).sort("outs")["run_expectancy"].to_list()
        assert all(earlier >= later - 1e-9 for earlier, later in zip(r, r[1:])), (
            f"RE not monotone non-increasing in outs for base_state={bs!r}: {r}"
        )

    loaded_0 = matrix.filter((pl.col("base_state") == "123") & (pl.col("outs") == 0))["run_expectancy"][0]
    empty_2 = matrix.filter((pl.col("base_state") == "___") & (pl.col("outs") == 2))["run_expectancy"][0]
    assert loaded_0 > empty_2


def test_re24_matrix_schema_stable_between_empty_and_fitted_paths():
    # The empty path carries the documented _MATRIX_SCHEMA (n: Int64); the
    # fitted path must match it exactly -- pl.len() natively emits UInt32,
    # which would silently diverge the two paths' schemas (join-key dtype
    # discipline: one canonical dtype per column, fixed at the boundary).
    empty = college_baseball_re24(league="college_baseball", state=None)
    with open("tests/fixtures/league_ports/college_baseball_game_plays.json") as f:
        raw = json.load(f)
    state = college_baseball_state(raw, league="college_baseball")
    fitted = college_baseball_re24(league="college_baseball", state=state)
    assert fitted.schema == empty.schema


def test_run_value_reexport_matches_manual():
    m = pl.DataFrame({"base_state": ["___", "1__"], "outs": [0, 0], "re": [0.48, 0.86], "n": [1, 1]})
    assert abs(run_value("___", 0, "1__", 0, 0, m) - 0.38) < 1e-9


def test_run_value_accepts_fitted_college_matrix():
    # The exported run_value must work against THIS module's own fitted
    # matrix (column "run_expectancy"), not just an MLB-shaped frame
    # (column "re") -- the interop footgun the raw re-export shipped with.
    with open("tests/fixtures/league_ports/college_baseball_game_plays.json") as f:
        raw = json.load(f)
    state = college_baseball_state(raw, league="college_baseball")
    matrix = college_baseball_re24(league="college_baseball", state=state)
    re0 = matrix.filter((pl.col("base_state") == "___") & (pl.col("outs") == 0))["run_expectancy"][0]
    re1 = matrix.filter((pl.col("base_state") == "___") & (pl.col("outs") == 1))["run_expectancy"][0]
    assert abs(run_value("___", 0, "___", 1, 0, matrix) - (re1 - re0)) < 1e-9


def test_base_encoding_second_and_third_distinct():
    # A pre_2 <-> pre_3 encoding swap would slip through every other test:
    # put a runner on ONLY second, then ONLY third, and exact-assert "_2_"
    # and "__3" as the next PA's pre-play state.
    payload = _payload(
        [
            _play_result(4001, 1, inning=1, half="Top", outs=0, away=0, home=0, on_second=True),
            _play_result(4002, 1, inning=1, half="Top", outs=0, away=0, home=0, on_third=True),
            _play_result(4003, 1, inning=1, half="Top", outs=1, away=0, home=0),
        ]
    )
    rows = college_baseball_state(payload, league="college_baseball").sort("play_seq").to_dicts()
    assert [r["base_state"] for r in rows] == ["___", "_2_", "__3"]


def test_college_baseball_wpa_telescopes_to_terminal_outcome():
    with open("tests/fixtures/league_ports/college_baseball_game_plays.json") as f:
        raw = json.load(f)
    state = college_baseball_state(raw, league="college_baseball")
    results = pl.DataFrame({"game_id": ["401874444"], "home_score": [4], "away_score": [3]})
    wpa = college_baseball_wpa(league="college_baseball", state=state, results=results)

    assert wpa.height == state.height
    assert wpa["wpa"].null_count() == 0
    # Single-perspective (home) WPA telescopes EXACTLY to
    # final_home_win_exp - 0.5: the last PA is measured against the actual
    # 1.0/0.0 outcome, and home won here, so the game sum is exactly +0.5.
    assert abs(wpa["wpa"].sum() - 0.5) < 1e-9


def test_college_baseball_wpa_sits_on_the_pa_that_scored():
    with open("tests/fixtures/league_ports/college_baseball_game_plays.json") as f:
        raw = json.load(f)
    state = college_baseball_state(raw, league="college_baseball")
    results = pl.DataFrame({"game_id": ["401874444"], "home_score": [4], "away_score": [3]})
    wpa = college_baseball_wpa(league="college_baseball", state=state, results=results)
    j = wpa.join(state.select("game_id", "play_seq", "half", "runs_before", "runs_after"), on=["game_id", "play_seq"])
    for_batting = pl.when(pl.col("half") == "bottom").then(pl.col("wpa")).otherwise(-pl.col("wpa"))
    scored = j.filter(pl.col("runs_after") > pl.col("runs_before")).select(for_batting.alias("w"))["w"]
    assert scored.len() >= 5
    # every PA that brought a run in helped the side batting; on the next row the sign follows the next batter
    assert (scored > 0).all()


def test_college_baseball_wpa_without_a_result_leaves_the_last_pa_null():
    with open("tests/fixtures/league_ports/college_baseball_game_plays.json") as f:
        raw = json.load(f)
    state = college_baseball_state(raw, league="college_baseball")
    other = pl.DataFrame({"game_id": ["1"], "home_score": [4], "away_score": [3]})
    wpa = college_baseball_wpa(league="college_baseball", state=state, results=other).sort("play_seq")
    assert wpa["wpa"][-1] is None and wpa["wpa"].null_count() == 1


def test_college_baseball_wpa_empty_inputs_return_typed_empty_frame():
    out = college_baseball_wpa(league="college_softball", state=None, results=None)
    assert out.height == 0
    assert set(out.columns) == {"game_id", "play_seq", "re_before", "re_after", "run_value", "wpa"}


@pytest.mark.parametrize(
    ("league", "n_plays", "runs"),
    [("college_baseball", 112, 15), ("college_softball", 85, 7)],  # 401748961 and 401747287
)
def test_regular_season_rows_are_the_state_before_the_play(league, n_plays, runs):
    """ESPN's regular-season rows give the outs and bases before the play; tournament rows give them after it.

    The oracle is ESPN's own "Start Batter/Pitcher" row of each at bat, which these games fill in before the
    play. Shifting the rows, as tournament games need, got 26 of 112 and 20 of 85 states right.
    """
    with open(f"tests/fixtures/league_ports/{league}_game_plays_regular_season.json", encoding="utf-8") as f:
        raw = json.load(f)
    starts = []
    for row in raw["items"]:
        if row["type"]["text"] == "Start Batter/Pitcher":
            on = {p["type"] for p in row["participants"]}
            bases = "".join(
                d if name in on else "_" for d, name in (("1", "onFirst"), ("2", "onSecond"), ("3", "onThird"))
            )
            starts.append(
                (int(row["atBatId"]), row["period"]["number"], row["period"]["type"].lower(), bases, row["outs"])
            )
    state = college_baseball_state(raw, league=league).sort("play_seq")
    assert state.height == len(starts) == n_plays
    assert state.select("inning", "half", "base_state", "outs").rows() == [s[1:] for s in starts]
    # every half opens with nobody out and the bases empty, and the substitution rows are gone
    # (at bat 99 is followed by at bat 00, so sorting on atBatId would split a half)
    assert state.group_by("inning", "half").agg(pl.col("outs").first())["outs"].to_list().count(0) == len(
        {s[1:3] for s in starts}
    )
    assert state["runs_after"].max() == runs
    assert int((state["runs_after"] - state["runs_before"]).sum()) == runs


def _run_rule_game() -> pl.DataFrame:
    """Arkansas 10, Kentucky 2: the run-ahead rule stopped it with two out in the bottom of the 5th."""
    with open("tests/fixtures/league_ports/college_softball_game_plays_run_rule.json") as f:
        return college_baseball_state(json.load(f), league="college_softball")


def test_run_rule_drops_every_bottom_half_the_rule_can_end():
    """Six of the game's 55 plate appearances came in the bottom of the 5th, which stopped at two outs."""
    state = _run_rule_game()
    bottom_fifth = (pl.col("inning") == 5) & (pl.col("half") == "bottom")
    assert (state.height, state.filter(bottom_fifth).height) == (55, 6)
    assert state.filter(bottom_fifth)["outs"].to_list()[-1] == 2

    dropped = college_baseball_re24(league="college_softball", state=state, run_rule=True)

    assert dropped["n"].sum() == 49
    assert dropped.equals(college_baseball_re24(league="college_softball", state=state.filter(~bottom_fifth)))


def test_run_rule_drops_the_bottom_of_the_sixth_too():
    """A whole seven-inning game: the bottoms of the 5th and 6th go, 8 of the 69 plate appearances kept before."""
    with open("tests/fixtures/league_ports/college_softball_game_plays_regular_season.json") as f:
        state = college_baseball_state(json.load(f), league="college_softball")
    kept = [
        college_baseball_re24(league="college_softball", state=state, run_rule=rule)["n"].sum()
        for rule in (False, True)
    ]
    bottom = pl.col("half") == "bottom"
    assert [state.filter(bottom, pl.col("inning") == i).height > 0 for i in (5, 6)] == [True, True]
    assert kept == [69, 61]


def test_run_rule_is_off_by_default():
    state = _run_rule_game()
    default = college_baseball_re24(league="college_softball", state=state)
    assert default["n"].sum() == 55
    assert default.equals(college_baseball_re24(league="college_softball", state=state, run_rule=False))


def test_run_rule_needs_a_rule_every_conference_plays():
    with pytest.raises(ValueError, match="run-ahead rule"):
        college_baseball_re24(league="college_baseball", run_rule=True)
