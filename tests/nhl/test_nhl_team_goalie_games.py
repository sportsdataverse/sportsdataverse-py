"""Team, goalie and shift-time tables on four real games, against MoneyPuck's own rows for three of them.

``mp_team_games.parquet``, ``mp_goalie_games.parquet`` and ``mp_shot_shifts.parquet`` are MoneyPuck's (credit:
MoneyPuck.com, comparison only). Where a value differs, the test names the row and why:

* 2025020384 was captured before the league published its overtime line changes: 300 seconds are missing from ours.
* MoneyPuck files the two penalty shots (2025020528 home, 2025021094 away) and three-on-three overtime (the last 41
  seconds of 2025021094) under 5 on 5; they are ``other`` here.
* Carolina scored short-handed at 2260 s of 2025021094. MoneyPuck ends the penalty there; the league plays on five on
  four for the 34 seconds that were left, and so do we.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.nhl import nhl_goalie_games, nhl_shot_shift_context, nhl_shot_value, nhl_team_games
from sportsdataverse.nhl.nhl_team_goalie_games import _penalty_clock

FIX = Path(__file__).parent.parent / "fixtures" / "nhl_player_impact"
NAMES = {"5on5": "5v5", "5on4": "5v4", "4on5": "4v5"}
NO_OT_CHART, FORGOT_GOALIE, SPLIT = 2025020384, 2025020528, 2025021094
ADDS_UP = ["ice_time", "for_shot_attempts", "against_goals", "for_xg", "for_hits", "for_penalty_minutes"]


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "shot_value_pbp.parquet")


@pytest.fixture(scope="module")
def shots(pbp: pl.DataFrame) -> pl.DataFrame:
    return nhl_shot_value(pbp, xg_scored=True)


@pytest.fixture(scope="module")
def positions() -> pl.DataFrame:
    return pl.read_parquet(FIX / "shot_value_players.parquet").select("player_id", position="position_code")


@pytest.fixture(scope="module")
def teams(pbp: pl.DataFrame, shots: pl.DataFrame) -> pl.DataFrame:
    return nhl_team_games(pbp, shots)


@pytest.fixture(scope="module")
def goalies(pbp: pl.DataFrame, shots: pl.DataFrame) -> pl.DataFrame:
    return nhl_goalie_games(pbp, shots)


@pytest.fixture(scope="module")
def context(pbp: pl.DataFrame, shots: pl.DataFrame, positions: pl.DataFrame) -> pl.DataFrame:
    return nhl_shot_shift_context(pbp, shots, positions)


def _beside(ours: pl.DataFrame, name: str, keys: list[str]) -> pl.DataFrame:
    theirs = pl.read_parquet(FIX / name).with_columns(pl.col("situation").replace(NAMES))
    out = theirs.join(ours, on=keys, how="left", suffix="_ours")
    assert out.height == theirs.height == 30
    return out


def _off(both: pl.DataFrame, column: str, keys: list[str]) -> dict[tuple, float]:
    """Ours less theirs, where they differ. A situation nobody played in is 0 there and absent here."""
    d = both.with_columns(d=pl.col(f"{column}_ours").fill_null(0).cast(pl.Float64) - pl.col(column))
    return {tuple(r[:-1]): r[-1] for r in d.filter(pl.col("d").abs() > 0.5).select(*keys, "d").rows()}


TEAM = ["game_id", "is_home", "situation"]
MOVED = {
    (FORGOT_GOALIE, True, "5v5"): -1.0,
    (FORGOT_GOALIE, True, "other"): 1.0,
    (SPLIT, False, "5v5"): -1.0,
    (SPLIT, False, "other"): 1.0,
}
IN_1094 = {k: v for k, v in MOVED.items() if k[0] == SPLIT}
TEAM_DIFFERENCES: dict[str, dict] = {
    "hits": {},
    "takeaways": {},
    "giveaways": {},
    "faceoffs_won": {},
    "rebound_shots": {},
    "shot_attempts": MOVED,
    "unblocked_attempts": MOVED,
    "shots_on_goal": IN_1094,
    "goals": IN_1094,
    # one giveaway they place inside the zone and the league's coordinates place outside
    "defensive_zone_giveaways": {(FORGOT_GOALIE, True, "all"): -1.0, (FORGOT_GOALIE, True, "5v5"): -1.0},
    # one minor, called as the previous one ended
    "penalty_minutes": {(FORGOT_GOALIE, False, "5v5"): 2.0, (FORGOT_GOALIE, False, "5v4"): -2.0},
}


@pytest.mark.parametrize("column", TEAM_DIFFERENCES)
def test_team_counts_equal_moneypucks(teams: pl.DataFrame, column: str) -> None:
    both = _beside(teams, "mp_team_games.parquet", TEAM)
    want = TEAM_DIFFERENCES[column]
    assert _off(both, f"for_{column}", TEAM) == want
    mirror = {"5v4": "4v5", "4v5": "5v4"}
    assert _off(both, f"against_{column}", TEAM) == {(g, not h, mirror.get(s, s)): d for (g, h, s), d in want.items()}
    assert both[f"for_{column}_ours"].sum() > 0


def test_team_ice_time_equals_moneypucks(teams: pl.DataFrame) -> None:
    off = _off(_beside(teams, "mp_team_games.parquet", TEAM), "ice_time", TEAM)
    lost = {(NO_OT_CHART, h, s): -300.0 for h in (True, False) for s in ("all", "5v5")}
    assert {k: v for k, v in off.items() if k[0] != SPLIT} == lost
    home = {"5v5": -75.0, "5v4": 34.0, "other": 41.0}
    away = {"5v5": -75.0, "4v5": 34.0, "other": 41.0}
    want = {(SPLIT, h, s): d for h, side in ((True, home), (False, away)) for s, d in side.items()}
    assert {k: v for k, v in off.items() if k[0] == SPLIT} == want


def test_one_sides_for_is_the_others_against(teams: pl.DataFrame) -> None:
    whole = teams.filter(pl.col("situation") == "all")
    both = whole.join(whole, left_on=["game_id", "team_abbr"], right_on=["game_id", "opponent_abbr"], suffix="_o")
    assert both.height == whole.height == 8
    columns = [c[4:] for c, t in teams.schema.items() if c.startswith("for_") and t.is_numeric()]
    assert len(columns) > 30
    for c in columns:
        for x, y in both.select(f"for_{c}", f"against_{c}_o").iter_rows():
            assert x == (None if y is None else pytest.approx(y)), c
    for c in ("attempt_share", "unblocked_share", "goal_share", "xg_share"):
        assert (both[c] + both[f"{c}_o"]).to_list() == pytest.approx([1.0] * 8)


def test_situations_add_up(teams: pl.DataFrame, goalies: pl.DataFrame) -> None:
    for frame, by, columns in (
        (teams, ["game_id", "team_abbr"], ADDS_UP),
        (goalies, ["game_id", "player_id"], ["ice_time", "shot_attempts", "goals", "xg", "saves"]),
    ):
        whole = frame.filter(pl.col("situation") == "all").sort(by)
        parts = frame.filter(pl.col("situation") != "all").group_by(by).agg(pl.col(columns).sum()).sort(by)
        assert whole.select(by).equals(parts.select(by))
        for c in columns:
            assert parts[c].to_list() == pytest.approx(whole[c].to_list()), c


GOALIE = ["game_id", "player_id", "situation"]


def test_goalies_equal_moneypucks(goalies: pl.DataFrame) -> None:
    both = _beside(goalies, "mp_goalie_games.parquet", GOALIE)
    whole = both.filter(pl.col("situation") == "all")
    for c in ("goals", "shot_attempts", "shots_on_goal", "penalty_minutes"):
        assert _off(whole, c, GOALIE) == {}, c
    one_play = {(SPLIT, 8479361, "5v5"): -1.0, (SPLIT, 8479361, "other"): 1.0}
    assert _off(both, "goals", GOALIE) == _off(both, "shots_on_goal", GOALIE) == one_play
    also = {(FORGOT_GOALIE, 8478406, "5v5"): -1.0, (FORGOT_GOALIE, 8478406, "other"): 1.0}
    assert _off(both, "shot_attempts", GOALIE) == one_play | also
    time = {k: v for k, v in _off(whole, "ice_time", GOALIE).items()}
    assert time == {(NO_OT_CHART, i, "all"): -300.0 for i in (8475311, 8478024)}


def test_a_goalie_the_chart_forgot_keeps_his_time_and_his_shots(goalies: pl.DataFrame) -> None:
    """Seattle's chart loses its goalie for the last eight minutes; the plays still name him on every shot."""
    him = goalies.filter((pl.col("player_id") == 8475831) & (pl.col("situation") == "all"))
    assert him.select("ice_time", "shot_attempts", "shots_on_goal", "started").rows() == [(3516, 82, 38, True)]


def test_without_the_leagues_goalie_the_chart_is_all_there_is(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    """The league names the goalie on each shot; drop that and the shots of those eight minutes have nobody."""
    bare = pbp.drop("event_goalie_id")
    short = nhl_goalie_games(bare, nhl_shot_value(bare, xg_scored=True))
    him = short.filter((pl.col("player_id") == 8475831) & (pl.col("situation") == "all"))
    assert him["shots_on_goal"].item() < 38


def test_the_shots_decide_where_the_chart_has_the_wrong_goalie_or_none() -> None:
    """Against the league's own box: a goalie lost over a period break, a relief game and a starter charted as another."""
    game = pl.read_parquet(FIX / "goalie_chart_faults_pbp.parquet")
    box = pl.read_parquet(FIX / "goalie_chart_faults_box.parquet")
    ours = nhl_goalie_games(game, nhl_shot_value(game, xg_scored=True)).filter(pl.col("situation") == "all")
    assert ours.select(box.columns).sort("game_id", "player_id").equals(box.sort("game_id", "player_id"))


def test_a_game_without_line_changes_has_no_goalie_rows(pbp: pl.DataFrame, shots: pl.DataFrame) -> None:
    uncharted = pbp.filter((pl.col("game_id") != SPLIT) | (pl.col("event_type") != "CHANGE"))
    assert set(nhl_goalie_games(uncharted, shots)["game_id"]) == set(pbp["game_id"]) - {SPLIT}


def test_starters_and_relief(goalies: pl.DataFrame) -> None:
    whole = goalies.filter(pl.col("situation") == "all")
    assert whole.group_by("game_id", "is_home").agg(pl.col("started").sum())["started"].to_list() == [1] * 8
    # Anaheim, 2014: the starter left after 29 minutes
    ducks = whole.filter((pl.col("game_id") == 2014020232) & (pl.col("team_abbr") == "ANA"))
    assert sorted(ducks.select("started", "ice_time").rows()) == [(False, 2140), (True, 1760)]


def test_goals_saved_is_expected_less_allowed(goalies: pl.DataFrame, shots: pl.DataFrame) -> None:
    whole = goalies.filter(pl.col("situation") == "all")
    faced = shots.filter(pl.col("is_unblocked") & pl.col("goalie_id").is_not_null())
    assert whole["xg"].sum() == pytest.approx(faced["xg"].sum())
    # one goal of these games has no xG: its goalie allowed it, but it is not held against what he was expected to save
    unrated = faced.filter(pl.col("is_goal") & pl.col("xg").is_null())
    assert unrated.height == 1
    his = (whole["game_id"] == unrated["game_id"][0]) & (whole["player_id"] == unrated["goalie_id"][0])
    allowed = whole["goals"] - his.cast(pl.Int64)
    assert allowed.sum() == whole["goals"].sum() - 1
    assert (whole["goals_saved_above_expected"] - whole["xg"] + allowed).abs().max() < 1e-9


SHIFT_DIFFERENCES = {
    "shooter_time_on_ice": 0,
    "shooter_time_on_ice_since_faceoff": 0,
    "time_since_faceoff": 0,
    "for_forwards": 6,  # all in the overtime with no line changes, as in against_defence
    "against_defence": 5,
    "for_average_time_on_ice": 3,
    "against_max_time_on_ice": 1,
    "rest_difference": 5,
    "change_difference": 5,
    "for_penalty_length": 7,
    "for_penalty_time_left": 7,
    "against_penalty_length": 8,
    "against_penalty_time_left": 7,
}


@pytest.fixture(scope="module")
def beside(context: pl.DataFrame, shots: pl.DataFrame) -> pl.DataFrame:
    keys = ["game_id", "game_seconds", "is_home", "shooter_id"]
    ours = context.join(shots.select("game_id", "event_id", *keys[1:]), on=["game_id", "event_id"])
    theirs = pl.read_parquet(FIX / "mp_shot_shifts.parquet")
    out = ours.unique(keys, keep="none").join(theirs.unique(keys, keep="none"), on=keys, suffix="_mp")
    assert (theirs.height, out.height) == (289, 283)
    return out


@pytest.mark.parametrize("column", SHIFT_DIFFERENCES)
def test_time_on_ice_at_each_shot_equals_moneypucks(beside: pl.DataFrame, column: str) -> None:
    off = beside.filter((pl.col(column).cast(pl.Float64) - pl.col(f"{column}_mp")).abs() > 0.06)
    assert off.height == SHIFT_DIFFERENCES[column]
    if column in ("for_forwards", "against_defence"):
        assert set(off["game_id"]) == {NO_OT_CHART} and off["game_seconds"].min() > 3600


def test_where_the_penalty_clocks_differ_the_league_agrees_with_ours(beside: pl.DataFrame, pbp: pl.DataFrame) -> None:
    """Ten shots: equal minors that cancel, minors a power-play goal had ended, and a goal's own second."""
    off = beside.filter(
        (pl.col("for_penalty_length") != pl.col("for_penalty_length_mp"))
        | (pl.col("against_penalty_length") != pl.col("against_penalty_length_mp"))
        | ((pl.col("against_penalty_time_left") - pl.col("against_penalty_time_left_mp")).abs() > 0.5)
    ).join(pbp.select("game_id", "event_id", "home_skaters", "away_skaters"), on=["game_id", "event_id"])
    assert off.height == 10
    for r in off.iter_rows(named=True):
        own, other = ("home", "away") if r["is_home"] else ("away", "home")
        short = r[f"{own}_skaters"] - r[f"{other}_skaters"]
        assert (short < 0) == (r["for_penalty_length"] > 0), r
        assert (short > 0) == (r["against_penalty_length"] > 0), r


def test_the_penalty_clock_never_looks_ahead(pbp, shots, positions, context) -> None:
    """Cut the game off anywhere and the shots so far read the same: no later goal shortens a penalty early."""
    columns = [f"{d}_penalty_{k}" for d in ("for", "against") for k in ("length", "time_left")]
    served = context.filter((pl.col(columns[1]) > 0) | (pl.col(columns[3]) > 0))
    assert served.height > 40
    for cut in range(300, 3600, 300):
        some = nhl_shot_shift_context(
            pbp.filter(pl.col("game_seconds") <= cut), shots.filter(pl.col("game_seconds") <= cut), positions
        )
        whole = context.join(some, on=["game_id", "event_id"], how="semi")
        order = ["game_id", "event_id"]
        assert some.height > 0
        assert whole.sort(order).select(columns).equals(some.sort(order).select(columns)), cut


def _clock(plays: list[tuple], at: list[int], jailbreak: bool = False) -> list[tuple]:
    """``(length, left)`` of the home side's penalty at each second.

    Plays: second, type, home's, minutes, skaters, then optionally the player, severity and whether home's goalie is in.
    """
    p = pl.DataFrame(
        [
            (1, t, k, "H" if home else "A", "H", m, own, other, *rest, *(None, "Minor", 1)[len(rest) :], 1)
            for t, k, home, m, own, other, *rest in plays
        ],
        schema=["game_id", "game_seconds", "event_type", "event_team_abbr", "home_abbr", "penalty_minutes"]
        + ["home_skaters", "away_skaters", "event_player_1_id", "penalty_severity", "home_goalie_in", "away_goalie_in"],
        orient="row",
    )
    out = _penalty_clock(p, {1: [(0, t) for t in at]}, jailbreak)
    return [out[1, t][0] for t in at]


def test_penalty_clock_rules() -> None:
    minor = (100, "PENALTY", True, 2, 5, 5)
    assert _clock([minor], [100, 101, 219, 220]) == [(0, 0), (120, 119), (120, 1), (0, 0)]
    scored = (150, "GOAL", False, None, 4, 5)
    assert _clock([minor, scored], [140, 150, 151]) == [(120, 80), (120, 70), (0, 0)]
    # a goal ends the half of a double minor being served; a major runs its course
    assert _clock([(100, "PENALTY", True, 4, 5, 5), scored], [140, 151]) == [(240, 200), (240, 119)]
    assert _clock([(100, "PENALTY", True, 5, 5, 5), scored], [151]) == [(300, 249)]
    # a misconduct leaves the team at full strength
    assert _clock([(100, "PENALTY", True, 10, 5, 5)], [101]) == [(0, 0)]


def test_short_handed_goal_frees_the_player_only_in_the_pwhl() -> None:
    plays = [(100, "PENALTY", True, 2, 5, 5), (150, "GOAL", True, None, 4, 5)]
    assert _clock(plays, [151]) == [(120, 69)]
    assert _clock(plays, [151], jailbreak=True) == [(0, 0)]


def test_equal_penalties_cancel_unless_they_are_a_lone_minor_each() -> None:
    pair = [(100, "PENALTY", True, 2, 5, 5), (100, "PENALTY", False, 2, 5, 5)]
    assert _clock(pair, [101]) == [(120, 119)]
    assert _clock([(100, "PENALTY", h, 5, 5, 5) for h in (True, False)], [101]) == [(0, 0)]
    assert _clock([*pair, (100, "PENALTY", True, 2, 5, 5)], [101, 219]) == [(120, 119), (120, 1)]
    assert _clock([*pair, *pair], [101]) == [(0, 0)]
    # with a man in the box already, a lone minor each cancels too (2023020008 at 780 s)
    assert _clock([(60, "PENALTY", True, 2, 5, 5), *pair], [101, 180]) == [(120, 79), (0, 0)]
    # no goal ends the four-a-side minors: the later one goes (2025021037 at 2538 s)
    later = [(140, "PENALTY", True, 2, 4, 4), (150, "GOAL", False, None, 3, 4)]
    assert _clock([*pair, *later], [151]) == [(120, 69)]
    # two minutes against four leave two (2023020480 at 2847 s), and two times two against four leave nothing
    double = (100, "PENALTY", True, 4, 5, 5)
    assert _clock([double, pair[1]], [101]) == [(120, 119)]
    assert _clock([double, pair[1], pair[1]], [101]) == [(0, 0)]


def test_a_third_penalty_waits_for_a_place_in_the_box() -> None:
    plays = [(t, "PENALTY", True, 2, 5, 5) for t in (100, 110, 120)]
    assert _clock(plays, [121, 225, 339]) == [(120, 99), (120, 5), (120, 1)]
    # a goal lets the first out, and the third starts then (2018020279)
    assert _clock([*plays, (150, "GOAL", False, None, 3, 5)], [151, 235, 269]) == [(120, 79), (120, 35), (120, 1)]


def test_one_players_second_penalty_follows_the_first() -> None:
    """2023020506: two minors on one player at one second leave the team short for four minutes."""
    twice = [(100, "PENALTY", True, 2, 5, 5, 8), (100, "PENALTY", True, 2, 5, 5, 8)]
    assert _clock(twice, [101, 219, 221, 339, 340]) == [(120, 119), (120, 1), (120, 119), (120, 1), (0, 0)]
    # in the second one ends the next is already running, so the team is never at full strength
    assert _clock(twice, [220]) == [(120, 120)]
    assert _clock([(100, "PENALTY", True, 2, 5, 5)] * 2 + [(110, "PENALTY", True, 2, 5, 5)], [220]) == [(120, 120)]
    # a goal in the second the next one starts ends that one, whether it was his own or one that had waited
    goal = (220, "GOAL", False, None, 4, 5)
    assert _clock([*twice, goal], [221]) == [(0, 0)]
    waited = [(100, "PENALTY", True, 5, 5, 5), *((t, "PENALTY", True, 2, 5, 5) for t in (100, 110))]
    assert _clock([*waited, (220, "GOAL", False, None, 3, 5)], [219, 221]) == [(120, 1), (300, 179)]


def test_a_match_penalty_is_five_minutes_whatever_it_is_logged_as() -> None:
    for minutes in (5, 10, 15):
        assert _clock([(100, "PENALTY", True, minutes, 5, 5, 8, "Match")], [101]) == [(300, 299)]


def test_a_power_play_goal_into_an_empty_net_still_ends_the_minor() -> None:
    """2019020511 at 3519 s: five skaters a side, one of them for the goalie."""
    minor = (100, "PENALTY", True, 2, 5, 5)
    assert _clock([minor, (150, "GOAL", False, None, 5, 5, None, "Minor", 0)], [151]) == [(0, 0)]


@pytest.mark.parametrize("name", ["shot_value_pbp", "goalie_chart_faults_pbp", "pulled_net_penalty_pbp"])
def test_the_penalty_clock_agrees_with_the_skaters_on_the_ice(name: str) -> None:
    """All but one attempt: Staal scored five on four in the very second Carlo's double minor ran out."""
    game = pl.read_parquet(FIX / f"{name}.parquet").filter(pl.col("period") <= 3)
    skaters = [
        (pl.col(f"{s}_skaters").cast(pl.Int64) - (pl.col(f"{s}_goalie_in").cast(pl.Int64) == 0).cast(pl.Int64)).alias(s)
        for s in ("home", "away")
    ]
    taken = game.filter(pl.col("event_type").is_in(["SHOT", "MISSED_SHOT", "BLOCKED_SHOT", "GOAL"]))
    taken = taken.with_columns(skaters).filter((pl.col("home") > 2) & (pl.col("away") > 2))
    seconds: dict[int, list[tuple]] = {}
    for g, t in taken.select("game_id", "game_seconds").iter_rows():
        seconds.setdefault(g, []).append((0, t))
    clock = _penalty_clock(game, seconds, False)
    off = []
    for g, t, home, away in taken.select("game_id", "game_seconds", "home", "away").iter_rows():
        short = [left > 0 for _, left in clock[g, t]]
        if not all(short) and (home < away, away < home) != tuple(short):
            off.append((g, t))
    assert taken.height > 100 and off == ([(SPLIT, 1557)] if name == "shot_value_pbp" else [])


def test_faceoff_after_a_goal_does_not_reset_the_goals_own_clock(pbp, shots, context) -> None:
    """The puck is dropped at the second of the goal it follows, so the time since the last faceoff goes by row."""
    goals = shots.filter(pl.col("is_goal")).join(context, on=["game_id", "event_id"])
    same = goals.join(pbp.filter(pl.col("event_type") == "FACEOFF"), on=["game_id", "game_seconds"], how="semi")
    assert same.height > 10 and (same["time_since_faceoff"] > 0).all()


def test_row_order_does_not_matter(pbp: pl.DataFrame, shots: pl.DataFrame, positions: pl.DataFrame) -> None:
    game = pbp.with_row_index("event_idx").filter(pl.col("game_id") == SPLIT)
    some = shots.filter(pl.col("game_id") == SPLIT)
    a, b = (
        nhl_shot_shift_context(p, some, positions).sort("event_id")
        for p in (game, game.sample(fraction=1, shuffle=True, seed=1))
    )
    assert a.equals(b)


def test_pandas_and_missing_input(pbp: pl.DataFrame, shots: pl.DataFrame, positions: pl.DataFrame) -> None:
    game = pbp.filter(pl.col("game_id") == SPLIT)
    some = shots.filter(pl.col("game_id") == SPLIT)
    assert isinstance(nhl_team_games(game, some, return_as_pandas=True), pd.DataFrame)
    assert isinstance(nhl_goalie_games(game, some, return_as_pandas=True), pd.DataFrame)
    assert isinstance(nhl_shot_shift_context(game, some, positions, return_as_pandas=True), pd.DataFrame)
    for call in (
        lambda p: nhl_team_games(p, some),
        lambda p: nhl_goalie_games(p, some),
        lambda p: nhl_shot_shift_context(p, some, positions),
    ):
        with pytest.raises(ValueError, match="ids_on"):
            call(game.drop("ids_on"))
        with pytest.raises(ValueError, match="event_player_2_id"):
            call(game.drop("event_player_2_id"))


def test_empty_net_events_do_not_name_a_goalie(pbp, shots, goalies):
    from sportsdataverse.nhl.nhl_team_goalie_games import _goalies_seen

    empty = pbp.filter(pl.col("empty_net"))
    assert sorted(empty["event_id"]) == [787, 792]
    previous = (
        pbp.filter(
            (pl.col("game_id") == 2025020528) & (pl.col("game_seconds") < 3521) & (pl.col("event_team_abbr") == "COL")
        )["event_goalie_id"]
        .drop_nulls()
        .last()
    )
    assert previous is not None
    stale = empty.with_columns(pl.lit(previous).alias("event_goalie_id"))
    assert _goalies_seen(stale)[1] == {}
    stale_shots = shots.with_columns(goalie_id=pl.when("empty_net").then(previous).otherwise("goalie_id"))
    assert stale_shots.filter("empty_net").height == 2
    assert nhl_goalie_games(pbp, stale_shots).sort(GOALIE).equals(goalies.sort(GOALIE))
