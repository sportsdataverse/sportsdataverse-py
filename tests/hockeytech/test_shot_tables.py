"""The AHL, OHL, QMJHL and ECHL shot, team and goalie tables against the leagues' own box scores, 17 real games.

``tests/fixtures/hockeytech/shot_games`` holds each game's play-by-play beside the box its league published: regulation
games, overtimes, shootouts, a game without a goal, penalty shots, a triple-overtime playoff game and a 13-second goalie change.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.hockeytech import LEAGUES, enrich_pbp
from sportsdataverse.hockeytech._family import build_family
from sportsdataverse.hockeytech._game_tables import _inputs, _with_whistles
from sportsdataverse.hockeytech._parsers import parse_pbp
from sportsdataverse.hockeytech._shot_model import FEATURE_NAMES, PENALTY_SHOT_XG, SHOT_LEAGUES, _booster, shot_inputs
from sportsdataverse.hockeytech._strength import (
    _Change,
    _Ice,
    _changes,
    _five_a_side,
    _one_id_per_goalie,
    _taking_turns,
    game_ends,
    game_strength,
    with_clock,
)
from sportsdataverse.nhl.nhl_shot_value import nhl_shot_value

FIX = Path(__file__).parent.parent / "fixtures" / "hockeytech" / "shot_games"
GAMES = [tuple(p.name.split(".")[0].split("_")) for p in sorted(FIX.glob("*.json.gz"))]
_N = ("one", "two", "three", "four", "five")
_FIVE = ["game_id", "event", "penalty_length", "_home", "_period", "_t"]
TABLES = ("shot_value", "shooter_games", "team_games", "goalie_games", "arena_adjusted_shots")
ALL = pl.col("situation") == "all"


def _load(league: str, game: int) -> tuple[dict[str, Any], pl.DataFrame]:
    """The league's box, and the frame ``{league}_pbp`` gives for the same game."""
    saved = json.loads(gzip.decompress((FIX / f"{league}_{game}.json.gz").read_bytes()))
    plays = parse_pbp(saved["pbp"], pbp_style=LEAGUES[league].pbp_style, game_id=game)
    summary = {"GC": {"Gamesummary": saved["summary"]}}
    return saved["box"], enrich_pbp(plays, league, game, meta_payload=summary, shifts_payload={})


@pytest.fixture(scope="module", params=GAMES, ids=lambda g: f"{g[0]}-{g[1]}")
def game(request: pytest.FixtureRequest) -> tuple[str, dict[str, Any], pl.DataFrame]:
    league, number = request.param
    return league, *_load(league, int(number))


def _table(league: str, name: str, pbp: pl.DataFrame) -> pl.DataFrame:
    return build_family(league)[f"{league}_{name}"](pbp)


def test_goalies_match_the_box_to_the_second(game) -> None:
    """Ice time, shots faced and goals allowed of every goalie. A penalty shot that missed the net is a shot faced."""
    league, box, pbp = game
    theirs: dict[int, list[int]] = {}
    for stint in (s for side in ("home", "visitor") for s in box["goalies"][side]):
        one = theirs.setdefault(int(stint["player_id"]), [0, 0, 0])
        for k, column in enumerate(("secs", "shots_against", "goals_against")):
            one[k] += int(stint[column])
    for side, other in (("home", "visitor"), ("visitor", "home")):
        for shot in box["penaltyshots"][side]:
            if str(shot.get("shot_wide")) == "1":
                goalie = {int(s["player_id"]) for s in box["goalies"][other]}
                assert len(goalie) == 1
                theirs[goalie.pop()][1] += 1
    ours = _table(league, "goalie_games", pbp).filter(ALL)
    assert {r[0]: list(r[1:]) for r in ours.select("player_id", "ice_time", "shots_on_goal", "goals").rows()} == theirs


def test_a_goalie_with_two_ids_is_one_goalie() -> None:
    """OHL 28209: the shots at one goalie carry an id that has no name, no change and no place in the league's box."""
    pbp = _load("ohl", 28209)[1]
    named = pbp.filter(pl.col("event") == "shot")["goalie_id"].cast(pl.Int64)
    goalies = _table("ohl", "goalie_games", pbp).filter(ALL)
    assert 9340 in named and 9340 not in goalies["player_id"]
    assert goalies.filter(pl.col("player_id") == 9691).select("ice_time", "shots_on_goal").row(0) == (3600, 38)
    assert set(_table("ohl", "shot_value", pbp)["goalie_id"].drop_nulls()) == set(goalies["player_id"])


@pytest.mark.parametrize("table", TABLES)
def test_a_game_without_a_goal_has_its_tables(table: str) -> None:
    """The feed gives ``empty_net`` with goals only, and ``player_two_id`` with goals, penalties and faceoffs."""
    pbp = _load("ahl", 1027260)[1]
    assert "empty_net" not in pbp.columns
    assert _table("ahl", table, pbp).height > 0
    assert _table("ahl", table, pbp.drop("player_two_id")).height > 0


def test_teams_match_the_box(game) -> None:
    """Goals by period add up to ours, so the shootout's winner is not one, and both teams play the whole game."""
    league, box, pbp = game
    ours = _table(league, "team_games", pbp).filter(ALL)
    goals = {r["is_home"]: r["for_goals"] for r in ours.iter_rows(named=True)}
    theirs = {side: sum(int(n) for n in box["goalsByPeriod"][side].values()) for side in ("home", "visitor")}
    assert goals == {True: theirs["home"], False: theirs["visitor"]}
    assert ours["ice_time"].n_unique() == 1
    assert ours["for_goals"].sum() == ours["against_goals"].sum()


def test_the_tables_agree_with_one_another(game) -> None:
    league, _, pbp = game
    shots = _table(league, "shot_value", pbp)
    rows = pbp.filter(pl.col("event").is_in(["shot", "penaltyshot"]))
    assert shots.height == rows.height
    assert shots["xg"].is_between(0, 1).all() and shots["xg"].null_count() == 0
    teams = _table(league, "team_games", pbp)
    shooters = _table(league, "shooter_games", pbp)
    for column, total in (
        ("xg", shots["xg"].sum()),
        ("goals", shots["is_goal"].sum()),
        ("shots_on_goal", shots.height),
    ):
        assert teams.filter(ALL)[f"for_{column}"].sum() == pytest.approx(total)
        assert teams.filter(~ALL)[f"for_{column}"].sum() == pytest.approx(total)
        assert shooters[column].sum() == pytest.approx(total)
    situations = teams.group_by("team_abbr", ALL.alias("all")).agg(pl.col("ice_time").sum())
    assert situations.group_by("team_abbr").agg(pl.col("ice_time").n_unique())["ice_time"].to_list() == [1, 1]


@pytest.mark.parametrize(
    ("league", "game", "seconds"),
    [("ahl", 1027696, 6120), ("ahl", 1028197, 3900), ("ahl", 1028742, 3600), ("echl", 24823, 4020)],
)
def test_the_length_of_a_game(league: str, game: int, seconds: int) -> None:
    """Third-overtime playoff goal, 5-minute overtime and shootout, regulation, the ECHL's 7-minute overtime."""
    teams = _table(league, "team_games", _load(league, game)[1]).filter(ALL)
    assert teams["ice_time"].to_list() == [seconds, seconds]


def test_strengths_at_goals_match_the_skaters_the_feed_names() -> None:
    """The plus and minus lists name the skaters on the ice; penalty shots have none.

    One goal differs. It came after one minor each: the QMJHL's lists name five a side at just over half of such goals,
    the other leagues' four at nearly all, so four it is.
    """
    checked, differ = 0, []
    for league, number in GAMES:
        plays, _ = game_strength(with_clock(_load(league, int(number))[1]), LEAGUES[league].ot_period_length)
        # the goal's own row follows its shot and shows the ice after the goal ended a penalty
        shot = [pl.col(c).shift() for c in ("skaters_home", "skaters_away")]
        plays = plays.with_columns(shot)
        if "penalty_shot" not in plays.columns:  # a game without a goal
            continue
        lists = [f"{sign}_player_{n}_id" for sign in ("plus", "minus") for n in ("one", "two", "three", "four", "five")]
        goals = plays.filter((pl.col("event") == "goal") & (pl.col("penalty_shot").cast(pl.Utf8) != "1"))
        for goal in goals.iter_rows(named=True):
            on = [sum(goal[c] is not None for c in lists if c.startswith(sign)) for sign in ("plus", "minus")]
            ours = (goal["skaters_home"], goal["skaters_away"])
            ours = ours if goal["_home"] else ours[::-1]
            # the lists hold five names, so a sixth attacker is on neither
            checked += 1
            if [min(n, 5) for n in ours] != on:
                differ.append((league, number, goal["time_of_period"], ours, tuple(on)))
    assert differ == [("qmjhl", "31961", "19:02", (4, 4), (5, 5))]
    assert checked == 112


def test_a_penalty_shot_has_the_constant_and_no_other_shot_does() -> None:
    pbp = _load("ohl", 28455)[1]
    shots = _table("ohl", "shot_value", pbp)
    assert (shots["xg"] == PENALTY_SHOT_XG).sum() == 2 == pbp.filter(pl.col("event") == "penaltyshot").height


def test_a_swap_whose_new_goalie_comes_first_leaves_nobody_out() -> None:
    """OHL 28211, 19:47 of the first: the feed lists the new goalie in and then the old one out, at one second."""
    pbp = _load("ohl", 28211)[1]
    goalies = _table("ohl", "goalie_games", pbp).filter(ALL)
    assert dict(goalies.select("player_id", "ice_time").rows())[8466] == 13
    swap = [(_Change(0, 3, 0, "net", (0, 1)), None), (_Change(9, 4, 1, "net", (0, 2)), None)]
    late = (_Change(9, 4, 2, "net", (0, None)), 1)
    assert [c.what for c in _taking_turns([*swap, late])] == [(0, 1), (0, 2)]
    pulled = (_Change(9, 4, 2, "net", (0, None)), 2)
    assert _taking_turns([*swap, pulled])[-1].what == (0, None)


def test_the_bundled_model_reads_the_inputs_we_build() -> None:
    assert tuple(_booster().feature_names) == FEATURE_NAMES
    plays, _ = game_strength(with_clock(_load("ahl", 1028742)[1]), 300)
    inputs = shot_inputs(plays)
    assert inputs["x"].min() >= 0
    assert inputs["distance"].is_between(0, 100).all()
    # a goal into an empty net is not a shot at a goalie
    empty = plays.filter((pl.col("event") == "goal") & (pl.col("empty_net").cast(pl.Utf8) == "1")).height
    assert empty >= 1
    penalty = plays.filter(pl.col("event") == "penaltyshot").height
    assert inputs.height == plays.filter(pl.col("event") == "shot").height - empty
    assert penalty == 1


def test_a_flurry_ends_without_a_faceoff_to_end_it() -> None:
    """The AHL and the ECHL list no faceoffs: no two shots of a flurry are more than half a minute apart."""
    for league, number in GAMES:
        shots = _table(league, "shot_value", _load(league, int(number))[1])
        gap = shots.select((pl.col("game_seconds") - pl.col("game_seconds").shift()).over("game_id", "flurry_id"))
        longest = gap["game_seconds"].max()
        assert (longest <= 30) == (league in ("ahl", "echl")), (league, number, longest)


def test_a_whistle_follows_every_play_with_more_than_half_a_minute_of_silence() -> None:
    """A goalie change is no play, a gap of 30 seconds is no silence, and the next period's first play ends nothing."""
    even = 0
    for league, number in GAMES:
        if league not in ("ahl", "echl"):
            continue
        plays = _inputs(_load(league, int(number))[1], league)[0]
        seen = plays.filter(pl.col("event_type") != "GOALIE_CHANGE").select("period", "game_seconds").rows()
        pairs = [(a[1], b[1] - a[1]) for a, b in zip(seen, seen[1:]) if a[0] == b[0]]
        even += sum(gap == 30 for _, gap in pairs)
        whistled = _with_whistles(plays)
        stops = whistled.filter(pl.col("event_type") == "STOP")
        assert stops["game_seconds"].to_list() == [t + 30 for t, gap in pairs if gap > 30]
        assert whistled.filter(pl.col("event_type") != "STOP").equals(plays)
    assert even == 11


def test_the_whistles_change_the_flurries_only() -> None:
    """Every other column says what the feed says: the next play can be minutes away, not 30 seconds."""
    for league, number in GAMES:
        plays, _, shots = _inputs(_load(league, int(number))[1], league)
        plain = nhl_shot_value(plays, xg_scored=True)
        changed = [c for c in plain.columns if not plain[c].equals(shots[c])]
        assert all(c.startswith("flurry_") for c in changed), changed
        assert bool(changed) == (league in ("ahl", "echl")), (league, number)
    shots = _table("ahl", "shot_value", _load("ahl", 1027260)[1])
    assert shots["seconds_until_next_event"].max() == 310


def test_a_penalty_shows_who_is_off_and_for_how_long() -> None:
    """A minor, a double minor and a major cost a skater; a ten-minute misconduct costs none."""

    def penalty(minutes: float) -> list:
        # row, period, second, event, home, scored, minutes, player, goalie, leaving
        plays = [(7, 1, 65, "penalty", True, False, minutes, 31, None, None)]
        return [c.what for c in _changes(plays, 3600) if c.kind == "penalties"]

    assert [penalty(m) for m in (2.0, 4.0, 5.0)] == [[([(s, 31)], [])] for s in (120, 240, 300)]
    assert penalty(10.0) == []


def _overtime(*plays: tuple, end: int = 3900) -> dict[int, tuple[int, int]]:
    """Seconds into a three-a-side overtime and the skaters then on the ice; each play is (second, event, home, ...)."""
    rows = [(i, 4, 3600 + t, *p, *(None,) * (7 - len(p))) for i, (t, *p) in enumerate(plays)]
    ice = _Ice(3)
    ice.nets = [1, 2]
    for change in _changes(rows, end):
        ice.until(change.t)
        ice.apply(change)
    ice.until(end)
    return {t - 3600: men for t, men, _ in ice.log if t >= 3600}


def test_a_man_back_in_overtime_stays_on_until_a_whistle() -> None:
    """Penalties of home and away at 0:10 and 0:40 (home, scored, minutes, player)."""
    first, second = (10, "penalty", False, False, 2.0, 7), (40, "penalty", True, False, 2.0, 8)
    # 4 v 3, then 3 v 3 with one off each, then a man back on each side with no whistle, then one at 4:00
    log = _overtime(first, second, (155, "shot"), (170, "shot"), (240, "faceoff"))
    assert log == {0: (3, 3), 10: (4, 3), 40: (3, 3), 130: (3, 4), 160: (4, 4), 240: (3, 3)}
    # the AHL and the ECHL list no faceoffs, so there the whistle comes half a minute after the last play
    assert _overtime(first, second, (155, "shot"), (170, "shot"))[200] == (3, 3)
    # one off each at the same second took nobody off, so nobody comes back on
    both = [(10, "penalty", home, False, 2.0, 7 + home) for home in (True, False)]
    assert _overtime(*both, (131, "faceoff"), (290, "shot")) == {0: (3, 3)}


def test_a_penalty_shot_goal_lets_nobody_out_of_the_box() -> None:
    """AHL 1027461: a power-play goal at 18:14 ends the minor. The same goal on a penalty shot would not."""
    clock = with_clock(_load("ahl", 1027461)[1])
    penalty_shot = clock.with_columns(
        event=pl.when(pl.col("_row") == 27).then(pl.lit("penaltyshot")).otherwise("event")
    )
    after = [game_strength(plays, 300)[0].filter(pl.col("_row") == 28) for plays in (clock, penalty_shot)]
    assert [play.select("skaters_home", "skaters_away").row(0) for play in after] == [(5, 5), (4, 5)]


def test_a_penalty_that_ends_after_the_last_play_still_ends() -> None:
    """A game cut at a minor of 46:28: its two minutes count as a power play, the rest of the game does not."""
    pbp = _load("ahl", 1028742)[1]
    called = with_clock(pbp).row(69, named=True)
    assert (called["event"], called["_t"]) == ("penalty", 2788)

    def short(plays: int) -> int:
        teams = _table("ahl", "team_games", pbp.head(plays))
        return teams.filter(pl.col("situation").is_in(["5v4", "4v5"]))["ice_time"].sum()

    assert short(70) - short(69) == 2 * 120


def test_only_a_shot_nobody_in_the_net_claims_moves_to_the_goalie_in_the_net() -> None:
    """A goalie of the game's changes keeps the shots, so does one with no goalie in the net to take them."""

    def after(*rows: tuple) -> list[int | None]:
        columns = ["game_id", "event", "goalie_id", "_home", "_home_net", "_away_net"]
        return _one_id_per_goalie(pl.DataFrame(list(rows), schema=columns, orient="row"))["goalie_id"].to_list()

    came_on = (1, "goalie_change", 31, False, None, 31)
    assert after(came_on, (1, "shot", 99, True, None, 31)) == [31, 31]
    assert after(came_on, (1, "shot", 99, True, None, None)) == [31, 99]
    # 31 faced a shot, so 99 is someone else
    assert after(came_on, (1, "shot", 31, True, None, 31), (1, "shot", 99, True, None, 31)) == [31, 31, 99]
    # 40 came on too, so a shot at 40 is one at 40
    both = (came_on, (1, "goalie_change", 40, False, None, 40))
    assert after(*both, (1, "shot", 40, True, None, 31)) == [31, 40, 40]
    # another game's changes say nothing
    assert after(came_on, (2, "shot", 31, True, None, 50)) == [31, 50]


def test_a_power_play_goal_in_overtime_is_no_playoff_game() -> None:
    """Five against three happens at three a side; five against four, or five each, only in the playoffs.

    It does not matter which side scores.
    """
    plays = with_clock(_load("ahl", 1027826)[1])
    last = pl.col("_row") == plays.filter(pl.col("event") == "goal")["_row"].max()
    assert plays.filter(last)["_period"][0] == 4

    def at(plus: int, minus: int) -> set[int]:
        lists = {f"{s}_player_{n}_id": k < on for s, on in (("plus", plus), ("minus", minus)) for k, n in enumerate(_N)}
        return _five_a_side(plays.with_columns(pl.when(last & on).then(1).alias(c) for c, on in lists.items()), 300)

    assert at(5, 3) == at(4, 3) == at(3, 3) == at(4, 4) == at(3, 5) == set()
    assert at(5, 5) == at(5, 4) == at(4, 5) == {1027826}


def test_one_playoff_game_tells_of_its_whole_season_id() -> None:
    """AHL 1027696 went to a third overtime. Playoff games have a season id of their own, so its sister game counts too."""
    long, other = (with_clock(_load("ahl", g)[1]).select(_FIVE) for g in (1027696, 1027826))
    for theirs, found in ((7, {1027696, 1027826}), (8, {1027696}), (None, {1027696})):
        ids = [long.with_columns(game_season_id=pl.lit(7)), other.with_columns(game_season_id=pl.lit(theirs, pl.Int32))]
        assert _five_a_side(pl.concat(ids, how="vertical_relaxed"), 300) == found


def test_five_against_four_after_two_overlapping_minors_is_no_playoff_game() -> None:
    """AHL 1027461, a regular-season overtime: minors 37 seconds apart, and a goal at 5 v 4 once the first was over."""
    plays = with_clock(_load("ahl", 1027461)[1])
    goal = plays.filter((pl.col("event") == "goal") & (pl.col("_period") == 4))
    assert sum(goal[f"plus_player_{n}_id"][0] is not None for n in _N) == 5
    assert sum(goal[f"minus_player_{n}_id"][0] is not None for n in _N) == 4
    assert _five_a_side(plays, 300) == set()
    overtime = game_strength(plays, 300)[0].filter(pl.col("_period") == 4)
    assert overtime.select("skaters_home", "skaters_away").row(0) == (3, 3)
    # the goal's own row follows its shot: the first man is back, and no whistle has taken the fifth skater off
    assert sorted(overtime.select("skaters_home", "skaters_away").row(-2)) == [4, 5]
    # with one of the two minors it would be a playoff goal: the misconduct called later takes nobody off
    first = plays.filter((pl.col("event") == "penalty") & (pl.col("_period") == 4))["_row"][0]
    assert _five_a_side(plays.filter(pl.col("_row") != first), 300) == {1027461}


def test_a_longer_penalty_overlaps_for_its_own_length() -> None:
    """The same goal, 176 seconds after a penalty of the same side: behind a major it is a power play of two penalties."""
    plays = with_clock(_load("ahl", 1027461)[1])
    penalty, overtime = pl.col("event") == "penalty", pl.col("_period") == 4
    rows = plays.filter(penalty & overtime)["_row"].to_list()
    early = pl.when(pl.col("_row") == rows[0]).then(pl.col("_t") - 100).otherwise("_t")
    minutes = pl.col("penalty_length").cast(pl.Utf8)

    def with_first(length: str) -> pl.DataFrame:
        longer = pl.when(pl.col("_row") == rows[0]).then(pl.lit(length)).otherwise(minutes)
        return plays.with_columns(_t=early, penalty_length=longer).sort("_t", "_row")

    assert _five_a_side(with_first("5"), 300) == set()
    assert _five_a_side(with_first("2"), 300) == {1027461}


def test_a_goal_at_five_a_side_speaks_for_its_season_id_only_with_a_second_one() -> None:
    """One such goal could be a slip of the feed's lists, so it speaks for its own game. A second game settles it."""
    plays = with_clock(_load("ahl", 1027826)[1])
    row = pl.col("_row") == plays.filter(pl.col("event") == "goal")["_row"].max()
    named = [f"{side}_player_{n}_id" for side in ("plus", "minus") for n in _N]
    full = plays.with_columns(pl.when(row).then(1).otherwise(pl.col(c)).alias(c) for c in named)
    level = with_clock(_load("ahl", 1027461)[1]).select(full.columns)

    def found(*frames: tuple[int, pl.DataFrame]) -> set[int]:
        ids = [f.with_columns(game_id=pl.lit(game), game_season_id=pl.lit(7)) for game, f in frames]
        return _five_a_side(pl.concat(ids, how="vertical_relaxed"), 300)

    assert found((1, full), (3, level)) == {1}
    assert found((1, full), (2, full), (3, level)) == {1, 2, 3}


def test_the_faceoff_after_a_penalty_has_its_lines() -> None:
    """OHL 28288: the penalty and the faceoff that follows it have the same second. The team is short for the faceoff."""
    plays = with_clock(_load("ohl", 28288)[1])
    event, second = pl.col("event"), pl.col("_t")
    after = (event == "faceoff") & (event.shift() == "penalty") & (second == second.shift())
    faceoffs = plays.with_columns(_after=after).filter("_after")["_row"]
    lines = game_strength(plays, 300)[0].filter(pl.col("_row").is_in(faceoffs.implode()))
    called = plays.filter(pl.col("_row").is_in((faceoffs - 1).implode()))["_home"]
    assert len(called) == 7
    short = [(4, 5) if home else (5, 4) for home in called]
    assert lines.select("skaters_home", "skaters_away").rows() == short


def test_a_game_cut_before_the_third_period_ends_at_its_last_play() -> None:
    """The feed does not mark a game still being played: from the third period on it is read as finished."""
    plays = with_clock(_load("ohl", 28288)[1])
    ends = {n: game_ends(plays.filter(pl.col("_period") <= n), 300)["_end"][0] for n in (1, 2, 3)}
    last = {n: plays.filter(pl.col("_period") <= n)["_t"].max() for n in (1, 2)}
    assert {n: ends[n] for n in (1, 2)} == last
    assert ends[3] >= 3600


def test_an_overtime_past_the_regular_seasons_is_a_playoff_one() -> None:
    """AHL 1027696, three overtimes: its second alone says so, and so does the first once it is past five minutes."""
    plays = with_clock(_load("ahl", 1027696)[1])
    plays = plays.drop(c for c in plays.columns if c.startswith(("plus_player", "minus_player")))
    into = pl.col("_t") - 1200 * (pl.col("_period") - 1)
    assert _five_a_side(plays.filter(pl.col("_period") <= 4), 300) == {1027696}
    assert _five_a_side(plays.filter((pl.col("_period") <= 4) & (into <= 300)), 300) == set()
    assert _five_a_side(plays.filter((pl.col("_period") == 5) & (into <= 300)), 300) == {1027696}


@pytest.mark.parametrize(
    ("league", "game", "second", "strength", "x", "y", "xg"),
    [
        ("ahl", 1027461, 573, "5v4", 71.0, -6.8, 0.1936),
        ("ohl", 28209, 910, "5v3", 42.33, -9.35, 0.1551),
        ("qmjhl", 31937, 560, "4v5", 78.0, 22.67, 0.0269),
        ("echl", 24320, 291, "5v4", 72.0, -18.7, 0.1267),
    ],
)
def test_a_shot_keeps_its_place_strength_and_value(
    league: str, game: int, second: int, strength: str, x: float, y: float, xg: float
) -> None:
    """One shot of a team with a man more or less in each league, valued when the model was fitted."""
    shot = _table(league, "shot_value", _load(league, game)[1]).filter(pl.col("game_seconds") == second)
    assert shot["strength_state"].to_list() == [strength]
    assert shot.select("x", "y", "xg").row(0) == (
        pytest.approx(x, abs=0.01),
        pytest.approx(y, abs=0.01),
        pytest.approx(xg, abs=0.0001),
    )


def test_a_goal_into_an_empty_net_has_the_constant() -> None:
    shots = _table("ohl", "shot_value", _load("ohl", 28211)[1]).filter(pl.col("game_seconds").is_in([3509, 3558]))
    assert shots["is_goal"].to_list() == [True, True]
    assert shots["xg"].to_list() == [0.989, 0.989]


def test_arena_adjusted_shots_need_no_model(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing() -> None:
        raise AssertionError("the shot model was loaded")

    monkeypatch.setattr("sportsdataverse.hockeytech._shot_model._booster", missing)
    monkeypatch.setattr("sportsdataverse.hockeytech._game_tables._booster", missing, raising=False)
    assert _table("ahl", "arena_adjusted_shots", _load("ahl", 1027461)[1]).height > 0


def test_the_play_before_a_shot_is_seen_from_the_shooters_side(game) -> None:
    """The other team's play before keeps its place on the ice: the two places are as far apart as in the feed."""
    league, _, pbp = game
    if "empty_net" not in pbp.columns:  # a game without a goal
        pbp = pbp.with_columns(empty_net=pl.lit(None, dtype=pl.Utf8))
    plays = game_strength(with_clock(pbp), LEAGUES[league].ot_period_length)[0]
    x, y = pl.col("x_coord_fixed"), pl.col("y_coord_fixed")
    at = ["game_id", "_period"]
    apart = ((x - x.shift().over(at)) ** 2 + (y - y.shift().over(at)) ** 2).sqrt()
    seen = plays.filter(pl.col("event").is_in(["shot", "faceoff"])).select("_row", "_home", _x=x, _apart=apart)
    # not the shots behind the center line, which the model turns around
    right_end = pl.col("_home") == (pl.col("_x") > 0)
    shots = shot_inputs(plays).join(seen.filter(right_end), on="_row")
    both = shots.drop_nulls(["_apart", "distance_from_last"])
    assert both.height > 0 and both.filter(pl.col("last_same_team") == 0).height > 0
    assert both["distance_from_last"].to_list() == pytest.approx(both["_apart"].to_list())


def test_nearer_shots_are_worth_more() -> None:
    shots = pl.concat([_table(lg, "shot_value", _load(lg, int(g))[1]).select("distance", "xg") for lg, g in GAMES])
    near, far = shots.filter(pl.col("distance") < 20)["xg"].mean(), shots.filter(pl.col("distance") > 45)["xg"].mean()
    assert near > 3 * far


@pytest.mark.parametrize("league", SHOT_LEAGUES)
@pytest.mark.parametrize("table", TABLES)
def test_an_empty_frame_and_pandas_keep_the_columns(league: str, table: str) -> None:
    number = next(int(g) for lg, g in GAMES if lg == league)
    pbp = _load(league, number)[1]
    full = _table(league, table, pbp)
    empty = _table(league, table, pbp.head(0))
    assert empty.height == 0 and empty.schema == full.schema
    pandas = build_family(league)[f"{league}_{table}"](pbp, return_as_pandas=True)
    assert list(pandas.columns) == full.columns
    assert len(pandas) == full.height > 0


@pytest.mark.parametrize("table", TABLES)
def test_a_frame_without_the_needed_columns_says_which(table: str) -> None:
    pbp = _load("ahl", 1028742)[1].drop("goalie_out_id")
    with pytest.raises(ValueError, match="goalie_out_id"):
        _table("ahl", table, pbp)


def test_each_league_shows_only_what_its_feed_has() -> None:
    columns = {lg: _table(lg, "team_games", _load(lg, int(g))[1]).columns for lg, g in dict(GAMES).items()}
    assert {lg for lg, c in columns.items() if "for_hits" in c} == {"qmjhl"}
    assert {lg for lg, c in columns.items() if "for_faceoffs_won" in c} == {"ohl", "qmjhl"}
    for names in columns.values():
        assert not {"for_blocks", "for_takeaways", "for_missed_shots", "for_unblocked_attempts"} & set(names)


def test_the_other_leagues_have_no_shot_tables() -> None:
    """Their feeds list goals and penalties, not shots."""
    for league in sorted(set(LEAGUES) - set(SHOT_LEAGUES)):
        assert not [name for name in build_family(league) if name.endswith(TABLES)]
