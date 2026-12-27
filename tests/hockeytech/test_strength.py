"""The penalty replay of HockeyTech games: who is short, for how long, and in which overtimes.

The games are real ones from ``tests/fixtures/hockeytech/shot_games``; a rule no saved game shows is tested by changing one
play of them.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl

from sportsdataverse.hockeytech import LEAGUES, enrich_pbp
from sportsdataverse.hockeytech._parsers import parse_pbp
from sportsdataverse.hockeytech._strength import (
    _Change,
    _Ice,
    _changes,
    _five_a_side,
    _taking_turns,
    game_ends,
    game_strength,
    with_clock,
)

FIX = Path(__file__).parent.parent / "fixtures" / "hockeytech" / "shot_games"
_N = ("one", "two", "three", "four", "five")
#: Row, second, goalie in and goalie out.
_SWAP = ((0, 0, 1, None), (1, 9, 2, None), (2, 9, None, 1))
_FIVE = ["game_id", "event", "penalty_length", "_home", "_period", "_t"]


def _clock(league: str, game: int) -> pl.DataFrame:
    """The plays ``{league}_pbp`` gives for one saved game, on the game clock."""
    saved = json.loads(gzip.decompress((FIX / f"{league}_{game}.json.gz").read_bytes()))
    plays = parse_pbp(saved["pbp"], pbp_style=LEAGUES[league].pbp_style, game_id=game)
    summary = {"GC": {"Gamesummary": saved["summary"]}}
    return with_clock(enrich_pbp(plays, league, game, meta_payload=summary, shifts_payload={}))


def _skaters(plays: pl.DataFrame, row: int) -> tuple[int, int]:
    return game_strength(plays, 300)[0].filter(pl.col("_row") == row).select("skaters_home", "skaters_away").row(0)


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
    clock = _clock("ahl", 1027461)
    penalty_shot = clock.with_columns(
        event=pl.when(pl.col("_row") == 27).then(pl.lit("penaltyshot")).otherwise("event")
    )
    after = [game_strength(plays, 300)[0].filter(pl.col("_row") == 28) for plays in (clock, penalty_shot)]
    assert [play.select("skaters_home", "skaters_away").row(0) for play in after] == [(5, 5), (4, 5)]


def test_a_power_play_goal_in_overtime_is_no_playoff_game() -> None:
    """Five against three happens at three a side; five against four, or five each, only in the playoffs.

    It does not matter which side scores.
    """
    plays = _clock("ahl", 1027826)
    last = pl.col("_row") == plays.filter(pl.col("event") == "goal")["_row"].max()
    assert plays.filter(last)["_period"][0] == 4

    def at(plus: int, minus: int) -> set[int]:
        lists = {f"{s}_player_{n}_id": k < on for s, on in (("plus", plus), ("minus", minus)) for k, n in enumerate(_N)}
        return _five_a_side(plays.with_columns(pl.when(last & on).then(1).alias(c) for c, on in lists.items()), 300)

    assert at(5, 3) == at(4, 3) == at(3, 3) == at(4, 4) == at(3, 5) == set()
    assert at(5, 5) == at(5, 4) == at(4, 5) == {1027826}


def test_one_playoff_game_tells_of_its_whole_season_id() -> None:
    """AHL 1027696 went to a third overtime. Playoff games have a season id of their own, so its sister game counts too."""
    long, other = (_clock("ahl", g).select(_FIVE) for g in (1027696, 1027826))
    for theirs, found in ((7, {1027696, 1027826}), (8, {1027696}), (None, {1027696})):
        ids = [long.with_columns(game_season_id=pl.lit(7)), other.with_columns(game_season_id=pl.lit(theirs, pl.Int32))]
        assert _five_a_side(pl.concat(ids, how="vertical_relaxed"), 300) == found


def test_five_against_four_after_two_overlapping_minors_is_no_playoff_game() -> None:
    """AHL 1027461, a regular-season overtime: minors 37 seconds apart, and a goal at 5 v 4 once the first was over."""
    plays = _clock("ahl", 1027461)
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
    plays = _clock("ahl", 1027461)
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
    plays = _clock("ahl", 1027826)
    row = pl.col("_row") == plays.filter(pl.col("event") == "goal")["_row"].max()
    named = [f"{side}_player_{n}_id" for side in ("plus", "minus") for n in _N]
    full = plays.with_columns(pl.when(row).then(1).otherwise(pl.col(c)).alias(c) for c in named)
    level = _clock("ahl", 1027461).select(full.columns)

    def found(*frames: tuple[int, pl.DataFrame]) -> set[int]:
        ids = [f.with_columns(game_id=pl.lit(game), game_season_id=pl.lit(7)) for game, f in frames]
        return _five_a_side(pl.concat(ids, how="vertical_relaxed"), 300)

    assert found((1, full), (3, level)) == {1}
    assert found((1, full), (2, full), (3, level)) == {1, 2, 3}


def test_the_faceoff_after_a_penalty_has_its_lines() -> None:
    """OHL 28288: the penalty and the faceoff that follows it have the same second. The team is short for the faceoff."""
    plays = _clock("ohl", 28288)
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
    plays = _clock("ohl", 28288)
    ends = {n: game_ends(plays.filter(pl.col("_period") <= n), 300)["_end"][0] for n in (1, 2, 3)}
    last = {n: plays.filter(pl.col("_period") <= n)["_t"].max() for n in (1, 2)}
    assert {n: ends[n] for n in (1, 2)} == last
    assert ends[3] >= 3600


def test_an_overtime_past_the_regular_seasons_is_a_playoff_one() -> None:
    """AHL 1027696, three overtimes: its second alone says so, and so does the first once it is past five minutes."""
    plays = _clock("ahl", 1027696)
    plays = plays.drop(c for c in plays.columns if c.startswith(("plus_player", "minus_player")))
    into = pl.col("_t") - 1200 * (pl.col("_period") - 1)
    assert _five_a_side(plays.filter(pl.col("_period") <= 4), 300) == {1027696}
    assert _five_a_side(plays.filter((pl.col("_period") <= 4) & (into <= 300)), 300) == set()
    assert _five_a_side(plays.filter((pl.col("_period") == 5) & (into <= 300)), 300) == {1027696}


def test_a_minor_that_became_a_penalty_shot_leaves_nobody_short() -> None:
    """The PWHL lists such a minor at the shot's own second, without a power play. AHL 1027461 has a minor to change."""
    plays = _clock("ahl", 1027461)
    minor = plays.filter((pl.col("event") == "penalty") & (pl.col("power_play") == "1")).head(1)
    row, home = minor["_row"][0], minor["_home"][0]
    later = plays.filter((pl.col("_row") > row) & (pl.col("_t") > minor["_t"][0]))["_row"][0]
    short = (4, 5) if home else (5, 4)
    assert _skaters(plays, later) == short

    def with_a_shot(by_home: bool, power_play: str) -> pl.DataFrame:
        shot = minor.with_columns(event=pl.lit("penaltyshot"), _home=pl.lit(by_home), _row=pl.lit(9_999, pl.UInt32))
        called = pl.when(pl.col("_row") == row).then(pl.lit(power_play)).otherwise("power_play")
        return pl.concat([plays.with_columns(power_play=called), shot]).sort("_t", "_row")

    assert _skaters(with_a_shot(not home, "0"), later) == (5, 5)
    assert _skaters(with_a_shot(not home, "0").drop("power_play"), later) == (5, 5)
    assert _skaters(with_a_shot(not home, "1"), later) == short  # another minor of that second is served
    assert _skaters(with_a_shot(home, "0"), later) == short  # their own penalty shot excuses nothing


def test_a_match_penalty_is_five_minutes_short() -> None:
    """The AHL lists one as 15 minutes; a ten-minute misconduct takes nobody off."""
    plays = _clock("ahl", 1027461)
    minor = plays.filter((pl.col("event") == "penalty") & (pl.col("power_play") == "1")).head(1)
    shots = plays.filter(pl.col("event") == "shot").with_columns(goal=pl.lit(False))

    def seconds_short(length: str) -> int:
        called = minor.with_columns(penalty_length=pl.lit(length).cast(plays.schema["penalty_length"]))
        lines = game_strength(pl.concat([shots, called]).sort("_t", "_row"), 300)[1]
        # the lines start at the first shot and change for three a side at 60:00; the box is what moves in between
        moves = lines.filter(pl.col("game_seconds").is_between(shots["_t"][0] + 1, 3599))["game_seconds"].to_list()
        return moves[1] - moves[0] if moves else 0

    assert [seconds_short(n) for n in ("2", "15", "10")] == [120, 300, 0]


def test_a_goalie_who_starts_a_period_is_in_the_net_for_its_first_play() -> None:
    """The feed lists the change at 0:00 after a play of the same second; a change later in the period shows no sooner."""
    rows = [(0, 1, 0, "goalie_change", True, False, None, None, 1, None), (1, 2, 1200, "faceoff", *(None,) * 6)]
    start = [*rows, (2, 2, 1200, "goalie_change", True, False, None, None, 2, 1)]
    assert [c.what for c in _changes(start, 3600)] == [(0, 1), (0, 2), None]
    later = [
        *rows[:1],
        (1, 2, 1300, "shot", *(None,) * 6),
        (2, 2, 1300, "goalie_change", True, False, None, None, 2, 1),
    ]
    assert [c.what for c in _changes(later, 3600)] == [(0, 1), None, (0, 2)]


def test_a_swap_whose_new_goalie_comes_first_leaves_nobody_out() -> None:
    """The feed can list the new goalie in and then the old one out, at one second."""
    swap = [(_Change(0, 3, 0, "net", (0, 1)), None), (_Change(9, 4, 1, "net", (0, 2)), None)]
    late = (_Change(9, 4, 2, "net", (0, None)), 1)
    assert [c.what for c in _taking_turns([*swap, late])] == [(0, 1), (0, 2)]
    pulled = (_Change(9, 4, 2, "net", (0, None)), 2)
    assert _taking_turns([*swap, pulled])[-1].what == (0, None)
    came = [(i, 1, t, "goalie_change", True, False, None, None, new, old) for i, t, new, old in _SWAP]
    assert [c.what for c in _changes(came, 3600)] == [(0, 1), (0, 2)]


def test_a_minor_that_waits_its_turn_takes_nobody_off_before_a_whistle() -> None:
    """One off each at 0:10, then two more of home's: the third is served from 2:10, when the first is over."""
    first = [(10, "penalty", home, False, 2.0, 7 + home) for home in (True, False)]
    more = [(t, "penalty", True, False, 2.0, player) for t, player in ((40, 5), (70, 6))]
    log = _overtime(*first, *more, (131, "faceoff"), (290, "shot"))
    assert log[40] == (3, 4) and 130 not in log and log[131] == (3, 5)
