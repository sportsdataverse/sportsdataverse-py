"""The AHL, OHL, QMJHL and ECHL shot, team and goalie tables against the leagues' own box scores, 77 real games.

``tests/fixtures/hockeytech/shot_games`` holds each game's play-by-play beside the box its league published: regulation
games, overtimes, shootouts, a game without a goal, penalty shots, a triple-overtime playoff game and a 13-second goalie change.
"""

from __future__ import annotations

import gzip
import json
import math
from collections import Counter
from itertools import product
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import pytest

from sportsdataverse.hockeytech import LEAGUES, enrich_pbp
from sportsdataverse.hockeytech._family import build_family
from sportsdataverse.hockeytech._game_tables import _inputs, _with_whistles
from sportsdataverse.hockeytech._parsers import parse_pbp
from sportsdataverse.hockeytech._shot_model import (
    FEATURE_NAMES,
    PENALTY_SHOT_XG,
    SHOT_FEATURES,
    SHOT_LEAGUES,
    _booster,
    shot_inputs,
    with_xg,
)
from sportsdataverse.hockeytech._strength import (
    _changes,
    _one_id_per_goalie,
    game_strength,
    with_clock,
)
from sportsdataverse.nhl.nhl_shot_value import nhl_shot_value

from tests.hockeytech.shot_panels import FORWARD, GAMES, ROOT as FIX, WINDOWS

_N = ("one", "two", "three", "four", "five")
_FIVE = ["game_id", "event", "penalty_length", "_home", "_period", "_t"]
TABLES = ("shot_value", "shooter_games", "team_games", "goalie_games", "arena_adjusted_shots")
ALL = pl.col("situation") == "all"


def _load(league: str, game: int, folder: Path = FIX) -> tuple[dict[str, Any], pl.DataFrame]:
    """The league's box, and the frame ``{league}_pbp`` gives for the same game."""
    saved = json.loads(gzip.decompress((folder / f"{league}_{game}.json.gz").read_bytes()))
    plays = parse_pbp(saved["pbp"], pbp_style=LEAGUES[league].pbp_style, game_id=game)
    summary = {"GC": {"Gamesummary": saved["summary"]}}
    return saved["box"], enrich_pbp(plays, league, game, meta_payload=summary, shifts_payload={})


@pytest.fixture(
    scope="module",
    params=[(lg, g, FIX) for lg, g in GAMES]
    + [(lg, g, FIX / "2027") for lg, (_, games) in FORWARD.items() for g in games]
    + [
        (lg, g, FIX / "2027" / name)
        for name, leagues in WINDOWS.items()
        for lg, games in leagues.items()
        for g in games
    ],
    ids=lambda g: f"{g[0]}-{g[1]}",
)
def game(request: pytest.FixtureRequest) -> tuple[str, dict[str, Any], pl.DataFrame]:
    league, number, folder = request.param
    return league, *_load(league, int(number), folder)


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
    # The shot table counts a penalty shot even when it missed the net.
    # The official per-period SOG total excludes it (OHL game 28455).
    for is_home, side in ((True, "home"), (False, "visitor")):
        official = sum(int(count) for count in box["shotsByPeriod"][side].values())
        wide = sum(str(shot.get("shot_wide")) == "1" for shot in box["penaltyshots"][side])
        assert ours.filter(pl.col("is_home") == is_home)["for_shots_on_goal"].item() == official + wide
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


def test_coverage_of_shot_model_and_frozen_game_panel() -> None:
    card_path = FIX.parents[3] / "sportsdataverse/hockeytech/models/hockeytech_xg.card.json"
    card = json.loads(card_path.read_bytes())
    assert set(card["leagues"]) == set(SHOT_LEAGUES) == {league for league, _ in GAMES}
    assert max(card["gate_training_seasons"]) < card["gate_holdout_season"]
    assert card["training_seasons"] == [*card["gate_training_seasons"], card["gate_holdout_season"]]
    for league in SHOT_LEAGUES:
        ids = [game_id for key, game_id in GAMES if key == league]
        assert len(set(ids)) == len(ids) >= 3, league

    for name, leagues in WINDOWS.items():
        assert set(leagues) == set(FORWARD) == set(SHOT_LEAGUES)
        assert all(len(set(games)) == len(games) == 5 for games in leagues.values())
        assert {p.name for p in (FIX / "2027" / name).glob("*.json.gz")} == {
            f"{league}_{game}.json.gz" for league, games in leagues.items() for game in games
        }
    for league, (_, games) in FORWARD.items():
        last = ""
        for name, ids in [("", games), *((key, window[league]) for key, window in WINDOWS.items())]:
            paths = [FIX / "2027" / name / f"{league}_{game}.json.gz" for game in ids]
            dates = [json.loads(gzip.decompress(p.read_bytes()))["summary"]["meta"]["date_played"] for p in paths]
            assert min(dates) > last
            last = max(dates)
    assert all(len(set(games)) == 5 for _, games in FORWARD.values())
    assert max(card["training_seasons"]) < 2027
    assert {path.name for path in (FIX / "2027").glob("*.json.gz")} == {
        f"{league}_{game}.json.gz" for league, (_, games) in FORWARD.items() for game in games
    }


def _check_forward_periods(pbp: pl.DataFrame, box: dict[str, Any]) -> None:
    """Account for each scoring shot once and exclude shootout attempts from official totals."""
    assert pbp.filter(pl.col("event") == "penaltyshot").is_empty()
    for side, team in (("home", "home_team_id"), ("visitor", "away_team_id")):
        shots = pbp.filter((pl.col("event") == "shot") & (pl.col("team_id").cast(pl.Int64) == pl.col(team)))
        goals = shots.filter(pl.col("goal"))
        for key, rows in (("shotsByPeriod", shots), ("goalsByPeriod", goals)):
            official = {int(k): int(n) for k, n in box[key][side].items() if int(n)}
            assert Counter(map(int, rows["period_of_game"])) == official


@pytest.mark.parametrize(
    "league,window,n,empty,goals,xg,brier,loss,no_last,no_team",
    [
        ("ahl", "opening", 285, 3, 25, 32.425380, 0.077941, 0.275374, 16, 16),
        ("echl", "opening", 285, 3, 27, 25.993111, 0.085406, 0.316009, 15, 15),
        ("ohl", "opening", 286, 0, 24, 28.590023, 0.069457, 0.248254, 0, 164),
        ("qmjhl", "opening", 318, 0, 32, 32.848231, 0.083026, 0.282719, 0, 213),
        ("ahl", "december", 288, 2, 37, 28.654039, 0.107399, 0.359434, 16, 16),
        ("echl", "december", 300, 1, 36, 28.487854, 0.097899, 0.332142, 16, 16),
        ("ohl", "december", 326, 4, 28, 34.507898, 0.075923, 0.274698, 1, 193),
        ("qmjhl", "december", 271, 4, 33, 28.850708, 0.095604, 0.309376, 0, 174),
        ("ahl", "late", 273, 4, 30, 27.016786, 0.089793, 0.313408, 15, 15),
        ("echl", "late", 258, 1, 21, 23.258897, 0.071723, 0.251750, 15, 15),
        ("ohl", "late", 351, 1, 35, 38.021318, 0.086048, 0.297162, 0, 197),
        ("qmjhl", "late", 321, 3, 41, 36.514366, 0.104582, 0.347233, 0, 189),
    ],
)
def test_forward_shots(league, window, n, empty, goals, xg, brier, loss, no_last, no_team) -> None:
    """Replay the shipped booster only on its rows. Constants stay in the official box comparisons."""
    season_id, games = FORWARD[league]
    folder = FIX / "2027"
    if window in WINDOWS:
        games = WINDOWS[window][league]
        folder /= window
    missing: Counter[str] = Counter()
    outcomes = []
    game_losses = []
    excluded = 0
    for game_id in games:
        box, pbp = _load(league, game_id, folder)
        _check_forward_periods(pbp, box)
        assert pbp["game_season_id"].unique().to_list() == [season_id]
        plays, _ = game_strength(with_clock(pbp), LEAGUES[league].ot_period_length)
        inputs = shot_inputs(plays)
        missing.update(inputs.select(SHOT_FEATURES).null_count().row(0, named=True))
        shots = with_xg(plays, league).filter(pl.col("event").is_in(["shot", "penaltyshot"]))
        constants = shots.join(inputs, on="_row", how="anti")
        assert constants.height == pbp.filter((pl.col("event") == "goal") & (pl.col("empty_net") == "1")).height
        assert constants.select("event", "goal").rows() == [("shot", True)] * constants.height
        excluded += constants.height
        predictions = inputs.join(shots.select("_row", "_xg"), on="_row", validate="1:1")
        assert predictions.height == inputs.height == shots.height - constants.height
        pairs = predictions.select("goal", "_xg").rows()
        outcomes.extend(pairs)
        game_losses.append((len(pairs), sum((y - p) ** 2 for y, p in pairs)))

    expected = dict.fromkeys(("seconds_since_last", "distance_from_last", "last_x", "last_y"), no_last)
    expected["last_same_team"] = no_team
    assert +missing == +Counter(expected)
    assert (len(outcomes), excluded, sum(y for y, _ in outcomes)) == (n, empty, goals)
    assert sum(p for _, p in outcomes) == pytest.approx(xg, abs=1e-6)
    assert sum((y - p) ** 2 for y, p in outcomes) / n == pytest.approx(brier, abs=1e-6)
    assert -sum(math.log(p if y else 1 - p) for y, p in outcomes) / n == pytest.approx(loss, abs=1e-6)

    if window == "late":
        # Exhaust all 5^5 whole-game bootstrap samples, retaining the original shot weighting.
        samples = np.asarray(game_losses)[list(product(range(5), repeat=5))].sum(axis=1)
        interval = np.quantile(samples[:, 1] / samples[:, 0], [0.025, 0.975])
        expected_brier = {
            "ahl": (0.057469, 0.125965),
            "echl": (0.058034, 0.083638),
            "ohl": (0.060585, 0.118860),
            "qmjhl": (0.083286, 0.126269),
        }
        assert interval == pytest.approx(expected_brier[league], abs=1e-6)
