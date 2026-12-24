"""The AHL, OHL, QMJHL and ECHL shot, team and goalie tables against the leagues' own box scores, 15 real games.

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
from sportsdataverse.hockeytech._parsers import parse_pbp
from sportsdataverse.hockeytech._shot_model import FEATURE_NAMES, PENALTY_SHOT_XG, SHOT_LEAGUES, _booster, shot_inputs
from sportsdataverse.hockeytech._strength import (
    _Change,
    _five_a_side,
    _taking_turns,
    _with_returns,
    game_strength,
    with_clock,
)

FIX = Path(__file__).parent.parent / "fixtures" / "hockeytech" / "shot_games"
GAMES = [tuple(p.name.split(".")[0].split("_")) for p in sorted(FIX.glob("*.json.gz"))]
TABLES = ("shot_value", "shooter_games", "team_games", "goalie_games", "arena_adjusted_shots")
ALL = pl.col("situation") == "all"
_N = ("one", "two", "three", "four", "five")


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

    The one goal that differs came after one minor each. The QMJHL's lists name five a side at half of such goals and
    four at the other half; the other leagues' nearly always name four, so four it is.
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
    assert checked == 100


def test_a_penalty_shot_has_the_constant_and_no_other_shot_does() -> None:
    pbp = _load("ohl", 28455)[1]
    shots = _table("ohl", "shot_value", pbp)
    assert (shots["xg"] == PENALTY_SHOT_XG).sum() == 2 == pbp.filter(pl.col("event") == "penaltyshot").height


def test_a_swap_whose_new_goalie_comes_first_leaves_nobody_out() -> None:
    """OHL 28211, 19:47 of the first: the feed lists the new goalie in and then the old one out, at one second."""
    pbp = _load("ohl", 28211)[1]
    goalies = _table("ohl", "goalie_games", pbp).filter(ALL)
    assert dict(goalies.select("player_id", "ice_time").rows())[8466] == 13
    swap = [(_Change(0, 0, 0, "net", (0, 1)), None), (_Change(9, 1, 1, "net", (0, 2)), None)]
    late = (_Change(9, 1, 2, "net", (0, None)), 1)
    assert [c.what for c in _taking_turns([*swap, late])] == [(0, 1), (0, 2)]
    pulled = (_Change(9, 1, 2, "net", (0, None)), 2)
    assert _taking_turns([*swap, pulled])[-1].what == (0, None)


def test_a_goalie_called_off_early_comes_back() -> None:
    """Before 55:00 within three minutes or at the next period; from there on only when the feed says so."""

    def net(t: int, goalie: int | None) -> _Change:
        return _Change(t, 1, t, "net", (0, goalie))

    def added(*nets: _Change) -> list[int]:
        return [c.t for c in _with_returns(list(nets)) if c.row == -1]

    assert added(net(0, 31), net(600, None)) == [780]
    assert added(net(0, 31), net(1150, None)) == [1200]
    assert added(net(0, 31), net(600, None), net(640, 31)) == []
    assert added(net(0, 31), net(3400, None)) == []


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


def test_a_power_play_goal_in_overtime_is_no_playoff_game() -> None:
    """Five against three happens at three a side; five against four, or five each, only in the playoffs."""
    plays = with_clock(_load("ahl", 1027826)[1])
    last = pl.col("_row") == plays.filter(pl.col("event") == "goal")["_row"].max()
    assert plays.filter(last)["_period"][0] == 4

    def at(plus: int, minus: int) -> set[int]:
        lists = {f"{s}_player_{n}_id": k < on for s, on in (("plus", plus), ("minus", minus)) for k, n in enumerate(_N)}
        return _five_a_side(plays.with_columns(pl.when(last & on).then(1).alias(c) for c, on in lists.items()), 300)

    assert at(5, 3) == at(4, 3) == at(3, 3) == set()
    assert at(5, 5) == at(5, 4) == {1027826}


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
