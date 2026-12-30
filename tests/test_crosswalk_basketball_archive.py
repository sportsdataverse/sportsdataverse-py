"""Offline archive builders for the NBA / WNBA crosswalks, on real trimmed inputs.

Fixtures: ``tests/fixtures/crosswalk_basketball_archive/`` (provenance in its README):
2015 NBA Finals games 5-6 and 2015 WNBA Finals game 5, from the stats archives and
the ESPN schedule / game-roster parquet.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._crosswalk_basketball_archive import (
    _espn_games,
    _pair_exhibition_by_roster,
    _pair_teams,
    _with_summary_dates,
    build_archive_crosswalks,
    read_stats_archive,
    vote_block_matches,
)
from sportsdataverse.nba import nba_crosswalk, nba_crosswalks_from_archive
from sportsdataverse.wnba import wnba_crosswalk, wnba_crosswalks_from_archive

F = Path(__file__).parent / "fixtures" / "crosswalk_basketball_archive"
PLAYER_COLUMNS = 21


def _espn(league: str, season: int = 2015) -> tuple[pl.DataFrame, pl.DataFrame]:
    return (
        pl.read_parquet(F / "espn" / f"{league}_schedule_{season}.parquet"),
        pl.read_parquet(F / "espn" / f"{league}_game_rosters_{season}.parquet"),
    )


def test_read_stats_archive_dates_from_game_log_then_summary() -> None:
    stats = read_stats_archive(F / "nba_stats" / "json", "nba", 2015)
    games = stats["games"].sort("nba_game_id")
    assert games.schema["game_date"] == pl.Date
    assert games["nba_game_id"].to_list() == ["0041400405", "0041400406"]
    # 405 is not in the trimmed game log, so its date is boxscoresummaryv2's; 406 has no summary file.
    assert games["game_date"].to_list() == [date(2015, 6, 14), date(2015, 6, 16)]
    assert games["nba_game_code"].to_list() == ["20150614/CLEGSW", None]
    assert games["season_type"].unique().to_list() == ["Playoffs"]
    players = stats["players"]
    assert all(players.schema[c] == pl.Utf8 for c in players.columns)
    assert {"2544", "201939"} <= set(players["nba_player_id"].to_list())


def _rescheduled(league: str, season: int) -> tuple[pl.DataFrame, pl.DataFrame, Path]:
    root = F / "rescheduled"
    return (
        pl.read_parquet(root / "espn" / f"{league}_schedule_{season}.parquet"),
        pl.read_parquet(root / "espn" / f"{league}_game_rosters_{season}.parquet"),
        root / f"{league}_stats" / "json",
    )


def test_rescheduled_game_links_to_the_game_that_was_played() -> None:
    """boxscoresummaryv2 keeps the first date: MIA-CHI was postponed from 2026-01-08 to 01-29, and
    SAS-GSW is listed there on 2026-03-18 but was played on 04-01."""
    schedule, rosters, stats_dir = _rescheduled("nba", 2026)
    games = read_stats_archive(stats_dir, "nba", 2026)["games"].sort("nba_game_id")
    assert games.select("nba_game_id", "game_date", "summary_date").rows() == [
        ("0022500529", date(2026, 1, 29), date(2026, 1, 8)),
        ("0022501003", date(2026, 4, 1), date(2026, 3, 18)),
    ]
    sched = nba_crosswalks_from_archive(2026, schedule, rosters, stats_dir)["schedule"].sort("espn_game_id")
    assert sched.select("espn_game_id", "nba_game_id", "game_date", "match_method").rows() == [
        ("401810384", None, date(2026, 1, 8), "espn_only"),  # ESPN's postponed listing
        ("401810858", "0022501003", date(2026, 4, 1), "both"),
        ("401850920", "0022500529", date(2026, 1, 29), "both"),
    ]


def test_makeup_missing_from_espn_does_not_link_to_the_postponed_listing() -> None:
    schedule, rosters, stats_dir = _rescheduled("nba", 2026)
    # SAS and GSW stay paired; MIA and CHI pair through another season date in production.
    stats = read_stats_archive(stats_dir, "nba", 2026)
    no_makeup = schedule.filter(pl.col("game_id") != 401850920)
    pairs = pl.DataFrame(
        {"espn_team_id": [4, 14], "nba_team_id": ["1610612741", "1610612748"], "match_confidence": [1.0, 1.0]},
        schema_overrides={"espn_team_id": pl.Int32},
    )
    dated = _with_summary_dates(stats["games"], _espn_games(no_makeup), no_makeup, pairs, "nba")
    assert dated.equals(stats["games"])
    # without a completed flag nothing tells the listing from a played game, so the date match stands
    blind = no_makeup.drop("status_type_completed")
    dated = _with_summary_dates(stats["games"], _espn_games(blind), blind, pairs, "nba")
    assert dated.filter(pl.col("nba_game_id") == "0022500529")["game_date"].to_list() == [date(2026, 1, 8)]


def test_suspended_game_links_on_the_day_it_was_finished() -> None:
    """WAS-LVA started 2019-07-05 (the game log's date) and was resumed on 08-05 (ESPN's and the summary's)."""
    schedule, rosters, stats_dir = _rescheduled("wnba", 2019)
    sched = wnba_crosswalks_from_archive(2019, schedule, rosters, stats_dir)["schedule"].sort("wnba_game_id")
    assert sched.select("espn_game_id", "wnba_game_id", "game_date", "match_method").rows() == [
        ("401104961", "1021900049", date(2019, 6, 20), "both"),
        ("401156333", "1021900079", date(2019, 8, 5), "both"),
    ]


def test_nba_archive_crosswalks_match_teams_games_and_players() -> None:
    schedule, rosters = _espn("nba")
    out = nba_crosswalks_from_archive(2015, schedule, rosters, F / "nba_stats" / "json")

    team = out["team"]
    assert team.columns == nba_crosswalk.TEAM_COLUMNS
    assert dict(zip(team["espn_team_id"], team["nba_team_id"])) == {5: "1610612739", 9: "1610612744"}
    assert team["match_method"].unique().to_list() == ["game_dates"]
    assert team["yahoo_team_id"].to_list() == ["nba.t.5", "nba.t.9"]

    sched = out["schedule"].sort("espn_game_id")
    assert sched.columns == nba_crosswalk.SCHEDULE_COLUMNS
    assert sched["match_method"].to_list() == ["both", "both"]
    assert sched["nba_game_id"].to_list() == ["0041400405", "0041400406"]
    assert sched["yahoo_game_id"].to_list() == ["nba.g.2015061409", "nba.g.2015061605"]

    player = out["player"]
    assert player.width == PLAYER_COLUMNS
    assert player.select("espn_team_id", "espn_athlete_id").is_duplicated().sum() == 0
    assert (player["match_method"] == "unmatched").sum() == 0
    ids = dict(zip(player["espn_athlete_id"], player["nba_player_id"]))
    assert ids["1966"] == "2544"  # LeBron James
    assert ids["3975"] == "201939"  # Stephen Curry
    for col in ("espn_athlete_id", "nba_player_id", "fox_athlete_id", "yahoo_player_id"):
        assert player.schema[col] == pl.Utf8


def test_unmatched_espn_game_leaves_the_stats_game_stats_only() -> None:
    schedule, rosters = _espn("nba")
    out = nba_crosswalks_from_archive(
        2015, schedule.filter(pl.col("game_id") != 400796850), rosters, F / "nba_stats" / "json"
    )
    sched = out["schedule"].sort("nba_game_id")
    assert sched["match_method"].to_list() == ["both", "stats_only"]
    assert sched["espn_game_id"].to_list() == ["400796849", None]


def test_wnba_archive_crosswalks_have_no_yahoo_ids_by_default() -> None:
    schedule, rosters = _espn("wnba")
    out = wnba_crosswalks_from_archive(2015, schedule, rosters, F / "wnba_stats" / "json")
    team = out["team"]
    assert team.columns == wnba_crosswalk.TEAM_COLUMNS
    assert dict(zip(team["espn_team_id"], team["wnba_team_tricode"])) == {5: "IND", 8: "MIN"}
    assert out["schedule"]["match_method"].to_list() == ["both"]
    assert out["schedule"]["yahoo_game_id"].null_count() == 1
    assert out["player"].width == PLAYER_COLUMNS
    assert (out["player"]["match_method"] == "exact_name").all()


@pytest.mark.parametrize("league", ["nba", "wnba"])
def test_missing_season_raises(league: str) -> None:
    schedule, rosters = _espn(league)
    build = nba_crosswalks_from_archive if league == "nba" else wnba_crosswalks_from_archive
    root = F / f"{league}_stats" / "json"
    assert read_stats_archive(root, league, 1990)["games"].is_empty()
    with pytest.raises(FileNotFoundError, match=f"no {league.upper()} box scores for season 1990"):
        build(1990, schedule, rosters, root)


def test_yahoo_ids_only_for_franchises_from_2014() -> None:
    frame = pl.DataFrame({"espn_team_id": [9, 31], "home_espn_team_id": [9, 31], "game_date": [date(2015, 6, 14)] * 2})
    got = frame.select(nba_crosswalk._yahoo_team_id(2015), nba_crosswalk._yahoo_game_id(2015))
    assert got.rows() == [("nba.t.9", "nba.g.2015061409"), (None, None)]
    early = frame.with_columns(nba_crosswalk._yahoo_team_id(2013), nba_crosswalk._yahoo_game_id(2013))
    assert early.select("yahoo_team_id", "yahoo_game_id").null_count().row(0) == (2, 2)


def test_season_vote_tie_is_left_unmatched() -> None:
    """LeBron carries a different Stats id in each Finals game: a 1-1 split must not pick one."""
    schedule, rosters = _espn("nba")
    stats = read_stats_archive(F / "nba_stats" / "json", "nba", 2015)
    lebron = pl.col("nba_player_id") == "2544"
    split = pl.when(lebron & (pl.col("nba_game_id") == "0041400406")).then(pl.lit("9999999"))
    stats["players"] = stats["players"].with_columns(split.otherwise(pl.col("nba_player_id")).alias("nba_player_id"))
    player = build_archive_crosswalks("nba", 2015, schedule, rosters, stats)["player"]
    row = player.filter(pl.col("espn_athlete_id") == "1966")
    assert row["nba_player_id"].to_list() == [None]
    assert row["match_method"].to_list() == ["unmatched"]
    ids = dict(zip(player["espn_athlete_id"], player["nba_player_id"]))
    assert ids["3975"] == "201939"  # Curry, matched in both games, is untouched


def test_name_written_in_the_other_order_matches() -> None:
    """ESPN's "Yang Hansen" is Stats' "Hansen Yang" (DEN-POR 2025-10-31, POR-GSW 2025-11-21).

    Neither the exact nor the Jaro-Winkler tier pairs them, which left him out of the
    released 2025-26 and 2026-27 crosswalks; the order-free tier does.
    """
    schedule = pl.read_parquet(F / "espn" / "nba_schedule_2026.parquet")
    rosters = pl.read_parquet(F / "espn" / "nba_game_rosters_2026.parquet")
    player = nba_crosswalks_from_archive(2026, schedule, rosters, F / "nba_stats" / "json")["player"]
    yang = player.filter(pl.col("espn_athlete_id") == "5217746")
    assert yang.select("nba_player_id", "nba_player_name", "match_method", "match_confidence").rows() == [
        ("1642905", "Hansen Yang", "name_order", 1.0)
    ]
    assert player.select("espn_team_id", "espn_athlete_id").is_duplicated().sum() == 0
    # every other athlete in the two games still matches on the exact name
    others = player.filter(pl.col("espn_athlete_id") != "5217746")
    assert others.height > 40
    assert others["match_method"].unique().to_list() == ["exact_name"]


def _rename(df: pl.DataFrame, id_col: str, old: object, new_id: object, name_col: str, name: str) -> pl.DataFrame:
    hit = pl.col(id_col) == old
    return df.with_columns(
        pl.when(hit).then(pl.lit(new_id, dtype=df.schema[id_col])).otherwise(pl.col(id_col)).alias(id_col),
        pl.when(hit).then(pl.lit(name)).otherwise(pl.col(name_col)).alias(name_col),
    )


@pytest.mark.parametrize(
    ("espn_id", "stats_name", "expected"),
    [
        (1777, "Flip Murray", ("2436", "exact_name")),
        # stats.nba's spelling can change by season: the alias pairs by id, not by the stats name
        (1777, "Murray Flip Jr", ("2436", "exact_name")),
        # a namesake under another ESPN id takes no alias
        (1966, "Flip Murray", (None, "unmatched")),
    ],
)
def test_nba_name_alias_pairs_its_own_athlete(espn_id: int, stats_name: str, expected: tuple) -> None:
    """ESPN "Ronald Murray" (1777) is Stats' "Flip Murray" (2436): no name tier pairs them, the alias does."""
    schedule, rosters = _espn("nba")
    rosters = _rename(rosters, "athlete_id", 1966, espn_id, "athlete_display_name", "Ronald Murray")
    stats = read_stats_archive(F / "nba_stats" / "json", "nba", 2015)
    stats["players"] = _rename(stats["players"], "nba_player_id", "2544", "2436", "nba_player_name", stats_name)
    player = build_archive_crosswalks("nba", 2015, schedule, rosters, stats)["player"]
    row = player.filter(pl.col("espn_athlete_id") == str(espn_id))
    assert row.select("nba_player_id", "match_method").rows() == [expected]


def test_nba_name_alias_is_not_applied_to_the_wnba() -> None:
    """ESPN numbers WNBA athletes on their own: a WNBA player holding an NBA alias id still pairs by name."""
    schedule, rosters = _espn("wnba")
    rosters = _rename(rosters, "athlete_id", 125, 1777, "athlete_display_name", "Tamika Catchings")
    stats = read_stats_archive(F / "wnba_stats" / "json", "wnba", 2015)
    player = build_archive_crosswalks("wnba", 2015, schedule, rosters, stats)["player"]
    row = player.filter(pl.col("espn_athlete_id") == "1777")
    assert row.select("wnba_player_id", "match_method").rows() == [("100646", "exact_name")]


def test_name_order_tier_needs_one_open_candidate_with_two_tokens() -> None:
    """The order-free tier only takes a unique leftover pair, and never a one-word name."""
    left = pl.DataFrame(
        {
            "block": ["g1|22"] * 3,
            "espn_team_id": [22] * 3,
            "id": ["e1", "e2", "e3"],
            "name_key": ["yang hansen", "li wei", "nene"],
            "jersey": [None, None, None],
        },
        schema_overrides={"jersey": pl.Utf8},
    )
    right = pl.DataFrame(
        {
            "block": ["g1|22"] * 4,
            "id": ["s1", "s2", "s3", "s4"],
            "name_key": ["hansen yang", "wei li", "wei li", "nene"],
            "jersey": [None, None, None, None],
        },
        schema_overrides={"jersey": pl.Utf8},
    )
    got = vote_block_matches(left, right).sort("espn_athlete_id")
    # e2 has two "wei li" candidates, so it is left open; e3 matches exactly on its one token
    assert got.select("espn_athlete_id", "right_id", "match_method").rows() == [
        ("e1", "s1", "name_order"),
        ("e3", "s4", "exact_name"),
    ]


def test_reordered_name_outvotes_a_jaro_winkler_candidate() -> None:
    """One game pairs Yang by reordered name, another by Jaro-Winkler to someone else.

    Each candidate has one game and no exact match, so only the reordered-name count
    decides the vote; without it the two would tie and Yang would be left unmatched.
    """
    left = pl.DataFrame(
        {
            "block": ["g1|22", "g2|22"],
            "espn_team_id": [22, 22],
            "id": ["e1", "e1"],
            "name_key": ["yang hansen", "yang hansen"],
            "jersey": [None, None],
        },
        schema_overrides={"jersey": pl.Utf8},
    )
    right = pl.DataFrame(
        {
            "block": ["g1|22", "g2|22"],
            "id": ["s1", "s2"],
            "name_key": ["hansen yang", "yang hansan"],
            "jersey": [None, None],
        },
        schema_overrides={"jersey": pl.Utf8},
    )
    got = vote_block_matches(left, right)
    assert got.select("espn_athlete_id", "right_id", "match_method", "match_confidence").rows() == [
        ("e1", "s1", "name_order", 0.5)
    ]


# The real 2015 NBA All-Star game (ESPN 400606285, East 31 v West 32) and LeBron's roster
# row in it, copied from hoopR-nba-data schedules / game_rosters 2015. ESPN types this
# game "STD", so only the game graph can tell it apart from a franchise game.
_ALL_STAR_GAME = {
    "game_id": 400606285,
    "game_date": date(2015, 2, 15),
    "home_id": 31,
    "away_id": 32,
    "home_abbreviation": "EAST",
    "home_display_name": "Eastern Conf All-Stars",
    "home_short_display_name": "EAST",
    "home_location": "Eastern Conf",
    "home_name": "All-Stars",
    "away_abbreviation": "WEST",
    "away_display_name": "Western Conf All-Stars",
    "away_short_display_name": "WEST",
    "away_location": "Western Conf",
    "away_name": "All-Stars",
}
_ALL_STAR_ROSTER = {
    "game_id": "400606285",
    "team_id": 31,
    "team_abbreviation": "EAST",
    "athlete_id": 1966,
    "athlete_display_name": "LeBron James",
    "athlete_jersey": "23",
    "athlete_position": "F",
}


def test_exhibition_teams_leave_team_and_player_but_keep_their_games() -> None:
    schedule, rosters = _espn("nba")
    schedule = pl.concat([schedule, pl.DataFrame([_ALL_STAR_GAME], schema=schedule.schema)])
    rosters = pl.concat([rosters, pl.DataFrame([_ALL_STAR_ROSTER], schema=rosters.schema)])
    out = nba_crosswalks_from_archive(2015, schedule, rosters, F / "nba_stats" / "json")
    assert out["team"]["espn_team_id"].to_list() == [5, 9]
    assert set(out["player"]["espn_team_id"].to_list()) == {5, 9}
    assert "400606285" in out["schedule"]["espn_game_id"].to_list()


def test_all_star_tournament_games_pair_their_sides_on_shared_rosters() -> None:
    """2025 All-Star Sunday: two semifinals and the final share one date, so the (date, side)
    pairing ties for Team Kenny and Team Candace and left both semifinals espn_only."""
    schedule, rosters = _espn("nba", 2025)
    out = nba_crosswalks_from_archive(2025, schedule, rosters, F / "nba_stats" / "json")
    sched = out["schedule"].sort("espn_game_id")
    assert dict(zip(sched["espn_game_id"], sched["nba_game_id"])) == {
        "401752955": "0032400011",  # Team Chuck v Team Kenny, KENCHK
        "401752956": "0032400021",  # Team Shaq v Team Candace, CANSHQ
        "401752957": "0032400031",  # the final, SHQCHK
    }
    assert sched["match_method"].to_list() == ["both"] * 3


def test_rising_stars_matches_its_own_game_not_the_celebrity_game() -> None:
    """2018-02-16 has two Stats exhibitions (Rising Stars WLDUSA, Celebrity Game LKRCLP) and one
    ESPN game. The published 2018-20 crosswalks paired USA v World with the Celebrity Game."""
    schedule, rosters = _espn("nba", 2018)
    sched = nba_crosswalks_from_archive(2018, schedule, rosters, F / "nba_stats" / "json")["schedule"]
    rising = sched.filter(pl.col("espn_game_id") == "401018033")
    assert rising.select("nba_game_id", "match_method").rows() == [("0031700002", "both")]
    celebrity = sched.filter(pl.col("nba_game_id") == "0031700003")
    assert celebrity.select("espn_game_id", "match_method").rows() == [(None, "stats_only")]


def _roster_pairing(
    espn: dict[int, str], stats: dict[str, str], stats_day: date = date(2025, 2, 16)
) -> list[tuple[int, str]]:
    """Open ESPN sides on 2025-02-16 against open Stats sides on ``stats_day``; each roster is one letter a player."""
    day = date(2025, 2, 16)
    ids = list(espn)
    espn_games = pl.DataFrame(
        {"espn_game_id": ["1"], "game_date": [day], "home_espn_team_id": [ids[0]], "away_espn_team_id": [ids[-1]]},
        schema={
            "espn_game_id": pl.Utf8,
            "game_date": pl.Date,
            "home_espn_team_id": pl.Int32,
            "away_espn_team_id": pl.Int32,
        },
    )
    rosters = pl.DataFrame(
        [(1, team, f"Player {c}") for team, letters in espn.items() for c in letters],
        schema=["game_id", "team_id", "athlete_display_name"],
        orient="row",
    )
    players = [(f"g{team}", team, f"Player {c}") for team, letters in stats.items() for c in letters]
    frames = {
        "players": pl.DataFrame(players, schema=["nba_game_id", "nba_team_id", "nba_player_name"], orient="row"),
        "games": pl.DataFrame({"nba_game_id": [f"g{team}" for team in stats], "game_date": [stats_day] * len(stats)}),
    }
    empty = pl.DataFrame(schema={"espn_team_id": pl.Int32, "nba_team_id": pl.Utf8, "match_confidence": pl.Float64})
    return (
        _pair_exhibition_by_roster(empty, espn_games, rosters, frames, "nba")
        .select("espn_team_id", "nba_team_id")
        .sort("espn_team_id")
        .rows()
    )


def test_roster_pairing_needs_five_shared_names_and_a_unique_best() -> None:
    side = {900: "ABCDEFGHIJ"}
    assert _roster_pairing(side, {"s1": "ABCDE"}) == [(900, "s1")]
    assert _roster_pairing(side, {"s1": "ABCD"}) == []  # under the floor: a few names a celebrity side might share
    assert _roster_pairing(side, {"s1": "ABCDEF", "s2": "ABCDEF"}) == []  # a tie stays unpaired
    assert _roster_pairing(side, {"s1": "ABCDEF", "s2": "ABCDEFGHI"}) == [(900, "s2")]
    # the same names on another date are not the same game
    assert _roster_pairing(side, {"s1": "ABCDEFGHIJ"}, stats_day=date(2025, 2, 14)) == []
    # a chain of equal ties (900-s1, 900-s2, 901-s2, 901-s3) leaves every side in it unpaired
    chain = {900: "ABCDE", 901: "FGHIJ"}
    assert _roster_pairing(chain, {"s1": "ABCDE", "s2": "ABCDEFGHIJ", "s3": "FGHIJ"}) == []
    # a side that ties for its best match does not fall back to a weaker one
    two = {900: "ABCDEFGHIJKLMN", 901: "ABCDEFGHIXYZ"}
    assert _roster_pairing(two, {"s1": "ABCDEFGHI", "s2": "JKLMN"}) == []
    assert _roster_pairing(two, {"s1": "ABCDEFGHI", "s2": "JKLMN", "s3": "ABCDEFGHIXYZ"}) == [
        (900, "s1"),
        (901, "s3"),
    ]  # 901 pairs first; then 900 has no rival for s1


def test_roster_pairing_counts_shared_names_per_date_not_summed_across_dates() -> None:
    d1, d2 = date(2025, 2, 14), date(2025, 2, 16)
    espn_games = pl.DataFrame(
        {
            "espn_game_id": ["1", "2"],
            "game_date": [d1, d2],
            "home_espn_team_id": [900, 900],
            "away_espn_team_id": [901, 901],
        },
        schema={
            "espn_game_id": pl.Utf8,
            "game_date": pl.Date,
            "home_espn_team_id": pl.Int32,
            "away_espn_team_id": pl.Int32,
        },
    )
    # 3 shared names on one date and 2 on the other: 5 in all, but no date reaches the floor
    rosters = pl.DataFrame(
        [(1, 900, f"Player {c}") for c in "ABC"] + [(2, 900, f"Player {c}") for c in "DE"],
        schema=["game_id", "team_id", "athlete_display_name"],
        orient="row",
    )
    frames = {
        "players": pl.DataFrame(
            [("g1", "s1", f"Player {c}") for c in "ABC"] + [("g2", "s1", f"Player {c}") for c in "DE"],
            schema=["nba_game_id", "nba_team_id", "nba_player_name"],
            orient="row",
        ),
        "games": pl.DataFrame({"nba_game_id": ["g1", "g2"], "game_date": [d1, d2]}),
    }
    empty = pl.DataFrame(schema={"espn_team_id": pl.Int32, "nba_team_id": pl.Utf8, "match_confidence": pl.Float64})
    assert _pair_exhibition_by_roster(empty, espn_games, rosters, frames, "nba").height == 0


# Real-shaped Fox frames: the columns and the ids fox_nba_teams() / fox_nba_team_roster()
# returned on 2026-10-11 (Fox rosters are today's, so Curry is on Golden State, Cleveland's
# row is a player who was not on the 2015 Cavaliers).
_FOX_TEAMS = pl.DataFrame(
    {
        "fox_team_id": ["11", "21"],
        "fox_team_name": ["Cleveland Cavaliers", "Golden State Warriors"],
        "fox_section": ["2026-27 NBA PRESEASON STANDINGS"] * 2,
    }
)
_FOX_ROSTER_COLUMNS = ["team_id", "position_group", "player", "pos", "age", "ht", "wt", "school", "athlete_id"]
_FOX_ROSTERS = {
    "11": [("11", "GUARD", "James Harden", "PG", "37", "6'5\"", "220 lbs", "Arizona State", "1569")],
    "21": [("21", "GUARD", "Stephen Curry", "PG", "38", "6'2\"", "200 lbs", "Davidson", "1550")],
}


def _stub_fox(monkeypatch: pytest.MonkeyPatch, current: int, *, fail: bool = False) -> None:
    def roster(team_id: str, **_: object) -> pl.DataFrame:
        if fail:
            raise ConnectionError("fox down")
        return pl.DataFrame(_FOX_ROSTERS[str(team_id)], schema=_FOX_ROSTER_COLUMNS, orient="row")

    def segment(path: str, params: object = None, **_: object) -> dict:
        if fail:
            raise ConnectionError("fox down")
        return json.loads((F / f"fox_nba_scores_segment_{path.rsplit('/', 1)[-1]}.json").read_text())

    monkeypatch.setattr("sportsdataverse.nba.nba_schedule.most_recent_nba_season", lambda: current)
    monkeypatch.setattr("sportsdataverse.nba.nba_fox_ext.fox_nba_teams", lambda **_: _FOX_TEAMS)
    monkeypatch.setattr("sportsdataverse.nba.nba_fox_ext.fox_nba_team_roster", roster)
    monkeypatch.setattr("sportsdataverse._fox_layout.fox_get", segment)


def _fox_ids(out: dict) -> tuple[dict, dict]:
    team = dict(zip(out["team"]["espn_team_id"], out["team"]["fox_team_id"]))
    player = dict(zip(out["player"]["espn_athlete_id"], out["player"]["fox_athlete_id"]))
    return team, player


def test_fox_legs_fill_teams_and_current_season_players(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_fox(monkeypatch, current=2015)
    schedule, rosters = _espn("nba")
    out = nba_crosswalks_from_archive(2015, schedule, rosters, F / "nba_stats" / "json", fox=True)
    team, player = _fox_ids(out)
    assert team == {5: "11", 9: "21"}
    assert out["team"]["fox_team_name"].to_list() == ["Cleveland Cavaliers", "Golden State Warriors"]
    assert player["3975"] == "1550"  # Stephen Curry
    assert player["1966"] is None  # LeBron is not on today's Fox Cavaliers roster
    curry = out["player"].filter(pl.col("espn_athlete_id") == "3975")
    assert curry.select("fox_player", "fox_position_group").row(0) == ("Stephen Curry", "GUARD")
    assert curry["nba_player_id"].to_list() == ["201939"]  # the Stats match is untouched
    assert out["player"].width == PLAYER_COLUMNS
    assert out["player"].schema["fox_athlete_id"] == pl.Utf8


def test_fox_leg_fills_game_ids_for_a_past_season(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fox serves NBA scoreboards back to 1947; the 2015 Finals segments are real captures.
    _stub_fox(monkeypatch, current=2027)
    schedule, rosters = _espn("nba")
    out = nba_crosswalks_from_archive(2015, schedule, rosters, F / "nba_stats" / "json", fox_games=True)
    games = out["schedule"].select("espn_game_id", "fox_game_id", "fox_home_team_id", "fox_away_team_id").rows()
    assert sorted(games) == [("400796849", "102609", "21", "11"), ("400796850", "102824", "11", "21")]


def test_fox_players_stay_null_for_a_past_season(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_fox(monkeypatch, current=2027)
    schedule, rosters = _espn("nba")
    out = nba_crosswalks_from_archive(2015, schedule, rosters, F / "nba_stats" / "json", fox=True)
    team, player = _fox_ids(out)
    assert team == {5: "11", 9: "21"}
    assert set(player.values()) == {None}


def test_fox_off_by_default_and_failures_leave_columns_null(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    schedule, rosters = _espn("nba")
    _stub_fox(monkeypatch, current=2015)
    off = nba_crosswalks_from_archive(2015, schedule, rosters, F / "nba_stats" / "json")
    assert off["team"]["fox_team_id"].null_count() == 2

    _stub_fox(monkeypatch, current=2015, fail=True)
    out = nba_crosswalks_from_archive(2015, schedule, rosters, F / "nba_stats" / "json", fox=True)
    team, player = _fox_ids(out)
    assert team == {5: "11", 9: "21"}
    assert set(player.values()) == {None}
    assert "Fox rosters unavailable" in caplog.text
    assert out["schedule"]["fox_game_id"].null_count() == 2  # fox alone fetches no games
    out = nba_crosswalks_from_archive(2015, schedule, rosters, F / "nba_stats" / "json", fox_games=True)
    assert out["schedule"]["fox_game_id"].null_count() == 2
    assert "Fox games unavailable" in caplog.text

    def down(**_: object) -> pl.DataFrame:
        raise ConnectionError("fox down")

    monkeypatch.setattr("sportsdataverse.nba.nba_fox_ext.fox_nba_teams", down)
    out = nba_crosswalks_from_archive(2015, schedule, rosters, F / "nba_stats" / "json", fox=True)
    assert out["team"]["fox_team_id"].null_count() == 2
    assert "Fox teams unavailable" in caplog.text


def _stub_yahoo(monkeypatch: pytest.MonkeyPatch, *, teams_down: bool = False, ids_down: bool = False) -> None:
    def teams(**_: object) -> dict:
        if teams_down:
            raise ConnectionError("yahoo down")
        return json.loads((F / "yahoo_wnba_league_teams.json").read_text())

    def game_ids(**kw: object) -> dict:
        if ids_down:
            raise ConnectionError("yahoo down")
        assert kw["season"] == "2015"
        return json.loads((F / "yahoo_wnba_game_ids_20151014.json").read_text())

    monkeypatch.setattr("sportsdataverse.providers.yahoo.yahoo_shangrila.yahoo_league_teams", teams)
    monkeypatch.setattr("sportsdataverse.providers.yahoo.yahoo_shangrila.yahoo_league_game_ids_by_date", game_ids)


def test_wnba_yahoo_leg_fills_team_and_listed_game_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    _stub_yahoo(monkeypatch)
    schedule, rosters = _espn("wnba")
    out = wnba_crosswalks_from_archive(2015, schedule, rosters, F / "wnba_stats" / "json", yahoo=True)
    team = out["team"].select("espn_team_id", "yahoo_team_id", "yahoo_team_abbreviation", "yahoo_team_name")
    assert team.sort("espn_team_id").rows() == [
        (5, "wnba.t.13", "IND", "Indiana Fever"),
        (8, "wnba.t.11", "MIN", "Minnesota Lynx"),
    ]
    assert out["schedule"]["yahoo_game_id"].to_list() == ["wnba.g.20151014011"]
    assert out["team"].columns == wnba_crosswalk.TEAM_COLUMNS
    assert out["schedule"].columns == wnba_crosswalk.SCHEDULE_COLUMNS


def test_wnba_yahoo_leg_fails_soft(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    schedule, rosters = _espn("wnba")
    _stub_yahoo(monkeypatch, ids_down=True)  # id list down: unverified home-side id kept
    out = wnba_crosswalks_from_archive(2015, schedule, rosters, F / "wnba_stats" / "json", yahoo=True)
    assert out["schedule"]["yahoo_game_id"].to_list() == ["wnba.g.20151014011"]
    _stub_yahoo(monkeypatch, teams_down=True)
    out = wnba_crosswalks_from_archive(2015, schedule, rosters, F / "wnba_stats" / "json", yahoo=True)
    assert out["team"]["yahoo_team_id"].null_count() == 2
    assert out["schedule"]["yahoo_game_id"].null_count() == 1
    assert "Yahoo teams unavailable" in caplog.text


def test_repeated_box_scores_cannot_inflate_confidence() -> None:
    games = read_stats_archive(F / "nba_stats" / "json", "nba", 2015)["games"]
    espn = _espn_games(_espn("nba")[0])
    expected = _pair_teams(espn, games, "nba")
    assert expected.height == 2
    assert _pair_teams(espn, pl.concat([games, games]), "nba").equals(expected)
