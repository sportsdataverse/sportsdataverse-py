"""Parsers for the WTA site API (``wta_*``)."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._league_feeds import (
    BOOL,
    DATE,
    FLOAT,
    INT,
    STR,
    UTC,
    at,
    nodes,
    request_of,
    table,
    without,
)

__all__ = [
    "parse_wta_head_to_head",
    "parse_wta_live_matches",
    "parse_wta_match_score",
    "parse_wta_match_stats",
    "parse_wta_player",
    "parse_wta_player_matches",
    "parse_wta_player_ranking_history",
    "parse_wta_player_season",
    "parse_wta_players",
    "parse_wta_rankings",
    "parse_wta_tournament",
    "parse_wta_tournament_draw",
    "parse_wta_tournament_matches",
    "parse_wta_tournament_players",
    "parse_wta_tournaments",
]

# Ranking the API gives a player who has none.
_UNRANKED = 9999


def _person(prefix: str, path: str) -> dict[str, Any]:
    """Id, name and country of the player object at ``path``."""
    return {
        f"{prefix}_id": (f"{path}.id", INT),
        prefix: (f"{path}.fullName", STR),
        f"{prefix}_country": (f"{path}.countryCode", STR),
    }


def _named(path: str, names: dict[str, str]) -> Callable[[dict[str, Any]], Any]:
    """The value at ``path`` by its readable name; a code not in ``names`` is kept as it came."""

    def value(row: dict[str, Any]) -> Any:
        code = at(row, path)
        return names.get(str(code).strip(), code)

    return value


PLAYERS = {
    "player_id": ("id", INT),
    "player": ("fullName", STR),
    "first_name": ("firstName", STR),
    "last_name": ("lastName", STR),
    "country": ("countryCode", STR),
    "birth_date": ("dateOfBirth", DATE),
}

RANKINGS = {
    "rank": ("ranking", INT),
    **_person("player", "player"),
    "birth_date": ("player.dateOfBirth", DATE),
    "points": INT,
    "tournaments_played": ("tournamentsPlayed", INT),
    "movement": INT,
    "ranked_at": ("rankedAt", DATE),
}

RANKING_HISTORY = {
    "player_id": INT,
    "player": STR,
    "ranked_at": ("rankedAt", DATE),
    "singles_rank": (without("singlesRanking", _UNRANKED), INT),
    "doubles_rank": (without("doublesRanking", _UNRANKED), INT),
    "race_singles_rank": (without("champSinglesRanking", _UNRANKED), INT),
    "race_doubles_rank": (without("champDoublesRanking", _UNRANKED), INT),
    "year_end": ("yearEnd", BOOL),
}

SEASON = {
    "player_id": ("PlayerNbr", INT),
    "year": ("tourn_year", INT),
    "first_name": ("First_Name", STR),
    "last_name": ("Last_Name", STR),
    "country": ("Nationality", STR),
    "level": ("StatisticLevel", STR),
    "surface": ("Surface", STR),
    "matches": ("MatchCount", INT),
    "current_rank": (without("Current_Rank", _UNRANKED, 0), INT),
    "year_end_rank": (without("Year_End_Rank", _UNRANKED, 0), INT),
    "aces": ("Aces", INT),
    "double_faults": ("Double_Faults", INT),
    "first_serve_pct": ("first_serve_percent", FLOAT),
    "first_serve_points_won": ("First_Serves_Won", INT),
    "first_serve_points_played": ("First_Serves_Played", INT),
    "first_serve_points_won_pct": ("first_serve_won_percent", FLOAT),
    "second_serve_points_won": ("Second_Serves_Won", INT),
    "second_serve_points_played": ("Second_Serves_Played", INT),
    "second_serve_points_won_pct": ("second_serve_won_percent", FLOAT),
    "service_points_won_pct": ("service_points_won_percent", FLOAT),
    "service_games_played": ("Service_Games_Played", INT),
    "service_games_won_pct": ("service_games_won_percent", FLOAT),
    "break_points_faced": ("Break_Points_Faced", INT),
    "break_points_lost": ("Break_Points_Lost", INT),
    "break_points_saved_pct": ("breakpoint_saved_percent", FLOAT),
    "first_return_points_won": ("First_Return_Won", INT),
    "first_return_points_played": ("First_Serve_Return_Chances", INT),
    "first_return_points_won_pct": ("first_return_percent", FLOAT),
    "second_return_points_won": ("Second_Return_Won", INT),
    "second_return_points_played": ("Second_Return_Chances", INT),
    "second_return_points_won_pct": ("second_return_percent", FLOAT),
    "return_points_won_pct": ("return_points_won_percent", FLOAT),
    "return_games_played": ("Return_Games_Played", INT),
    "return_games_won_pct": ("return_games_won_percent", FLOAT),
    "break_point_chances": ("Break_Point_Chances", INT),
    "break_points_converted": ("Break_Points_Converted", INT),
    "break_points_converted_pct": ("breakpoint_converted_percent", FLOAT),
    "total_points_won_pct": ("total_points_won_percent", FLOAT),
}

_SINGLES_DOUBLES = {"S": "singles", "D": "doubles"}
_MAIN_QUALIFYING = {"M": "main", "Q": "qualifying"}


def _history(p1: str, p2: str, p3: str, p4: str) -> dict[str, Any]:
    """Columns of a match as the player-centred routes list it; the four paths are the players' objects."""
    return {
        "tournament_id": ("tourn_nbr", INT),
        "year": ("tourn_year", INT),
        "tournament": ("TournamentName", STR),
        "level": ("TournamentLevel", STR),
        "start_date": ("StartDate", DATE),
        "city": STR,
        "country": ("Country", STR),
        "surface": ("Surface", STR),
        "discipline": (_named("s_d_flag", _SINGLES_DOUBLES), STR),
        "draw": (_named("qpm_flag", _MAIN_QUALIFYING), STR),
        "round": ("round_name", STR),
        "round_number": ("tourn_round", INT),
        **_person("player", p1),
        **_person("partner", p3),
        **_person("opponent", p2),
        **_person("opponent_partner", p4),
        "player_rank": (without("rank_1", 0), INT),
        "opponent_rank": (without("rank_2", 0), INT),
        "player_seed": ("seed_1", INT),
        "opponent_seed": ("seed_2", INT),
        "player_entry": ("entry_type_1", STR),
        "opponent_entry": ("entry_type_2", STR),
        "won": (_player_won, BOOL),
        "outcome": (_named("reason_code", {"W": "completed", "B": "bye", "R": "retired", "D": "walkover"}), STR),
        "score": (lambda row: " ".join(str(row.get("scores") or "").split()), STR),
        "ranking_points": ("points_1", FLOAT),
        "prize_money": ("PrizeWon", FLOAT),
    }


def _player_won(row: dict[str, Any]) -> bool | None:
    winner = row.get("winner")
    return winner == 1 if winner in (1, 2) else None


PLAYER_MATCHES = _history("player", "opponent", "partner", "opponent_partner")
HEAD_TO_HEAD = _history("player1Info", "player2Info", "player3Info", "player4Info")


def _champion(path: str) -> Callable[[dict[str, Any]], Any]:
    """A value of the first winners entry; the API lists none before the final is played."""

    def value(row: dict[str, Any]) -> Any:
        first = nodes(row, "winners")[:1]
        return at(first[0], path) if first else None

    return value


def _doubles_champions(row: dict[str, Any]) -> str | None:
    first = nodes(row, "winners")[:1]
    team = nodes(first[0], "doubles") if first else []
    return " / ".join(str(at(n, "player.fullName")) for n in team if n.get("player")) or None


TOURNAMENTS = {
    "tournament_id": ("tournamentGroup.id", INT),
    "year": INT,
    "tournament": ("tournamentGroup.name", STR),
    "title": STR,
    "level": ("tournamentGroup.level", STR),
    "start_date": ("startDate", DATE),
    "end_date": ("endDate", DATE),
    "city": STR,
    "country": STR,
    "surface": STR,
    "indoor": (lambda row: {"I": True, "O": False}.get(str(row.get("inOutdoor"))), BOOL),
    "singles_draw_size": ("singlesDrawSize", INT),
    "doubles_draw_size": ("doublesDrawSize", INT),
    "prize_money": ("prizeMoney", INT),
    "prize_money_currency": ("prizeMoneyCurrency", STR),
    "status": STR,
    "singles_champion_id": (_champion("singles.player.id"), INT),
    "singles_champion": (_champion("singles.player.fullName"), STR),
    "doubles_champions": (_doubles_champions, STR),
}

# A match's Winner code: even is side A, odd is side B.
_WINNER = {"2": "a", "4": "a", "6": "a", "3": "b", "5": "b", "7": "b"}
_OUTCOME = {
    "2": "completed",
    "3": "completed",
    "4": "retired",
    "5": "retired",
    "6": "walkover",
    "7": "walkover",
}


def _coded(names: dict[str, str]) -> Callable[[dict[str, Any]], str | None]:
    return lambda row: names.get(str(row.get("Winner")).strip())


def _match_outcome(row: dict[str, Any]) -> str | None:
    """Finished Grand Slam matches can use standard winner codes even for unplayed or unfinished matches."""
    outcome = _OUTCOME.get(str(row.get("Winner")).strip())
    if outcome != "completed" or row.get("GrandSlam") is not True or row.get("MatchState") != "F":
        return outcome
    sets = row.get("NumSets")
    if sets == 0 and row.get("ScoreString") == row.get("ScoreSet1A") == row.get("ScoreSet1B") == "":
        return "walkover"
    # Require a recorded score and an unfinished last set. Missing score fields alone are inconclusive.
    if sets in (1, 2, 3) and row.get("ScoreString"):
        games = [str(row.get(f"ScoreSet{sets}{side}")) for side in ("A", "B")]
        if all(score in ("0", "1", "2", "3", "4", "5") for score in games):
            return "retired"
    return outcome


def _name_of(side: str) -> Callable[[dict[str, Any]], str]:
    return lambda row: f"{row.get(f'PlayerNameFirst{side}') or ''} {row.get(f'PlayerNameLast{side}') or ''}".strip()


def _side(side: str) -> dict[str, Any]:
    """Columns of one side of a match, ``A`` or ``B``."""
    s = side.lower()
    return {
        f"player_{s}_id": (f"PlayerID{side}", INT),
        f"player_{s}": (_name_of(side), STR),
        f"player_{s}_country": (f"PlayerCountry{side}", STR),
        f"partner_{s}_id": (f"PlayerID{side}2", INT),
        f"partner_{s}": (_name_of(f"{side}2"), STR),
        f"partner_{s}_country": (f"PlayerCountry{side}2", STR),
        f"seed_{s}": (f"Seed{side}", INT),
        f"entry_{s}": (f"EntryType{side}", STR),
    }


def _sets(count: int = 3) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for n in range(1, count + 1):
        out[f"set{n}_a"] = (f"ScoreSet{n}A", INT)
        out[f"set{n}_b"] = (f"ScoreSet{n}B", INT)
        out[f"set{n}_tiebreak"] = (f"ScoreTbSet{n}", INT)
    return out


MATCHES = {
    "tournament_id": ("EventID", INT),
    "year": ("EventYear", INT),
    "tournament": ("Tournament.tournamentGroup.name", STR),
    "level": ("Tournament.tournamentGroup.level", STR),
    "surface": ("Tournament.surface", STR),
    "match_id": ("MatchID", STR),
    "discipline": (_named("DrawMatchType", _SINGLES_DOUBLES), STR),
    "draw": (_named("DrawLevelType", _MAIN_QUALIFYING), STR),
    "round": ("RoundID", STR),
    "state": ("MatchState", STR),
    "start_time": ("MatchTimeStamp", UTC),
    "duration": ("MatchTimeTotal", STR),
    "court": ("Venue.name", STR),
    **_side("A"),
    **_side("B"),
    "winner": (_coded(_WINNER), STR),
    "outcome": (_match_outcome, STR),
    "score": ("ScoreString", STR),
    "sets_played": ("NumSets", INT),
    **_sets(),
    "point_a": ("PointA", STR),
    "point_b": ("PointB", STR),
    "serving": ("Serve", STR),
    "last_updated": ("LastUpdated", UTC),
}

MATCH_STATS = {
    "tournament_id": ("eventid", INT),
    "year": ("eventyear", INT),
    "match_id": ("matchid", STR),
    "set_number": ("setnum", INT),
    "side": STR,
    "aces": INT,
    "second_serve_aces": ("acesss", INT),
    "double_faults": ("dblflt", INT),
    "first_serve_points_won": ("ptswon1stserv", INT),
    "first_serve_points_played": ("ptsplayed1stserv", INT),
    "service_points_won": ("ptstotwonserv", INT),
    "service_points_played": ("totservplayed", INT),
    "service_games_played": ("servgamesplayed", INT),
    "break_points_converted": ("breakptsconv", INT),
    "break_point_chances": ("breakptsplayed", INT),
    "total_points_won": ("totptswon", INT),
}

ENTRANTS = {
    "tournament_id": INT,
    "year": INT,
    "event": STR,
    "player_id": INT,
    "player": STR,
    "player_country": STR,
    "partner_id": INT,
    "partner": STR,
    "partner_country": STR,
    "seed": INT,
    "entry": ("entryType", STR),
    "eliminated": BOOL,
    "champion": ("winner", BOOL),
    "runner_up": ("runnerUp", BOOL),
}

DRAW = {
    "tournament_id": INT,
    "year": INT,
    "event": STR,
    "event_name": STR,
    "position": ("Pos", INT),
    "player_id": INT,
    "player": STR,
    "player_country": STR,
    "player_code": STR,
    "partner_id": INT,
    "partner": STR,
    "partner_country": STR,
    "partner_code": STR,
    "seed": ("Seed", INT),
    "rank": ("Rank", INT),
    "entry": ("EntryType", STR),
    "bye": BOOL,
    "group": ("GroupName", STR),
}


def _pair(people: list[dict[str, Any]], first: str, last: str, country: str) -> dict[str, Any]:
    """``player`` and ``partner`` columns of an entry's one or two people; id 0 is a bye.

    A joint event lists the men's draws too, whose ids are the ATP's (``"D643"``): those go to ``_code``.
    """
    out: dict[str, Any] = {}
    for prefix, person in zip(("player", "partner"), people, strict=False):
        found = person.get("id") or None
        coded = isinstance(found, str) and not found.isdigit()
        out[f"{prefix}_id"] = None if coded else found
        out[f"{prefix}_code"] = found if coded else None
        out[prefix] = f"{person.get(first) or ''} {person.get(last) or ''}".strip()
        out[f"{prefix}_country"] = person.get(country)
    return out


def _draw_lines(raw: Any) -> Iterator[dict[str, Any]]:
    stamp = request_of(raw)
    parts = at(raw, "drawInfo")
    for part in parts if isinstance(parts, list) else []:
        try:
            info = json.loads(part) if isinstance(part, str) else part
        except ValueError:
            continue
        for event in nodes(info, "Draws.Events.Event"):
            head = {**stamp, "event": event.get("EventTypeCode"), "event_name": event.get("DrawTypeTitle")}
            for line in nodes(event, "Draw.DrawLine"):
                people = nodes(line, "Players.Player")
                bye = bool(people) and all(not p.get("id") and str(p.get("SurName")).lower() == "bye" for p in people)
                pair = {} if bye else _pair(people, "FirstName", "SurName", "Country")
                yield {**line, **head, "bye": bye, **pair}


def _stat_sides(raw: Any) -> Iterator[dict[str, Any]]:
    for row in nodes(raw):
        for side in ("a", "b"):
            own = {k[:-1]: v for k, v in row.items() if k.endswith(side)}
            yield {**own, **{k: row.get(k) for k in ("eventid", "eventyear", "matchid", "setnum")}, "side": side}


def parse_wta_rankings(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per ranked player, or doubles player, best first.

    Args:
        raw: What ``wta_rankings()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_rankings
            from sportsdataverse.tennis.wta_parsers import parse_wta_rankings

            df = parse_wta_rankings(wta_rankings(page=0, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), RANKINGS, return_as_pandas)


def parse_wta_players(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per player whose name matched.

    Args:
        raw: What ``wta_players()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_players
            from sportsdataverse.tennis.wta_parsers import parse_wta_players

            df = parse_wta_players(wta_players(name="swiatek", return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "content"), PLAYERS, return_as_pandas)


def parse_wta_player(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: the player's name, country and birth date.

    Args:
        raw: What ``wta_player()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_player
            from sportsdataverse.tennis.wta_parsers import parse_wta_player

            df = parse_wta_player(wta_player(player_id=324166, return_parsed=False))
            print(df.shape)
    """
    return table([raw] if at(raw, "id") else [], PLAYERS, return_as_pandas)


def parse_wta_player_matches(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match of the player, byes included.

    Args:
        raw: What ``wta_player_matches()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_player_matches
            from sportsdataverse.tennis.wta_parsers import parse_wta_player_matches

            df = parse_wta_player_matches(wta_player_matches(player_id=324166, year=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [{**row, "player": at(raw, "player")} for row in nodes(raw, "matches")]
    return table(rows, PLAYER_MATCHES, return_as_pandas)


def parse_wta_player_season(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: the player's serve and return totals of the season.

    Args:
        raw: What ``wta_player_season()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_player_season
            from sportsdataverse.tennis.wta_parsers import parse_wta_player_season

            df = parse_wta_player_season(wta_player_season(player_id=324166, year=2026, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "stats"), SEASON, return_as_pandas)


def parse_wta_player_ranking_history(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per ranking week, latest first.

    Args:
        raw: What ``wta_player_ranking_history()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_player_ranking_history
            from sportsdataverse.tennis.wta_parsers import parse_wta_player_ranking_history

            df = parse_wta_player_ranking_history(wta_player_ranking_history(player_id=324166, return_parsed=False))
            print(df.shape)
    """
    who = {"player_id": at(raw, "player.id"), "player": at(raw, "player.fullName")}
    return table([{**row, **who} for row in nodes(raw, "weeklyRankings")], RANKING_HISTORY, return_as_pandas)


def parse_wta_head_to_head(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match the two players have played against each other.

    Args:
        raw: What ``wta_head_to_head()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_head_to_head
            from sportsdataverse.tennis.wta_parsers import parse_wta_head_to_head

            df = parse_wta_head_to_head(wta_head_to_head(opponent_id=320760, player_id=324166, return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw, "matchEncounterResults"), HEAD_TO_HEAD, return_as_pandas)


def parse_wta_tournaments(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per tournament edition of the calendar.

    Args:
        raw: What ``wta_tournaments()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_tournaments
            from sportsdataverse.tennis.wta_parsers import parse_wta_tournaments

            raw = wta_tournaments(from_date="2026-06-01", to_date="2026-07-31", return_parsed=False)
            df = parse_wta_tournaments(raw)
            print(df.shape)
    """
    return table(nodes(raw, "content"), TOURNAMENTS, return_as_pandas)


def parse_wta_tournament(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: the tournament edition.

    Args:
        raw: What ``wta_tournament()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_tournament
            from sportsdataverse.tennis.wta_parsers import parse_wta_tournament

            df = parse_wta_tournament(wta_tournament(tournament_id=901, year=2026, return_parsed=False))
            print(df.shape)
    """
    return table([raw] if at(raw, "tournamentGroup.id") else [], TOURNAMENTS, return_as_pandas)


def parse_wta_tournament_matches(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match of the edition, singles, doubles and qualifying.

    Args:
        raw: What ``wta_tournament_matches()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_tournament_matches
            from sportsdataverse.tennis.wta_parsers import parse_wta_tournament_matches

            df = parse_wta_tournament_matches(wta_tournament_matches(tournament_id=901, year=2026, return_parsed=False))
            print(df.shape)
    """
    rows = [{**row, "Tournament": at(raw, "tournament")} for row in nodes(raw, "matches")]
    return table(rows, MATCHES, return_as_pandas)


def parse_wta_match_score(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row: the match.

    Args:
        raw: What ``wta_match_score()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_match_score
            from sportsdataverse.tennis.wta_parsers import parse_wta_match_score

            raw = wta_match_score(match_id="LS122", tournament_id=1020, year=2026, return_parsed=False)
            df = parse_wta_match_score(raw)
            print(df.shape)
    """
    return table(nodes(raw), MATCHES, return_as_pandas)


def parse_wta_live_matches(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per match in play or just finished.

    Args:
        raw: What ``wta_live_matches()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_live_matches
            from sportsdataverse.tennis.wta_parsers import parse_wta_live_matches

            df = parse_wta_live_matches(wta_live_matches(return_parsed=False))
            print(df.shape)
    """
    return table(nodes(raw), MATCHES, return_as_pandas)


def parse_wta_match_stats(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per set and side; set 0 is the whole match.

    Args:
        raw: What ``wta_match_stats()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_match_stats
            from sportsdataverse.tennis.wta_parsers import parse_wta_match_stats

            raw = wta_match_stats(match_id="LS122", tournament_id=1020, year=2026, return_parsed=False)
            df = parse_wta_match_stats(raw)
            print(df.shape)
    """
    return table(_stat_sides(raw), MATCH_STATS, return_as_pandas)


def parse_wta_tournament_players(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per entry (a player or a doubles team) of each event.

    Args:
        raw: What ``wta_tournament_players()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_tournament_players
            from sportsdataverse.tennis.wta_parsers import parse_wta_tournament_players

            raw = wta_tournament_players(tournament_id=1020, year=2026, return_parsed=False)
            df = parse_wta_tournament_players(raw)
            print(df.shape)
    """
    stamp = request_of(raw)
    rows = [
        {**entry, **stamp, "event": event.get("eventTypeCode"), **_entrants(entry)}
        for event in nodes(raw, "events")
        for entry in nodes(event, "eventPlayers")
    ]
    return table(rows, ENTRANTS, return_as_pandas)


def _entrants(entry: dict[str, Any]) -> dict[str, Any]:
    return _pair(nodes(entry, "players"), "firstName", "lastName", "countryCode")


def parse_wta_tournament_draw(raw: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """One row per line of each event's draw, byes included.

    Args:
        raw: What ``wta_tournament_draw()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.tennis import wta_tournament_draw
            from sportsdataverse.tennis.wta_parsers import parse_wta_tournament_draw

            df = parse_wta_tournament_draw(wta_tournament_draw(tournament_id=1020, year=2026, return_parsed=False))
            print(df.shape)
    """
    return table(_draw_lines(raw), DRAW, return_as_pandas)
