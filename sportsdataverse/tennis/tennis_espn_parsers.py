"""Tidy parsers for ESPN tennis payloads (``espn_tennis_*``).

ESPN files tennis differently from a team sport, and the generic parsers lose the matches:

* an *event* is a tournament in one season, with a text id: ``"189-2026"`` is tournament 189 (the US Open)
  in 2026. ``event_id`` is therefore a String here and ``tournament_id`` carries the integer;
* a *competition* is one match, so ``match_id`` is ESPN's competition id (the wrappers' ``cid`` argument);
* a doubles pair is one competitor whose id joins the two players' ids: ``"1627-2695"``. ``competitor_id``
  keeps that text (it is what the wrappers' ``team_id`` argument wants) and ``player_id`` / ``partner_id``
  carry the integers.

A tournament both tours play (a major, Indian Wells) is one event. The scoreboard and a tournament's season answer
all of its draws whichever of ``atp`` and ``wta`` is asked; filter on ``draw``. The Core v2 matches answer the asked
tour's draws plus mixed doubles, so a whole major takes both calls, with mixed repeated: dedupe on ``match_id``.

An undecided side of a future match is ``"TBD"`` with a negative placeholder id in the payload, and a bye is
``"Bye"`` with id 0; the name stays and the ids are null here. ESPN publishes no point-by-point, no serve
statistics and no odds for tennis.
"""

from __future__ import annotations

import re
import warnings
from collections.abc import Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids

#: Sets kept as columns: the most any match on either tour can have.
TENNIS_SETS = 5

#: ESPN's draws, by competition type slug.
TENNIS_DRAWS = ("mens-singles", "womens-singles", "mens-doubles", "womens-doubles", "mixed-doubles")

_SIDES = (1, 2)

TENNIS_SCOREBOARD_SCHEMA: dict[str, Any] = {
    "event_id": pl.String,
    "tournament_id": pl.Int64,
    "event_name": pl.String,
    "event_date": pl.String,
    "event_end_date": pl.String,
    "event_status": pl.String,
    "season": pl.Int64,
    "major": pl.Boolean,
    "match_id": pl.Int64,
    "match_date": pl.String,
    "time_valid": pl.Boolean,
    "draw": pl.String,
    "round_id": pl.Int64,
    "round": pl.String,
    "venue": pl.String,
    "court": pl.String,
    "match_status": pl.String,
    "completed": pl.Boolean,
    "was_suspended": pl.Boolean,
    "winner": pl.Int64,
    "score": pl.String,
    "broadcast": pl.String,
    **{
        f"player_{side}_{col}": dtype
        for side in _SIDES
        for col, dtype in {
            "id": pl.Int64,
            "name": pl.String,
            "country": pl.String,
            "partner_id": pl.Int64,
            "partner_name": pl.String,
            "partner_country": pl.String,
            "seed": pl.Int64,
            "sets_won": pl.Int64,
            **{f"set_{n}": pl.Int64 for n in range(1, TENNIS_SETS + 1)},
            **{f"set_{n}_tiebreak": pl.Int64 for n in range(1, TENNIS_SETS + 1)},
        }.items()
    },
}

TENNIS_MATCHES_SCHEMA: dict[str, Any] = {
    "event_id": pl.String,
    "tournament_id": pl.Int64,
    "match_id": pl.Int64,
    "match_date": pl.String,
    "time_valid": pl.Boolean,
    "draw": pl.String,
    "round_id": pl.Int64,
    "round": pl.String,
    "venue": pl.String,
    "court": pl.String,
    "winner": pl.Int64,
    "score": pl.String,
    **{
        f"player_{side}_{col}": dtype
        for side in _SIDES
        for col, dtype in {
            "id": pl.Int64,
            "partner_id": pl.Int64,
            "name": pl.String,
            "seed": pl.Int64,
        }.items()
    },
    "count": pl.Int64,
    "page_count": pl.Int64,
}

TENNIS_COMPETITORS_SCHEMA: dict[str, Any] = {
    "event_id": pl.String,
    "tournament_id": pl.Int64,
    "match_id": pl.Int64,
    "competitor_id": pl.String,
    "player_id": pl.Int64,
    "partner_id": pl.Int64,
    "order": pl.Int64,
    "name": pl.String,
    "seed": pl.Int64,
    "winner": pl.Boolean,
}

TENNIS_ROSTER_SCHEMA: dict[str, Any] = {
    "event_id": pl.String,
    "tournament_id": pl.Int64,
    "match_id": pl.Int64,
    "competitor_id": pl.String,
    "player_id": pl.Int64,
    "active": pl.Boolean,
}

TENNIS_EVENTLOG_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "event_id": pl.String,
    "tournament_id": pl.Int64,
    "match_id": pl.Int64,
    "competitor_id": pl.String,
    "player_id": pl.Int64,
    "partner_id": pl.Int64,
    "played": pl.Boolean,
    "count": pl.Int64,
    "page_count": pl.Int64,
}

TENNIS_RANKINGS_SCHEMA: dict[str, Any] = {
    "ranking_id": pl.Int64,
    "ranking_name": pl.String,
    "last_updated": pl.String,
    "rank": pl.Int64,
    "previous_rank": pl.Int64,
    "points": pl.Float64,
    "trend": pl.String,
    "player_id": pl.Int64,
    "player_name": pl.String,
    "player_short_name": pl.String,
    "country": pl.String,
    "age": pl.Int64,
    "birth_place": pl.String,
    "active": pl.Boolean,
}

TENNIS_WEEK_RANKING_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "week": pl.Int64,
    "ranking_id": pl.Int64,
    "ranking_name": pl.String,
    "last_updated": pl.String,
    "rank": pl.Int64,
    "previous_rank": pl.Int64,
    "points": pl.Float64,
    "trend": pl.String,
    "player_id": pl.Int64,
}


def _champion_columns(kind: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for draw in TENNIS_DRAWS:
        name = draw.replace("-", "_")
        doubles = draw.endswith("doubles")
        out[f"{name}_{kind}"] = pl.String
        out[f"{name}_{kind}_id"] = pl.Int64
        if doubles:
            out[f"{name}_{kind}_partner"] = pl.String
            out[f"{name}_{kind}_partner_id"] = pl.Int64
    return out


TENNIS_TOURSCHEDULE_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "event_id": pl.String,
    "tournament_id": pl.Int64,
    "event_name": pl.String,
    "start_date": pl.String,
    "end_date": pl.String,
    "location": pl.String,
    "major": pl.Boolean,
    "event_status": pl.String,
    **_champion_columns("champion"),
    **_champion_columns("defending_champion"),
}

TENNIS_TOURNAMENT_SEASON_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "event_id": pl.String,
    "tournament_id": pl.Int64,
    "tournament_name": pl.String,
    "major": pl.Boolean,
    "draw": pl.String,
    "champion_id": pl.Int64,
    "champion_partner_id": pl.Int64,
    "runner_up_id": pl.Int64,
    "runner_up_partner_id": pl.Int64,
}

TENNIS_EVENT_SCHEMA: dict[str, Any] = {
    "event_id": pl.String,
    "tournament_id": pl.Int64,
    "event_name": pl.String,
    "event_short_name": pl.String,
    "event_date": pl.String,
    "event_end_date": pl.String,
    "event_status": pl.String,
    "season": pl.Int64,
    "city": pl.String,
    "country": pl.String,
    "matches": pl.Int64,
}

_PAIR = re.compile(r"(\d+)(?:-(\d+))?")


# --- small readers: a malformed node reads as empty, never raises ---------------------------------------------


def _dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _dicts(value: Any) -> list[dict]:
    return [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []


def _int(value: Any) -> int | None:
    """An integer from a JSON number or a digit string (``"-"``, a TBD placeholder's ``"-3"``, None -> None)."""
    if isinstance(value, bool):
        return None
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, int):
        return value
    return int(value) if isinstance(value, str) and value.isdecimal() else None


def _number(value: Any) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _bool(value: Any) -> bool | None:
    return value if isinstance(value, bool) else None


def _text(value: Any) -> str | None:
    """A non-blank string, else None (ESPN writes an unassigned court and an unsold broadcast as ``""``)."""
    return value.strip() or None if isinstance(value, str) else None


def _pair(competitor_id: Any) -> tuple[int | None, int | None]:
    """``"1627-2695"`` -> (1627, 2695), ``"9250"`` -> (9250, None); TBD ``"-3"`` and bye ``"0"`` -> (None, None)."""
    m = _PAIR.fullmatch(str(competitor_id)) if isinstance(competitor_id, (str, int)) else None
    if m is None:
        return None, None
    # 0 is ESPN's id for "Bye": kept, every bye would join as one player.
    return int(m.group(1)) or None, int(m.group(2) or 0) or None


def _event_key(event_id: Any) -> dict[str, Any]:
    """``event_id`` with the ``tournament_id`` it starts with."""
    text = _text(event_id) if isinstance(event_id, str) else None
    return {"event_id": text, "tournament_id": _int(text.split("-")[0]) if text else None}


def _ref_part(node: Any, segment: str) -> str | None:
    """The path part after ``/<segment>/`` in a Core v2 ``{"$ref": url}`` link, kept whole (``"189-2026"``)."""
    ref = _dict(node).get("$ref")
    m = re.search(rf"/{segment}/([^/?]+)", ref) if isinstance(ref, str) else None
    return m.group(1) if m else None


def _ref_int(node: Any, segment: str) -> int | None:
    return _int(_ref_part(node, segment))


def _frame(rows: list[dict[str, Any]], schema: dict[str, Any], return_as_pandas: bool) -> Any:
    df = pl.DataFrame(rows, schema=schema, strict=False)
    return _pandas_ids(df) if return_as_pandas else df


def _page(envelope: dict, returned: int, what: str) -> dict[str, Any]:
    """The page envelope's ``count`` / ``page_count``, warning when later pages hold more."""
    pages, index = _int(envelope.get("pageCount")), _int(envelope.get("pageIndex"))
    if returned and pages is not None and index is not None and index < pages:
        warnings.warn(
            f"ESPN returned page {index} of {pages} ({returned} of {envelope.get('count', '?')} {what}); "
            "pass params={'page': n} to fetch the rest",
            UserWarning,
            stacklevel=3,
        )
    return {"count": _int(envelope.get("count")), "page_count": pages}


def _score_note(notes: Any) -> str | None:
    """ESPN's one-line result, winner first: ``"(1) Alexander Zverev (GER) bt (8) Ben Shelton (USA) 6-3 ..."``."""
    return next((text for n in _dicts(notes) if (text := _text(n.get("text")))), None)


def _winner(competitors: list[dict]) -> int | None:
    """1 or 2, the ``player_<n>`` side ESPN flags as the winner; None before a result."""
    return next((c["order"] for c in competitors if c.get("winner") is True and c.get("order") in _SIDES), None)


# --- scoreboard ------------------------------------------------------------------------------------------------


def _scoreboard_side(competitor: dict) -> dict[str, Any]:
    side = competitor["order"]
    player_id, partner_id = _pair(competitor.get("id"))
    # Singles carry ``athlete``; a doubles pair carries ``roster.athletes`` in the order of its joined id.
    people = _dicts(_dict(competitor.get("roster")).get("athletes")) or [_dict(competitor.get("athlete"))]
    first, second = people[0], people[1] if len(people) > 1 else {}
    lines = _dicts(competitor.get("linescores"))
    row: dict[str, Any] = {
        "id": player_id,
        "name": _text(first.get("displayName")),
        "country": _text(_dict(first.get("flag")).get("alt")),
        "partner_id": partner_id,
        "partner_name": _text(second.get("displayName")),
        "partner_country": _text(_dict(second.get("flag")).get("alt")),
        "seed": _int(_dict(competitor.get("curatedRank")).get("current")),
        "sets_won": sum(line.get("winner") is True for line in lines) if lines else None,
    }
    for n, line in enumerate(lines[:TENNIS_SETS], start=1):
        row[f"set_{n}"] = _int(line.get("value"))
        row[f"set_{n}_tiebreak"] = _int(line.get("tiebreak"))
    return {f"player_{side}_{k}": v for k, v in row.items()}


def _scoreboard_rows(payload: dict) -> Iterator[dict[str, Any]]:
    for event in _dicts(payload.get("events")):
        event_row = {
            **_event_key(event.get("id")),
            "event_name": _text(event.get("name")),
            "event_date": event.get("date"),
            "event_end_date": event.get("endDate"),
            "event_status": _dict(_dict(event.get("status")).get("type")).get("name"),
            "season": _int(_dict(event.get("season")).get("year")),
            "major": _bool(event.get("major")),
        }
        for grouping in _dicts(event.get("groupings")):
            for match in _dicts(grouping.get("competitions")):
                status = _dict(_dict(match.get("status")).get("type"))
                venue = _dict(match.get("venue"))
                round_ = _dict(match.get("round"))
                sides = [c for c in _dicts(match.get("competitors")) if c.get("order") in _SIDES]
                row = {
                    **event_row,
                    "match_id": _int(match.get("id")),
                    "match_date": match.get("date"),
                    "time_valid": _bool(match.get("timeValid")),
                    "draw": _dict(match.get("type")).get("slug") or _dict(grouping.get("grouping")).get("slug"),
                    "round_id": _int(round_.get("id")),
                    "round": _text(round_.get("displayName")),
                    "venue": _text(venue.get("fullName")),
                    "court": _text(venue.get("court")),
                    "match_status": status.get("name"),
                    "completed": _bool(status.get("completed")),
                    "was_suspended": _bool(match.get("wasSuspended")),
                    "winner": _winner(sides),
                    "score": _score_note(match.get("notes")),
                    "broadcast": _text(match.get("broadcast")),
                }
                for competitor in sides:
                    row.update(_scoreboard_side(competitor))
                yield row


def parse_tennis_scoreboard(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """ESPN tennis scoreboard: one row per match, set scores included.

    Args:
        payload: The raw Site v2 ``scoreboard`` JSON ``Dict`` (``espn_tennis_scoreboard``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_SCOREBOARD_SCHEMA` columns: the tournament (``event_id``,
        ``tournament_id``, ``event_name``, ``season``, ``major``), the match (``match_id``, ``draw``, ``round``,
        ``court``, ``match_status``, ``winner``, ``score``) and both sides as ``player_1_*`` and ``player_2_*``
        (ids, names, countries, seed, sets won, games and tiebreak points per set). A doubles side fills the
        ``partner`` columns too. ``winner`` is 1 or 2, the side that won. A tournament whose matches ESPN does
        not carry (most before 2010) has no rows; zero rows with the same columns for an empty or malformed
        payload.

    Note:
        Two faults in ESPN's archive pass through as sent. The 2022 Australian Open (``154-2022``) lists most
        matches twice under two ``match_id`` values; keep the higher id. And ESPN has reused a few old player ids:
        2010 rows with id 440 name Lizette Cabrera, who was 12.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_scoreboard, parse_tennis_scoreboard
            raw = espn_tennis_scoreboard(league="atp", dates="20260913", return_parsed=False)
            df = parse_tennis_scoreboard(raw)
            print(df.select("event_name", "round", "score"))

        Men's singles only::

            df.filter(pl.col("draw") == "mens-singles")

        See Also:
            * `sdvplot`_ -- tables and charts for SportsDataverse frames

        .. _sdvplot: https://sdvplot.sportsdataverse.org
    """
    return _frame(list(_scoreboard_rows(_dict(payload))), TENNIS_SCOREBOARD_SCHEMA, return_as_pandas)


# --- Core v2 matches -------------------------------------------------------------------------------------------


def _items(payload: Any) -> list[dict]:
    """A page's ``items``, or the payload itself when the endpoint answers one object."""
    body = _dict(payload)
    return _dicts(body["items"]) if "items" in body else [body] if body.get("id") is not None else []


def parse_tennis_matches(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Core v2 tennis competitions: one row per match of a tournament, or the one match asked for.

    The asked tour's draws in one request, qualifying included, plus mixed doubles where the tournament has it.
    There are no set columns, because Core v2 links each side's set scores instead of sending them: ``score`` has
    the result as text, and :func:`parse_tennis_scoreboard` has it as columns.

    Args:
        payload: The raw ``event_competitions`` page or ``event_competition`` JSON ``Dict``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_MATCHES_SCHEMA` columns; ``count`` and ``page_count`` are the page
        envelope's, null for a single match. Zero rows with the same columns for an empty or malformed payload.

    Warns:
        UserWarning: ESPN's answer is one page of several.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_game_competitions
            df = espn_tennis_game_competitions(event_id="189-2026", league="atp")
            print(df.select("draw", "round", "score"))
    """
    items = _items(payload)
    page = _page(_dict(payload), len(items), "matches")
    rows = []
    for match in items:
        round_ = _dict(match.get("round"))
        venue = _dict(match.get("venue"))
        sides = [c for c in _dicts(match.get("competitors")) if c.get("order") in _SIDES]
        row = {
            **_event_key(_ref_part(match, "events")),
            "match_id": _int(match.get("id")),
            "match_date": match.get("date"),
            "time_valid": _bool(match.get("timeValid")),
            "draw": _dict(match.get("type")).get("slug"),
            "round_id": _int(round_.get("roundType")),
            "round": _text(round_.get("description")),
            "venue": _text(venue.get("fullName")) or _text(_dict(venue.get("address")).get("summary")),
            "court": _text(_dict(match.get("court")).get("description")),
            "winner": _winner(sides),
            "score": _score_note(match.get("notes")),
            **page,
        }
        for c in sides:
            player_id, partner_id = _pair(c.get("id"))
            prefix = f"player_{c['order']}"
            row[f"{prefix}_id"] = player_id
            row[f"{prefix}_partner_id"] = partner_id
            row[f"{prefix}_name"] = _text(c.get("name"))
            row[f"{prefix}_seed"] = _int(c.get("tournamentSeed"))
        rows.append(row)
    return _frame(rows, TENNIS_MATCHES_SCHEMA, return_as_pandas)


def _match_key(node: Any) -> dict[str, Any]:
    return {**_event_key(_ref_part(node, "events")), "match_id": _ref_int(node, "competitions")}


def parse_tennis_competitors(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Core v2 tennis competitors: one row per side of a match.

    Args:
        payload: The raw ``event_competitors`` page or ``event_competitor`` JSON ``Dict``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_COMPETITORS_SCHEMA` columns. ``competitor_id`` is the text id the other
        competitor wrappers take as ``team_id`` (``"1627-2695"`` for a doubles pair); ``player_id`` and
        ``partner_id`` are its integers. Zero rows with the same columns for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_game_teams
            df = espn_tennis_game_teams(event_id="189-2026", cid=182677, league="atp")
            print(df.select("name", "seed", "winner"))
    """
    rows = []
    for c in _items(payload):
        player_id, partner_id = _pair(c.get("id"))
        rows.append(
            {
                **_match_key(c),
                "competitor_id": str(c["id"]),
                "player_id": player_id,
                "partner_id": partner_id,
                "order": _int(c.get("order")),
                "name": _text(c.get("name")),
                "seed": _int(c.get("tournamentSeed")),
                "winner": _bool(c.get("winner")),
            }
        )
    return _frame(rows, TENNIS_COMPETITORS_SCHEMA, return_as_pandas)


def parse_tennis_roster(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Core v2 roster of a doubles pair: one row per player.

    Args:
        payload: The raw ``event_competitor_roster`` JSON ``Dict``. ESPN answers it for doubles pairs only.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_ROSTER_SCHEMA` columns; zero rows with the same columns for an empty or
        malformed payload.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_game_team_roster
            df = espn_tennis_game_team_roster(event_id="189-2026", cid=182906, team_id="1627-2695", league="atp")
            print(df["player_id"].to_list())
    """
    body = _dict(payload)
    key = {**_match_key(body), "competitor_id": _ref_part(body, "competitors")}
    rows = [
        {**key, "player_id": _int(e.get("playerId")), "active": _bool(e.get("active"))}
        for e in _dicts(body.get("entries"))
    ]
    return _frame(rows, TENNIS_ROSTER_SCHEMA, return_as_pandas)


def parse_tennis_eventlog(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Core v2 player event log: one row per match a player was entered in, singles and doubles.

    Args:
        payload: The raw ``athlete_eventlog`` (current season) or ``season_athlete_eventlog`` JSON ``Dict``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_EVENTLOG_SCHEMA` columns. ``partner_id`` is set for a doubles match.
        ``count`` and ``page_count`` cover every page (ESPN sends 25 matches a page). Zero rows with the same
        columns for an empty or malformed payload.

    Warns:
        UserWarning: later pages hold more matches; ``params={"page": 2}`` fetches the next.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_season_player_eventlog
            df = espn_tennis_season_player_eventlog(season=2026, athlete_id=9250, league="atp")
            print(df["event_id"].n_unique())
    """
    body = _dict(payload)
    events = _dict(body.get("events"))
    items = _dicts(events.get("items"))
    page = _page(events, len(items), "matches")
    season = _ref_int(body, "seasons")
    rows = []
    for item in items:
        competitor_id = _ref_part(item.get("competitor"), "competitors")
        # A pair's id lists its two players in either order.
        player_id, partner_id = _pair(competitor_id)
        if partner_id is not None and partner_id == _ref_int(body, "athletes"):
            player_id, partner_id = partner_id, player_id
        rows.append(
            {
                "season": season,
                **_match_key(item.get("competition")),
                "competitor_id": competitor_id,
                "player_id": player_id,
                "partner_id": partner_id,
                "played": _bool(item.get("played")),
                **page,
            }
        )
    return _frame(rows, TENNIS_EVENTLOG_SCHEMA, return_as_pandas)


# --- rankings --------------------------------------------------------------------------------------------------


def _rank_row(rank: dict) -> dict[str, Any]:
    return {
        "rank": _int(rank.get("current")),
        "previous_rank": _int(rank.get("previous")),
        "points": _number(rank.get("points")),
        "trend": _text(rank.get("trend")),
    }


def parse_tennis_rankings(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """ESPN's current tour ranking: one row per player (the top 150 singles players).

    Args:
        payload: The raw Site v2 ``rankings`` JSON ``Dict`` (``espn_tennis_rankings``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_RANKINGS_SCHEMA` columns; zero rows with the same columns for an empty or
        malformed payload. A past week is :func:`parse_tennis_week_ranking`'s.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_rankings
            df = espn_tennis_rankings(league="wta")
            print(df.head(10).select("rank", "player_name", "points"))
    """
    rows = []
    for ranking in _dicts(_dict(payload).get("rankings")):
        for rank in _dicts(ranking.get("ranks")):
            athlete = _dict(rank.get("athlete"))
            rows.append(
                {
                    "ranking_id": _int(ranking.get("id")),
                    "ranking_name": _text(ranking.get("name")),
                    "last_updated": _text(ranking.get("update")),
                    **_rank_row(rank),
                    "player_id": _int(athlete.get("id")),
                    "player_name": _text(athlete.get("displayName")),
                    "player_short_name": _text(athlete.get("shortname")),
                    "country": _text(athlete.get("flagAltText")) or _text(athlete.get("citizenshipCountry")),
                    "age": _int(athlete.get("age")),
                    "birth_place": _text(_dict(athlete.get("birthPlace")).get("summary")),
                    "active": _bool(athlete.get("active")),
                }
            )
    return _frame(rows, TENNIS_RANKINGS_SCHEMA, return_as_pandas)


def parse_tennis_week_ranking(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Core v2 tour ranking of one season week: one row per player.

    Args:
        payload: The raw ``season_week_ranking`` JSON ``Dict``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_WEEK_RANKING_SCHEMA` columns. ESPN links the player instead of naming
        them, so join ``player_id`` to :func:`parse_tennis_rankings` for names. Zero rows with the same columns
        for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_season_week_ranking
            df = espn_tennis_season_week_ranking(season=2026, season_type=2, week=51, ranking_id=1, league="atp")
            print(df.head(10))
    """
    body = _dict(payload)
    head = {
        "season": _int(_dict(body.get("season")).get("year")),
        "week": _int(_dict(body.get("occurrence")).get("number")),
        "ranking_id": _int(body.get("id")),
        "ranking_name": _text(body.get("name")),
        "last_updated": _text(body.get("lastUpdated")),
    }
    rows = [
        {**head, **_rank_row(rank), "player_id": _ref_int(rank.get("athlete"), "athletes")}
        for rank in _dicts(body.get("ranks"))
    ]
    return _frame(rows, TENNIS_WEEK_RANKING_SCHEMA, return_as_pandas)


# --- tournaments -----------------------------------------------------------------------------------------------


def _draw_slug(kind: Any) -> str | None:
    """A competition type's slug. ``defendingChampions`` sends only its text: ``"Women's Singles"``."""
    node = _dict(kind)
    text = _text(node.get("text")) or ""
    return _text(node.get("slug")) or text.lower().replace("'", "").replace(" ", "-") or None


def _champions(entries: Any, kind: str) -> dict[str, Any]:
    """The five draws' champions. Older majors also list junior and senior draws, which have no columns."""
    out: dict[str, Any] = {}
    for entry in _dicts(entries):
        draw = _draw_slug(entry.get("competitionType"))
        if draw not in TENNIS_DRAWS:
            continue
        won = entry.get("competitors")
        # One athlete for a singles title; ``[{"athlete": ...}, {"athlete": ...}]`` for a doubles pair.
        people = [_dict(p.get("athlete")) for p in _dicts(won)] if isinstance(won, list) else [_dict(won)]
        name = f"{draw.replace('-', '_')}_{kind}"
        for suffix, person in zip(("", "_partner"), people if draw.endswith("doubles") else people[:1], strict=False):
            out[f"{name}{suffix}"] = _text(person.get("displayName"))
            out[f"{name}{suffix}_id"] = _int(person.get("id"))
    return out


def parse_tennis_tourschedule(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """ESPN tour calendar: one row per tournament of a season, with its champions.

    Args:
        payload: The raw Site v2 ``tourschedule`` JSON ``Dict`` (``espn_tennis_tourschedule``). ESPN names every
            season it knows and fills the tournaments of one: the ``season`` asked for, else the latest.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_TOURSCHEDULE_SCHEMA` columns. Per draw, ``<draw>_champion`` and
        ``<draw>_defending_champion`` name the winner and their ``_id`` columns identify them; doubles draws add
        ``_partner`` and ``_partner_id``. A draw the tournament does not hold, or has not finished, is null. So
        are the other tour's champions (its defending champions are filled). The junior and senior draws older
        majors list are left out.
        Zero rows with the same columns for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_tourschedule
            df = espn_tennis_tourschedule(league="atp", season=2025)
            print(df.select("event_name", "start_date", "mens_singles_champion"))

        The majors::

            df.filter(pl.col("major") == True)
    """
    rows = []
    for season in _dicts(_dict(payload).get("seasons")):
        for event in _dicts(season.get("events")):
            locations = event.get("locations")
            places = [p for p in locations if isinstance(p, str)] if isinstance(locations, list) else []
            rows.append(
                {
                    "season": _int(season.get("year")),
                    **_event_key(event.get("id")),
                    "event_name": _text(event.get("label")),
                    "start_date": event.get("startDate"),
                    "end_date": event.get("endDate"),
                    # ESPN writes "Brisbane,  Australia"
                    "location": _text(" / ".join(re.sub(r"\s+", " ", p) for p in places)),
                    "major": _bool(event.get("isMajor")),
                    "event_status": _dict(_dict(event.get("fullStatus")).get("type")).get("name"),
                    **_champions(event.get("winners"), "champion"),
                    **_champions(event.get("defendingChampions"), "defending_champion"),
                }
            )
    return _frame(rows, TENNIS_TOURSCHEDULE_SCHEMA, return_as_pandas)


def parse_tennis_tournament_season(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Core v2 tournament season: one row per finished draw, with the finalists' ids.

    Args:
        payload: The raw ``tournament_season`` JSON ``Dict``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_TOURNAMENT_SEASON_SCHEMA` columns (partner ids for doubles draws only).
        Its ``event_id`` opens the tournament's matches in the ``espn_tennis_game*`` wrappers. Zero rows with the same
        columns before the first final, and for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_tournament_season
            df = espn_tennis_tournament_season(tournament_id=189, season=2026, league="atp")
            print(df.select("draw", "champion_id", "runner_up_id"))
    """
    body = _dict(payload)
    head = {
        "season": _ref_int(body.get("season"), "seasons"),
        **_event_key(_ref_part(body.get("event"), "events")),
        "tournament_id": _int(body.get("id")),
        "tournament_name": _text(body.get("displayName")),
        "major": _bool(body.get("major")),
    }
    rows = [
        {
            **head,
            # "Mens Singles" -> the scoreboard's "mens-singles"
            "draw": (_text(w.get("matchType")) or "").lower().replace(" ", "-") or None,
            "champion_id": _ref_int(w.get("winnerOne"), "athletes"),
            "champion_partner_id": _ref_int(w.get("winnerTwo"), "athletes"),
            "runner_up_id": _ref_int(w.get("runnerUpOne"), "athletes"),
            "runner_up_partner_id": _ref_int(w.get("runnerUpTwo"), "athletes"),
        }
        for w in _dicts(body.get("winners"))
    ]
    return _frame(rows, TENNIS_TOURNAMENT_SEASON_SCHEMA, return_as_pandas)


def parse_tennis_event(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Core v2 tennis event: one row, the tournament in one season.

    Args:
        payload: The raw ``event`` JSON ``Dict``. It also carries every match, which
            :func:`parse_tennis_matches` reads: pass it ``{"items": payload["competitions"]}``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`TENNIS_EVENT_SCHEMA` columns (``matches`` counts the matches in the payload);
        zero rows with the same columns for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.tennis import espn_tennis_game
            df = espn_tennis_game(event_id="189-2026", league="atp")
            print(df)
    """
    body = _dict(payload)
    if body.get("id") is None:
        return _frame([], TENNIS_EVENT_SCHEMA, return_as_pandas)
    location = _dict(body.get("location"))
    row = {
        **_event_key(body.get("id")),
        "event_name": _text(body.get("name")),
        "event_short_name": _text(body.get("shortName")),
        "event_date": body.get("date"),
        "event_end_date": body.get("endDate"),
        "event_status": _dict(_dict(body.get("status")).get("type")).get("name"),
        "season": _ref_int(body.get("season"), "seasons"),
        "city": _text(location.get("city")),
        "country": _text(location.get("country")),
        "matches": len(_dicts(body.get("competitions"))),
    }
    return _frame([row], TENNIS_EVENT_SCHEMA, return_as_pandas)
