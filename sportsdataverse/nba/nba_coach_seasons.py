"""NBA / WNBA coach seasons and careers (BB-D8): ``nba.coach_seasons`` / ``nba.coach_careers``.

One row per head coach and team-season, with the W-L, points, ratings and four factors of the
games he coached; careers sum them. The crediting rule is in
:mod:`sportsdataverse._common.coach_seasons`. ``league_id="10"`` reads the WNBA releases;
:mod:`sportsdataverse.wnba.wnba_coach_seasons` binds it.

**Who coached.** ``nba_stats_coaches`` / ``wnba_stats_coaches`` (stats.nba.com's
``commonteamroster`` staff) name the head coaches, and their ``coach_id`` is the id here. A
release file is the staff as it stood when the season was last captured, which is after the
season, so it already shows the next season's hires: the file stamped 2021 (the 2020-21 season)
lists Ime Udoka at Boston, hired in June 2021. Against Basketball-Reference's per-coach game
counts for 2016-2026, crediting each file's coach with its own season gets 60-97% of games right,
season by season. So each team-season takes two candidates: the head coach of the file before it
(the staff after the previous season, i.e. this season's opener) and of its own file (the staff
after this season: the closer, or next season's hire).

* The same coach in both: he coached the whole season.
* Different coaches: ESPN's per-coach regular-season records (the core API's
  ``seasons/{season}/coaches/{id}``) give the games and wins of the candidates it lists, and the
  stints are placed as runs of the team's games in date order whose wins match, the opener's at
  the start and the closer's at the end. When ESPN counts only the closer, the opener fills the
  games before him. When it counts only the opener, the games after him go to the closer if he was
  promoted during the season: his title is "Interim Head Coach", or the file before lists him in
  another role on the same staff. A closer from outside gets nothing without a count of his own,
  because he is too often next season's hire (John Beilein would have had Larry Drew's 76 games
  of 2018-19). A team-season ESPN counts neither candidate for stays uncredited: the change could
  have come in the season or after it.
* ESPN's counts are checked against the games played: an opener with every game leaves none to a
  closer, a coach who opened and closed and is one game short has the season, and a promoted
  closer whose count and the opener's miss the team's games gets the games after the opener.

ESPN's coach records are used only for a coach stats.nba.com names for that team and season:
ESPN also lists, under a team, coaches who were its assistants then (Darko Rajakovic under the
2019 Thunder). ``espn=False`` skips ESPN and credits only the one-coach seasons.

**Results depend on when ESPN is read.** It takes a replaced coach off its lists, for past seasons
too, so a coach credited in one read can be missing from the next (Brian Keefe, 2023-24
Washington). :func:`espn_coach_records` finds most of them through the teams' own lists and the
season before.

Against Basketball-Reference, with ESPN as read on 2026-12-25: 2016-2026 credits 92% of the NBA
regular-season games (23,735 of 25,926 scored) and 98.6% of those to the right coach; per
coach-season, 308 of 317 have BBRef's games and W-L exactly and 4 more are a game apart. Of the
330 games that differ, 328 are Dave / David Joerger, the same man. The WNBA's staff files are
sparse (none for 2019, five head coaches for 2024): 2016-2025 credits 83% of games (3,398 of
4,108), all but two to the right coach.

Playoff and play-in games go to the coach of the team's last regular-season game.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse._common import SeasonListLoader as _SeasonListLoader
from sportsdataverse._codegen_runtime import _get
from sportsdataverse._common.coach_seasons import (
    COACH_GAMES_SCHEMA,
    COACH_SEASONS_SCHEMA,
    STINTS_SCHEMA,
    TEAM_GAMES_SCHEMA,
    coach_careers,
    coach_of_record,
    coach_seasons,
)
from sportsdataverse.errors import NoDataError
from sportsdataverse.nba.nba_team_season_rates import (
    _check_args,
    _league_loaders,
    _played_games,
    nba_possession_rate_rows,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nba_coach_careers", "nba_coach_seasons"]

logger = logging.getLogger(__name__)

_ESPN_LEAGUE = {"00": "nba", "10": "wnba"}
_MINUTES = {"00": 48, "10": 40}
#: The first ``*_stats_coaches`` loader season (the loaders raise below it).
_STAFF_FLOOR = {"00": 1996, "10": 1997}
_REGULAR = "regular-season"

#: ESPN coach records: one row per (season, ESPN team, coach) with the regular-season W-L.
ESPN_RECORDS_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "espn_team_id": pl.Int64(),
    "coach": pl.Utf8(),
    "wins": pl.Int64(),
    "losses": pl.Int64(),
}

#: The staff rows a stats.nba.com release names, one head coach per (file season, team).
_HEAD_COACHES_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "team_id": pl.Int64(),
    "coach_id": pl.Int64(),
    "coach": pl.Utf8(),
}


def _name_key(col: str) -> pl.Expr:
    """A name compared letters-only, case-folded and without its suffix.

    ``J.B. Bickerstaff`` = ``JB Bickerstaff``, ``Wes Unseld Jr.`` = ``Wes Unseld``.
    """
    bare = pl.col(col).str.to_lowercase().str.replace(r"[\s,]+(jr|sr|ii|iii|iv)\.?\s*$", "")
    return bare.str.replace_all(r"[^a-z]", "")


def nba_team_games(schedule: pl.DataFrame, *, season_type: str = _REGULAR) -> pl.DataFrame:
    """Two rows per completed game of ``season_type``, with its date and the team abbreviation.

    Args:
        schedule: ``load_nba_stats_schedules`` / ``load_wnba_stats_schedules`` rows.
        season_type: The schedule ``season_type`` to keep.

    Returns:
        Completed games in :data:`~sportsdataverse._common.coach_seasons.TEAM_GAMES_SCHEMA`.
    """
    if schedule.height == 0:
        return pl.DataFrame(schema=TEAM_GAMES_SCHEMA)
    done = _played_games(schedule, season_type)
    day = pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date("%Y-%m-%d")
    return pl.concat(
        [
            done.select(
                "season",
                pl.col("game_id").cast(pl.Utf8),
                day.alias("game_date"),
                pl.col(f"{us}_team_id").alias("team_id"),
                pl.col(f"{us}_team_abbreviation").alias("team"),
                pl.col(f"{them}_team_id").alias("opp_team_id"),
                pl.col(f"{us}_pts").alias("pts"),
                pl.col(f"{them}_pts").alias("opp_pts"),
            ).cast(TEAM_GAMES_SCHEMA)
            for us, them in (("home", "away"), ("away", "home"))
        ]
    )


#: ``coach_type`` values of the coach in charge, the first wanted first. An interim's title replaces
#: "Head Coach" while the team has no permanent one (James Borrego, 2025-26 New Orleans).
_HEAD_COACH_TYPES = ("Head Coach", "Interim Head Coach")


def head_coaches(staff: pl.DataFrame) -> pl.DataFrame:
    """The head coach of each (file season, team) of a ``*_stats_coaches`` release.

    Args:
        staff: ``load_nba_stats_coaches`` / ``load_wnba_stats_coaches`` rows.

    Returns:
        One row per (season, team_id) with ``coach_id`` and ``coach``: the head coach, or the
        interim head coach where the file names no other; the first by ``sort_sequence`` when a
        file lists two.
    """
    if staff.height == 0:
        return pl.DataFrame(schema=_HEAD_COACHES_SCHEMA)
    return (
        staff.filter(pl.col("coach_type").is_in(_HEAD_COACH_TYPES))
        .sort(
            "season",
            "team_id",
            pl.col("coach_type") != _HEAD_COACH_TYPES[0],
            "sort_sequence",
            "coach_id",
            nulls_last=True,
        )
        .unique(["season", "team_id"], keep="first", maintain_order=True)
        .select("season", "team_id", "coach_id", pl.col("coach_name").alias("coach"))
        .cast(_HEAD_COACHES_SCHEMA)
    )


def _promoted(staff: pl.DataFrame) -> pl.DataFrame:
    """``(season, team_id, _name)`` of the head coaches who took over from inside the team's staff.

    An interim head coach, or a head coach the team's file of the season before lists in another
    role. A hire from outside (John Beilein, 2018-19 Cleveland) is neither.
    """
    who = staff.select(
        pl.col("season").cast(pl.Int64),
        pl.col("team_id").cast(pl.Int64),
        "coach_type",
        _name_key("coach_name").alias("_name"),
    )
    key = ["season", "team_id", "_name"]
    in_charge = pl.col("coach_type").is_in(_HEAD_COACH_TYPES)
    before = who.filter(~in_charge).select(pl.col("season") + 1, "team_id", "_name")
    interim = who.filter(pl.col("coach_type") == _HEAD_COACH_TYPES[1]).select(key)
    return pl.concat([interim, who.filter(in_charge).select(key).join(before, on=key, how="semi")]).unique()


def _settle_counts(cands: pl.DataFrame, staff: pl.DataFrame, team_games: pl.DataFrame) -> pl.DataFrame:
    """ESPN's counts checked against the games the team played.

    Args:
        cands: One row per candidate: season, team_id, coach_id, coach, games, wins, position and
            his ``_names``; ``games`` and ``wins`` null without an ESPN count.
        staff: The staff rows the candidates come from.
        team_games: Completed games (:func:`nba_team_games`).

    Returns:
        ``cands`` with three things settled. An opener ESPN credits with every game is the only
        coach. A coach who opened and closed and is one game short in ESPN has the season. A
        closer promoted from inside the staff takes the games after a counted opener, when ESPN
        doesn't count him or the two counts miss the team's games (ESPN had Mike Woodson at 0-2
        when he had coached eight games of 2026-27 Sacramento).
    """
    key = ["season", "team_id"]
    played = team_games.group_by(key).agg(pl.len().cast(pl.Int64).alias("_played"))
    inside = _promoted(staff).with_columns(pl.lit(True).alias("_inside"))
    named = cands.select(*key, "coach_id", pl.col("_names").alias("_name")).explode("_name")
    inside = named.join(inside, on=[*key, "_name"], how="inner").select(*key, "coach_id", "_inside").unique()
    opener = cands.filter((pl.col("position") == "first") & pl.col("games").is_not_null())
    out = (
        cands.join(played, on=key, how="left", validate="m:1")
        .join(inside, on=[*key, "coach_id"], how="left", validate="1:1")
        .join(opener.select(*key, pl.col("games").alias("_opened")), on=key, how="left", validate="m:1")
        .with_columns(pl.col("_inside").fill_null(False))
    )
    last = pl.col("position") == "last"
    alone = (last & (pl.col("_opened") >= pl.col("_played"))).fill_null(False)
    fills = last & pl.col("_inside") & pl.col("_opened").is_not_null()
    misses = (pl.col("_opened") + pl.col("games") != pl.col("_played")).fill_null(True)
    short = (pl.col("position") == "any") & (pl.col("games") == pl.col("_played") - 1).fill_null(False)
    uncount = short | (fills & misses)
    return (
        out.with_columns(
            pl.when(uncount).then(None).otherwise(pl.col("games")).alias("games"),
            pl.when(uncount).then(None).otherwise(pl.col("wins")).alias("wins"),
        )
        # a closer from outside with no count never fills a gap: the staff after the season is often
        # next season's hire (John Beilein for Larry Drew's 76 games, 2018-19 Cleveland)
        .filter(~alone & (~last | fills | pl.col("games").is_not_null()))
        .select(cands.columns)
    )


def nba_coach_stints(
    staff: pl.DataFrame, espn: pl.DataFrame, crosswalk: pl.DataFrame, team_games: pl.DataFrame
) -> pl.DataFrame:
    """Each team-season's candidate head coaches, with ESPN's counts where ESPN lists one of them.

    Args:
        staff: ``load_nba_stats_coaches`` / ``load_wnba_stats_coaches`` rows, covering the season
            before each wanted season too.
        espn: ESPN coach records in :data:`ESPN_RECORDS_SCHEMA` (may be empty).
        crosswalk: ``(season, espn_team_id, team_id)`` rows mapping ESPN teams to stats.nba.com.
        team_games: The regular season's completed games (:func:`nba_team_games`).

    Returns:
        Stints in :data:`~sportsdataverse._common.coach_seasons.STINTS_SCHEMA`. The opener (the
        head coach of the file before; ``position="first"``) without counts; the closer (of the
        season's own file; ``position="last"``) with ESPN's count for him, or without one when he
        was promoted from the staff and ESPN counts the opener; one coach who is both,
        ``position="any"``. A candidate ESPN lists gets his games and wins, unless they don't fit
        the games played (:func:`_settle_counts`). ESPN records that name no candidate are
        dropped, and counted in a log line.
    """
    heads = head_coaches(staff)
    cands = pl.concat(
        [
            heads.with_columns(pl.col("season") + 1, pl.lit("first").alias("position")),
            heads.with_columns(pl.lit("last").alias("position")),
        ]
    ).with_columns(_name_key("coach").alias("_name"))
    xw = crosswalk.select(
        pl.col("season").cast(pl.Int64), pl.col("espn_team_id").cast(pl.Int64), pl.col("team_id").cast(pl.Int64)
    )
    # Duplicate copies of the same mapping are harmless. Conflicting team IDs
    # must fail m:1 validation instead of assigning counts to an arbitrary team.
    rec = (
        espn.select(list(ESPN_RECORDS_SCHEMA))
        .cast(ESPN_RECORDS_SCHEMA)
        .join(xw.unique(), on=["season", "espn_team_id"], how="inner", validate="m:1")
        .with_columns(_name_key("coach").alias("_name"))
    )
    # one candidate per person: the same coach id (a file can respell him) or the same name (a file
    # can re-id him); "any" when he opened and closed
    person = pl.col("_name").min().over("season", "team_id", "coach_id")
    named = (
        cands.with_columns(person.alias("_person"))
        .group_by("season", "team_id", "_person")
        .agg(
            pl.col("coach_id").last(),
            pl.col("coach").last(),
            pl.col("_name").unique().alias("_names"),
            pl.when(pl.col("position").n_unique() > 1)
            .then(pl.lit("any"))
            .otherwise(pl.col("position").first())
            .alias("position"),
        )
        .drop("_person")
    )
    spellings = named.select("season", "team_id", "coach_id", pl.col("_names").alias("_name")).explode("_name")
    unmatched = rec.join(spellings, on=["season", "team_id", "_name"], how="anti").height
    if unmatched:
        logger.info("nba_coach_stints: %d ESPN coach records name no stats.nba.com candidate (dropped)", unmatched)
    # ESPN's count, only for a coach stats.nba.com names for that team-season, at his position there;
    # ESPN can hold a man under two ids (Quin Snyder, 2019-20 Utah): the fuller record is his
    counts = (
        spellings.join(
            rec.select("season", "team_id", "_name", "wins", (pl.col("wins") + pl.col("losses")).alias("games")),
            on=["season", "team_id", "_name"],
        )
        .sort("games", "wins", descending=True, nulls_last=True)
        .unique(["season", "team_id", "coach_id"], keep="first", maintain_order=True)
        .drop("_name")
    )
    cands = named.join(counts, on=["season", "team_id", "coach_id"], how="left", validate="1:1")
    out = _settle_counts(cands, staff, team_games) if cands.height else cands
    return out.select(list(STINTS_SCHEMA)).cast(STINTS_SCHEMA).sort("season", "team_id", "position")


def _get_or_none(url: str) -> dict | None:
    """``_get`` with a 404 as ``None``: an absent coach or record ref is skipped, a failed fetch still raises."""
    try:
        payload = _get(url)
        if not isinstance(payload, dict):
            raise TypeError("Expected an ESPN coach, list or record object")
        return payload
    except NoDataError:
        return None


def _ref_ids(listing: dict | None, kind: str) -> list[str]:
    """The ids an ESPN list links to (``.../<kind>/<id>?lang=en``); none for an absent list."""
    refs = [item.get("$ref") or "" for item in (listing or {}).get("items") or []]
    return [ref.split(f"/{kind}/")[1].split("?")[0] for ref in refs if f"/{kind}/" in ref]


def _espn_coach_ids(base: str, season: int) -> list[str]:
    """The ESPN coach ids ``season`` lists, league-wide or under one of its teams, each once."""
    ids = _ref_ids(_get_or_none(f"{base}/seasons/{season}/coaches?limit=1000"), "coaches")
    for team in _ref_ids(_get_or_none(f"{base}/seasons/{season}/teams?limit=100"), "teams"):
        ids += _ref_ids(_get_or_none(f"{base}/seasons/{season}/teams/{team}/coaches"), "coaches")
    return list(dict.fromkeys(ids))


def espn_coach_records(season: int, *, league_id: str = "00") -> pl.DataFrame:
    """ESPN's regular-season record of each coach it has one for in ``season`` (core API).

    ESPN drops a coach from a season's list once he is replaced, for past seasons too, but still
    answers for his record there. So the coaches asked for are those of the season's list, of each
    of its teams' own lists, and of the season before. A coach in none of them isn't found, and
    the lists change, so two reads of one season can differ.

    Two lists and one request per team for each of the two seasons, then one per coach and one per
    record: about 150 requests for an NBA season, 60 for a WNBA one.

    Args:
        season: The season, named by the year it ends (the WNBA's calendar year).
        league_id: ``"00"`` NBA or ``"10"`` WNBA.

    Returns:
        Rows in :data:`ESPN_RECORDS_SCHEMA`; empty when ESPN has no coach list for the season. A
        coach, record or team list that answers 404 is skipped; any other failed fetch
        raises.
    """
    base = f"https://sports.core.api.espn.com/v2/sports/basketball/leagues/{_ESPN_LEAGUE[league_id]}"
    ids = _espn_coach_ids(base, season)
    if not ids:
        return pl.DataFrame(schema=ESPN_RECORDS_SCHEMA)
    rows = []
    for coach_id in dict.fromkeys(ids + _espn_coach_ids(base, season - 1)):
        coach = _get_or_none(f"{base}/seasons/{season}/coaches/{coach_id}")
        if coach is None:
            continue
        name = " ".join(p for p in (coach.get("firstName"), coach.get("lastName")) if p)
        for rec in coach.get("records") or []:
            team_ref = (rec.get("team") or {}).get("$ref") or ""
            rec_ref = (rec.get("record") or {}).get("$ref") or ""
            if "/teams/" not in team_ref or "/types/2/" not in rec_ref:  # the regular season only
                continue
            record = _get_or_none(rec_ref)
            if record is None:
                continue
            stats = {s.get("name"): s.get("value") for s in (record.get("stats") or [])}
            team = team_ref.split("/teams/")[1].split("?")[0]
            rows.append(
                {
                    "season": season,
                    "espn_team_id": int(team),
                    "coach": name,
                    "wins": stats.get("wins"),
                    "losses": stats.get("losses"),
                }
            )
    return (
        pl.DataFrame(rows, schema=ESPN_RECORDS_SCHEMA, orient="row")
        if rows
        else pl.DataFrame(schema=ESPN_RECORDS_SCHEMA)
    )


def carry_last_coach(games: pl.DataFrame, regular: pl.DataFrame, credit: pl.DataFrame) -> pl.DataFrame:
    """Credit every game of ``games`` to the coach of the team's last regular-season game.

    Args:
        games: Postseason games in :data:`~sportsdataverse._common.coach_seasons.TEAM_GAMES_SCHEMA`.
        regular: The same seasons' regular-season games (same schema).
        credit: :func:`~sportsdataverse._common.coach_seasons.coach_of_record` output for ``regular``.

    Returns:
        ``games`` credited, in :data:`~sportsdataverse._common.coach_seasons.COACH_GAMES_SCHEMA`. A
        team whose last regular-season game is uncredited gets none: an earlier credited game's
        coach may have left by then.
    """
    final = regular.sort("game_date", "game_id").group_by("season", "team_id").agg(pl.col("game_id").last())
    last = final.join(
        credit.select("season", "game_id", "team_id", "coach_id", "coach"),
        on=["season", "game_id", "team_id"],
        how="inner",
        validate="1:1",
    ).drop("game_id")
    return (
        games.join(last, on=["season", "team_id"], how="inner", validate="m:1")
        .select(list(COACH_GAMES_SCHEMA))
        .cast(COACH_GAMES_SCHEMA)
    )


#: The first season of the ESPN-to-stats team crosswalk releases; ESPN's counts start there.
_CROSSWALK_FLOOR = 2002
_CROSSWALK_SCHEMA: dict[str, pl.DataType] = {"season": pl.Int64(), "espn_team_id": pl.Int64(), "team_id": pl.Int64()}


def _crosswalk(seasons: list[int], league_id: str) -> pl.DataFrame:
    """``(season, espn_team_id, team_id)`` for ``seasons`` from the crosswalk releases (2002+)."""
    seasons = [s for s in seasons if s >= _CROSSWALK_FLOOR]
    if not seasons:
        return pl.DataFrame(schema=_CROSSWALK_SCHEMA)
    if league_id == "10":
        from sportsdataverse.wnba.wnba_loaders import load_wnba_team_crosswalk

        xw, col = load_wnba_team_crosswalk(seasons), "wnba_team_id"
    else:
        from sportsdataverse.nba.nba_loaders import load_nba_team_crosswalk

        xw, col = load_nba_team_crosswalk(seasons), "nba_team_id"
    if xw.height == 0:
        return pl.DataFrame(schema=_CROSSWALK_SCHEMA)
    return xw.select("season", "espn_team_id", pl.col(col).alias("team_id")).cast(_CROSSWALK_SCHEMA)


def _staff_loader(league_id: str) -> _SeasonListLoader:
    if league_id == "10":
        from sportsdataverse.wnba.wnba_loaders import load_wnba_stats_coaches

        loader: _SeasonListLoader = load_wnba_stats_coaches
    else:
        from sportsdataverse.nba.nba_loaders import load_nba_stats_coaches

        loader = load_nba_stats_coaches
    return loader


@overload
def nba_coach_seasons(
    seasons: int | list[int],
    *,
    league_id: str = "00",
    season_type: str = _REGULAR,
    espn: bool = True,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def nba_coach_seasons(
    seasons: int | list[int],
    *,
    league_id: str = "00",
    season_type: str = _REGULAR,
    espn: bool = True,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def nba_coach_seasons(
    seasons: int | list[int],
    *,
    league_id: str = "00",
    season_type: str = _REGULAR,
    espn: bool = True,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Head-coach seasons: W-L, ratings and four factors over the games each coach was on the bench for.

    One row per season, team and head coach. A coach who took over mid-season gets his games
    only. Who coached each game: see :mod:`sportsdataverse.nba.nba_coach_seasons`.

    Args:
        seasons: A season or list of seasons, named by the year it ends (``2026`` is 2025-26).
            The WNBA season is its calendar year.
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        season_type: ``"regular-season"`` (default), ``"playoffs"`` or ``"play-in"``; the
            postseason games go to the coach of the team's last regular-season game.
        espn: Read ESPN's per-coach records (2002 on) to split a team-season that changed coach (about 150
            requests a season). ``False`` credits only the seasons one coach had throughout.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``(season, team_id, coach_id)``: ``coach_id`` is the stats.nba.com coach id,
        ``team`` the team abbreviation, ``role`` ``"HC"``. ``team_games`` is the team's completed
        games of ``season_type``, ``games`` / ``wins`` / ``losses`` / ``win_pct`` / ``pts`` /
        ``opp_pts`` the coach's (final scores), ``first_game_date`` / ``last_game_date`` his
        span. ``pbp_games``, ``poss``, ``opp_poss``, ``poss_pts``, ``opp_poss_pts``, ``seconds``
        and the ``o_*`` / ``d_*`` four-factor counts come from his games' possessions, and give
        ``off_rtg``, ``def_rtg``, ``net_rtg``, ``pace`` and ``efg_pct`` .. ``opp_ft_rate``.
        ``win_pct`` and the twelve rates have ``<m>_rank`` (1 = best), ``<m>_pct`` and ``<m>_n``,
        within the season among coaches with half the most games; null under five coaches.
        Empty input returns that schema with zero rows.

    Raises:
        ValueError: If ``league_id`` is not ``"00"`` or ``"10"``, or ``season_type`` is not one of
            the three above (checked before any data is loaded).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_coach_seasons import nba_coach_seasons
            coaches = nba_coach_seasons(2026)
            coaches.sort("net_rtg", descending=True).select("coach", "team", "games", "wins", "net_rtg").head()

        Without ESPN (only the coaches who had the whole season)::

            nba_coach_seasons(2026, espn=False)
    """
    _check_args(league_id, season_type)
    if season_type == "preseason":
        raise ValueError("season_type: preseason has no coach of record; use regular-season, playoffs or play-in")
    wanted = [seasons] if isinstance(seasons, int) else list(seasons)
    if not wanted:
        empty = pl.DataFrame(schema=COACH_SEASONS_SCHEMA)
        return empty.to_pandas() if return_as_pandas else empty
    load_possessions, load_schedule, offset = _league_loaders(league_id)
    schedule = load_schedule([s - offset for s in wanted])
    # the file before each season too (its opener); the first published file has no file before it
    files = {s - offset for s in wanted} | {s - 1 - offset for s in wanted}
    staff = _staff_loader(league_id)(sorted(f for f in files if f >= _STAFF_FLOOR[league_id]))
    counted = [s for s in wanted if s >= _CROSSWALK_FLOOR] if espn else []  # ESPN's ids map from 2002
    records = pl.concat(
        [pl.DataFrame(schema=ESPN_RECORDS_SCHEMA), *(espn_coach_records(s, league_id=league_id) for s in counted)]
    )
    xw = _crosswalk(counted, league_id)
    regular = nba_team_games(schedule)
    stints = nba_coach_stints(staff, records, xw, regular).filter(pl.col("season").is_in(wanted))
    credit = coach_of_record(regular, stints)
    games = regular
    if season_type != _REGULAR:
        games = nba_team_games(schedule, season_type=season_type)
        credit = carry_last_coach(games, regular, credit)
    rows = nba_possession_rate_rows(
        load_possessions([s - offset for s in wanted]), schedule, league_id=league_id, season_type=season_type
    )
    out = coach_seasons(games, credit, rows, minutes_per_game=_MINUTES[league_id])
    return out.to_pandas() if return_as_pandas else out


def nba_coach_careers(
    seasons: int | list[int],
    *,
    league_id: str = "00",
    season_type: str = _REGULAR,
    espn: bool = True,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Head-coach careers over ``seasons``: :func:`nba_coach_seasons` summed per coach, rates recomputed.

    Args:
        seasons: The seasons the careers cover (a career counts only these).
        league_id: ``"00"`` NBA or ``"10"`` WNBA.
        season_type: As :func:`nba_coach_seasons`.
        espn: As :func:`nba_coach_seasons`.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per ``coach_id``, most games first: ``teams`` (abbreviations, first to last),
        ``seasons``, ``first_season``, ``last_season``, the summed record and counts and the
        recomputed rates, with ranks among coaches with at least a full season of games. To
        build careers from coach seasons already in hand, call
        :func:`~sportsdataverse._common.coach_seasons.coach_careers` on them.

    Raises:
        ValueError: As :func:`nba_coach_seasons`.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_coach_seasons import nba_coach_careers
            nba_coach_careers(list(range(2016, 2027))).select("coach", "teams", "games", "win_pct").head()
    """
    rows = nba_coach_seasons(seasons, league_id=league_id, season_type=season_type, espn=espn)
    out = coach_careers(rows, minutes_per_game=_MINUTES[league_id])
    return out.to_pandas() if return_as_pandas else out
