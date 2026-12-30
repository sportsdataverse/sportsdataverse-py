"""Pieces shared by the ESPN basketball pbp producers (nba / wnba / mbb / wbb)."""

from __future__ import annotations

import re
from typing import Any

import pandas as pd
import polars as pl

# ESPN play types for a timeout a team called (NCAA 578/579, NBA/WNBA 15/16/17/283).
# Official / TV timeouts (580, 581, 19) belong to no team and are left out. The
# timeouts map built from these holds timeouts CALLED as ESPN logs them, not
# timeouts CHARGED: a coach's challenge outcome is not applied, because ESPN logs
# the challenge's own timeout too inconsistently to correct for (a team timeout
# precedes 90% of charged and 56% of retained NBA 2020-26 challenges, 84% / 22% in
# the WNBA 2023-26, about 5% in NCAA 2025-26). Challenge plays are not timeouts.
TEAM_TIMEOUT_TYPES = ["RegularTimeOut", "ShortTimeOut", "Full Timeout", "Short Timeout", "No Timeout", "Reset Timeout"]

# A free-throw play type: NBA / WNBA "Free Throw 1 of 2", MBB / WBB "MadeFreeThrow".
FREE_THROW = r"(?i)free[ _]?throw"


def set_game_teams(competition: dict[str, Any], init: dict[str, Any]) -> None:
    """Populate both teams even when ESPN omits a school abbreviation."""
    first, second = competition["competitors"][:2]
    home, away = (first, second) if first["homeAway"] == "home" else (second, first)
    for side, competitor in (("home", home), ("away", away)):
        team = competitor["team"]
        competition[side] = team
        location = str(team["location"])
        abbreviation = team.get("abbreviation")
        init[f"{side}TeamId"] = int(team["id"])
        init[f"{side}TeamMascot"] = str(team["name"])
        init[f"{side}TeamName"] = location
        init[f"{side}TeamAbbrev"] = str(abbreviation) if abbreviation is not None else None
        init[f"{side}TeamNameAlt"] = re.sub("Stat(.+)", "St", location)


def pickcenter_odds(
    pickcenter: Any, default_over_under: float | None, default_spread: float | None = None
) -> dict[str, Any]:
    """Spread, over/under and home favorite from an ESPN summary ``pickcenter`` array.

    Providers are read in ``str(provider.id)`` order, which puts teamrankings
    ("1002") ahead of consensus ("1004") and of Caesars ("45"). That order is kept
    on purpose: where teamrankings and consensus disagree, teamrankings matches the
    winner more often (MBB 23 of 37 games, NBA 39 of 60), and an integer sort would
    move whole seasons (MBB 2021-22) to Caesars' line. The spread and the home
    favorite come from the same row, the first with a spread (a record-only
    teamrankings row has none, and its favorite flag is False for both teams).
    The over/under is the first non-null one. One provider is enough.

    With no spread anywhere (the default, ``default_spread=None``, and hoopR / wehoop's
    behavior), a game gets a null spread, over/under (the provider's own, if it has one)
    and home favorite, never an invented line. A numeric ``default_spread`` restores the
    old fallback (that spread, ``default_over_under``, home favored); no caller passes one.
    """
    # no truth test: a stored payload can carry np.array([]), which raises on bool()
    pc = pd.json_normalize([] if pickcenter is None or len(pickcenter) == 0 else pickcenter)
    if "provider.id" in pc.columns:
        pc = pc.sort_values(by="provider.id", key=lambda ids: ids.astype(str), kind="stable")
    if "spread" not in pc.columns or not pc["spread"].notnull().any():
        if default_spread is None:
            ou = pc["overUnder"].dropna() if "overUnder" in pc.columns else pd.Series(dtype=float)
            over_under = float(ou.iloc[0]) if len(ou) else default_over_under
            return {"gameSpread": None, "overUnder": over_under, "homeFavorite": None, "gameSpreadAvailable": False}
        return {
            "gameSpread": default_spread,
            "overUnder": default_over_under,
            "homeFavorite": True,
            "gameSpreadAvailable": False,
        }
    row = pc[pc["spread"].notnull()].iloc[0]
    spread = float(row["spread"])
    # ESPN's spread is the home team's line, so a negative spread is a home favorite
    favorite = row.get("homeTeamOdds.favorite")
    home_favorite = spread < 0 if spread != 0 else (True if pd.isna(favorite) else bool(favorite))
    over_unders = pc["overUnder"].dropna() if "overUnder" in pc.columns else pd.Series(dtype=float)
    return {
        "gameSpread": spread,
        "overUnder": float(over_unders.iloc[0]) if len(over_unders) else default_over_under,
        "homeFavorite": home_favorite,
        "gameSpreadAvailable": True,
    }


def team_timeout_called(columns: list[str], init: dict[str, Any], side: str) -> pl.Expr:
    """True on a team-timeout play the ``side`` ("home" / "away") team called.

    The play's own ``team.id`` decides. Only a play without one falls back to the
    team's abbreviation / location / mascot appearing as a whole word in the text
    (a bare substring test credits "Memphis" to PHI and "timeout" to ME).
    """
    team_id = pl.col("team.id").cast(pl.Int64, strict=False) if "team.id" in columns else pl.lit(None, dtype=pl.Int64)
    names = {str(init[f"{side}Team{part}"]) for part in ("Abbrev", "Name", "Mascot", "NameAlt")} - {"", "None"}
    if names:
        alternation = "|".join(re.escape(n) for n in sorted(names))
        name_match = pl.col("text").str.contains(rf"(?i)(?:^|\W)(?:{alternation})(?:\W|$)")
    else:
        name_match = pl.lit(False)
    called = pl.col("type.text").is_in(TEAM_TIMEOUT_TYPES) & pl.coalesce(team_id == init[f"{side}TeamId"], name_match)
    return called.fill_null(False)


def period_end_seconds(period_scope: str, scopes: tuple[str, ...]) -> list[pl.Expr]:
    """``end.<scope>_seconds_remaining`` with the period boundary on the row that ends the period.

    ``end.*`` is the next row's ``start.*``. The last row of a period (by sequence: the
    next row's ``period.number`` differs) has its next row in a period whose clock
    starts over, so it ends where its own period ends, at 0:00 on the period clock:
    ``start.<scope>`` less the ``start.<period_scope>`` seconds the period still had.
    Every other row, a period's first included, ends where the next row starts. The
    game's last row has no next row and stays null.

    The boundary used to be filled on a period's FIRST row instead, setting its end to
    the full period length, so a first play logged after the opening second ended later
    than it started (WNBA 400927398 Q2 at 9:41: start 1781, end 1800).

    Args:
        period_scope: The scope counting down one period ("period" for MBB, "quarter"
            for the others, where it is the period clock in a halves era too).
        scopes: The wider scopes ("half", "game") filled the same way.

    Returns:
        One expression per scope, ``period_scope`` first, each aliased to its
        ``end.<scope>_seconds_remaining`` column.
    """
    ends_period = pl.col("period.number") != pl.col("period.number").shift(-1)
    left_in_period = pl.col(f"start.{period_scope}_seconds_remaining")
    return [
        pl.when(ends_period)
        .then(pl.col(f"start.{s}_seconds_remaining") - left_in_period)
        .otherwise(pl.col(f"end.{s}_seconds_remaining"))
        .alias(f"end.{s}_seconds_remaining")
        for s in (period_scope, *scopes)
    ]


def hoopr_coordinates(df: pl.DataFrame, home_team_id: int | None) -> pl.DataFrame:
    """ESPN shot coordinates in the hoopR / wehoop convention, the raw pair kept as ``coordinate.{x,y}.raw``.

    Port of the ``helper_espn_<lg>_pbp`` block in hoopR (``espn_nba_data.R``, ``espn_mbb_data.R``)
    and wehoop (``espn_wnba_data.R``, ``espn_wbb_data.R``), the convention the published
    basketball pbp files carry. ESPN reports feet with the hoop at ``(25, 0)``. A free throw is
    pinned to ``(25, 13.75)``, the line 13.75 feet from the hoop: in the raw pair only on R's
    case-sensitive ``"Free Throw"`` match, in the transformed pair on any free throw (below). Then
    ``coordinate.x = y - 41.75`` and ``coordinate.y = x - 25``, both negated on the home team's
    plays, so the two teams shoot at opposite ends of one full court. A play with no ``team.id``
    is not flipped (R's ``case_when`` reads ``NA == id`` as false).

    One deliberate divergence from R: a free throw is any ``type.text`` matching
    ``(?i)free[ _]?throw``. From 2014 through 2026 ESPN types every MBB / WBB free throw, made or
    missed, "MadeFreeThrow"; R's case-sensitive ``str_detect(., "Free Throw")`` never matches
    it, so those published free throws keep ESPN's coordinates (the earlier "Free Throw 1 of 1"
    types were pinned). Here they sit on the line like NBA / WNBA's (owner ruling R844-3) in the
    transformed pair only: their raw pair keeps ESPN's values, as R's and the published files' do.

    ESPN marks a play it did not locate with a large negative sentinel (about -2.1e8 in either
    raw column). The transform carries it through, so ``coordinate.x`` / ``coordinate.y`` read
    about +-2.1e8 on those plays; filter on the raw pair, e.g. ``coordinate_x_raw >
    nba_game_page.COORD_SENTINEL``, before plotting.

    The raw pair takes the original columns' places and the transformed pair is appended,
    R's column order. A frame that already carries ``coordinate.x.raw`` (a processed payload
    read back by the release converters) is transformed again from its raw pair, so the
    function is idempotent. Frames without both coordinate columns pass through unchanged.

    Args:
        df: Plays with ESPN's dotted keys (``coordinate.x``, ``coordinate.y``, ``type.text``,
            ``team.id``).
        home_team_id: The home team's ESPN id.

    Returns:
        ``df`` with ``coordinate.x`` / ``coordinate.y`` transformed (Float64, full-court frame,
        home plays negated) and ``coordinate.x.raw`` / ``coordinate.y.raw`` holding ESPN's
        values with R's free throws (``"Free Throw"``, case-sensitive) pinned to ``(25, 13.75)``
        (Float64).
    """
    if "coordinate.x" not in df.columns or "coordinate.y" not in df.columns:
        return df
    if "coordinate.x.raw" in df.columns and "coordinate.y.raw" in df.columns:
        df = df.drop("coordinate.x", "coordinate.y").rename(
            {"coordinate.x.raw": "coordinate.x", "coordinate.y.raw": "coordinate.y"}
        )
    ft = pl.col("type.text").str.contains(FREE_THROW) if "type.text" in df.columns else pl.lit(False)
    # R844-3 moves only the transformed pair: a free throw hoopR's case-sensitive "Free Throw" misses
    # ("MadeFreeThrow") keeps ESPN's values in the raw pair, as the published files do
    keep_espn = (
        (ft & ~pl.col("type.text").str.contains("Free Throw", literal=True)).fill_null(False)
        if "type.text" in df.columns
        else pl.lit(False)
    )
    df = df.with_columns(
        pl.when(ft).then(pl.lit(25.0)).otherwise(pl.col("coordinate.x").cast(pl.Float64)).alias("coordinate.x"),
        pl.when(ft).then(pl.lit(13.75)).otherwise(pl.col("coordinate.y").cast(pl.Float64)).alias("coordinate.y"),
        pl.col("coordinate.x").cast(pl.Float64).alias("_espn_x"),
        pl.col("coordinate.y").cast(pl.Float64).alias("_espn_y"),
    )
    team = pl.col("team.id").cast(pl.Int64, strict=False) if "team.id" in df.columns else pl.lit(None, dtype=pl.Int64)
    is_home = pl.lit(False) if home_team_id is None else (team == home_team_id).fill_null(False)
    df = df.with_columns(
        pl.when(is_home)
        .then(-1 * (pl.col("coordinate.y") - 41.75))
        .otherwise(pl.col("coordinate.y") - 41.75)
        .alias("coordinate_x_transformed"),
        pl.when(is_home)
        .then(-1 * (pl.col("coordinate.x") - 25))
        .otherwise(pl.col("coordinate.x") - 25)
        .alias("coordinate_y_transformed"),
    ).rename(
        {
            "coordinate.x": "coordinate.x.raw",
            "coordinate.y": "coordinate.y.raw",
            "coordinate_x_transformed": "coordinate.x",
            "coordinate_y_transformed": "coordinate.y",
        }
    )
    return df.with_columns(
        pl.when(keep_espn).then(pl.col("_espn_x")).otherwise(pl.col("coordinate.x.raw")).alias("coordinate.x.raw"),
        pl.when(keep_espn).then(pl.col("_espn_y")).otherwise(pl.col("coordinate.y.raw")).alias("coordinate.y.raw"),
    ).drop("_espn_x", "_espn_y")


def _team_id(record: dict[str, Any]) -> int | None:
    """Read the nested team id from a competitor or box-score row."""
    try:
        return int((record.get("team") or {})["id"])
    except (KeyError, TypeError, ValueError):
        return None


def _box_athletes(final: dict[str, Any]) -> list[tuple[int, int | None, str | None]]:
    """``(athlete_id, team_id, displayName)`` for every box-score athlete row with an integer id."""
    out = []
    for team in (final.get("boxscore") or {}).get("players") or []:
        tid = _team_id(team)
        for stats in team.get("statistics") or []:
            for a in stats.get("athletes") or []:
                ath = a.get("athlete") or {}
                try:
                    out.append((int(ath["id"]), tid, ath.get("displayName") or None))
                except (KeyError, TypeError, ValueError):
                    continue
    return out


#: From this many plays on, a team id that is neither club can stand in for the club with no such play of its own. One
#: play is a line of another game: NBA 241227019 has Miami's Eddie Jones shooting in New York at Orlando.
_STAND_IN_PLAYS = 10


def _clubs(final: dict[str, Any]) -> list[int]:
    """The two clubs' team ids, the home team first, from the header; empty when it does not name two."""
    comp = ((final.get("header") or {}).get("competitions") or [{}])[0] or {}
    ids = []
    for c in sorted(comp.get("competitors") or [], key=lambda c: c.get("homeAway") != "home"):
        tid = _team_id(c)
        if tid is None:
            return []
        ids.append(tid)
    return ids if len(set(ids)) == 2 else []


def _ball_votes(texts: list[str], teams: list[int | None], own: list[int], clubs: list[int]) -> list[int]:
    """The club each rebound and steal of the rows ``own`` points at, from the miss or turnover just before it.

    An offensive rebound goes to the side that missed, a defensive rebound or a steal to the other one.
    """
    votes = []
    for i in own:
        text = texts[i].lower()
        kind = next((k for k in ("offensive rebound", "defensive rebound", "steal") if k in text), None)
        lost = r"\bturnover" if kind == "steal" else r"\bmiss"
        before = next((j for j in range(i - 1, max(i - 5, -1), -1) if re.search(lost, texts[j].lower())), None)
        loser = None if before is None else teams[before]
        if kind is None or loser is None or loser not in clubs:
            continue
        side = clubs.index(loser)
        votes.append(clubs[side if kind == "offensive rebound" else 1 - side])
    return votes


def club_team_ids(plays: pl.DataFrame, final: dict[str, Any]) -> pl.DataFrame:
    """Give the plays whose ``team.id`` is neither club of the game back to the club they belong to.

    ESPN's old college feeds log a player under the school of another year (Pat Forsythe's plays for Akron in
    2012-13 carry West Virginia's 277), or a whole club under another id (Houston as 2758 in 253510006). Such a
    play falls out of both clubs' totals, and ESPN's running score gives its points to the home side. Each wrong id
    is read once per game, from the first of these that answers:

    1. the box score's club of the players on its plays (by athlete id, else by the name the text opens with);
    2. the club that has no play of its own of any of the same kinds (play type, with or without a player), when the
       wrong id has at least ten plays: Houston above, or San Antonio's timeouts and team rebounds under Utah's 15
       in WNBA 230628004;
    3. its rebounds and steals, when two or more point at one club and none at the other: an offensive rebound goes
       to the side that missed, a defensive rebound or a steal to the other one.

    An id none of them settles keeps ESPN's value (a stray line of another game, NBA 2004-05). Points ESPN's score
    adds to the other side on a corrected play move to the play's club, on that row and every later one.

    Args:
        plays: Plays with ESPN's dotted keys (``team.id``, ``text``, ``participants.0.athlete.id``, ``homeScore``,
            ``awayScore``).
        final: The game's dict (``header`` and ``boxscore`` are read).

    Returns:
        ``plays`` with ``team.id``, ``homeScore`` and ``awayScore`` corrected in place, their dtypes kept; the same
        frame when every team is a club.
    """
    clubs = _clubs(final)
    if not clubs or "team.id" not in plays.columns or "text" not in plays.columns:
        return plays
    teams = plays["team.id"].cast(pl.Int64, strict=False).to_list()
    wrong = {t for t in teams if t is not None and t > 0 and t not in clubs}
    if not wrong:
        return plays
    texts = [t or "" for t in plays["text"].cast(pl.Utf8).to_list()]
    who = "participants.0.athlete.id"
    ids = plays[who].cast(pl.Int64, strict=False).to_list() if who in plays.columns else [None] * plays.height
    types = plays["type.text"].to_list() if "type.text" in plays.columns else [None] * plays.height
    kinds = [(k, a is None) for k, a in zip(types, ids, strict=True)]
    by_id = {a: t for a, t, _ in _box_athletes(final) if t in clubs}
    by_name = {" ".join(n.split()).lower(): t for _, t, n in _box_athletes(final) if n and t in clubs}

    def boxed(i: int) -> int | None:
        athlete = ids[i]
        if athlete is not None and athlete in by_id:
            return by_id[athlete]
        text = " ".join(texts[i].split()).lower().removeprefix("foul on ")
        return next((t for n, t in by_name.items() if text.startswith(n)), None)

    fixed: dict[int, int] = {}
    for w in sorted(wrong):
        own = [i for i, t in enumerate(teams) if t == w]
        votes = [t for t in map(boxed, own) if t is not None]
        own_kinds = {kinds[i] for i in own}
        silent = [c for c in clubs if not any(t == c and k in own_kinds for t, k in zip(teams, kinds, strict=True))]
        if not votes and len(silent) == 1 and len(own) >= _STAND_IN_PLAYS:
            votes = silent
        if not votes:
            seen = _ball_votes(texts, teams, own, clubs)
            votes = seen if len(seen) >= 2 else []
        if len(set(votes)) == 1:
            fixed[w] = votes[0]
    club = [fixed.get(t) if t is not None else None for t in teams]
    dtype = plays.schema["team.id"]
    plays = plays.with_columns(
        pl.coalesce(pl.Series(club, dtype=pl.Int64).cast(dtype), pl.col("team.id")).alias("team.id")
    )
    return _move_points(plays, [None if c is None else c == clubs[0] for c in club])


def _move_points(plays: pl.DataFrame, at_home: list[bool | None]) -> pl.DataFrame:
    """Take the points ESPN's score gave the other side on a corrected play over to the play's own side.

    ``at_home`` says for each row whether its corrected club is the home team, null on a row nobody corrected.
    """
    sides = ["homeScore", "awayScore"]
    if not set(sides).issubset(plays.columns):
        return plays
    home, away = (plays[c].cast(pl.Int64, strict=False).to_list() for c in sides)
    to_home = 0
    moved = []
    for i, own_side in enumerate(at_home):
        now = (home[i], away[i])
        last = (home[i - 1], away[i - 1]) if i else (0, 0)
        if own_side is not None and None not in (*now, *last):
            other, its_own = int(own_side), int(not own_side)  # index 0 is the home score, 1 the away score
            up = now[other] - last[other]
            if up > 0 and now[its_own] == last[its_own]:
                to_home += up if own_side else -up
        moved.append(to_home)
    shift = pl.Series(moved, dtype=pl.Int64)
    return plays.with_columns(
        [(pl.col(c) + sign * shift).cast(plays.schema[c]).alias(c) for c, sign in zip(sides, (1, -1), strict=True)]
    )


def box_names(final: dict[str, Any]) -> dict[int, str]:
    """The game's box-score ``{athlete_id: displayName}`` (first name per athlete).

    Args:
        final: The game's dict (``espn_<lg>_pbp(..., return_parsed=False)``).

    Returns:
        One entry per box-score athlete with an integer id and a display name.
    """
    rows: dict[int, str] = {}
    for aid, _, name in _box_athletes(final):
        if name:
            rows.setdefault(aid, name)
    return rows


def box_teams(final: dict[str, Any]) -> dict[int, int]:
    """The game's box-score ``{athlete_id: team_id}`` (first team per athlete).

    Args:
        final: The game's dict (``espn_<lg>_pbp(..., return_parsed=False)``).

    Returns:
        One entry per box-score athlete whose team has an integer id.
    """
    rows: dict[int, int] = {}
    for aid, tid, _ in _box_athletes(final):
        if tid is not None:
            rows.setdefault(aid, tid)
    return rows


def add_athlete_names(pbp: pl.DataFrame, final: dict[str, Any]) -> pl.DataFrame:
    """Append ``athlete_name_{1,2,3}`` to a release pbp frame, from the same game's box score.

    Port of the hoopR-mbb-data / hoopR-nba-data ``pbp_reshaper`` step that runs after
    ``helper_<lg>_play_by_play``: each ``athlete_id_N`` is looked up in
    ``final["boxscore"]["players"]`` (first ``displayName`` per athlete, so a mid-season
    transfer resolves to the team he played for that night). A slot the frame does not carry,
    or a game whose box score names nobody, gets an all-null String column.

    Args:
        pbp: ``helper_<lg>_play_by_play`` output for one game.
        final: The same game's dict (``espn_<lg>_pbp(..., return_parsed=False)``).

    Returns:
        ``pbp`` with ``athlete_name_1``, ``athlete_name_2`` and ``athlete_name_3`` (String)
        appended; an empty ``pbp`` is returned unchanged.
    """
    if pbp.is_empty():
        return pbp
    rows = box_names(final)
    for i in (1, 2, 3):
        idc, nmc = f"athlete_id_{i}", f"athlete_name_{i}"
        if idc in pbp.columns and rows:
            lookup = pl.DataFrame(
                {idc: list(rows), nmc: list(rows.values())},
                schema={idc: pbp.schema[idc], nmc: pl.String},
                strict=False,
            )
            pbp = pbp.join(lookup, on=idc, how="left", maintain_order="left")
        else:
            pbp = pbp.with_columns(pl.lit(None, dtype=pl.String).alias(nmc))
    return pbp


def enrich_release_pbp(pbp: pl.DataFrame, final: dict[str, Any]) -> pl.DataFrame:
    """Every column the release adds to ``helper_<lg>_play_by_play`` output, for one game.

    Appends ``athlete_name_{1,2,3}`` (:func:`add_athlete_names`), the labeled actor roles and
    ``shot_distance`` (:func:`~sportsdataverse._espn_basketball_roles.add_roles`), the descriptor
    flags (:func:`~sportsdataverse._basketball_pbp_flags.espn_descriptor_flags`) and the possession context
    (:func:`~sportsdataverse._basketball_possession_context.espn_possession_context`), with the league from the
    summary header's ``league.slug`` and, for men's college, the shot clock for its ``season.year``. The season
    producers (hoopR-mbb-data, hoopR-nba-data and their wehoop siblings) and :func:`release_frame`
    both call this, so the release and the online loader carry the same columns.

    Args:
        pbp: ``helper_<lg>_play_by_play`` output for one game.
        final: The same game's dict (``espn_<lg>_pbp(..., return_parsed=False)``).

    Returns:
        The enriched frame. An empty ``pbp`` gets the role, descriptor and context columns, typed and empty.
    """
    from sportsdataverse._basketball_pbp_flags import espn_descriptor_flags
    from sportsdataverse._basketball_game_state import mens_college_shot_clock
    from sportsdataverse._basketball_possession_context import espn_possession_context
    from sportsdataverse._espn_basketball_roles import add_roles

    if pbp.is_empty():
        return espn_possession_context(espn_descriptor_flags(add_roles(pbp, {})))
    named = add_athlete_names(pbp, final)
    slug = ((final.get("header") or {}).get("league") or {}).get("slug")
    pro = None if slug is None else slug in ("nba", "wnba", "nba-development")
    season = ((final.get("header") or {}).get("season") or {}).get("year")
    mens = slug == "mens-college-basketball"
    shot_clock = mens_college_shot_clock(int(season)) if mens and season is not None else None
    flagged = espn_descriptor_flags(add_roles(named, box_names(final), box_teams(final)))
    return espn_possession_context(flagged, pro=pro, shot_clock=shot_clock)


def release_frame(pbp: pl.DataFrame, final: dict[str, Any], loader: str) -> pl.DataFrame:
    """``helper_<lg>_play_by_play`` output as the release ``loader`` returns it.

    Appends the release's added columns (:func:`enrich_release_pbp`: athlete names, labeled actor
    roles, ``shot_distance`` and the descriptor flags), adds ``play_id`` (an Int64 copy of
    the play ``id``, right after it, as ``load_<lg>_pbp`` derives it) and puts the columns in the
    release's order, so the frame stacks with ``load_<lg>_pbp`` output (``how="diagonal"``: a game
    lacks the columns its season does not use). An empty ``pbp`` (no
    play-by-play, or 10 or fewer plays) is the release's zero-row frame, columns and dtypes included,
    plus any columns the release does not have (``shot_value``, and what the empty ``pbp`` carries).

    Args:
        pbp: ``helper_<lg>_play_by_play`` output for one game.
        final: The same game's dict (``espn_<lg>_pbp(..., return_parsed=False)``).
        loader: The release loader whose returns table the frame follows (``"load_mbb_pbp"``).

    Returns:
        The release-shaped frame.
    """
    from sportsdataverse._codegen_runtime import _empty_from_schema, _with_play_id
    from sportsdataverse._returns_schemas import SCHEMAS

    if pbp.is_empty():
        empty = enrich_release_pbp(_empty_from_schema(f"loader_schemas:{loader}"), {})
        # the order columns an ``order_repairs`` builder appends ride along on the empty frame
        out = empty.with_columns([pl.lit(None, dtype=pbp.schema[c]).alias(c) for c in pbp.columns])
    else:
        out = _with_play_id(enrich_release_pbp(pbp, final))
    order = list(SCHEMAS[f"loader_schemas:{loader}"])
    return out.select([c for c in order if c in out.columns] + [c for c in out.columns if c not in order])


def play_context(
    plays: pl.DataFrame, game_id: int | str, header: dict[str, Any], init: dict[str, Any], *, cast_ids: bool
) -> pl.DataFrame:
    """Attach game metadata and split the clock before league-specific time calculations."""

    def _id_literal(value: Any) -> pl.Expr:
        # WBB keeps inferred literals. NBA and WNBA pin these fields to Int32.
        expr = pl.lit(value)
        return expr.cast(pl.Int32) if cast_ids else expr

    return (
        plays.with_columns(
            game_id=pl.lit(game_id).cast(pl.Int32),
            id=(pl.col("id").cast(pl.Int64)),
            sequenceNumber=pl.col("sequenceNumber").cast(pl.Int32),
            season=_id_literal(header["season"]["year"]),
            seasonType=pl.lit(header["season"]["type"]),
            homeTeamId=_id_literal(init["homeTeamId"]),
            homeTeamName=pl.lit(init["homeTeamName"]),
            homeTeamMascot=pl.lit(init["homeTeamMascot"]),
            homeTeamAbbrev=pl.lit(init["homeTeamAbbrev"], dtype=pl.String),
            homeTeamNameAlt=pl.lit(init["homeTeamNameAlt"]),
            awayTeamId=_id_literal(init["awayTeamId"]),
            awayTeamName=pl.lit(init["awayTeamName"]),
            awayTeamMascot=pl.lit(init["awayTeamMascot"]),
            awayTeamAbbrev=pl.lit(init["awayTeamAbbrev"], dtype=pl.String),
            awayTeamNameAlt=pl.lit(init["awayTeamNameAlt"]),
            # Defensive cast: ESPN sometimes returns these as python floats
            # / bools (no .astype()), sometimes as numpy arrays. `.first()`
            # collapses the resulting Series-of-length-1 to a scalar so
            # polars 1.x doesn't refuse to broadcast it across the
            # per-play DataFrame. Same shape fix as cfb_pbp / nfl_pbp.
            gameSpread=pl.lit(init["gameSpread"], dtype=pl.Float64),  # ESPN home line, negative = home favored
            homeFavorite=pl.lit(init["homeFavorite"], dtype=pl.Boolean),
            gameSpreadAvailable=pl.lit(init["gameSpreadAvailable"]),
        )
        .with_columns(
            homeTeamSpread=pl.when(pl.col("homeFavorite") == True)
            .then(pl.col("gameSpread").abs())
            .otherwise(-1 * pl.col("gameSpread").abs()),
        )
        .with_columns(
            pl.col("period.number").cast(pl.Int32).alias("period.number"),
            pl.col("period.number").cast(pl.Int32).alias("qtr"),
            pl.when(pl.col("clock.displayValue").str.contains(r":") == False)
            .then("0:" + pl.col("clock.displayValue"))
            .otherwise(pl.col("clock.displayValue"))
            .alias("clock.displayValue"),
        )
        .with_columns(
            pl.col("clock.displayValue").alias("time"),
            pl.col("clock.displayValue")
            .str.split(":")
            # polars 1.x deprecated `n_field_strategy=` and now requires
            # `upper_bound=` (or `fields=`). MM:SS game clocks always
            # split into exactly 2 fields.
            .list.to_struct(fields=["clock.minutes", "clock.seconds"])
            .alias("clock.mm"),
        )
        .with_columns(pl.col("clock.mm").struct.rename_fields(["clock.minutes", "clock.seconds"]))
        .unnest("clock.mm")
    )


def timeout_ids(plays: pl.DataFrame, init: dict[str, Any], first_half_periods: int) -> dict[Any, dict[str, list[Any]]]:
    """Index timeout play IDs by team and half, retaining play order."""
    result: dict[Any, dict[str, list[Any]]] = {}
    for side in ("home", "away"):
        called = pl.col(f"{side}TimeoutCalled") == True
        periods = pl.col("period.number")
        result[init[f"{side}TeamId"]] = {
            "1": plays.filter(called & (periods <= first_half_periods)).get_column("id").to_list(),
            "2": plays.filter(called & (periods > first_half_periods)).get_column("id").to_list(),
        }
    return result


def _uses_halves(summary: dict[str, Any], first_quarter_season: int) -> bool:
    """Honor explicit ESPN regulation metadata. Never infer quarters from overtime periods."""
    import warnings

    fmt = summary.get("format")
    regulation = fmt.get("regulation") if isinstance(fmt, dict) else None
    periods = regulation.get("periods") if isinstance(regulation, dict) else None
    year = ((summary.get("header") or {}).get("season") or {}).get("year")
    if periods in (2, 4, "2", "4"):
        halves = periods in (2, "2")
        if year is not None and str(year).isdecimal() and halves != (int(year) < first_quarter_season):
            warnings.warn(
                f"ESPN regulation has {periods} periods for season {year}. Using the explicit format.", stacklevel=3
            )
        return halves
    return int(summary["header"]["season"]["year"]) < first_quarter_season
