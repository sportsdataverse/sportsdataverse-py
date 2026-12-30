"""Offline (archive) builders for the NBA / WNBA ESPN <-> Stats crosswalks.

The live builders in :mod:`sportsdataverse.nba.nba_crosswalk` and
:mod:`sportsdataverse.wnba.wnba_crosswalk` read current-season endpoints, so they
cannot produce history. This module rebuilds any past season from two stored
archives instead:

* **ESPN side** -- the season's ESPN schedule (``espn_{nba,wnba}_schedules``) and
  ESPN game rosters (``espn_{nba,wnba}_game_rosters``), as published parquet.
* **Stats side** -- the per-game ``stats.nba.com`` / ``stats.wnba.com`` JSON kept in
  ``hoopR-nba-stats-raw`` / ``wehoop-wnba-stats-raw``: ``boxscoretraditionalv3``
  for teams and players, ``leaguegamelog`` (then ``boxscoresummaryv2``) for the
  game date, which the box score does not carry. The summary keeps the date a game was
  first scheduled for, so a rescheduled game's summary date is not the day it was played.

Matching, in order:

1. **Teams** pair by game-date co-occurrence: a Stats team and an ESPN team that are
   the home (or away) side on the same dates are the same franchise. No name or
   franchise table is needed, so relocations and renames resolve themselves. Sides it
   leaves unpaired (All-Star weekend's several exhibitions on one date tie) then pair
   on the player names they share on a date.
2. **Games** join on ``(US-Eastern date, home ESPN team, away ESPN team)``, through
   the league module's own ``_assemble_schedule_crosswalk``. A game with no ESPN game on
   its game-log date takes its summary date when ESPN completed that matchup then: a suspended
   game is logged on the day it started, and ESPN lists the day it was finished.
3. **Players** match inside each matched (game, team) -- about 15 names a side --
   on normalized name, tie-broken by jersey, with
   :func:`~sportsdataverse._common_crosswalk_basketball.fuzzy_match`. A name the
   two sources write in a different word order (ESPN "Yang Hansen", Stats "Hansen
   Yang") pairs in a last tier when no other leftover on either side has those words. The
   per-game pairs are then voted into one row per ESPN athlete per team. Before any tier, a few NBA
   players the two sources name differently (ESPN "Ronald Murray", Stats "Flip Murray") take one
   shared key from an alias table keyed by ESPN and Stats player id, so they pair as ``exact_name``.

Exhibition sides (All-Star, Rising Stars, ``TEAM SPOON``...) are dropped from the
team and player crosswalks: they never play a franchise, so they fall outside the
largest connected component of the season's ESPN game graph. Their games stay in
the schedule crosswalk.

With ``fox=True`` the Fox legs are added through the live builders' own code:
``fox_team_id`` joins on the normalized team name, and -- for the current season
only, because Fox rosters are today's -- ``fox_athlete_id`` matches on name and
jersey within each team. With ``fox_games=True`` ``fox_game_id`` comes from Fox's
scoreboard, one call per game date. A Fox fetch that fails leaves those columns null
with a warning rather than failing the build.

With ``yahoo=True`` (WNBA only; the NBA's Yahoo ids are ESPN's and always fill) the
Yahoo legs come from the live builders' code too: ``yahoo_team_*`` from Yahoo's team
listing by name tiers, and ``yahoo_game_id`` = ``wnba.g.{YYYYMMDD ET}{home Yahoo id}``
checked against the ids Yahoo lists for the season. A failed Yahoo fetch also leaves
the columns null with a warning.
"""

from __future__ import annotations

import gzip
import importlib
import json
import logging
from collections import Counter
from itertools import groupby
from pathlib import Path
from types import ModuleType as _ModuleType
from typing import Any

import polars as pl

from sportsdataverse._common_crosswalk_basketball import assemble_player_espn_fox, fuzzy_match, normalize_name
from sportsdataverse._crosswalk_basketball_fox_yahoo import with_fox_games, with_yahoo_games, with_yahoo_teams
from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError, FetchTally, fox_rosters, require_source
from sportsdataverse._temporal import as_date

log = logging.getLogger(__name__)

_SEASON_TYPES = {
    "1": "Pre-Season",
    "2": "Regular Season",
    "3": "All-Star",
    "4": "Playoffs",
    "5": "Play-In Game",
}
_CUP_LABEL = {"nba": "NBA Cup", "wnba": "Commissioner's Cup"}

# A Stats team pairs with an ESPN team only if they share at least this share
# of the ESPN team's (date, side) appearances on dates both sources cover.
_TEAM_PAIR_FLOOR = 0.5

# A side the date pairing left open (an All-Star weekend exhibition side) pairs on player names only if the two
# sides share at least this many names on dates they both played (a real pair shares its
# whole roster, 8-12 names in the 2018-25 All-Star weekend games; the Celebrity Game shares none).
_ROSTER_PAIR_FLOOR = 5

_MATCH_KEYS = "game_id+team+name+jersey"

# NBA players ESPN and stats.nba name differently enough that no tier pairs them (exact, Jaro-Winkler,
# word order). Each ESPN athlete id maps to the stats.nba player id and one shared name key, which both
# sides take in place of their own name, so a stats.nba spelling that changes by season still pairs and
# a namesake under another id keeps their own key. The pair still has to share a (game, team) block.
_NBA_NAME_ALIASES = {
    "1713": ("2403", "nene hilario"),  # ESPN "Nene"
    "1777": ("2436", "flip murray"),  # ESPN "Ronald Murray"
    "2447": ("2779", "vassilis spanoulis"),  # ESPN "Vasileios Spanoulis"
    "2450": ("2788", "dj mbenga"),  # ESPN "Didier Ilunga-Mbenga"
    "6546": ("202970", "gustavo ayon"),  # ESPN "Gustavo Alfonso Ayon"
    "6636": ("203139", "viacheslav kravtsov"),  # ESPN "Slava Kravtsov"
    "2585629": ("203540", "gigi datome"),  # ESPN "Luigi Datome"
    "4065836": ("1629016", "omari spellman"),  # ESPN "Omari Rasulala Spellman"
}


def _load_json(path: Path) -> Any:
    raw = path.read_bytes()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def _result_rows(payload: Any, name: str) -> list[dict[str, Any]]:
    """Rows of the named ``resultSets`` entry as dicts (empty when absent)."""
    sets = payload.get("resultSets") if isinstance(payload, dict) else None
    for rs in sets or []:
        if isinstance(rs, dict) and rs.get("name") == name:
            headers = rs.get("headers") or []
            return [dict(zip(headers, row, strict=False)) for row in rs.get("rowSet") or []]
    return []


def _text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _summary_dates(root: Path, season: int) -> tuple[dict[str, str | None], dict[str, str | None]]:
    """Keep the summary date and code even for games rescheduled later."""
    # Game code: boxscoresummaryv2. Game date: the team game log, boxscoresummaryv2 for the rest
    # (it keeps a rescheduled game's first date: 11 regular-season NBA games in 2025-26).
    summary_dates: dict[str, str | None] = {}
    codes: dict[str, str | None] = {}
    for path in sorted((root / "boxscoresummaryv2" / str(season)).glob("*.json")):
        try:
            rows = _result_rows(_load_json(path), "GameSummary")
        except (OSError, ValueError):
            continue
        for row in rows[:1]:
            sid = _text(row.get("GAME_ID"))
            if sid is not None:
                summary_dates[sid] = (_text(row.get("GAME_DATE_EST")) or "")[:10] or None
                codes[sid] = _text(row.get("GAMECODE"))
    return summary_dates, codes


def _game_log_dates(root: Path, season: int) -> dict[str, str | None]:
    """Prefer the first dated regular-season or playoff log over the original schedule."""
    log_dates: dict[str, str | None] = {}
    for name in ("regular-season.json", "playoffs.json"):
        path = root / "leaguegamelog" / str(season) / name
        if not path.exists():
            continue
        try:
            rows = _result_rows(_load_json(path), "LeagueGameLog")
        except (OSError, ValueError):
            continue
        for row in rows:
            lid = _text(row.get("GAME_ID"))
            if lid is not None and log_dates.get(lid) is None:
                log_dates[lid] = (_text(row.get("GAME_DATE")) or "")[:10] or None
    return log_dates


def _read_boxscores(
    root: Path, league: str, season: int
) -> tuple[list[dict[str, str | None]], list[dict[str, str | None]], dict[str, dict[str, str | None]]]:
    """Collect game, player and team identities from readable traditional boxes."""
    p = league
    games: list[dict[str, str | None]] = []
    players: list[dict[str, str | None]] = []
    teams: dict[str, dict[str, str | None]] = {}
    unreadable = 0
    for path in sorted((root / "boxscoretraditionalv3" / str(season)).glob("*.json")):
        try:
            box = _load_json(path)["boxScoreTraditional"]
            gid = str(box["gameId"])
        except (OSError, ValueError, KeyError, TypeError):
            unreadable += 1
            continue
        games.append(
            {
                f"{p}_game_id": gid,
                f"{p}_home_team_id": _text(box.get("homeTeamId")),
                f"{p}_away_team_id": _text(box.get("awayTeamId")),
            }
        )
        for side in ("homeTeam", "awayTeam"):
            team = box.get(side) or {}
            tid = _text(team.get("teamId"))
            if tid is None:
                continue
            teams[tid] = {
                f"{p}_team_id": tid,
                "tricode": _text(team.get("teamTricode")),
                "city": _text(team.get("teamCity")),
                "name": _text(team.get("teamName")),
                "slug": _text(team.get("teamSlug")),
            }
            for player in team.get("players") or []:
                name = " ".join(x for x in (_text(player.get("firstName")), _text(player.get("familyName"))) if x)
                players.append(
                    {
                        f"{p}_game_id": gid,
                        f"{p}_team_id": tid,
                        f"{p}_player_id": _text(player.get("personId")),
                        f"{p}_player_name": name or None,
                        f"{p}_jersey_num": _text(player.get("jerseyNum")),
                        f"{p}_position": _text(player.get("position")),
                    }
                )
    if unreadable:
        log.warning("%s %s: %d unreadable box score files skipped", league, season, unreadable)
    return games, players, teams


def _archive_games(root: Path, league: str, season: int, games: list[dict[str, str | None]]) -> pl.DataFrame:
    """Prefer the played date from the season log. Retain the summary date for postponed games."""
    p = league
    summary_dates, codes = _summary_dates(root, season)
    log_dates = _game_log_dates(root, season)
    cup = _CUP_LABEL.get(league)
    game_schema = {
        f"{p}_game_id": pl.Utf8,
        f"{p}_game_code": pl.Utf8,
        "game_date": pl.Utf8,
        "summary_date": pl.Utf8,
        "season_type": pl.Utf8,
        f"{p}_home_team_id": pl.Utf8,
        f"{p}_away_team_id": pl.Utf8,
    }
    rows = []
    for game in games:
        game_id = str(game[f"{p}_game_id"])
        summary_date = summary_dates.get(game_id)
        rows.append(
            {
                **game,
                f"{p}_game_code": codes.get(game_id),
                "game_date": log_dates.get(game_id) or summary_date,
                "summary_date": summary_date,
                "season_type": _SEASON_TYPES.get(game_id[2:3], cup),
            }
        )
    return pl.DataFrame(rows, schema=game_schema).with_columns(
        as_date(pl.col("game_date")), as_date(pl.col("summary_date"))
    )


def _require_stats_archive(stats_dir: str | Path, league: str, season: int) -> dict[str, pl.DataFrame]:
    """Require local box scores before attempting any optional provider lookups."""
    stats = read_stats_archive(stats_dir, league, season)
    if stats["games"].is_empty():
        raise FileNotFoundError(f"no {league.upper()} box scores for season {season} under {stats_dir}")
    return stats


def read_stats_archive(stats_dir: str | Path, league: str, season: int) -> dict[str, pl.DataFrame]:
    """Read one season of the local stats JSON archive into frames.

    Args:
        stats_dir: The archive's ``json`` root, e.g.
            ``hoopR-nba-stats-raw/nba_stats/json``. Season directories use the
            season's ENDING year (``2025`` = 2024-25 for the NBA).
        league: ``"nba"`` or ``"wnba"`` -- the column prefix.
        season: Season (ending year).

    Returns:
        ``{"games", "players", "teams"}``. ``games`` has ``{p}_game_id``,
        ``{p}_game_code``, ``game_date`` (``pl.Date``, US-Eastern: the game log's, else the
        summary's), ``summary_date`` (``pl.Date``, ``boxscoresummaryv2``'s own), ``season_type``,
        ``{p}_home_team_id``, ``{p}_away_team_id``. ``players`` has one row per
        player per box score: ``{p}_game_id``, ``{p}_team_id``, ``{p}_player_id``,
        ``{p}_player_name``, ``{p}_jersey_num``, ``{p}_position``. ``teams`` has
        ``{p}_team_id``, ``tricode``, ``city``, ``name``, ``slug``. Every id is
        ``Utf8``. A season with no box scores returns empty typed frames.
    """
    p = league
    root = Path(stats_dir)
    games, players, teams = _read_boxscores(root, league, season)

    games_df = _archive_games(root, league, season, games)
    players_df = pl.DataFrame(
        players,
        schema={
            f"{p}_game_id": pl.Utf8,
            f"{p}_team_id": pl.Utf8,
            f"{p}_player_id": pl.Utf8,
            f"{p}_player_name": pl.Utf8,
            f"{p}_jersey_num": pl.Utf8,
            f"{p}_position": pl.Utf8,
        },
    )
    teams_df = pl.DataFrame(
        list(teams.values()),
        schema={f"{p}_team_id": pl.Utf8, "tricode": pl.Utf8, "city": pl.Utf8, "name": pl.Utf8, "slug": pl.Utf8},
    )
    return {"games": games_df, "players": players_df, "teams": teams_df}


def _espn_games(schedule: pl.DataFrame) -> pl.DataFrame:
    """ESPN games keyed for the date join. ``game_date`` must already be the US-Eastern date,
    as in the published ``espn_*_schedules`` (a UTC date would shift late West-coast games)."""
    return schedule.select(
        pl.col("game_id").cast(pl.Int64).cast(pl.Utf8).alias("espn_game_id"),
        as_date(pl.col("game_date")).alias("game_date"),
        pl.col("home_id").cast(pl.Int32).alias("home_espn_team_id"),
        pl.col("away_id").cast(pl.Int32).alias("away_espn_team_id"),
    ).unique("espn_game_id", keep="first", maintain_order=True)


def _espn_teams(schedule: pl.DataFrame) -> pl.DataFrame:
    """One row per ESPN team in the season schedule, as the season named it (latest game)."""
    sides = [
        schedule.select(
            pl.col("game_date"),
            pl.col(f"{s}_id").cast(pl.Int32).alias("espn_team_id"),
            pl.col(f"{s}_abbreviation").cast(pl.Utf8).alias("espn_abbreviation"),
            pl.col(f"{s}_display_name").cast(pl.Utf8).alias("espn_display_name"),
            pl.col(f"{s}_short_display_name").cast(pl.Utf8).alias("espn_short_name"),
            pl.col(f"{s}_location").cast(pl.Utf8).alias("espn_location"),
            pl.col(f"{s}_name").cast(pl.Utf8).alias("espn_mascot"),
        )
        for s in ("home", "away")
    ]
    return (
        pl.concat(sides)
        .filter(pl.col("espn_team_id").is_not_null())
        .sort("game_date", nulls_last=False, maintain_order=True)
        .unique("espn_team_id", keep="last", maintain_order=True)
        .drop("game_date")
        .sort("espn_team_id")
    )


def _pair_teams(espn_games: pl.DataFrame, stats_games: pl.DataFrame, p: str) -> pl.DataFrame:
    """Stats team id -> ESPN team id by (date, side) co-occurrence, greedy and one-to-one."""

    def long(df: pl.DataFrame, home: str, away: str, team: str) -> pl.DataFrame:
        return (
            pl.concat(
                [
                    df.select(pl.col("game_date"), pl.lit(side).alias("side"), pl.col(col).alias(team))
                    for side, col in (("home", home), ("away", away))
                ]
            )
            .drop_nulls()
            .unique()
        )

    e = long(espn_games, "home_espn_team_id", "away_espn_team_id", "espn_team_id")
    s = long(stats_games, f"{p}_home_team_id", f"{p}_away_team_id", f"{p}_team_id")
    assert e.schema["game_date"] == s.schema["game_date"], "game_date dtype mismatch between ESPN and Stats"
    e = e.filter(pl.col("game_date").is_in(s["game_date"].unique().implode()))
    appearances = e.group_by("espn_team_id").agg(pl.len().alias("n_espn"))
    counts = (
        e.join(s, on=["game_date", "side"])
        .group_by(["espn_team_id", f"{p}_team_id"])
        .agg(pl.len().alias("n"))
        .join(appearances, on="espn_team_id")
        .with_columns((pl.col("n") / pl.col("n_espn")).alias("share"))
        .filter(pl.col("share") >= _TEAM_PAIR_FLOOR)
        .sort(["n", "share", "espn_team_id", f"{p}_team_id"], descending=[True, True, False, False])
    )
    used_e: set = set()
    used_s: set = set()
    rows = []
    cands = counts.select("espn_team_id", f"{p}_team_id", "n", "share").rows()
    for espn_id, stats_id, n, share in cands:
        if espn_id in used_e or stats_id in used_s:
            continue
        # A tie with another open candidate of either team (a few shared dates only) stays unpaired.
        if any(
            c[2] == n and (c[0] == espn_id) != (c[1] == stats_id) and c[0] not in used_e and c[1] not in used_s
            for c in cands
        ):
            continue
        used_e.add(espn_id)
        used_s.add(stats_id)
        rows.append({"espn_team_id": espn_id, f"{p}_team_id": stats_id, "match_confidence": share})
    return pl.DataFrame(
        rows, schema={"espn_team_id": pl.Int32, f"{p}_team_id": pl.Utf8, "match_confidence": pl.Float64}
    )


def _pair_exhibition_by_roster(
    pairs: pl.DataFrame,
    espn_games: pl.DataFrame,
    espn_game_rosters: pl.DataFrame,
    stats: dict[str, pl.DataFrame],
    p: str,
) -> pl.DataFrame:
    """Add pairs for the exhibition sides :func:`_pair_teams` left open, by the player names they share.

    All-Star weekend puts several exhibition games on one date (the Rising Stars beside the
    Celebrity Game in 2018-20, the four-team tournament in 2025), so (date, side)
    co-occurrence ties and leaves those sides unpaired, and their games unmatched. An ESPN
    side and the Stats side it is share their whole roster on that date; any other side
    shares none, or only the few names of a team it met. Only teams the date pairing left
    open are considered, so an existing pair never changes. One-to-one, one shared-name count
    at a time from the highest: at each count a pair is kept only when neither side has
    another candidate at that count, and every side seen there is then done. So a tie, or a
    chain of ties, leaves its sides unpaired, and none falls back to a weaker match.
    """
    used_e = set(pairs["espn_team_id"].to_list())
    used_s = set(pairs[f"{p}_team_id"].to_list())
    e = (
        espn_game_rosters.select(
            pl.col("game_id").cast(pl.Int64).cast(pl.Utf8).alias("espn_game_id"),
            pl.col("team_id").cast(pl.Int32).alias("espn_team_id"),
            pl.col("athlete_display_name").cast(pl.Utf8).alias("name"),
        )
        .filter(pl.col("espn_team_id").is_not_null() & ~pl.col("espn_team_id").is_in(list(used_e)))
        .join(espn_games.select("espn_game_id", "game_date"), on="espn_game_id")
    )
    s = (
        stats["players"]
        .select(pl.col(f"{p}_game_id"), pl.col(f"{p}_team_id"), pl.col(f"{p}_player_name").alias("name"))
        .filter(pl.col(f"{p}_team_id").is_not_null() & ~pl.col(f"{p}_team_id").is_in(list(used_s)))
        .join(stats["games"].select(f"{p}_game_id", "game_date"), on=f"{p}_game_id")
    )
    if e.height == 0 or s.height == 0:
        return pairs
    # ponytail: per-row normalize over the few exhibition rosters only (tens of rows a season).
    e, s = (df.with_columns(pl.Series("key", [normalize_name(n) for n in df["name"]])) for df in (e, s))
    assert e.schema["game_date"] == s.schema["game_date"], "game_date dtype mismatch between ESPN and Stats"
    sizes = e.filter(pl.col("key") != "").group_by("espn_team_id").agg(pl.col("key").n_unique().alias("n_espn"))
    counts = (
        e.filter(pl.col("key") != "")
        .join(s, on=["game_date", "key"])
        .group_by(["game_date", "espn_team_id", f"{p}_team_id"])
        .agg(pl.col("key").n_unique().alias("n"))
        # names shared on one date, never summed across dates; the best date stands for the pair
        .group_by(["espn_team_id", f"{p}_team_id"])
        .agg(pl.col("n").max())
        .filter(pl.col("n") >= _ROSTER_PAIR_FLOOR)
        .join(sizes, on="espn_team_id")
        .sort(["n", "espn_team_id", f"{p}_team_id"], descending=[True, False, False])
    )
    cands = counts.select("espn_team_id", f"{p}_team_id", "n", "n_espn").rows()
    rows = []
    for _, level in groupby(cands, key=lambda c: c[2]):  # cands are sorted by n, highest first
        live = [c for c in level if c[0] not in used_e and c[1] not in used_s]
        deg_e, deg_s = Counter(c[0] for c in live), Counter(c[1] for c in live)
        rows += [
            {"espn_team_id": espn_id, f"{p}_team_id": stats_id, "match_confidence": n / n_espn}
            for espn_id, stats_id, n, n_espn in live
            if deg_e[espn_id] == 1 and deg_s[stats_id] == 1
        ]
        used_e.update(c[0] for c in live)
        used_s.update(c[1] for c in live)
    if not rows:
        return pairs
    log.info(
        "%s: %d team(s) paired by shared roster names: %s",
        p,
        len(rows),
        [(r["espn_team_id"], r[f"{p}_team_id"]) for r in rows],
    )
    return pl.concat([pairs, pl.DataFrame(rows, schema=pairs.schema)])


def _with_summary_dates(
    stats_games: pl.DataFrame, espn_games: pl.DataFrame, espn_schedule: pl.DataFrame, pairs: pl.DataFrame, p: str
) -> pl.DataFrame:
    """Move a game to its ``summary_date`` when only that date has the ESPN game.

    A suspended game is logged on the day it started, while ESPN (and ``boxscoresummaryv2``) carry the day it
    was finished: the WNBA's 1021900079 started 2019-07-05 and ended 2019-08-05. Only a completed ESPN game
    counts, where the schedule says so: a postponed game's first date still holds ESPN's abandoned listing.
    """
    played = espn_games
    if "status_type_completed" in espn_schedule.columns:
        done = espn_schedule.filter(pl.col("status_type_completed").cast(pl.Boolean, strict=False).fill_null(False))
        played = espn_games.join(_espn_games(done).select("espn_game_id"), on="espn_game_id", how="semi")
    ids = pairs.select(pl.col(f"{p}_team_id"), "espn_team_id")
    sides = ["home_espn_team_id", "away_espn_team_id"]
    keyed = stats_games
    for side in ("home", "away"):
        keyed = keyed.join(
            ids.rename({f"{p}_team_id": f"{p}_{side}_team_id", "espn_team_id": f"{side}_espn_team_id"}),
            on=f"{p}_{side}_team_id",
            how="left",
            maintain_order="left",
        )
    assert keyed.schema["summary_date"] == played.schema["game_date"], "game_date dtype mismatch"
    moved = (
        keyed.join(espn_games, on=["game_date", *sides], how="anti")
        .join(played, left_on=["summary_date", *sides], right_on=["game_date", *sides], how="semi")
        .get_column(f"{p}_game_id")
    )
    if moved.is_empty():
        return stats_games
    log.info("%s: %d game(s) dated by the box score summary, not the game log: %s", p, moved.len(), moved.to_list())
    return stats_games.with_columns(
        pl.when(pl.col(f"{p}_game_id").is_in(moved.implode()))
        .then(pl.col("summary_date"))
        .otherwise(pl.col("game_date"))
        .alias("game_date")
    )


def _team_crosswalk(
    league: str, season: int, espn_teams: pl.DataFrame, pairs: pl.DataFrame, stats_teams: pl.DataFrame
) -> pl.DataFrame:
    p = league
    mod = _league_module(league)
    city, name = pl.col("city"), pl.col("name")
    stats2 = stats_teams.select(
        pl.col(f"{p}_team_id"),
        pl.col("tricode").alias(f"{p}_team_abbreviation" if p == "nba" else f"{p}_team_tricode"),
        (pl.concat_str([city, name], separator=" ", ignore_nulls=True) if p == "nba" else name).alias(f"{p}_team_name"),
        city.alias(f"{p}_team_city"),
        pl.col("slug").alias(f"{p}_team_slug"),
    )
    out = (
        espn_teams.join(pairs, on="espn_team_id", how="left", maintain_order="left")
        .join(stats2, on=f"{p}_team_id", how="left", maintain_order="left")
        .with_columns(
            pl.lit(season, dtype=pl.Int32).alias("season"),
            pl.when(pl.col(f"{p}_team_id").is_not_null())
            .then(pl.lit("game_dates"))
            .otherwise(pl.lit("unmatched"))
            .alias("match_method"),
        )
    )
    missing = [c for c in mod.TEAM_COLUMNS if c not in out.columns]
    out = out.with_columns([pl.lit(None, dtype=pl.Utf8).alias(c) for c in missing])
    if p == "nba":
        out = out.with_columns(mod._yahoo_team_id(season))
    return out.select(mod.TEAM_COLUMNS)


def _league_module(league: str) -> _ModuleType:
    if league == "nba":
        from sportsdataverse.nba import nba_crosswalk

        return nba_crosswalk
    if league == "wnba":
        from sportsdataverse.wnba import wnba_crosswalk

        return wnba_crosswalk
    raise ValueError(f"league must be 'nba' or 'wnba', got {league!r}")


def _name_keys(ids: pl.Series, names: pl.Series, alias: dict[str, str]) -> pl.Series:
    """Each row's ``name_key``: the alias table's shared key for an aliased id, else :func:`normalize_name`."""
    keys = [alias.get(i) or normalize_name(n) for i, n in zip(ids.to_list(), names.to_list(), strict=True)]
    return pl.Series("name_key", keys, dtype=pl.Utf8)


def _player_crosswalk(
    league: str,
    season: int,
    espn_games: pl.DataFrame,
    rosters: pl.DataFrame,
    schedule_xwalk: pl.DataFrame,
    pairs: pl.DataFrame,
    stats_games: pl.DataFrame,
    stats_players: pl.DataFrame,
    min_confidence: float,
) -> pl.DataFrame:
    p = league
    pid, pname, pjersey, ppos = f"{p}_player_id", f"{p}_player_name", f"{p}_jersey_num", f"{p}_position"

    # ESPN roster rows, dated through the schedule so "latest" means the last game played.
    espn = (
        rosters.select(
            pl.col("game_id").cast(pl.Int64).cast(pl.Utf8).alias("espn_game_id"),
            pl.col("team_id").cast(pl.Int32).alias("espn_team_id"),
            pl.col("team_abbreviation").cast(pl.Utf8),
            pl.col("athlete_id").cast(pl.Int64).cast(pl.Utf8).alias("espn_athlete_id"),
            pl.col("athlete_display_name").cast(pl.Utf8).alias("espn_full_name"),
            pl.col("athlete_jersey").cast(pl.Utf8).alias("espn_jersey"),
            pl.col("athlete_position").cast(pl.Utf8).alias("espn_position"),
        )
        .filter(pl.col("espn_athlete_id").is_not_null() & pl.col("espn_team_id").is_not_null())
        .join(espn_games.select("espn_game_id", "game_date"), on="espn_game_id", how="left", maintain_order="left")
    )

    # Matched games -> block per (ESPN game, ESPN team); the Stats side reaches it through the team pairs.
    # fuzzy_match takes a block's rows greedily in frame order, so these joins keep the left frame's order.
    matched = schedule_xwalk.filter(pl.col("match_method") == "both").select("espn_game_id", f"{p}_game_id")
    to_espn = pairs.select(f"{p}_team_id", "espn_team_id")
    block = pl.concat_str([pl.col("espn_game_id"), pl.col("espn_team_id").cast(pl.Utf8)], separator="|")
    left = espn.join(matched, on="espn_game_id", maintain_order="left").with_columns(block.alias("block"))
    aliases = _NBA_NAME_ALIASES if league == "nba" else {}
    espn_keys = _name_keys(left["espn_athlete_id"], left["espn_full_name"], {e: k for e, (_, k) in aliases.items()})
    left = left.select(
        "block", "espn_team_id", pl.col("espn_athlete_id").alias("id"), espn_keys, pl.col("espn_jersey").alias("jersey")
    )
    right = stats_players.join(matched, on=f"{p}_game_id", maintain_order="left").join(
        to_espn, on=f"{p}_team_id", maintain_order="left"
    )
    stats_keys = _name_keys(right[pid], right[pname], dict(aliases.values()))
    right = right.select(block.alias("block"), pl.col(pid).alias("id"), stats_keys, pl.col(pjersey).alias("jersey"))

    keys = ["espn_team_id", "espn_athlete_id"]
    best = vote_block_matches(left, right, min_confidence).rename({"right_id": pid})

    # stable sorts: "last" is the last game, and the feed's order among rows of one date
    latest_espn = espn.sort("game_date", nulls_last=False, maintain_order=True).unique(
        keys, keep="last", maintain_order=True
    )
    stats_latest = (
        stats_players.join(
            stats_games.select(f"{p}_game_id", "game_date"), on=f"{p}_game_id", how="left", maintain_order="left"
        )
        .join(to_espn, on=f"{p}_team_id", maintain_order="left")
        .sort("game_date", nulls_last=False, maintain_order=True)
        .unique([pid, "espn_team_id"], keep="last", maintain_order=True)
        .select(pid, "espn_team_id", pname, pjersey, ppos)
    )
    assert best.schema[pid] == stats_latest.schema[pid], f"{pid} dtype mismatch"
    out = (
        latest_espn.join(best, on=keys, how="left", maintain_order="left")
        .join(stats_latest, on=[pid, "espn_team_id"], how="left", maintain_order="left")
        .with_columns(
            pl.lit(season, dtype=pl.Int32).alias("season"),
            pl.col("espn_full_name")
            .map_elements(normalize_name, return_dtype=pl.Utf8, skip_nulls=False)
            .alias("player_name"),
            pl.col("match_method").fill_null("unmatched"),
            pl.when(pl.col(pid).is_not_null()).then(pl.lit(_MATCH_KEYS)).otherwise(None).alias("match_keys"),
        )
        .with_columns([pl.lit(None, dtype=pl.Utf8).alias(c) for c in _NULL_PLAYER_COLUMNS])
        .sort(["espn_team_id", "espn_full_name", "espn_athlete_id"])
    )
    return out.select(
        "season",
        "espn_team_id",
        "team_abbreviation",
        "player_name",
        "espn_athlete_id",
        "espn_full_name",
        "espn_jersey",
        "espn_position",
        pid,
        pname,
        pjersey,
        ppos,
        "fox_athlete_id",
        "fox_player",
        "fox_jersey",
        "fox_position_group",
        "yahoo_player_id",
        "yahoo_player_name",
        "match_method",
        "match_confidence",
        "match_keys",
    )


def _order_free(key: str | None) -> str | None:
    """A normalized name with its words sorted, or ``None`` for a name of fewer than two words."""
    words = (key or "").split()
    return " ".join(sorted(words)) if len(words) >= 2 else None


def _match_name_order(pairs: pl.DataFrame, left: pl.DataFrame, right: pl.DataFrame) -> pl.DataFrame:
    """Pair a block's leftovers whose names have the same words in another order.

    ESPN writes some names family-name first where Stats writes it last (ESPN
    "Yang Hansen", Stats "Hansen Yang"), so neither the exact nor the Jaro-Winkler
    tier pairs them. An unmatched ESPN row takes an unused row of the other source
    when their sorted words agree and that word set belongs to exactly one open row
    on each side; anything ambiguous stays unmatched.
    """
    open_left = set(pairs.filter(pl.col("right_id").is_null())["left_id"].to_list())
    if not open_left:
        return pairs
    used = set(pairs["right_id"].drop_nulls().to_list())
    lefts: dict[str, list[str]] = {}
    for lid, key in zip(left["id"].to_list(), left["name_key"].to_list(), strict=True):
        sorted_key = _order_free(key)
        if lid is not None and str(lid) in open_left and sorted_key is not None:
            lefts.setdefault(sorted_key, []).append(str(lid))
    rights: dict[str, list[str]] = {}
    for rid, key in zip(right["id"].to_list(), right["name_key"].to_list(), strict=True):
        sorted_key = _order_free(key)
        if rid is not None and str(rid) not in used and sorted_key is not None:
            rights.setdefault(sorted_key, []).append(str(rid))
    found = {ls[0]: rights[k][0] for k, ls in lefts.items() if len(ls) == 1 and len(rights.get(k, [])) == 1}
    if not found:
        return pairs
    hit = pl.col("left_id").is_in(list(found))
    return pairs.with_columns(
        pl.when(hit)
        .then(pl.col("left_id").replace_strict(found, default=None))
        .otherwise(pl.col("right_id"))
        .alias("right_id"),
        pl.when(hit).then(pl.lit("name_order")).otherwise(pl.col("match_method")).alias("match_method"),
        pl.when(hit).then(pl.lit(1.0)).otherwise(pl.col("match_confidence")).alias("match_confidence"),
    )


def vote_block_matches(left: pl.DataFrame, right: pl.DataFrame, min_confidence: float = 0.92) -> pl.DataFrame:
    """Match players inside each (game, team) block, then vote the season into one id per ESPN athlete.

    Each block (one ESPN game x one ESPN team, about 15 names a side) is matched with
    :func:`~sportsdataverse._common_crosswalk_basketball.fuzzy_match` (exact name first,
    jersey tie-break, then Jaro-Winkler at ``min_confidence``), then a last tier pairs a
    leftover whose name has the same words in another order (``name_order``) when no
    other leftover on either side has those words. Across the season, the candidate an athlete matched
    most often wins; a tie between the top two is left unmatched rather than guessed.

    Args:
        left: ESPN rows: ``block``, ``espn_team_id``, ``id`` (ESPN athlete id),
            ``name_key`` (:func:`normalize_name`) and ``jersey``.
        right: The other source's rows, blocked the same way: ``block``, ``id``,
            ``name_key`` and ``jersey`` (null when the source has none).
        min_confidence: Jaro-Winkler floor for a fuzzy match.

    Returns:
        One row per voted (``espn_team_id``, ``espn_athlete_id``) with ``right_id``,
        ``match_method`` (``exact_name`` when at least half the agreeing games
        matched exactly, else ``name_order`` when at least half matched on the
        reordered name, else ``fuzzy_jw``) and ``match_confidence`` (the share of
        the athlete's matched games that agree on ``right_id``).
    """
    by_block = right.partition_by("block", as_dict=True)
    empty_right = right.clear()
    pair_frames = []
    for key, lf in left.partition_by("block", as_dict=True).items():
        rf = by_block.get(key, empty_right)
        pair_frames.append(_match_name_order(fuzzy_match(lf, rf, min_confidence, exact_tiebreak=True), lf, rf))
    game_pairs = (
        pl.concat(pair_frames)
        if pair_frames
        else pl.DataFrame(
            schema={
                "block": pl.Utf8,
                "left_id": pl.Utf8,
                "right_id": pl.Utf8,
                "match_method": pl.Utf8,
                "match_confidence": pl.Float64,
            }
        )
    ).join(
        left.select("block", pl.col("id").alias("left_id"), "espn_team_id"),
        on=["block", "left_id"],
        maintain_order="left",
    )

    # Denominator = games where the athlete matched anyone, so the score is agreement, not presence.
    games_seen = (
        game_pairs.filter(pl.col("right_id").is_not_null())
        .group_by(["espn_team_id", "left_id"])
        .agg(pl.len().alias("n_games"))
    )
    return (
        game_pairs.filter(pl.col("right_id").is_not_null())
        .group_by(["espn_team_id", "left_id", "right_id"])
        .agg(
            pl.len().alias("n"),
            (pl.col("match_method") == "exact_name").sum().alias("n_exact"),
            (pl.col("match_method") == "name_order").sum().alias("n_order"),
        )
        # More games first, then more exact-name games, then more reordered-name games
        # (both score 1.0, so either outranks a Jaro-Winkler pair).
        .sort(["n", "n_exact", "n_order", "right_id"], descending=[True, True, True, False])
        # A tie between the top two candidates is left unmatched rather than guessed.
        .with_columns(
            (
                (pl.col("n").shift(-1) == pl.col("n"))
                & (pl.col("n_exact").shift(-1) == pl.col("n_exact"))
                & (pl.col("n_order").shift(-1) == pl.col("n_order"))
            )
            .over(["espn_team_id", "left_id"])
            .fill_null(False)
            .alias("_tied")
        )
        .group_by(["espn_team_id", "left_id"], maintain_order=True)
        .first()
        .filter(pl.col("_tied") == False)
        .join(games_seen, on=["espn_team_id", "left_id"])
        .select(
            pl.col("espn_team_id"),
            pl.col("left_id").alias("espn_athlete_id"),
            pl.col("right_id"),
            pl.when(pl.col("n_exact") * 2 >= pl.col("n"))
            .then(pl.lit("exact_name"))
            .when(pl.col("n_order") * 2 >= pl.col("n"))
            .then(pl.lit("name_order"))
            .otherwise(pl.lit("fuzzy_jw"))
            .alias("match_method"),
            (pl.col("n") / pl.col("n_games")).alias("match_confidence"),
        )
    )


_NULL_PLAYER_COLUMNS = (
    "fox_athlete_id",
    "fox_player",
    "fox_jersey",
    "fox_position_group",
    "yahoo_player_id",
    "yahoo_player_name",
)


_FOX_PLAYER_COLUMNS = ["fox_athlete_id", "fox_player", "fox_jersey", "fox_position_group"]


def _franchise_team_ids(espn_games: pl.DataFrame) -> list[int]:
    """ESPN team ids in the connected component of the game graph that holds the most games.

    All-Star, Rising Stars and other exhibition sides only ever play each other, so
    they form their own small components; every franchise is linked to every other
    through the regular season. No team-id or name list is involved.
    """
    parent: dict[int, int] = {}

    def root(x: int) -> int:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    edges = espn_games.select("home_espn_team_id", "away_espn_team_id").drop_nulls().rows()
    for home, away in edges:
        parent[root(home)] = root(away)
    games: dict[int, int] = {}
    for home, _ in edges:
        games[root(home)] = games.get(root(home), 0) + 1
    best = max(games, key=games.__getitem__, default=None)
    return [team for team in parent if root(team) == best]


def _current_season(league: str) -> int:
    if league == "nba":
        from sportsdataverse.nba.nba_schedule import most_recent_nba_season

        return int(most_recent_nba_season())
    from sportsdataverse.wnba.wnba_schedule import most_recent_wnba_season

    return int(most_recent_wnba_season())


def _with_fox_teams(league: str, season: int, team: pl.DataFrame) -> pl.DataFrame:
    """Fill ``fox_team_id`` / ``fox_team_name`` through the live team assembler's name join."""
    mod = _league_module(league)

    def fetch() -> Any:
        return getattr(importlib.import_module(f"sportsdataverse.{league}.{league}_fox_ext"), f"fox_{league}_teams")()

    try:
        fox = require_source(f"fox_{league}_teams()", fetch)
    except CrosswalkSourceError as exc:
        log.warning("%s %s: Fox teams unavailable, fox_team_* left null: %s", league, season, exc)
        return team
    espn_dir = team.select(
        pl.col("espn_team_id").alias("team_id"),
        pl.col("espn_abbreviation").alias("abbreviation"),
        pl.col("espn_display_name").alias("display_name"),
        pl.col("espn_short_name").alias("short_name"),
        pl.col("espn_location").alias("team"),
        pl.col("espn_mascot").alias("mascot"),
    )
    fox_ids = mod._assemble_team_crosswalk(espn_dir, None, fox, season).select(
        "espn_team_id", "fox_team_id", "fox_team_name"
    )
    return (
        team.drop("fox_team_id", "fox_team_name")
        .join(fox_ids, on="espn_team_id", how="left", maintain_order="left")
        .select(mod.TEAM_COLUMNS)
    )


def _with_fox_players(
    league: str, season: int, team: pl.DataFrame, player: pl.DataFrame, min_confidence: float
) -> pl.DataFrame:
    """Fill the Fox player columns from today's Fox rosters, matched per team as the live builder does."""
    tally = FetchTally(f"fox_{league}_team_roster")
    frames: list[pl.DataFrame] = []
    try:
        for espn_team_id, fox_team_id in team.select("espn_team_id", "fox_team_id").drop_nulls().iter_rows():
            espn = player.filter(pl.col("espn_team_id") == espn_team_id)
            fox = fox_rosters(league, espn_team_id, fox_team_id, tally=tally)
            if espn.height and fox.height:
                matched = assemble_player_espn_fox(espn, fox, season, min_confidence, exact_tiebreak=league == "nba")
                frames.append(matched.select("espn_team_id", "espn_athlete_id", *_FOX_PLAYER_COLUMNS))
        tally.finish()
    except CrosswalkSourceError as exc:
        log.warning("%s %s: Fox rosters unavailable, fox_* player columns left null: %s", league, season, exc)
        return player
    if not frames:
        return player
    fox_ids = pl.concat(frames)
    keys = ["espn_team_id", "espn_athlete_id"]
    assert all(player.schema[k] == fox_ids.schema[k] for k in keys), "Fox join key dtype mismatch"
    return (
        player.drop(_FOX_PLAYER_COLUMNS)
        .join(fox_ids, on=keys, how="left", maintain_order="left")
        .select(player.columns)
    )


def build_archive_crosswalks(
    league: str,
    season: int,
    espn_schedule: pl.DataFrame,
    espn_game_rosters: pl.DataFrame,
    stats: dict[str, pl.DataFrame],
    min_confidence: float = 0.92,
    *,
    fox: bool = False,
    fox_games: bool = False,
    yahoo: bool = False,
    alt_root: str | Path | None = None,
) -> dict[str, pl.DataFrame]:
    """Build the team, schedule and player crosswalks for one past season (no I/O unless a Fox or Yahoo leg is on).

    Args:
        league: ``"nba"`` or ``"wnba"``.
        season: Season (ending year), stamped on every row.
        espn_schedule: The season's ESPN schedule parquet (``game_id``,
            ``game_date``, ``home_id`` / ``away_id`` and the ``home_*`` /
            ``away_*`` name columns).
        espn_game_rosters: The season's ESPN game rosters parquet (``game_id``,
            ``team_id``, ``team_abbreviation``, ``athlete_id``,
            ``athlete_display_name``, ``athlete_jersey``, ``athlete_position``).
        stats: Output of :func:`read_stats_archive`.
        min_confidence: Jaro-Winkler floor for a fuzzy player match.
        fox: Fetch the Fox legs live. ``fox_team_id`` / ``fox_team_name`` join
            on the normalized team name, so they fill for any season whose
            franchise names match today's Fox names (a relocated or renamed
            franchise stays null). The Fox player columns fill only when
            ``season`` is the league's current season, because Fox rosters are
            today's; for any other season they stay null. A failed Fox fetch
            logs a warning and leaves the columns null.
        fox_games: Fill ``fox_game_id`` / ``fox_home_team_id`` /
            ``fox_away_team_id`` from Fox's scoreboard, one call per game date,
            matched on (US-Eastern date, teams). A failed fetch logs a warning
            and leaves the columns null.
        yahoo: WNBA only. Fill ``yahoo_team_*`` from Yahoo's team listing
            (name tiers, so a relocated or renamed franchise stays null) and
            ``yahoo_game_id`` from the ET date and the home side's Yahoo id,
            kept only where Yahoo lists it. A failed fetch logs a warning and
            leaves the columns null (unverified home-side ids when only the id
            list fails). Ignored for the NBA, whose Yahoo ids always fill.
        alt_root: ``*-alt-data`` checkout; fills the Fox / Yahoo player columns
            from its parsed ``season`` (see
            :func:`sportsdataverse._crosswalk_alt.with_alt_player_legs`), only
            where they are null.

    Returns:
        ``{"team", "schedule", "player"}`` frames with the league module's
        ``TEAM_COLUMNS`` / ``SCHEDULE_COLUMNS`` and the 21 player columns.
        Exhibition sides (All-Star and the like) are left out of ``team`` and
        ``player``; their games stay in ``schedule``.
    """
    p = league
    mod = _league_module(league)
    espn_games = _espn_games(espn_schedule)
    stats_games = stats["games"]
    pairs = _pair_exhibition_by_roster(_pair_teams(espn_games, stats_games, p), espn_games, espn_game_rosters, stats, p)
    stats_games = _with_summary_dates(stats_games, espn_games, espn_schedule, pairs, p)
    team = _team_crosswalk(league, season, _espn_teams(espn_schedule), pairs, stats["teams"])
    schedule = mod._assemble_schedule_crosswalk(espn_games, stats_games, team, season)
    player = _player_crosswalk(
        league, season, espn_games, espn_game_rosters, schedule, pairs, stats_games, stats["players"], min_confidence
    )
    franchises = pl.col("espn_team_id").is_in(pl.Series(_franchise_team_ids(espn_games), dtype=pl.Int32).implode())
    team, player = team.filter(franchises), player.filter(franchises)
    if fox:
        team = _with_fox_teams(league, season, team)
        if season == _current_season(league):
            player = _with_fox_players(league, season, team, player, min_confidence)
    if fox_games:
        schedule = with_fox_games(league, schedule, team)
    if yahoo and league == "wnba":
        team = with_yahoo_teams(league, team)
        schedule = with_yahoo_games(league, season, schedule, team)
    if alt_root is not None:
        from sportsdataverse._crosswalk_alt import with_alt_player_legs

        player = with_alt_player_legs(
            league, season, player, espn_schedule, espn_game_rosters, alt_root, min_confidence
        )
    return {"team": team, "schedule": schedule, "player": player}
