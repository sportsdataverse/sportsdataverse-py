"""NBA.com Inside the Game "blueprint" game reports (www.nba.com, 2026-27 onward).

``https://www.nba.com/inside-the-game/blueprint/{game_id}`` is a server-rendered Next.js page: the
report is the JSON in its ``<script id="__NEXT_DATA__">`` tag at ``props.pageProps.report`` (the
``/_next/data/{buildId}/...`` JSON route answers 404, so the HTML page is the only source). Probed
2026-12-07 from a residential connection with curl_cffi Chrome impersonation, no proxy.

**Postgame report** (``/blueprint/{game_id}``): ``game_header``, ``defining_moments`` (five clips),
``top_performers``, ``shot_difficulty`` (every shot in the game, with the closest defender, the
contest attributes and an expected FG%), ``gravity_spotlight`` / ``leverage_spotlight`` /
``defensive_spotlight`` (one player per team) and ``team_top_sets`` (a team's most-run play clusters,
from about December 2026). Modules not built yet are named in ``missingModules``: a game that has not
tipped has a header-only report listing all of them, and some early preseason games never got
``shot_difficulty`` or the spotlights.

**Pregame report** (``/blueprint/{game_id}/pregame``): season-to-date context for an upcoming game:
``starters`` (with per-game averages), ``injuries``, ``keys_to_game``, ``players_to_watch`` (season
FG% above expected, gravity, leverage), ``team_matchup`` (team ratings and league ranks),
``team_leaders`` and ``team_top_sets``. It is published shortly before tip-off and is gone once the
game starts (the URL then redirects to the Inside the Game landing page), so it must be captured
before the game.

**Coverage.** Every 2026-27 game (preseason included). 2025-26 and earlier games, WNBA game ids and
unknown ids render without a ``report`` (the page redirects to the landing page): the functions here
return the documented empty frames for them, not an error.
"""

from __future__ import annotations

import json as _json
import re
import time
from typing import Any

import polars as pl

from sportsdataverse._codegen_runtime import _check_status, _pandas_ids
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.nba.nba_officiating import _as_dict, _gid, _records
from sportsdataverse.nba.nba_stats_runtime import _curl_transport, _env_number

__all__ = [
    "NBA_GAME_REPORT_FIRST_SEASON",
    "nba_game_report",
    "nba_game_report_game_ids",
    "nba_game_reports",
    "parse_nba_game_report",
]

#: First season (END year: 2027 = 2026-27) with blueprint reports.
NBA_GAME_REPORT_FIRST_SEASON = 2027

_URL = "https://www.nba.com/inside-the-game/blueprint/{gid}{suffix}"
_NEXT_DATA_RE = re.compile(r"""<script\b[^>]*?\sid\s*=\s*["']__NEXT_DATA__["'][^>]*>(.*?)</script\s*>""", re.DOTALL)
_RETRYABLE_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_SIDES = ("home", "away")
# Module-level reference so tests can monkeypatch it without touching the real `time` module.
_sleep = time.sleep

_S, _I, _F, _B = pl.Utf8, pl.Int64, pl.Float64, pl.Boolean

# Each frame is a {column: (dtype, path)} spec: ``path`` is a dotted key path into one source record
# (``None`` for a column the code fills in). The specs are the documented schemas; an empty frame
# carries them too.
_HEADER = {
    "game_id": (_S, "gameId"),
    "game_code": (_S, "gameCode"),
    "game_status": (_I, "gameStatus"),
    "game_status_text": (_S, "gameStatusText"),
    "season_year": (_S, "seasonYear"),
    "season_type": (_S, "seasonType"),
    "game_time_utc": (_S, "gameTimeUTC"),
    "game_et": (_S, "gameEt"),
    "actual_start_time_utc": (_S, "actualStartTimeUTC"),
    "actual_end_time_utc": (_S, "actualEndTimeUTC"),
    "game_duration_seconds": (_I, "gameDurationSeconds"),
    "regulation_periods": (_I, "regulationPeriods"),
    "period": (_I, "period"),
    "game_subtype": (_S, "gameSubtype"),
    "game_label": (_S, "gameLabel"),
    "is_neutral": (_B, "isNeutral"),
    "arena_name": (_S, "arenaName"),
    "arena_city": (_S, "arenaCity"),
    "arena_state": (_S, "arenaState"),
    **{
        f"{side}_{col}": (dtype, f"{side}Team.{key}")
        for side in _SIDES
        for col, dtype, key in (
            ("team_id", _I, "teamId"),
            ("team_tricode", _S, "teamTricode"),
            ("team_city", _S, "teamCity"),
            ("team_name", _S, "teamName"),
            ("score", _I, "score"),
            ("wins", _I, "wins"),
            ("losses", _I, "losses"),
        )
    },
    "overview_title": (_S, "gameOverview.title"),
    "overview_body": (_S, "gameOverview.body"),
    "home_shot_summary": (_S, None),
    "away_shot_summary": (_S, None),
    "data_as_of": (_S, None),
    "report_modules": (_S, None),
    "missing_modules": (_S, None),
}

_PERSON = (
    ("player_id", _I, "playerId"),
    ("first_name", _S, "firstName"),
    ("last_name", _S, "lastName"),
    ("name_i", _S, "nameI"),
    ("team_id", _I, "teamId"),
    ("team_city", _S, "teamCity"),
    ("team_name", _S, "teamName"),
    ("team_abbreviation", _S, "teamAbbreviation"),
)
_SHOTS = {
    "game_id": (_S, None),
    "period": (_I, "period"),
    "game_clock": (_S, "gameClockTime"),
    "shot_clock": (_F, "shotClockTime"),
    "shot_type": (_S, "shotType"),
    "home_score": (_I, "homeTeamScore"),
    "away_score": (_I, "awayTeamScore"),
    "shot_made": (_B, "success"),
    "featured": (_B, "featured"),
    **{f"{who}_{col}": (dtype, f"{who}.{key}") for who in ("shooter", "defender") for col, dtype, key in _PERSON},
    "contest_distance": (_F, "attributes.contestDistance"),
    "contest_height": (_F, "attributes.contestHeight"),
    "shot_vertical": (_F, "attributes.shotVertical"),
    "shooter_speed": (_F, "attributes.shooterSpeed"),
    "shot_distance": (_F, "attributes.shotDistance"),
    "release_time": (_F, "attributes.releaseTime"),
    "shot_result": (_S, "attributes.result"),
    "exp_fg_pct": (_F, "expFieldGoalPct"),
    "ngss_event_id": (_I, "ngssEventId"),
    "x": (_F, "x"),
    "y": (_F, "y"),
}
_MOMENTS = {
    "game_id": (_S, None),
    "rank": (_I, "rank"),
    "guid": (_S, "guid"),
    "title": (_S, "title"),
    "summary": (_S, "summary"),
    "category": (_S, "category"),
    "event_num": (_I, "eventNum"),
    "player_id": (_I, "playerId"),
    "play_list_url": (_S, "playListUrl"),
    **{
        f"{size}_{col}": (dtype, f"{size}{key}")
        for size in ("large", "medium", "small")
        for col, dtype, key in (
            ("url", _S, "Url"),
            ("hls", _S, "Hls"),
            ("thumbnail", _S, "Thumbnail"),
            ("duration", _I, "Duration"),
        )
    },
}
_TOP_PERFORMERS = {
    "game_id": (_S, None),
    **{col: (dtype, key) for col, dtype, key in _PERSON if col != "name_i"},
    "stat_category": (_S, "statCategory"),
    "stat_value": (_F, "statValue"),
    "unit_type": (_S, "unitType"),
    "summary": (_S, "summary"),
}
# One row per game x side x spotlight module; each module fills its own block (the others stay null).
_SPOTLIGHTS = {
    "game_id": (_S, None),
    "module": (_S, None),
    "side": (_S, None),
    "team_id": (_I, None),
    "player_id": (_I, None),
    "player_first_name": (_S, None),
    "player_last_name": (_S, None),
    "player_jersey": (_S, None),
    "player_position": (_S, None),
    "summary": (_S, None),
    "gravity_overall": (_F, None),
    "gravity_on_ball_perimeter": (_F, None),
    "gravity_off_ball_perimeter": (_F, None),
    "gravity_on_ball_interior": (_F, None),
    "gravity_off_ball_interior": (_F, None),
    "gravity_frames_total": (_I, None),
    "gravity_frames_on_ball": (_I, None),
    "gravity_heat_maps": (_S, None),
    "leverage_overall": (_F, None),
    "leverage_shooting": (_F, None),
    "leverage_creation": (_F, None),
    "leverage_on_ball_defense": (_F, None),
    "leverage_rebounding": (_F, None),
    "leverage_turnovers": (_F, None),
    "matchup_player_id": (_I, None),
    "matchup_player_first_name": (_S, None),
    "matchup_player_last_name": (_S, None),
    "matchup_team_id": (_I, None),
    "matchup_time": (_S, None),
    "total_defense_time": (_S, None),
    "matchup_player_points": (_I, None),
    "matchup_team_points": (_I, None),
    "matchup_fgm": (_I, None),
    "matchup_fga": (_I, None),
    "matchup_fg_pct": (_F, None),
    "matchup_fg3m": (_I, None),
    "matchup_fg3a": (_I, None),
    "matchup_fg3_pct": (_F, None),
    "matchup_assists": (_I, None),
}
# Source paths per spotlight module; gravity keys are prefixed with the side ("homeOverallGravity").
_GRAVITY_PATHS = {
    "player_id": "{side}PlayerId",
    "player_first_name": "{side}PlayerFirstName",
    "player_last_name": "{side}PlayerLastName",
    "player_jersey": "{side}PlayerJersey",
    "player_position": "{side}PlayerPosition",
    "summary": "{side}Summary",
    "gravity_overall": "{side}OverallGravity",
    "gravity_on_ball_perimeter": "{side}OnBallPerimeter",
    "gravity_off_ball_perimeter": "{side}OffBallPerimeter",
    "gravity_on_ball_interior": "{side}OnBallInterior",
    "gravity_off_ball_interior": "{side}OffBallInterior",
    "gravity_frames_total": "{side}GravityHeatMap.frames.total",
    "gravity_frames_on_ball": "{side}GravityHeatMap.frames.onBall",
}
_LEVERAGE_PATHS = {
    "team_id": "teamId",
    "player_id": "playerId",
    "player_first_name": "firstName",
    "player_last_name": "lastName",
    "player_jersey": "jerseyNumber",
    "player_position": "position",
    "summary": "summary",
    "leverage_overall": "leverage.overall",
    "leverage_shooting": "leverage.shooting",
    "leverage_creation": "leverage.creation",
    "leverage_on_ball_defense": "leverage.onBallDefense",
    "leverage_rebounding": "leverage.rebounding",
    "leverage_turnovers": "leverage.turnovers",
}
_DEFENSIVE_PATHS = {
    "team_id": "defTeamId",
    "player_id": "defPlayerId",
    "player_first_name": "defPlayerFirstName",
    "player_last_name": "defPlayerLastName",
    "summary": "summary",
    "matchup_player_id": "offPlayerId",
    "matchup_player_first_name": "offPlayerFirstName",
    "matchup_player_last_name": "offPlayerLastName",
    "matchup_team_id": "offTeamId",
    "matchup_time": "matchupTime",
    "total_defense_time": "totalDefenseTime",
    "matchup_player_points": "playerPointsOffFieldGoals",
    "matchup_team_points": "teamPointsOffFieldGoals",
    "matchup_fgm": "fieldGoalMakes",
    "matchup_fga": "fieldGoalAttempts",
    "matchup_fg_pct": "fieldGoalPercentage",
    "matchup_fg3m": "threePointMakes",
    "matchup_fg3a": "threePointAttempts",
    "matchup_fg3_pct": "threePointPercentage",
    "matchup_assists": "assists",
}
_SIDE_TEAM = {
    "game_id": (_S, None),
    "side": (_S, None),
    "team_id": (_I, None),
    "team_abbreviation": (_S, None),
}
_TOP_SETS = {
    **_SIDE_TEAM,
    "team_cluster_id": (_I, "teamClusterId"),
    **{
        f"{scope}_{col}": (dtype, f"{scope}{key}")
        for scope in ("overall", "game")
        for col, dtype, key in (
            ("cluster_size", _I, "ClusterSize"),
            ("scoring_efficiency", _F, "ScoringEfficiency"),
            ("shot_efficiency", _F, "ShotEfficiency"),
            ("shot_scoring_efficiency", _F, "ShotScoringEfficiency"),
            ("2fgm", _I, "2FGM"),
            ("2fga", _I, "2FGA"),
            ("3fgm", _I, "3FGM"),
            ("3fga", _I, "3FGA"),
            ("no_shot", _I, "NoShot"),
        )
    },
    "n_plays": (_I, None),
    "plays": (_S, None),
}
_PLAYER = (
    ("player_id", _I, "personId"),
    ("first_name", _S, "firstName"),
    ("last_name", _S, "lastName"),
    ("name_i", _S, "nameI"),
    ("jersey_number", _S, "jerseyNumber"),
    ("position", _S, "position"),
)
_STARTERS = {
    **_SIDE_TEAM,
    **{col: (dtype, key) for col, dtype, key in _PLAYER},
    "status": (_S, "status"),
    "games_played": (_I, "stats.gamesPlayed"),
    "points_per_game": (_F, "stats.pointsPerGame"),
    "rebounds_per_game": (_F, "stats.reboundsPerGame"),
    "assists_per_game": (_F, "stats.assistsPerGame"),
}
_INJURIES = {
    **_SIDE_TEAM,
    **{col: (dtype, key) for col, dtype, key in _PLAYER},
    "status": (_S, "status"),
    "reason": (_S, "reason"),
}
_PLAYERS_TO_WATCH = {
    **_SIDE_TEAM,
    **{col: (dtype, key) for col, dtype, key in _PLAYER},
    "headline": (_S, "headline"),
    "summary": (_S, "summary"),
    "fg_plus": (_F, "stats.fgPlus"),
    "gravity": (_F, "stats.gravity"),
    "leverage": (_F, "stats.leverage"),
}
_TEAM_MATCHUP = {**_SIDE_TEAM, "stat_id": (_S, None), "value": (_F, None), "rank": (_I, None)}
_TEAM_LEADERS = {
    **_SIDE_TEAM,
    "stat_id": (_S, None),
    "team_value": (_F, None),
    "rank": (_I, "rank"),
    **{col: (dtype, key) for col, dtype, key in _PLAYER},
    "value": (_F, "value"),
}
_KEYS_TO_GAME = {**_SIDE_TEAM, "key_number": (_I, None), "headline": (_S, "headline"), "text": (_S, "text")}

_POSTGAME_FRAMES: dict[str, dict[str, tuple]] = {
    "header": _HEADER,
    "shots": _SHOTS,
    "moments": _MOMENTS,
    "top_performers": _TOP_PERFORMERS,
    "spotlights": _SPOTLIGHTS,
    "top_sets": _TOP_SETS,
}
_PREGAME_FRAMES: dict[str, dict[str, tuple]] = {
    "header": _HEADER,
    "starters": _STARTERS,
    "injuries": _INJURIES,
    "players_to_watch": _PLAYERS_TO_WATCH,
    "team_matchup": _TEAM_MATCHUP,
    "team_leaders": _TEAM_LEADERS,
    "keys_to_game": _KEYS_TO_GAME,
    "top_sets": _TOP_SETS,
}


def _dig(record: Any, path: str) -> Any:
    """The value at a dotted ``path`` in nested dicts, or ``None`` where any step is missing."""
    for key in path.split("."):
        if not isinstance(record, dict):
            return None
        record = record.get(key)
    return record


def _pluck(record: Any, spec: dict[str, tuple], **fill: Any) -> dict[str, Any]:
    """One output row: every spec column with a path read from ``record``, then ``fill``."""
    row = {col: _dig(record, path) for col, (_, path) in spec.items() if path is not None}
    row.update(fill)
    return row


def _frame(rows: list[dict[str, Any]], spec: dict[str, tuple]) -> pl.DataFrame:
    """Rows as a frame at exactly the spec's columns and dtypes (ints widen to floats, a fractional float in an
    integer column truncates; missing keys and values that do not cast, such as a ``"-"`` placeholder in a number
    column or an object in a text column, are null)."""
    # per-column Series: pl.from_dicts(strict=False) still raises on an uncastable value and would sink the report
    return pl.DataFrame(
        [
            pl.Series(col, [_text(r.get(col)) if dtype == _S else r.get(col) for r in rows], dtype=dtype, strict=False)
            for col, (dtype, _) in spec.items()
        ]
    )


def _text(value: Any) -> Any:
    """A text cell: objects are null (a cast would keep only their keys), whole floats lose ``.0`` (no ``"23.0"`` ids)."""
    if isinstance(value, (dict, list)):
        return None
    return str(int(value)) if isinstance(value, float) and value.is_integer() else value


def _report_of(payload: Any) -> dict[str, Any]:
    """The report dict from a ``__NEXT_DATA__`` document, or ``payload`` itself when it is a bare report."""
    report: dict[str, Any] = _as_dict(payload)
    if "props" in report:
        page = _as_dict(_as_dict(report.get("props")).get("pageProps"))
        report = _as_dict(page.get("report"))
    return report


def _header_team(report: dict[str, Any], key: str) -> dict[str, Any]:
    """``{side: game_header.<side>Team.<key>}``, e.g. the home and away team ids."""
    header = _as_dict(report.get("game_header"))
    return {side: _dig(header, f"{side}Team.{key}") for side in _SIDES}


def _sides(module: Any) -> list[tuple[str, dict[str, Any], dict[str, Any]]]:
    """``(side, team dict, side/team fill)`` for a module's ``homeTeam`` / ``awayTeam`` blocks."""
    out = []
    for side in _SIDES:
        team = _as_dict(_as_dict(module).get(f"{side}Team"))
        if team:
            fill = {"side": side, "team_id": team.get("teamId"), "team_abbreviation": team.get("teamAbbreviation")}
            out.append((side, team, fill))
    return out


def _header_rows(report: dict[str, Any]) -> list[dict[str, Any]]:
    header = _as_dict(report.get("game_header"))
    if not header:
        return []
    shots = _as_dict(report.get("shot_difficulty"))
    as_of = next((m.get("dataAsOf") for m in report.values() if isinstance(m, dict) and m.get("dataAsOf")), None)
    modules = [_as_dict(m).get("moduleType") for m in _records(header.get("reportModules"))]
    missing = [m for m in report.get("missingModules") or [] if isinstance(m, str)]
    return [
        _pluck(
            header,
            _HEADER,
            home_shot_summary=shots.get("homeTeamSummary"),
            away_shot_summary=shots.get("awayTeamSummary"),
            data_as_of=as_of,
            report_modules=",".join(m for m in modules if m) or None,
            missing_modules=",".join(missing) or None,
        )
    ]


def _spotlight_rows(report: dict[str, Any], game_id: Any) -> list[dict[str, Any]]:
    team_ids = _header_team(report, "teamId")
    rows = []
    gravity = _as_dict(report.get("gravity_spotlight"))
    for side in _SIDES:
        if gravity.get(f"{side}PlayerId") is None:
            continue
        row = {col: _dig(gravity, path.format(side=side)) for col, path in _GRAVITY_PATHS.items()}
        heat = _dig(gravity, f"{side}GravityHeatMap.heatmaps")
        row.update(module="gravity", side=side, team_id=team_ids[side])
        row["gravity_heat_maps"] = _json.dumps(heat, separators=(",", ":")) if heat is not None else None
        rows.append(row)
    for module, key, paths in (
        ("leverage", "LeverageSpotlight", _LEVERAGE_PATHS),
        ("defensive", "DefensiveSpotlight", _DEFENSIVE_PATHS),
    ):
        block = _as_dict(report.get(f"{module}_spotlight"))
        for side in _SIDES:
            rec = _as_dict(block.get(f"{side}{key}"))
            if rec:
                row = {col: _dig(rec, path) for col, path in paths.items()}
                rows.append({**row, "module": module, "side": side})
    return [{**r, "game_id": game_id} for r in rows]


def _top_set_rows(report: dict[str, Any], game_id: Any) -> list[dict[str, Any]]:
    rows = []
    tricodes = _header_team(report, "teamTricode")
    for side, team, metadata in _sides(report.get("team_top_sets")):
        fill = {**metadata, "team_abbreviation": tricodes[side]}  # this module carries only the team's full name
        for cluster in _records(team.get("clusters")):
            plays = _records(cluster.get("plays"))
            rows.append(
                _pluck(
                    cluster,
                    _TOP_SETS,
                    **fill,
                    game_id=game_id,
                    n_plays=len(plays),
                    plays=_json.dumps(plays, separators=(",", ":")),
                )
            )
    return rows


def _side_list_rows(module: Any, list_key: str, spec: dict[str, tuple], game_id: Any) -> list[dict[str, Any]]:
    """One row per element of each side's ``list_key`` list, numbered from 1 within the side."""
    rows = []
    for _, team, fill in _sides(module):
        for n, rec in enumerate(_records(team.get(list_key)), start=1):
            rows.append(_pluck(rec, spec, **fill, game_id=game_id, key_number=n))
    return rows


def _postgame(report: dict[str, Any], game_id: Any) -> dict[str, list[dict[str, Any]]]:
    def listed(module: str, key: str) -> list[dict[str, Any]]:
        return _records(_as_dict(report.get(module)).get(key))

    return {
        "header": _header_rows(report),
        "shots": [_pluck(s, _SHOTS, game_id=game_id) for s in listed("shot_difficulty", "shotDifficulty")],
        "moments": [_pluck(m, _MOMENTS, game_id=game_id) for m in listed("defining_moments", "definingMoments")],
        "top_performers": [
            _pluck(p, _TOP_PERFORMERS, game_id=game_id) for p in listed("top_performers", "topPerformers")
        ],
        "spotlights": _spotlight_rows(report, game_id),
        "top_sets": _top_set_rows(report, game_id),
    }


def _pregame(report: dict[str, Any], game_id: Any) -> dict[str, list[dict[str, Any]]]:
    matchup: list[dict[str, Any]] = []
    leaders: list[dict[str, Any]] = []
    for _, team, fill in _sides(report.get("team_matchup")):
        stats, ranks = _as_dict(team.get("stats")), _as_dict(team.get("ranks"))
        for stat_id, value in stats.items():
            matchup.append({**fill, "game_id": game_id, "stat_id": stat_id, "value": value, "rank": ranks.get(stat_id)})
    for _, team, fill in _sides(report.get("team_leaders")):
        team_stats = _as_dict(team.get("stats"))
        for stat_id, players in _as_dict(team.get("leaders")).items():
            leaders.extend(
                _pluck(rec, _TEAM_LEADERS, **fill, game_id=game_id, stat_id=stat_id, team_value=team_stats.get(stat_id))
                for rec in _records(players)
            )
    return {
        "header": _header_rows(report),
        "starters": _side_list_rows(report.get("starters"), "starters", _STARTERS, game_id),
        "injuries": _side_list_rows(report.get("injuries"), "injuries", _INJURIES, game_id),
        "players_to_watch": _side_list_rows(report.get("players_to_watch"), "players", _PLAYERS_TO_WATCH, game_id),
        "team_matchup": matchup,
        "team_leaders": leaders,
        "keys_to_game": _side_list_rows(report.get("keys_to_game"), "keys", _KEYS_TO_GAME, game_id),
        "top_sets": _top_set_rows(report, game_id),
    }


def parse_nba_game_report(payload: Any, *, pregame: bool = False, return_as_pandas: bool = False) -> dict[str, Any]:
    """Parse an NBA.com Inside the Game blueprint report into a dict of DataFrames.

    Never raises on a malformed or missing report: a payload without one (a game before 2026-27, a
    WNBA or unknown id, a pregame page after tip-off) or without a module gives that frame zero rows
    at its documented columns.

    Args:
        payload: The page's ``__NEXT_DATA__`` document (``props.pageProps.report`` is read), or the bare
            report dict that :func:`nba_game_report` returns with ``raw=True``.
        pregame: Parse a pregame report (``/blueprint/{game_id}/pregame``) into the pregame frames.
        return_as_pandas: Return pandas DataFrames instead of polars.

    Returns:
        A dict of DataFrames. Postgame (default): ``header`` (one row), ``shots`` (one row per shot),
        ``moments`` (the defining-moment clips), ``top_performers``, ``spotlights`` (one row per
        game x team x module, ``module`` in gravity / leverage / defensive, the module's components
        wide) and ``top_sets`` (one row per team play cluster). Pregame: ``header``, ``starters``,
        ``injuries``, ``players_to_watch``, ``team_matchup`` and ``team_leaders`` (long, one row per
        stat), ``keys_to_game`` and ``top_sets``. ``game_id`` is the 10-character string id; player
        and team ids are ``Int64``.

    Example:
        Parse a saved page::

            import json
            from sportsdataverse.nba.nba_inside_the_game import parse_nba_game_report

            frames = parse_nba_game_report(json.load(open("0022600300.json")))
            print(frames["shots"].select("shooter_last_name", "exp_fg_pct", "shot_made").head())

        See Also:
            * :func:`sportsdataverse.nba.nba_inside_the_game.nba_game_report` -- fetch and parse one game.
    """
    report = _report_of(payload)
    game_id = _as_dict(report.get("game_header")).get("gameId")
    specs = _PREGAME_FRAMES if pregame else _POSTGAME_FRAMES
    rows = (_pregame if pregame else _postgame)(report, game_id) if report else {}
    frames = {name: _frame(rows.get(name, []), spec) for name, spec in specs.items()}
    return {k: _pandas_ids(v) for k, v in frames.items()} if return_as_pandas else frames


def _fetch_report(game_id: str | int, *, pregame: bool, proxy: dict[str, str] | None) -> dict[str, Any]:
    """The page's report dict (``{}`` when the page has none), retried on the nba_stats env budget."""
    url = _URL.format(gid=_gid(game_id), suffix="/pregame" if pregame else "")
    proxy_url = (proxy or {}).get("https") or (proxy or {}).get("http")
    retries = _env_number("SDV_PY_NBA_STATS_RETRIES", "0", int)
    backoff = _env_number("SDV_PY_NBA_STATS_BACKOFF", "1.5", float)
    status = None
    for attempt in range(retries + 1):
        is_last = attempt == retries
        try:
            status, text = _curl_transport(url, {}, {}, proxy_url)
        except ImportError:  # curl_cffi missing: surface as-is
            raise
        except Exception as exc:
            if not is_last:
                _sleep(backoff * (attempt + 1))
                continue
            raise AssetFetchError(f"fetch failed: {url} (transport error): {exc}") from exc
        match = _NEXT_DATA_RE.search(text or "") if status == 200 else None
        if match:
            try:
                return _report_of(_json.loads(match.group(1)))
            except _json.JSONDecodeError:
                pass  # a truncated page: retried below like an Akamai challenge page
        if not 200 <= status < 300 and status not in _RETRYABLE_STATUSES:
            _check_status(url, status, text, label=f"fetch failed: {url}")  # 404 NoDataError, 400/422 ValueError
        if not is_last:
            _sleep(backoff * (attempt + 1))
    raise AssetFetchError(f"fetch failed: {url} answered HTTP {status} without a readable __NEXT_DATA__ script")


def nba_game_report(
    game_id: str | int,
    *,
    pregame: bool = False,
    raw: bool = False,
    return_as_pandas: bool = False,
    proxy: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Fetch and parse an NBA.com Inside the Game blueprint report for one game (2026-27 onward).

    Retrieves ``https://www.nba.com/inside-the-game/blueprint/{game_id}`` (``.../pregame`` with
    ``pregame=True``) through curl_cffi Chrome impersonation and parses the report in the page's
    ``__NEXT_DATA__`` with :func:`parse_nba_game_report`. The postgame report's ``shots`` frame is every
    shot in the game with its closest defender, contest distance and height, shooter speed, release
    time and expected FG%, with no qualifier; the spotlights carry one gravity, leverage and defensive
    player per team. Reports exist for 2026-27 games (preseason included); any other well-formed game
    id whose page has no report returns the empty frames. A pregame report is only served before tip-off.

    Retries follow ``SDV_PY_NBA_STATS_RETRIES`` (attempts beyond the first, default 0) and
    ``SDV_PY_NBA_STATS_BACKOFF`` (seconds, times the attempt number, default 1.5), as the other
    curl_cffi NBA fetchers do; the per-request timeout is ``SDV_PY_NBA_STATS_TIMEOUT`` (default 30).

    Args:
        game_id: NBA game id (int or str), zero-padded to 10 digits, e.g. ``"0022600300"``.
        pregame: Fetch the pregame report instead of the postgame one.
        raw: Return the bare report dict (``{}`` when the page has none) instead of DataFrames.
        return_as_pandas: Return pandas DataFrames instead of polars.
        proxy: Optional proxy dict in the ``requests`` ``proxies=`` shape; its ``https`` entry (falling
            back to ``http``) is passed to curl_cffi.

    Returns:
        The report dict when ``raw=True``; otherwise the dict of DataFrames described in
        :func:`parse_nba_game_report` (postgame: ``header``, ``shots``, ``moments``,
        ``top_performers``, ``spotlights``, ``top_sets``; pregame: ``header``, ``starters``,
        ``injuries``, ``players_to_watch``, ``team_matchup``, ``team_leaders``, ``keys_to_game``,
        ``top_sets``).

    Raises:
        ValueError: ``game_id`` is not one non-negative integer id of at most 10 digits (checked
            before any request), or the host answered HTTP 400 / 422.
        NoDataError: The host answered HTTP 404.
        AssetFetchError: The fetch failed: after the retries a transport error, a 408 / 429 / 500 /
            502-504, or a 200 without a readable ``__NEXT_DATA__`` script; at once any other error
            status, such as a 403 (an Akamai block reads as 403).
        ImportError: curl_cffi is not installed (``pip install curl_cffi``).

    Example:
        Every shot of a game, with its expected FG%::

            import polars as pl
            from sportsdataverse.nba.nba_inside_the_game import nba_game_report

            frames = nba_game_report("0022600300")
            shots = frames["shots"]
            print(shots.group_by("shooter_last_name").agg(pl.col("exp_fg_pct").mean()))

        The raw report, for a store::

            report = nba_game_report("0022600300", raw=True)

        See Also:
            * :func:`sportsdataverse.nba.nba_inside_the_game.nba_game_reports` -- many games, or a season.
            * :func:`sportsdataverse.nba.nba_live.nba_live_pbp` -- cdn.nba.com play-by-play for the
              same game id.
    """
    report = _fetch_report(game_id, pregame=pregame, proxy=proxy)
    if raw:
        return report
    return parse_nba_game_report(report, pregame=pregame, return_as_pandas=return_as_pandas)


def _scheduled_report_ids(schedule: pl.DataFrame, *, pregame: bool) -> list[str]:
    """Keep the first occurrence of each eligible game in schedule order."""
    status = 1 if pregame else 3
    games = schedule.filter(pl.col("game_status") == status)
    ids: list[str] = games["game_id"].unique(maintain_order=True).to_list()
    return ids


def nba_game_report_game_ids(season: int, *, pregame: bool = False) -> list[str]:
    """The season's game ids worth a blueprint request, from stats.nba.com's schedule.

    Reads :func:`sportsdataverse.nba.nba_stats.nba_stats_scheduleleaguev2` (preseason, regular season
    and NBA Cup games; stats.nba.com needs a residential connection) and keeps the finished games
    (``game_status`` 3) for postgame reports, or the scheduled ones (``game_status`` 1) for pregame. A
    pregame page is only served shortly before tip-off, so take the day's games (``game_date_est`` in
    :func:`sportsdataverse.nba.nba_stats.nba_stats_scheduleleaguev2`) rather than the whole pregame list.

    Args:
        season: Season END year, 2027 (= 2026-27) or later.
        pregame: Return the games not yet played instead of the finished ones.

    Returns:
        The 10-character game ids, in schedule order.

    Raises:
        ValueError: ``season`` is before 2027; no earlier season has blueprint reports.
        AssetFetchError: The schedule fetch failed (see
            :func:`sportsdataverse.nba.nba_stats.nba_stats_scheduleleaguev2`).
        NoDataError: The schedule request answered HTTP 404.

    Example:
        Finished 2026-27 games::

            from sportsdataverse.nba.nba_inside_the_game import nba_game_report_game_ids

            ids = nba_game_report_game_ids(2027)

        See Also:
            * :func:`sportsdataverse.nba.nba_inside_the_game.nba_game_report` -- one game's report.
            * :func:`sportsdataverse.nba.nba_inside_the_game.nba_game_reports` -- many games stacked.
    """
    from sportsdataverse.nba.nba_stats import nba_stats_scheduleleaguev2

    if season < NBA_GAME_REPORT_FIRST_SEASON:
        raise ValueError(f"blueprint reports start with season {NBA_GAME_REPORT_FIRST_SEASON} (2026-27), got {season}")
    sched = nba_stats_scheduleleaguev2(league_id="00", season=f"{season - 1}-{season % 100:02d}")
    return _scheduled_report_ids(sched, pregame=pregame)


def nba_game_reports(
    season: int | None = None,
    *,
    game_ids: list[str | int] | None = None,
    pregame: bool = False,
    return_as_pandas: bool = False,
    proxy: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Fetch blueprint reports for many games and stack each frame (2026-27 onward).

    One request per game, in order; a game without a report adds no rows. A failed fetch raises
    (set ``SDV_PY_NBA_STATS_RETRIES`` for long runs). A raw capture that stores one file per game
    should loop :func:`nba_game_report` with ``raw=True`` over :func:`nba_game_report_game_ids`
    instead, so one failure does not cost the season.

    Args:
        season: Season END year (2027 = 2026-27 or later). Used when ``game_ids`` is not given: the
            ids come from :func:`nba_game_report_game_ids`.
        game_ids: The games to fetch; overrides ``season``.
        pregame: Fetch pregame reports; needs ``game_ids``, since a pregame page is only served shortly
            before tip-off and a season's unplayed games would be mostly empty requests.
        return_as_pandas: Return pandas DataFrames instead of polars.
        proxy: Optional proxy dict, as in :func:`nba_game_report`.

    Returns:
        The same keys as :func:`nba_game_report`, each frame stacked across the games.

    Raises:
        ValueError: Neither ``season`` nor ``game_ids`` was given, ``pregame=True`` without
            ``game_ids``, ``season`` is before 2027, or a game id is malformed.
        NoDataError: A game page answered HTTP 404.
        AssetFetchError: A fetch failed after the retries (see :func:`nba_game_report`).
        ImportError: curl_cffi is not installed (``pip install curl_cffi``).

    Example:
        Two games' shots::

            from sportsdataverse.nba.nba_inside_the_game import nba_game_reports

            frames = nba_game_reports(game_ids=["0022600300", "0012600057"])
            print(frames["shots"].height)

        A season so far (about 1,300 requests at the end of the season)::

            frames = nba_game_reports(2027)

        See Also:
            * :func:`sportsdataverse.nba.nba_inside_the_game.nba_game_report` -- one game, or its raw report.
            * :func:`sportsdataverse.nba.nba_inside_the_game.nba_game_report_game_ids` -- the season's ids.
    """
    if game_ids is None:
        if pregame:
            raise ValueError("pregame reports need game_ids: a pregame page is only served shortly before tip-off")
        if season is None:
            raise ValueError("pass a season (END year, 2027 on) or game_ids")
        game_ids = list(nba_game_report_game_ids(season))
    # An integer and its zero-padded spelling denote the same game and player rows.
    distinct = dict.fromkeys(_gid(gid) for gid in game_ids)
    per_game = [nba_game_report(gid, pregame=pregame, proxy=proxy) for gid in distinct]
    specs = _PREGAME_FRAMES if pregame else _POSTGAME_FRAMES
    frames = {name: pl.concat([f[name] for f in per_game] or [_frame([], spec)]) for name, spec in specs.items()}
    return {k: _pandas_ids(v) for k, v in frames.items()} if return_as_pandas else frames
