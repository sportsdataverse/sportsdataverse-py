"""Pure HockeyTech parsers: parsed JSON (dict/list) -> snake_cased polars frame.

No network here -- tests drive these from captured fixtures. Every parser
tolerates empty/None payloads by returning a zero-row frame.
"""

from __future__ import annotations

import re
import sys
from datetime import date
from typing import Any, Dict, List, Literal, Optional, Protocol, overload

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _cast_id_columns, _documented_empty, _is_missing, _pandas_ids
from sportsdataverse._parser_common import _json_normalize
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _data_only, _dict_only


def _snake_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename all columns to snake_case and deduplicate by keeping the first occurrence."""
    seen: dict[str, int] = {}
    new_cols: list[str] = []
    for c in df.columns:
        snake = underscore(str(c)).replace(".", "_").replace("__", "_")
        if snake in seen:
            # suffix subsequent duplicates so polars doesn't raise on non-unique columns
            seen[snake] += 1
            snake = f"{snake}_{seen[snake]}"
        else:
            seen[snake] = 0
        new_cols.append(snake)
    df.columns = new_cols
    return df


@overload
def _to_frame(
    records: list[dict[str, Any]],
    return_as_pandas: Literal[False],
    *,
    parser: str | None = None,
    stacklevel: int = 4,
) -> pl.DataFrame: ...


@overload
def _to_frame(
    records: list[dict[str, Any]], return_as_pandas: Literal[True], *, parser: str | None = None, stacklevel: int = 4
) -> pd.DataFrame: ...


@overload
def _to_frame(
    records: list[dict[str, Any]], return_as_pandas: bool, *, parser: str | None = None, stacklevel: int = 4
) -> pl.DataFrame | pd.DataFrame: ...


def _to_frame(
    records: list[dict[str, Any]], return_as_pandas: bool, *, parser: str | None = None, stacklevel: int = 4
) -> pl.DataFrame | pd.DataFrame:
    """Flatten ``records`` to a frame with every id Int64 (task 5.2).

    ``parser`` names the public parser in an id-refusal warning; it defaults to the calling function's name, and
    the warning points at that parser's caller (R988-7). ``stacklevel`` counts from the cast: 4 reaches the
    caller of an undecorated parser, 5 the caller of one wrapped by a decorator (``_documented_empty``,
    ``_data_only``, ``_dict_only``) (R989).
    """
    parser = parser or sys._getframe(1).f_code.co_name
    pdf = _json_normalize(records or [], sep="_")
    pdf = _snake_columns(pdf)
    for col in [c for c in pdf.columns if pd.api.types.is_object_dtype(pdf[c].dtype)]:
        # The feed sometimes ships one field as 0 in one row and "1" in the next (gamebygame
        # ``plus_minus``); pyarrow rejects such a column, so a mixed scalar column becomes strings.
        # A missing cell (pandas 2.3 fills a missing key with NaN) is neither a kind nor stringified: str(NaN)
        # is "nan", which makes the id cast refuse the column.
        kinds = {type(v) for v in pdf[col] if isinstance(v, (int, float, str, bool)) and not _is_missing(v)}
        if len(kinds) > 1 and str in kinds:
            pdf[col] = pdf[col].map(
                lambda v: None if _is_missing(v) else str(v) if isinstance(v, (int, float, bool)) else v
            )
    if not len(pdf):
        return pdf if return_as_pandas else pl.DataFrame()
    # every id Int64 from the raw integer (task 5.2: B-H5, B-L72); a text id is refused and keeps its dtype.
    # The pandas frame carries the same ids as pandas' nullable Int64, never float64 (R988-2).
    out = _cast_id_columns(pl.from_pandas(pdf), f"HockeyTech {parser}", stacklevel=stacklevel)
    return _pandas_ids(out, pdf) if return_as_pandas else out


def _sitekit(payload: Any, key: str) -> Any:
    # A body that is not an object (a list, an error string) has no SiteKit: zero rows (A-L17).
    site = payload.get("SiteKit") if isinstance(payload, dict) else None
    return site.get(key) if isinstance(site, dict) else None


def _derive_season_year(name: str) -> Optional[int]:
    """End year of a season name; the first rule that matches wins.

    1. ``YYYY-YYYY`` / ``YYYY-YY`` (``-`` or ``/``, spaces allowed): "2025-2026", "2025/26",
       "2026 - 27" -> 2026, 2026, 2027. A two-digit tail takes the start's century, +100 when
       that falls below the start ("1999-00" -> 2000).
    2. ``YY-ZZ`` with ZZ = YY + 1: "26-27 Regular Season" -> 2027.
    3. The first standalone 4-digit token: a year in 1950..(this year + 2) is itself; else a
       compact span ``YYZZ`` with ZZ = YY + 1 is its end year ("CCHL 2425 Special Events" -> 2025).

    A two-digit end year is 20ZZ, or 19ZZ when 20ZZ is past this year + 2. A result outside
    1950..(this year + 2), or a name none of the rules match ("19 Tie Break"), is None.
    """
    latest = date.today().year + 2

    def two_digit_end(zz: int) -> int:
        return 2000 + zz if 2000 + zz <= latest else 1900 + zz

    name = name or ""
    yr = None
    m = re.search(r"(\d{4})\s*[-/]\s*(\d{4}|\d{2})(?!\d)", name)
    short = re.search(r"(?<!\d)(\d{2})\s*[-/]\s*(\d{2})(?!\d)", name)
    token = re.search(r"(?<!\d)(\d{4})(?!\d)", name)
    if m:
        start, tail = int(m.group(1)), m.group(2)
        yr = int(tail) if len(tail) == 4 else (start // 100) * 100 + int(tail)
        yr = yr + 100 if yr < start else yr
    elif short and (int(short.group(1)) + 1) % 100 == int(short.group(2)):
        yr = two_digit_end(int(short.group(2)))
    elif token:
        t = int(token.group(1))
        if 1950 <= t <= latest:
            yr = t
        elif (t // 100 + 1) % 100 == t % 100:
            yr = two_digit_end(t % 100)
    return yr if yr is not None and 1950 <= yr <= latest else None


def _game_type_label(name: str) -> str:
    """Game type of a season name; the first case-insensitive match wins.

    ``pre[- ]?season`` -> preseason ("2025-26 Preseason Exhibition" stays a preseason),
    ``playoff|post`` -> playoffs, ``exhibition`` -> exhibition, anything else regular.
    """
    n = (name or "").lower()
    if re.search(r"pre[- ]?season", n):
        return "preseason"
    if re.search(r"playoff|post", n):
        return "playoffs"
    if "exhibition" in n:
        return "exhibition"
    return "regular"


# A name spanning two years ("2025-26", "2025/2026", "2026 - 27", "26-27"). Shared with
# resolve_season_id's ranking; no lookaround, so polars can run it too.
TWO_YEAR_NAME_RE = r"\d{2}\s*[-/]\s*\d{2}"


_SCOREBAR_RENAME = {
    "ID": "game_id",
    "GameDateISO8601": "game_date",
    "GameStatusStringLong": "game_status",
    "HomeLongName": "home_team",
    "HomeID": "home_team_id",
    "HomeGoals": "home_score",
    "VisitorLongName": "away_team",
    "VisitorID": "away_team_id",
    "VisitorGoals": "away_score",
    "venue_name": "venue",
    "SeasonID": "season_id",
    "game_type": "game_type",
}

# The same columns from ``modulekit/schedule``, the season-scoped view.
_SCHEDULE_RENAME = {
    "game_id": "game_id",
    "GameDateISO8601": "game_date",
    "game_status": "game_status",
    "home_team_name": "home_team",
    "home_team": "home_team_id",
    "home_goal_count": "home_score",
    "visiting_team_name": "away_team",
    "visiting_team": "away_team_id",
    "visiting_goal_count": "away_score",
    "venue_name": "venue",
    "season_id": "season_id",
    "game_type": "game_type",
}


@overload
def parse_schedule(
    payload: Any, return_as_pandas: Literal[False] = False, season_id: int | None = None
) -> pl.DataFrame: ...


@overload
def parse_schedule(payload: Any, return_as_pandas: Literal[True], season_id: int | None = None) -> pd.DataFrame: ...


@overload
def parse_schedule(
    payload: Any, return_as_pandas: bool, season_id: int | None = None
) -> pl.DataFrame | pd.DataFrame: ...


def parse_schedule(
    payload: Any, return_as_pandas: bool = False, season_id: Optional[int] = None
) -> pl.DataFrame | pd.DataFrame:
    """Parse a HockeyTech ``modulekit/schedule`` or ``modulekit/scorebar`` JSON payload.

    One row per game. ``schedule`` (``SiteKit.Schedule``) is the season-scoped view the
    ``<league>_schedule`` functions call; a ``scorebar`` payload (``SiteKit.Scorebar``)
    maps onto the same columns.

    Args:
        payload: The parsed JSON reply.
        return_as_pandas: Return a pandas DataFrame instead of polars.
        season_id: Keep only this season's games. ``scorebar`` ignores the ``season_id`` it
            is sent and returns every season in its date window.

    Returns:
        polars.DataFrame: One row per game: ``game_id``, ``game_date``, ``game_status``,
            ``home_team`` / ``home_team_id`` / ``home_score``, ``away_team`` / ``away_team_id`` /
            ``away_score``, ``venue``, ``season_id`` and ``game_type``. An empty or None payload,
            or a filter that keeps nothing, gives zero rows with these columns (the ``*_id`` columns
            Int64, the rest String); it
            never raises. A pandas DataFrame when ``return_as_pandas`` is True.
    """
    games, rename = _sitekit(payload, "Schedule"), _SCHEDULE_RENAME
    if not games:
        games, rename = _sitekit(payload, "Scorebar") or [], _SCOREBAR_RENAME
    rows = [{new: g.get(old) for old, new in rename.items()} for g in games]
    if season_id is not None:
        rows = [r for r in rows if str(r["season_id"]) == str(season_id)]
    if not rows:
        empty = _cast_id_columns(
            pl.DataFrame(schema=dict.fromkeys(_SCHEDULE_RENAME.values(), pl.String)), "HockeyTech parse_schedule"
        )
        return _pandas_ids(empty) if return_as_pandas else empty
    return _to_frame(rows, return_as_pandas)


@overload
def parse_standings(payload: Any, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...


@overload
def parse_standings(payload: Any, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


@overload
def parse_standings(payload: Any, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...


def parse_standings(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a HockeyTech ``modulekit/standings`` JSON payload into a flat frame.

    The payload is a top-level LIST of section dicts, each containing a
    ``sections`` list with ``data`` items whose ``row`` key holds the per-team
    stats dict. Returns a :class:`polars.DataFrame` by default; pass
    ``return_as_pandas=True`` for a :class:`pandas.DataFrame`. An empty/None
    payload returns a zero-row frame of the same type, never raises.
    """
    rows: List[Dict[str, Any]] = []
    sections = payload if isinstance(payload, list) else (payload or {}).get("sections", [])
    for sec in sections or []:
        if not isinstance(sec, dict):
            continue
        for blk in sec.get("sections", [sec]):
            for item in blk.get("data", []) or []:
                r = item.get("row") if isinstance(item, dict) else None
                if isinstance(r, dict):
                    rows.append(r)
    df = _to_frame(rows, False)
    # Rename raw keys -> required column names:
    # - "rank" -> "team_rank"  (standings position integer already present)
    # - "name" -> "team"       (long team name)
    # NOTE: "regulation_wins" is intentionally NOT renamed to "wins".
    # The PWHL uses a 3-2-1-0 points system; "wins" must be TOTAL wins
    # (regulation + non-regulation), not just regulation wins.
    ren = {
        "rank": "team_rank",
        "name": "team",
    }
    df = df.rename({k: v for k, v in ren.items() if k in df.columns})
    # Compute total wins = regulation_wins + non_reg_wins (both are integer strings)
    if "regulation_wins" in df.columns and "non_reg_wins" in df.columns:
        df = df.with_columns(
            (
                pl.col("regulation_wins").cast(pl.Int64, strict=False)
                + pl.col("non_reg_wins").cast(pl.Int64, strict=False)
            ).alias("wins")
        )
    return _pandas_ids(df) if return_as_pandas else df


@overload
def parse_teams(payload: Any, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...


@overload
def parse_teams(payload: Any, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


@overload
def parse_teams(payload: Any, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...


@_documented_empty("autodoc/pwhl/pwhl_teams")
def parse_teams(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a HockeyTech ``modulekit/teamsbyseason`` JSON payload into a flat frame.

    Returns a :class:`polars.DataFrame` by default; pass ``return_as_pandas=True``
    for a :class:`pandas.DataFrame`. An empty/None payload returns a zero-row
    frame of the same type, never raises.
    """
    raw = _sitekit(payload, "Teamsbyseason") or []
    rows: List[Dict[str, Any]] = []
    for t in raw:
        rows.append(
            {
                "team_name": t.get("name"),
                "team_id": t.get("id"),
                "team_code": t.get("code"),
                "team_nickname": t.get("nickname"),
                "team_label": t.get("city"),
                "division": t.get("division_id") or t.get("division"),
                "team_logo": t.get("team_logo_url") or t.get("logo"),
            }
        )
    return _to_frame(rows, return_as_pandas, stacklevel=5)


@overload
def parse_roster(payload: Any, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...


@overload
def parse_roster(payload: Any, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


@overload
def parse_roster(payload: Any, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...


def parse_roster(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a HockeyTech ``modulekit/roster`` JSON payload into a flat frame.

    Returns a :class:`polars.DataFrame` by default; pass ``return_as_pandas=True``
    for a :class:`pandas.DataFrame`. An empty/None payload returns a zero-row
    frame of the same type, never raises.

    List-valued fields (e.g. ``draftinfo``) are dropped before normalization
    because ``pd.json_normalize`` cannot flatten bare lists.
    """
    raw = _sitekit(payload, "Roster") or []
    rows: List[Dict[str, Any]] = []
    for player in raw:
        if not isinstance(player, dict):
            # Intentionally skip non-dict entries (e.g. the coaching-staff sub-list);
            # the result frame contains players only.
            continue
        rows.append({k: v for k, v in player.items() if not isinstance(v, list)})
    return _to_frame(rows, return_as_pandas)


def _player(d: Any) -> dict:
    """Extract a flat player dict from a raw player sub-object (or None)."""
    d = d or {}
    return {
        # the feed writes id 0 for nobody: a bench minor's taker, an empty net's goalie
        "id": None if d.get("id") in (0, "0", "") else d.get("id"),
        "first": d.get("firstName"),
        "last": d.get("lastName"),
        "pos": d.get("position"),
    }


def _str_or_none(v: Any) -> Optional[str]:
    """Return str(v) if v is not None/empty, else None."""
    if v is None:
        return None
    s = str(v)
    return s if s else None


def _parse_pbp_a(events: List[Any], game_id: Any = None) -> List[Dict[str, Any]]:
    """Convert a list of raw HockeyTech dialect-a event dicts to flat row dicts."""
    rows: List[Dict[str, Any]] = []
    for e in events:
        if not isinstance(e, dict):
            continue
        ev = e.get("event")
        d = e.get("details") or {}

        # period is always a dict {"id": "1", ...} in dialect a
        period_raw = d.get("period")
        if isinstance(period_raw, dict):
            period = period_raw.get("id")
        else:
            period = period_raw

        # Normalize team_id to string to avoid mixed int/str column dtype; the frame exit casts it to Int64
        # A penalty shot names its team in "shooter_team" and a shootout attempt in "shooterTeam", both as objects.
        shooter_team = d.get("shooter_team") or d.get("shooterTeam") or {}
        raw_team = d.get("team_id") or d.get("shooterTeamId") or d.get("teamId") or shooter_team.get("id")
        base: Dict[str, Any] = {
            "game_id": game_id,
            "event": ev,
            "team_id": _str_or_none(raw_team),
            "period_of_game": period,
            "time_of_period": d.get("time"),
            "x_coord": d.get("xLocation"),
            "y_coord": d.get("yLocation"),
            # defaults — overridden below per event type
            "player_id": None,
            "player_name_first": None,
            "player_name_last": None,
            "player_position": None,
            "goal": None,
            "is_goal_twin": False,
            "goalie_id": None,
            "goalie_first": None,
            "goalie_last": None,
            "goalie_out_id": None,
            "goalie_out_first": None,
            "goalie_out_last": None,
        }

        if ev in ("shot", "blocked_shot", "penaltyshot", "shootout"):
            sh = _player(d.get("shooter"))
            gl = _player(d.get("goalie"))
            scored = bool(d.get("isGoal")) and ev != "blocked_shot"
            base.update(
                {
                    "player_id": sh["id"],
                    "player_name_first": sh["first"],
                    "player_name_last": sh["last"],
                    "player_position": sh["pos"],
                    "player_team_id": d.get("shooterTeamId") or _str_or_none(shooter_team.get("id")),
                    "event_type": d.get("shotType"),
                    "shot_quality": d.get("shotQuality"),
                    "goal": scored,
                    # The feed emits BOTH a shot (or penalty shot) row with isGoal=true and a goal row
                    # for every goal; flag the twin so callers can dedupe. A shootout goal has no goal row.
                    "is_goal_twin": scored and ev != "shootout",
                    "goalie_id": gl["id"],
                    "goalie_first": gl["first"],
                    "goalie_last": gl["last"],
                }
            )
            if ev == "blocked_shot":
                bl = _player(d.get("blocker"))
                base.update(
                    {
                        "player_two_id": bl["id"],
                        "player_two_name_first": bl["first"],
                        "player_two_name_last": bl["last"],
                        "player_two_position": bl["pos"],
                    }
                )
        elif ev == "goal":
            sc = _player(d.get("scoredBy"))
            assists = d.get("assists") or []
            props = d.get("properties") or {}
            team_id = _str_or_none((d.get("team") or {}).get("id")) or base["team_id"]
            base.update(
                {
                    "player_id": sc["id"],
                    "player_name_first": sc["first"],
                    "player_name_last": sc["last"],
                    "player_position": sc["pos"],
                    "team_id": team_id,
                    "goal": True,
                    "empty_net": props.get("isEmptyNet"),
                    "game_winner": props.get("isGameWinningGoal"),
                    "penalty_shot": props.get("isPenaltyShot"),
                    "insurance": props.get("isInsuranceGoal"),
                    "short_handed": props.get("isShortHanded"),
                    "power_play": props.get("isPowerPlay"),
                }
            )
            # Fix 3: assist player names AND positions (player_two = primary, player_three = secondary)
            assist_names = ["two", "three"]
            for i, a in enumerate(assists[:2]):
                pa = _player(a)
                base[f"player_{assist_names[i]}_id"] = pa["id"]
                base[f"player_{assist_names[i]}_name_first"] = pa["first"]
                base[f"player_{assist_names[i]}_name_last"] = pa["last"]
                base[f"player_{assist_names[i]}_position"] = pa["pos"]
            # Fix 1 & 2: word ordinals, include _position for each plus/minus slot, cap at 5
            _ORDINALS = ["one", "two", "three", "four", "five"]
            for sign, key in (("plus", "plus_players"), ("minus", "minus_players")):
                for j, p in enumerate((d.get(key) or [])[:5]):
                    ord_name = _ORDINALS[j]
                    pp = _player(p)
                    base[f"{sign}_player_{ord_name}_id"] = pp["id"]
                    base[f"{sign}_player_{ord_name}_first"] = pp["first"]
                    base[f"{sign}_player_{ord_name}_last"] = pp["last"]
                    base[f"{sign}_player_{ord_name}_position"] = pp["pos"]
        elif ev == "faceoff":
            hp = _player(d.get("homePlayer"))
            vp = _player(d.get("visitingPlayer"))
            base.update(
                {
                    "player_id": hp["id"],
                    "player_name_first": hp["first"],
                    "player_name_last": hp["last"],
                    "player_position": hp["pos"],
                    "player_two_id": vp["id"],
                    "player_two_name_first": vp["first"],
                    "player_two_name_last": vp["last"],
                    "player_two_position": vp["pos"],
                    "home_win": d.get("homeWin"),
                }
            )
        elif ev == "hit":
            pl_info = _player(d.get("player"))
            on = _player(d.get("onPlayer"))
            base.update(
                {
                    "player_id": pl_info["id"],
                    "player_name_first": pl_info["first"],
                    "player_name_last": pl_info["last"],
                    "player_position": pl_info["pos"],
                    "player_two_id": on["id"],
                    "player_two_name_first": on["first"],
                    "player_two_name_last": on["last"],
                    "player_two_position": on["pos"],
                    "team_id": _str_or_none(d.get("teamId")) or base["team_id"],
                }
            )
        elif ev == "penalty":
            # Fix 5: match fastRhockey -- servedBy is primary (player_id), takenBy is secondary (player_two_*)
            sb = _player(d.get("servedBy"))
            tb = _player(d.get("takenBy"))
            against = d.get("againstTeam") or {}
            base.update(
                {
                    "player_id": sb["id"],
                    "player_name_first": sb["first"],
                    "player_name_last": sb["last"],
                    "player_position": sb["pos"],
                    "player_two_id": tb["id"],
                    "player_two_name_first": tb["first"],
                    "player_two_name_last": tb["last"],
                    "player_two_position": tb["pos"],
                    "team_id": _str_or_none(against.get("id")),
                    "penalty_length": d.get("minutes"),
                    "event_type": d.get("description"),
                    "power_play": "1" if d.get("isPowerPlay") else "0",
                }
            )
        elif ev == "goalie_change":
            gc = _player(d.get("goalieComingIn"))
            out = _player(d.get("goalieGoingOut"))
            base.update(
                {
                    "goalie_id": gc["id"],
                    "goalie_first": gc["first"],
                    "goalie_last": gc["last"],
                    "goalie_out_id": out["id"],
                    "goalie_out_first": out["first"],
                    "goalie_out_last": out["last"],
                }
            )

        rows.append(base)
    return rows


def _parse_pbp_b(events: List[Any], game_id: Any = None) -> List[Dict[str, Any]]:
    """Convert a list of raw HockeyTech dialect-b event dicts to flat row dicts.

    Dialect b covers OHL, WHL, and QMJHL.  Despite the league registry marking
    these as ``"hockeytech_b"``, live API inspection (2026-06-09) confirmed that
    these leagues emit the **same** nested ``{"event": ..., "details": {...}}``
    structure as dialect-a (PWHL/AHL) -- just served via their own
    ``client_code`` / ``api_key`` / host.

    Event-type coverage vs dialect a:

    - ``goalie_change`` -- identical keys (``goalieComingIn``, ``goalieGoingOut``,
      ``team_id``, ``period``, ``time``).
    - ``faceoff`` -- identical keys (``homePlayer``, ``visitingPlayer``,
      ``xLocation``, ``yLocation``, ``homeWin``).
    - ``shot`` -- identical keys (``shooter``, ``goalie``, ``shooterTeamId``,
      ``isGoal``, ``shotType``, ``shotQuality``, ``xLocation``, ``yLocation``).
    - ``penalty`` -- identical keys (``takenBy``, ``servedBy``, ``againstTeam``,
      ``minutes``, ``description``, ``isPowerPlay``); additionally carries
      ``isBench`` (junior leagues).
    - ``goal`` -- identical keys (``scoredBy``, ``assists``, ``properties``,
      ``plus_players``, ``minus_players``, ``xLocation``, ``yLocation``).
    - ``hit`` -- identical keys (``player``, ``teamId``); may appear in some
      junior games.
    - ``blocked_shot`` -- identical keys; may appear in some junior games.
    - ``timeout`` -- junior-specific event with keys ``teamId``,
      ``timeoutLength``, ``callingCoach``; kept with raw event name
      ``"timeout"`` (no dialect-a equivalent).

    All events are processed through :func:`_parse_pbp_a` since the wire format
    is identical.  The ``"timeout"`` event type is handled by the default
    (identity) branch in ``_parse_pbp_a``, which emits a row with
    ``event="timeout"`` and ``player_id=None`` -- consistent with how
    ``_parse_pbp_a`` handles unrecognized event types.
    """
    return _parse_pbp_a(events, game_id=game_id)


@_data_only
def parse_pbp(
    payload: Any,
    pbp_style: str = "hockeytech_a",
    game_id: Any = None,
    return_as_pandas: bool = False,
) -> Any:
    """Parse a HockeyTech play-by-play payload into a flat frame.

    Returns a :class:`polars.DataFrame` by default (one row per event);
    pass ``return_as_pandas=True`` for a :class:`pandas.DataFrame`.
    An empty/None payload returns a zero-row frame, never raises.

    Goal double-rowing: the HockeyTech feed emits TWO rows for (nearly) every
    goal — the ``goal`` event itself plus a twin ``shot`` event for the same
    play (the feed's ``isGoal`` flag). The shot rows alone match the official
    boxscore shots-on-goal totals (goal twins included), so neither row is
    dropped; instead the twin shot row carries ``is_goal_twin = True``. For a
    deduplicated event stream (e.g. an xG training corpus), drop rows with
    ``is_goal_twin == True`` and keep the ``goal`` rows; for boxscore-consistent
    SOG counts, count the ``shot`` rows as-is. A scored penalty shot is a twin
    too. A scored shootout attempt has ``goal`` True and no ``goal`` row, so it is
    not a twin: filter on ``event`` to leave shootouts out of a goal count.

    Second player: ``player_two_*`` is the blocker on a ``blocked_shot``, the visiting
    taker on a ``faceoff`` (``player_*`` is the home taker, ``home_win`` says who won),
    the player hit on a ``hit``, the first assist on a ``goal``, and the player who took
    a ``penalty`` (``player_*`` served it; a bench minor has no taker). A
    ``goalie_change`` row names the goalie coming in (``goalie_*``) or going out
    (``goalie_out_*``).

    Args:
        payload: A list of event dicts as returned by the HockeyTech API
            ``gameCenterPlayByPlay`` endpoint.  Both dialect-a and
            dialect-b payloads are lists of ``{"event": ..., "details":
            {...}}`` dicts.
        pbp_style: Dialect flag.  ``"hockeytech_a"`` (PWHL/AHL) and
            ``"hockeytech_b"`` (OHL/WHL/QMJHL) are both supported.
            Dialect b uses the same nested wire format as dialect a; the
            distinction exists at the league-registry level (different
            client codes / API keys / hosts) but not in the JSON schema.
        game_id: Optional game identifier echoed onto every row as
            ``game_id``.
        return_as_pandas: If ``True``, return a :class:`pandas.DataFrame`
            instead of a :class:`polars.DataFrame`.
    """
    events: List[Any] = payload if isinstance(payload, list) else []
    if pbp_style == "hockeytech_b":
        rows = _parse_pbp_b(events, game_id=game_id)
    else:
        rows = _parse_pbp_a(events, game_id=game_id)
    frame = _to_frame(rows, return_as_pandas, stacklevel=5)
    # no goalie left the ice: the names are all missing and pandas makes them numbers, which breaks a concat of games
    names = [c for c in ("goalie_out_first", "goalie_out_last") if c in frame.columns]
    if return_as_pandas:
        return frame.astype(dict.fromkeys(names, object))
    return frame.with_columns(pl.col(names).cast(pl.String))


def mmss_to_seconds(value: Any) -> Optional[int]:
    """Convert a ``'MM:SS'`` clock string to total seconds.

    Returns ``None`` for ``None`` or empty string inputs.  Countdown-clock
    values (e.g. ``'03:16'``) are converted exactly as supplied -- the caller
    is responsible for any inversion logic.

    Examples:
        Quick start::

            mmss_to_seconds("03:16")
            196
            mmss_to_seconds("00:00")
            0
            mmss_to_seconds(None) is None
            True
    """
    if value in (None, ""):
        return None
    try:
        m, s = str(value).split(":")
        return int(m) * 60 + int(s)
    except (ValueError, AttributeError):
        return None


def _never_closed(shift: dict[str, Any], shifts: list[dict[str, Any]]) -> bool:
    """Whether a shift the feed ends at ``"00:00"`` was in fact never closed.

    The league used to leave ``end_time`` empty on such a shift. It now also writes ``"00:00"``, which keeps the player
    on the ice until the period ends. A player can't start another shift during one that is still running, so a later
    start in the same period gives it away. A shift from the opening faceoff (``"20:00"``) is left alone: those are
    goalies who played the whole period and carry a stray second entry.
    """
    start = mmss_to_seconds(shift.get("start_time"))
    if not start or start == 1200 or mmss_to_seconds(shift.get("end_time")) != 0:
        return False
    # a phantom entry starts at "00:00", so 0 is not a later shift
    return any(
        other.get("period") == shift.get("period") and 0 < (mmss_to_seconds(other.get("start_time")) or 0) < start
        for other in shifts
    )


@_documented_empty("autodoc/pwhl/pwhl_game_shifts")
def parse_shifts(payload: Any, game_id: Any = None, return_as_pandas: bool = False) -> Any:
    """Parse a HockeyTech ``modulekit/gameshifts`` JSON payload into a flat frame.

    One row per player-shift stint.  Returns a :class:`polars.DataFrame` by
    default; pass ``return_as_pandas=True`` for a :class:`pandas.DataFrame`.
    An empty/None payload returns a zero-row frame of the same type, never
    raises.

    The shift clock is a **countdown** within the period (``start_time >
    end_time``).  ``start_s`` and ``end_s`` are the raw countdown values
    converted to seconds -- so ``start_s >= end_s`` for every row.

    A shift the league never closed has an empty ``end_time``, a ``"00:00"``
    ``length`` and a null ``end_s``. The feed also writes such a shift as if it
    ran to the end of the period; when the same player starts another shift
    later in that period, it is returned as never closed.

    Args:
        payload: The parsed JSON dict from the HockeyTech ``gameshifts``
            endpoint (keyed under ``SiteKit.Gameshifts``).
        game_id: Optional game identifier echoed onto every row as ``game_id``.
        return_as_pandas: If ``True``, return a :class:`pandas.DataFrame`
            instead of a :class:`polars.DataFrame`.
    """
    gs = _sitekit(payload, "Gameshifts") or {}
    rows: List[Dict[str, Any]] = []
    for side in ("home", "visitor"):
        for player in gs.get(side, []) or []:
            shifts = player.get("shifts", []) or []
            for sh in shifts:
                if _never_closed(sh, shifts):
                    sh = {**sh, "end_time": "", "length": "00:00"}
                rows.append(
                    {
                        "game_id": game_id,
                        "player_id": player.get("player_id"),
                        "first_name": player.get("first_name"),
                        "last_name": player.get("last_name"),
                        "jersey_number": player.get("jersey_number"),
                        "home": int(player.get("home", 1 if side == "home" else 0)),
                        "period": int(sh.get("period")) if sh.get("period") else None,
                        "start_time": sh.get("start_time"),
                        "end_time": sh.get("end_time"),
                        "length": sh.get("length"),
                        "start_s": mmss_to_seconds(sh.get("start_time")),
                        "end_s": mmss_to_seconds(sh.get("end_time")),
                        "goal_on_shift": int(sh.get("goal_on_shift", 0) or 0),
                        "penalty_on_shift": int(sh.get("penalty_on_shift", 0) or 0),
                    }
                )
    # Both are whole seconds, but before any shift has ended end_s is all null and has no type of its own.
    df = _to_frame(rows, False, stacklevel=5)
    df = df.with_columns(pl.col(c).cast(pl.Int64) for c in ("start_s", "end_s") if c in df.columns)
    return _pandas_ids(df) if return_as_pandas else df


@overload
def parse_player_stats(payload: Any, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...


@overload
def parse_player_stats(payload: Any, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


@overload
def parse_player_stats(payload: Any, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...


def parse_player_stats(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a HockeyTech ``modulekit/player`` (seasonstats) JSON payload.

    ``SiteKit.Player`` is a dict with keys ``regular``, ``exhibition``, and
    ``playoff``, each holding a list of per-season stat rows.  All sub-lists
    are concatenated; a ``stat_type`` column is added to identify the source
    list.

    Returns a :class:`polars.DataFrame` by default; pass ``return_as_pandas=True``
    for a :class:`pandas.DataFrame`. An empty/None payload returns a zero-row
    frame of the same type, never raises.
    """
    player = _sitekit(payload, "Player") or {}
    rows: List[Dict[str, Any]] = []
    for stat_type in ("regular", "exhibition", "playoff"):
        sub = player.get(stat_type) if isinstance(player, dict) else None
        for season in sub or []:
            if not isinstance(season, dict):
                continue
            # Coerce all scalar values to str to avoid mixed int/str dtype errors
            # when the "Total" summary rows use numeric types for fields that are
            # otherwise string-valued (e.g. max_start_date, veteran_status).
            row: Dict[str, Any] = {
                k: (str(v) if v is not None and not isinstance(v, (list, dict)) else v) for k, v in season.items()
            }
            row["stat_type"] = stat_type
            rows.append(row)
    return _to_frame(rows, return_as_pandas)


def parse_leaders(payload: Any, return_as_pandas: bool = False) -> Any:
    """Parse a HockeyTech leaders payload into a flat frame.

    Handles two payload shapes:

    1. ``SiteKit.Statviewtype`` -- a list of flat player dicts (the standard
       ``modulekit/statviewtype`` endpoint used by fastRhockey).
    2. A top-level ``skaters``/``goalies`` dict of stat-category objects, each
       carrying a ``results`` list (as seen in the captured fixture
       ``pwhl_leaders_5.json``).

    Returns a :class:`polars.DataFrame` by default. An empty/None payload or
    a fixture with empty result lists returns a zero-row frame without raising.
    """
    rows: List[Dict[str, Any]] = []

    # Shape 1: SiteKit.Statviewtype (standard modulekit endpoint)
    stat_view = _sitekit(payload, "Statviewtype")
    if stat_view is not None:
        for p in stat_view or []:
            if isinstance(p, dict):
                rows.append(p)
        return _to_frame(rows, return_as_pandas)

    # Shape 2: top-level skaters/goalies categories (leadersExtended-style)
    top = payload if isinstance(payload, dict) else {}
    for pos_key in ("skaters", "goalies"):
        pos_data = top.get(pos_key)
        if not isinstance(pos_data, dict):
            continue
        for cat_val in pos_data.values():
            if not isinstance(cat_val, dict):
                continue
            results = cat_val.get("results") or []
            for entry in results:
                if not isinstance(entry, dict):
                    continue
                # Entry may be flat OR wrap player under a "player" key
                player = entry.get("player", entry) if isinstance(entry, dict) else {}
                if isinstance(player, dict):
                    rows.append(player)

    return _to_frame(rows, return_as_pandas)


def _shots_by_period_to_records(sbp: Any) -> List[Dict[str, Any]]:
    """Normalize ``shotsByPeriod`` into a list of flat row dicts.

    The PWHL ``gc/gamesummary`` endpoint returns::

        {"visitor": {"1": 11, "2": 11, "3": 9},
         "home":    {"1": 10, "2": 13, "3": 12}}

    This helper converts that to one row per (side, period) pair.  If
    ``sbp`` is already a list (old/alternate dialect), it is returned
    unchanged.  None or an unsupported type yields an empty list.
    """
    if sbp is None:
        return []
    if isinstance(sbp, list):
        return sbp
    if isinstance(sbp, dict):
        rows: List[Dict[str, Any]] = []
        for side in ("visitor", "home"):
            per_period = sbp.get(side)
            if not isinstance(per_period, dict):
                continue
            for period, shots in per_period.items():
                rows.append({"side": side, "period": period, "shots": shots})
        return rows
    return []


@_dict_only
def parse_game_summary(payload: Any, game_id: Any = None) -> Dict[str, Any]:
    """Parse a HockeyTech ``gc/gamesummary`` JSON payload.

    Returns a dict with five :class:`polars.DataFrame` values:

    - ``game`` -- one-row header (date, status, venue, attendance, scores).
    - ``goals`` -- scoring summary (one row per goal).
    - ``penalties`` -- penalty summary (one row per penalty).
    - ``shots_by_period`` -- shots breakdown by period (one row per
      side/period combination).
    - ``three_stars`` -- post-game three-star selections (falls back to
      ``mvps`` when ``threeStars`` is empty).

    The live PWHL ``gc/gamesummary`` response nests all data under
    ``GC.Gamesummary``.  The ``visitor`` and ``home`` keys are flat team
    dicts; ``totalGoals`` carries the final score; ``shotsByPeriod`` is a
    ``{visitor: {period: shots}, home: {period: shots}}`` dict rather than
    a list.  When ``threeStars`` is empty the ``mvps`` list is used instead
    so that post-game star selections are always populated for finished games.

    Older/alternate dialects may place data directly under ``GC`` with
    ``homeTeam``/``visitingTeam`` sub-keys; both layouts are handled.

    An empty/None payload returns the five-key dict with zero-row frames for all
    subframes and a one-row ``game`` frame whose ``game_id`` is the supplied arg; with no
    ``game_id`` either, the ``game`` frame has zero rows too (A-L17).
    """
    gc_root: Dict[str, Any] = (payload or {}).get("GC", {}) or {}

    # Prefer GC.Gamesummary (live PWHL path); fall back to direct GC keys
    # (alternate dialect where homeTeam/visitingTeam live directly under GC).
    if gc_root.get("Gamesummary") is not None:
        summary: Dict[str, Any] = gc_root.get("Gamesummary", {}) or {}
    elif gc_root.get("details") is not None or gc_root.get("homeTeam") is not None:
        summary = gc_root
    else:
        summary = gc_root.get("Gamesummary", {}) or {}

    # ---- game header --------------------------------------------------------
    # Live PWHL layout: date/status/venue at top level of Gamesummary;
    # alternate dialect wraps them in a ``details`` sub-dict.
    details = summary.get("details") or {}

    # Team info: live path -> flat ``home``/``visitor`` dicts;
    # alternate path -> ``homeTeam``/``visitingTeam`` with ``info``/``stats``.
    home_raw = summary.get("home") or summary.get("homeTeam") or {}
    away_raw = summary.get("visitor") or summary.get("visitingTeam") or {}
    home_info = home_raw.get("info", home_raw)
    away_info = away_raw.get("info", away_raw)
    home_stats = home_raw.get("stats", {})
    away_stats = away_raw.get("stats", {})

    total_goals = summary.get("totalGoals") or {}

    game_row = {
        "game_id": game_id,
        "date": summary.get("game_date") or details.get("date") or summary.get("date_played"),
        "status": summary.get("status_value") or details.get("status") or summary.get("status"),
        "venue": summary.get("venue") or details.get("venue"),
        "attendance": summary.get("attendance") or details.get("attendance"),
        "home_team": home_info.get("name"),
        "home_team_id": home_info.get("id") or home_info.get("team_id"),
        "home_score": home_stats.get("goals") or total_goals.get("home"),
        "away_team": away_info.get("name"),
        "away_team_id": away_info.get("id") or away_info.get("team_id"),
        "away_score": away_stats.get("goals") or total_goals.get("visitor"),
    }

    # ---- subframes ----------------------------------------------------------
    goals_raw = list(summary.get("goals", []) or [])
    penalties_raw = list(summary.get("penalties", []) or [])

    # shotsByPeriod can be a dict {side: {period: shots}} or a plain list
    sbp_raw = _shots_by_period_to_records(summary.get("shotsByPeriod") or summary.get("shots_by_period"))

    # threeStars is empty for some games; fall back to mvps (same concept)
    stars_raw = list(summary.get("threeStars") or summary.get("three_stars") or summary.get("mvps") or [])

    return {
        # the stub row carries only the caller's game_id: without one (or any data) it is no row
        "game": _to_frame([game_row] if game_id is not None or summary else [], False, stacklevel=5),
        "goals": _to_frame(goals_raw, False, stacklevel=5),
        "penalties": _to_frame(penalties_raw, False, stacklevel=5),
        "shots_by_period": _to_frame(sbp_raw, False, stacklevel=5),
        "three_stars": _to_frame(stars_raw, False, stacklevel=5),
    }


# ---------------------------------------------------------------------------
# Flat SiteKit extractors (long-tail parsers)
# ---------------------------------------------------------------------------


class _FlatSiteKitParser(Protocol):
    """A single-table SiteKit parser, with the backend selected by its caller."""

    @overload
    def __call__(self, payload: Any, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...

    @overload
    def __call__(self, payload: Any, return_as_pandas: Literal[True]) -> pd.DataFrame: ...

    @overload
    def __call__(self, payload: Any, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...


def _flat_sitekit_parser(
    key: str, name: str, rename: Optional[Dict[str, str]] = None, records: Optional[str] = None
) -> _FlatSiteKitParser:
    """Factory that creates a flat SiteKit extractor for the given ``key``.

    The returned parser reads ``SiteKit.<key>`` -- a list of dicts, or, for views that wrap
    it, the list under ``SiteKit.<key>.<records>`` (``transactions``: ``{"transactions":
    [...], "num_results": N}``; ``player`` gamebygame: ``{"games": [...], ...}``). Any other
    dict is one record. Optionally applies column renames, and delegates to ``_to_frame``. An
    empty/None payload returns a zero-row frame without raising.
    """

    def _parser(payload: Any, return_as_pandas: bool = False) -> Any:
        raw = _sitekit(payload, key) or []
        if isinstance(raw, dict):
            raw = (raw.get(records) or []) if records else [raw]
        if rename and isinstance(raw, list):
            raw = [{rename.get(k, k): v for k, v in r.items()} for r in raw if isinstance(r, dict)]
        return _to_frame(list(raw), return_as_pandas, parser=name)  # the exported name, not parse_<key>

    _parser.__name__ = f"parse_{key.lower()}"
    _parser.__doc__ = (
        f"Parse a HockeyTech payload whose data lives under ``SiteKit.{key}``.\n\n"
        "Returns a :class:`polars.DataFrame` by default. "
        "An empty/None payload returns a zero-row frame, never raises."
    )
    return _parser


parse_player_game_log = _flat_sitekit_parser("Player", "parse_player_game_log", records="games")
"""Parse ``SiteKit.Player.games`` (the gamebygame view) as one row per game."""

parse_player_search = _flat_sitekit_parser("Searchplayers", "parse_player_search")
"""Parse ``SiteKit.Searchplayers`` into a flat frame (player search results)."""

parse_streaks = _flat_sitekit_parser("Streaks", "parse_streaks")
"""Parse ``SiteKit.Streaks`` into a flat frame (player/team streaks)."""

parse_transactions = _flat_sitekit_parser("Transactions", "parse_transactions", records="transactions")
"""Parse ``SiteKit.Transactions`` into a flat frame (roster transactions)."""


def parse_playoff_bracket(payload: Any, return_as_pandas: bool = False) -> Any:
    """Parse ``SiteKit.Brackets`` into one row per playoff series.

    The view nests series under rounds (``{"rounds": [{"round": ..., "matchups": [...]}],
    "teams": {...}}``); each series row carries its round's ``round_name`` /
    ``round_type_name``. An empty/None payload returns a zero-row frame, never raises.
    """
    brackets = _sitekit(payload, "Brackets") or {}
    rounds = brackets.get("rounds") or [] if isinstance(brackets, dict) else []
    rows = [
        {**{k: v for k, v in rnd.items() if k != "matchups"}, **series}
        for rnd in rounds
        if isinstance(rnd, dict)
        for series in rnd.get("matchups") or []
        if isinstance(series, dict)
    ]
    return _to_frame(rows, return_as_pandas)


parse_scorebar = _flat_sitekit_parser("Scorebar", "parse_scorebar")
"""Parse ``SiteKit.Scorebar`` into a flat frame (live scorebar).

NOTE: :func:`parse_schedule` maps the same rows onto the canonical schedule columns
(``_SCOREBAR_RENAME``).
"""

parse_stats = _flat_sitekit_parser("Statviewtype", "parse_stats")
"""Parse ``SiteKit.Statviewtype`` into a flat frame (stat view / leaders).

NOTE: for the leaders-specific column contract see :func:`parse_leaders`.
"""

# ---------------------------------------------------------------------------
# statviewfeed gameSummary / player (bare JSON objects, no SiteKit envelope)
# ---------------------------------------------------------------------------

GAME_INFO_SCHEMA: dict[str, Any] = {
    "game_id": pl.Int64,
    "game_number": pl.String,
    "game_date": pl.String,
    "game_date_iso": pl.String,
    "start_time": pl.String,
    "end_time": pl.String,
    "game_duration": pl.String,
    "game_venue": pl.String,
    "attendance": pl.Int64,
    "game_status": pl.String,
    "game_season_id": pl.Int64,
    "started": pl.Int64,
    "final": pl.Int64,
    "home_team_id": pl.Int64,
    "home_team": pl.String,
    "home_team_abbr": pl.String,
    "home_score": pl.Int64,
    "away_team_id": pl.Int64,
    "away_team": pl.String,
    "away_team_abbr": pl.String,
    "away_score": pl.Int64,
    "has_shootout": pl.Int64,
    "game_report_url": pl.String,
    "boxscore_url": pl.String,
    "game_season": pl.Int64,
    "game_type": pl.String,
}
"""Published PWHL game-info fields plus the two fastRhockey season labels."""

_BOX_HEAD: dict[str, Any] = {
    "player_id": pl.Int64,
    "first_name": pl.String,
    "last_name": pl.String,
    "position": pl.String,
    "team_id": pl.Int64,
    "game_id": pl.Int64,
    "league": pl.String,
    "toi": pl.String,
    "time_on_ice": pl.Float64,
}
_BOX_TAIL: dict[str, Any] = {
    "penalty_minutes": pl.Int64,
    "faceoff_attempts": pl.Int64,
    "faceoff_wins": pl.Int64,
    "faceoff_losses": pl.Int64,
    "faceoff_pct": pl.Float64,
    "starting": pl.Int64,
}
_I = pl.Int64
SKATER_BOX_SCHEMA: dict[str, Any] = {
    **_BOX_HEAD,
    **dict.fromkeys(("goals", "assists", "points", "shots", "hits", "blocked_shots"), _I),
    "penalty_minutes": _I,
    "plus_minus": _I,
    **{k: v for k, v in _BOX_TAIL.items() if k != "penalty_minutes"},
}
"""``parse_player_box()["skaters"]`` columns, in fastRhockey ``pwhl_player_box`` order."""

GOALIE_BOX_SCHEMA: dict[str, Any] = {
    **_BOX_HEAD,
    **dict.fromkeys(("saves", "goals_against", "shots_against", "goals", "assists", "points"), _I),
    **_BOX_TAIL,
}
"""``parse_player_box()["goalies"]`` columns, in fastRhockey ``pwhl_player_box`` order."""

PLAYER_INFO_SCHEMA: dict[str, Any] = {
    "player_id": pl.Int64,
    "person_id": pl.Int64,
    "first_name": pl.String,
    "last_name": pl.String,
    "name": pl.String,
    "jersey_number": pl.String,
    "position": pl.String,
    "shoots": pl.String,
    "catches": pl.String,
    "height": pl.String,
    "weight": pl.String,
    "birthdate": pl.String,
    "birth_place": pl.String,
    "nationality": pl.String,
    "player_type": pl.String,
    "team_name": pl.String,
    "team_nickname": pl.String,
    "image_url": pl.String,
    "current_season_id": pl.Int64,
}
"""``parse_player_info`` columns."""


def _as_int(v: Any) -> int | None:
    """``int(v)`` for an int or numeric string; ``None`` for a blank, ``None`` or non-numeric value."""
    if isinstance(v, bool):
        return int(v)
    try:
        return int(str(v).strip())
    except (TypeError, ValueError):
        return None


def _toi_minutes(toi: Any) -> float | None:
    """``"21:54"`` -> 21.9 (minutes, 1 decimal, fastRhockey ``time_on_ice``); ``None`` when unparseable."""
    parts = str(toi).split(":") if isinstance(toi, str) else []
    if len(parts) != 2 or not all(p.strip().isdigit() for p in parts):
        return None
    return round((int(parts[0]) * 60 + int(parts[1])) / 60, 1)


def _cell(v: Any, dtype: Any) -> Any:
    """``v`` coerced to the column ``dtype``; a value that cannot fit (a list, dict, ...) becomes null."""
    if isinstance(v, bool) or not isinstance(v, (str, int, float)):
        return None
    if dtype == pl.String:
        return v if isinstance(v, str) else str(v)
    if dtype == pl.Int64:
        return _as_int(v)
    return float(v) if not isinstance(v, str) else None


@overload
def _frame(rows: list[dict[str, Any]], schema: dict[str, Any], return_as_pandas: Literal[False]) -> pl.DataFrame: ...


@overload
def _frame(rows: list[dict[str, Any]], schema: dict[str, Any], return_as_pandas: Literal[True]) -> pd.DataFrame: ...


@overload
def _frame(
    rows: list[dict[str, Any]], schema: dict[str, Any], return_as_pandas: bool
) -> pl.DataFrame | pd.DataFrame: ...


def _frame(rows: list[dict[str, Any]], schema: dict[str, Any], return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    rows = [{c: _cell(r.get(c), t) for c, t in schema.items()} for r in rows]
    df = pl.from_dicts(rows, schema=schema) if rows else pl.DataFrame(schema=schema)
    return _pandas_ids(df) if return_as_pandas else df


def _obj(payload: object, *path: str) -> dict[str, Any]:
    """Walk ``payload`` down ``path``; any missing or non-dict step yields ``{}``."""
    node = payload
    for key in path:
        node = node.get(key) if isinstance(node, dict) else None
    return node if isinstance(node, dict) else {}


@overload
def parse_game_info(payload: object, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...


@overload
def parse_game_info(payload: object, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


@overload
def parse_game_info(payload: object, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...


def parse_game_info(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a ``statviewfeed/gameSummary`` reply into one row of game metadata.

    The reply is a bare JSON object (``details``, ``homeTeam``, ``visitingTeam``, ...), not a
    ``SiteKit`` envelope. Columns are :data:`GAME_INFO_SCHEMA`, the published
    ``load_pwhl_game_info`` schema plus season and game type from the PWHL season table.

    Args:
        payload: The parsed ``statviewfeed/gameSummary`` reply.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame or pandas.DataFrame: One row; zero rows with the same schema for an empty, ``None`` or
            malformed payload (no ``details.id``), never raises.
    """
    from sportsdataverse.hockeytech._leagues import _PWHL_SEASON_FALLBACK

    details = _obj(payload, "details")
    game_id = _as_int(details.get("id"))
    if game_id is None:
        return _frame([], GAME_INFO_SCHEMA, return_as_pandas)
    home, away = _obj(payload, "homeTeam"), _obj(payload, "visitingTeam")
    season_id = _as_int(details.get("seasonId"))
    season = next((r for r in _PWHL_SEASON_FALLBACK if r["season_id"] == season_id), None)
    row: dict[str, Any] = {
        "game_id": game_id,
        "game_number": details.get("gameNumber"),
        "game_date": details.get("date"),
        "game_date_iso": details.get("GameDateISO8601"),
        "start_time": details.get("startTime"),
        "end_time": details.get("endTime"),
        "game_duration": details.get("duration"),
        "game_venue": details.get("venue"),
        "attendance": _as_int(details.get("attendance")),
        "game_status": details.get("status"),
        "game_season_id": season_id,
        "game_season": season["season_yr"] if season else None,
        "game_type": season["game_type_label"] if season else None,
        "started": _as_int(details.get("started")),
        "final": _as_int(details.get("final")),
        "has_shootout": _as_int(payload.get("hasShootout") if isinstance(payload, dict) else None),
        "game_report_url": details.get("gameReportUrl"),
        "boxscore_url": details.get("textBoxscoreUrl"),
    }
    for side, team in (("home", home), ("away", away)):
        info = _obj(team, "info")
        row[f"{side}_team_id"] = _as_int(info.get("id"))
        row[f"{side}_team"] = info.get("name")
        row[f"{side}_team_abbr"] = info.get("abbreviation")
        row[f"{side}_score"] = _as_int(_obj(team, "stats").get("goals"))
    return _frame([row], GAME_INFO_SCHEMA, return_as_pandas)


def _box_row(player: dict[str, Any], team_id: int | None, game_id: int | None, league: str) -> dict[str, Any]:
    info, stats = _obj(player, "info"), _obj(player, "stats")
    toi = stats.get("toi", stats.get("timeOnIce"))
    attempts, wins = _as_int(stats.get("faceoffAttempts")), _as_int(stats.get("faceoffWins"))
    row: dict[str, Any] = {
        "player_id": _as_int(info.get("id")),
        "first_name": info.get("firstName"),
        "last_name": info.get("lastName"),
        "position": info.get("position"),
        "team_id": team_id,
        "game_id": game_id,
        "league": league,
        "toi": toi if isinstance(toi, str) else None,
        "time_on_ice": _toi_minutes(toi),
        "faceoff_attempts": attempts,
        "faceoff_wins": wins,
        "faceoff_losses": attempts - wins if attempts is not None and wins is not None else None,
        # ponytail: fastRhockey yields NaN on 0 attempts; null here (no NaN in a tidy frame)
        "faceoff_pct": wins / attempts if attempts and wins is not None else None,
        "starting": 1 if _as_int(player.get("starting")) == 1 else 0,
    }
    for col, key in (
        ("goals", "goals"),
        ("assists", "assists"),
        ("points", "points"),
        ("shots", "shots"),
        ("hits", "hits"),
        ("blocked_shots", "blockedShots"),
        ("penalty_minutes", "penaltyMinutes"),
        ("plus_minus", "plusMinus"),
        ("saves", "saves"),
        ("goals_against", "goalsAgainst"),
        ("shots_against", "shotsAgainst"),
    ):
        row[col] = _as_int(stats.get(key))
    return row


def parse_player_box(payload: Any, return_as_pandas: bool = False, league: str = "pwhl") -> dict[str, Any]:
    """Parse a ``statviewfeed/gameSummary`` reply into ``{"skaters": frame, "goalies": frame}``.

    Mirrors fastRhockey ``pwhl_player_box``: home then visiting players, one row each, with
    ``team_id`` / ``game_id`` / ``league`` added, ``time_on_ice`` in minutes and the faceoff
    losses / percentage derived. Columns are :data:`SKATER_BOX_SCHEMA` and
    :data:`GOALIE_BOX_SCHEMA`; ``player_id`` / ``team_id`` / ``game_id`` are Int64, matching the
    published pbp / shifts / game_rosters releases; the library's ``parse_pbp`` / ``parse_roster``
    ids differ (see the hockey id-dtype follow-up). Stats are read by key (fastRhockey renames
    positionally, so a backup goalie whose ``timeOnIce`` is null shifts its columns there).

    Args:
        payload: The parsed ``statviewfeed/gameSummary`` reply.
        return_as_pandas: Return pandas DataFrames instead of polars.
        league: The value written to the ``league`` column.

    Returns:
        dict[str, polars.DataFrame]: ``skaters`` and ``goalies`` frames; both zero-row with their
            schema for an empty, ``None`` or malformed payload (never raises).
    """
    game_id = _as_int(_obj(payload, "details").get("id"))
    rows: dict[str, list[dict[str, Any]]] = {"skaters": [], "goalies": []}
    for side in ("homeTeam", "visitingTeam") if game_id is not None else ():
        team = _obj(payload, side)
        team_id = _as_int(_obj(team, "info").get("id"))
        for kind in rows:
            players = team.get(kind)
            for p in players if isinstance(players, list) else []:
                if isinstance(p, dict):
                    rows[kind].append(_box_row(p, team_id, game_id, league))
    return {
        "skaters": _frame(rows["skaters"], SKATER_BOX_SCHEMA, return_as_pandas),
        "goalies": _frame(rows["goalies"], GOALIE_BOX_SCHEMA, return_as_pandas),
    }


@overload
def parse_player_info(payload: object, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...


@overload
def parse_player_info(payload: object, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


@overload
def parse_player_info(payload: object, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...


def parse_player_info(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a ``statviewfeed/player`` reply (its ``info`` block) into one row of player bio.

    The reply is a bare JSON object (``info``, ``careerStats``, ``gameByGame``, ...), not a
    ``SiteKit`` envelope. Columns are :data:`PLAYER_INFO_SCHEMA`.

    Args:
        payload: The parsed ``statviewfeed/player`` reply.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame or pandas.DataFrame: One row; zero rows with the same schema for an empty, ``None`` or
            malformed payload (no ``info.playerId``), never raises.
    """
    info = _obj(payload, "info")
    player_id = _as_int(info.get("playerId"))
    if player_id is None:
        return _frame([], PLAYER_INFO_SCHEMA, return_as_pandas)
    first, last = info.get("firstName"), info.get("lastName")
    team = _obj(info, "mostRecentTeam")
    row = {
        "player_id": player_id,
        "person_id": _as_int(info.get("personId")),
        "first_name": first,
        "last_name": last,
        "name": " ".join(x for x in (first, last) if isinstance(x, str) and x) or None,
        "jersey_number": info.get("jerseyNumber"),
        "position": info.get("position"),
        "shoots": info.get("shoots"),
        "catches": info.get("catches"),
        "height": info.get("height"),
        "weight": info.get("weight"),
        "birthdate": info.get("birthDate"),
        "birth_place": info.get("birthPlace"),
        "nationality": _obj(info, "nationality").get("name"),
        "player_type": info.get("playerType"),
        "team_name": team.get("teamName") or info.get("teamName"),
        "team_nickname": team.get("teamNickname") or info.get("nickName"),
        "image_url": info.get("profileImage"),
        "current_season_id": _as_int(payload.get("currentSeason") if isinstance(payload, dict) else None),
    }
    return _frame([row], PLAYER_INFO_SCHEMA, return_as_pandas)


@_documented_empty("autodoc/pwhl/pwhl_season_id")
def parse_seasons(payload: Any, return_as_pandas: bool = False) -> Any:
    """Parse a HockeyTech ``modulekit/seasons`` JSON payload into a flat frame.

    Returns a :class:`polars.DataFrame` by default; pass ``return_as_pandas=True``
    for a :class:`pandas.DataFrame`. An empty/None payload returns a zero-row
    frame of the same type, never raises.
    """
    raw = _sitekit(payload, "Seasons") or []
    rows = []
    for s in raw:
        name = s.get("season_name")
        yr, label = _derive_season_year(name), _game_type_label(name)
        # A one-year preseason or exhibition name gives the camp's calendar year: "2026
        # Pre-season" starts 2026-08-11 and opens 2026-27, so it is 2027, like "2026-27 MHL
        # Exhibition Season". Shifted only when the name spans no two years and the row starts
        # in the year the name gives (all 20 feeds, 2026-10-05). PWHL's "2024 Preseason"
        # started 2023-11-01 and stays 2024, the season it opened.
        if (
            label in ("preseason", "exhibition")
            and yr is not None
            and not re.search(TWO_YEAR_NAME_RE, name or "")
            and str(s.get("start_date") or "")[:4] == str(yr)
        ):
            yr += 1
        rows.append(
            {
                "season_id": int(s.get("season_id")) if s.get("season_id") else None,
                "season_name": name,
                "season_short": s.get("shortname"),
                "career": s.get("career", "0"),
                "playoff": s.get("playoff", "0"),
                "start_date": s.get("start_date"),
                "end_date": s.get("end_date"),
                "season_yr": yr,
                "game_type_label": label,
            }
        )
    df = _to_frame(rows, return_as_pandas, stacklevel=5)
    if not len(df):
        return df
    # pandas turns an int column holding a None into float64: cast back at the boundary
    if return_as_pandas:
        df["season_yr"] = df["season_yr"].astype("Int64")
        return df
    return df.with_columns(pl.col("season_yr").cast(pl.Int64))
