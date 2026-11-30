"""Parsed ESPN baseball tables shared by the MLB and college baseball modules.

Polars ports of baseballr's parsed ESPN tables (``baseballr/R/espn_mlb_box_helpers.R`` and the
``espn_mlb_*`` / ``espn_college_baseball_*`` functions over them). Both leagues read the same ESPN
payload shapes, so every parser here takes the payload and the public functions in
``sportsdataverse.mlb.mlb_espn_parsed`` and
``sportsdataverse.baseball.college_baseball.college_baseball_espn_parsed`` only fix the league.

Column names follow ``janitor::clean_names()`` (:func:`_janitor_names`), so a payload-driven stat
column has the name baseballr gives it. Every ``id`` / ``*_id`` column is ``Int64``; season,
season type, scores and batting order are ``Int32`` (R ``integer``); ESPN's stat values stay text,
as baseballr keeps them (``"2-4"``, ``".286"``, ``"6.1"`` are not numbers).
"""

from __future__ import annotations

import json
import math
import re
import unicodedata
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Iterable, Mapping
from urllib.parse import quote
from zoneinfo import ZoneInfo

import polars as pl

from sportsdataverse._codegen_runtime import _download_json
from sportsdataverse.dl_utils import download

__all__: list[str] = []

_EASTERN = ZoneInfo("America/New_York")
_DATETIME = pl.Datetime("us", "America/New_York")

#: ESPN's URL slug per sdv-py league key.
LEAGUE_SLUGS: dict[str, str] = {"mlb": "mlb", "college_baseball": "college-baseball"}

_SUMMARY_URL = "https://site.api.espn.com/apis/site/v2/sports/baseball/{slug}/summary?event={game_id}"


# --------------------------------------------------------------------------------------------------
# fetch
# --------------------------------------------------------------------------------------------------


def _espn_json(url: str, **kwargs: Any) -> Any:
    """The decoded JSON body of ``url`` (the one network call every function here makes)."""
    return _download_json(download, url, **kwargs)


def _summary_json(league: str, game_id: int | str, **kwargs: Any) -> dict[str, Any]:
    """One game's ESPN Site v2 ``summary`` payload."""
    payload = _espn_json(_SUMMARY_URL.format(slug=LEAGUE_SLUGS[league], game_id=quote(str(game_id), safe="")), **kwargs)
    return payload if isinstance(payload, dict) else {}


def _as_payload(payload: Mapping[str, Any] | str | bytes | None) -> dict[str, Any]:
    """A summary payload as a dict (baseballr's helpers take the response text; accept both)."""
    if isinstance(payload, (str, bytes)):
        payload = json.loads(payload)
    return dict(payload) if isinstance(payload, Mapping) else {}


# --------------------------------------------------------------------------------------------------
# value coercion (R semantics)
# --------------------------------------------------------------------------------------------------


_NUMERIC_TEXT = re.compile(r"[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?|[+-]?(Inf|inf)")


def _to_int(value: Any) -> int | None:
    """R ``suppressWarnings(as.integer(x))`` of one JSON scalar: whole numbers and numeric text.

    Non-finite and non-numeric values are None, as R's ``NA``. Two deliberate differences: a
    boolean is None (R gives 1 / 0; no id or count is a JSON boolean), and a value past the 32-bit
    integer range is kept (an ESPN id is an ``Int64`` here; R would make it ``NA``).
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and re.fullmatch(r"[+-]?\d+", value.strip()):
        return int(value.strip())  # whole-number text exactly, past float precision (a large id)
    if not isinstance(value, float) and not _NUMERIC_TEXT.fullmatch(str(value).strip()):
        return None  # what R's as.integer() rejects, e.g. 1_000 (Python's float() takes it)
    try:
        number = value if isinstance(value, float) else float(str(value).strip())
    except ValueError:
        return None
    return int(number) if math.isfinite(number) else None


def _r_chr(value: Any) -> str | None:
    """R ``as.character(x)[1]`` of one JSON scalar, as baseballr's ``options(scipen = 999)`` prints it.

    ``3.0`` -> ``"3"``, ``1/3`` -> ``"0.333333333333333"`` (15 significant digits), ``1e-07`` ->
    ``"0.0000001"`` (never scientific), ``True`` -> ``"TRUE"``.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, float):
        if not math.isfinite(value):
            return None if value != value else ("Inf" if value > 0 else "-Inf")
        if value.is_integer():
            return str(int(value))
        return _positional(format(value, ".15g"))
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def _positional(text: str) -> str:
    """A ``%.15g`` number written without an exponent (R with ``scipen = 999``)."""
    if "e" not in text:
        return text
    fixed = format(Decimal(text), "f")
    return fixed.rstrip("0").rstrip(".") if "." in fixed else fixed


def _bool(value: Any) -> bool | None:
    return value if isinstance(value, bool) else None


def _obj(value: Any) -> Mapping[str, Any]:
    """``value`` when it is a JSON object, else an empty one (a payload of an unexpected shape parses to
    no rows rather than raising)."""
    return value if isinstance(value, Mapping) else {}


def _arr(value: Any) -> list[Any]:
    """``value`` when it is a JSON array, else an empty one."""
    return value if isinstance(value, list) else []


# --------------------------------------------------------------------------------------------------
# names (janitor::clean_names)
# --------------------------------------------------------------------------------------------------


def _janitor_name(name: str) -> str:
    """One column name as ``janitor::clean_names()`` (snake case, ``numerals = "asis"``) writes it.

    ``"H-AB"`` -> ``h_ab``, ``"#P"`` -> ``number_p``, ``"batting_RBIs"`` -> ``batting_rb_is``,
    ``"runsCreatedPer27Outs"`` -> ``runs_created_per27outs`` (a digit is no word boundary, which
    is where this differs from :func:`sportsdataverse.dl_utils.underscore`).
    """
    text = name.replace("'", "").replace('"', "").replace("%", "_percent_").replace("#", "_number_")
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"[^A-Za-z0-9]+", "_", text).strip("_")
    if text[:1].isdigit():
        text = "x" + text
    text = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", text)
    text = re.sub(r"([a-z])([A-Z])", r"\1_\2", text)
    text = re.sub(r"_+", "_", text.lower()).strip("_")
    return text or "x"


def _janitor_names(names: Iterable[str]) -> list[str]:
    """``janitor::clean_names()`` over a frame's names: a repeat is suffixed ``_2``, ``_3``, ...,
    and the pass is repeated until no two names collide (``H, h_2, H`` -> ``h, h_2, h_2_2``)."""
    out = [_janitor_name(n) for n in names]
    while len(set(out)) < len(out):
        seen: dict[str, int] = {}
        nxt = []
        for name in out:
            seen[name] = seen.get(name, 0) + 1
            nxt.append(name if seen[name] == 1 else f"{name}_{seen[name]}")
        out = nxt
    return out


# --------------------------------------------------------------------------------------------------
# game header
# --------------------------------------------------------------------------------------------------


_ESPN_DATETIME = re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2}))?")


def _parse_espn_datetime(raw: Any) -> datetime | None:
    """ESPN's ``2024-06-15T18:20Z`` (seconds optional) as an aware US/Eastern datetime."""
    if not isinstance(raw, str) or not raw:
        return None
    match = _ESPN_DATETIME.match(raw.strip())
    if match is None:
        return None
    year, month, day, hour, minute, second = (int(g) if g else 0 for g in match.groups())
    try:
        return datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc).astimezone(_EASTERN)
    except ValueError:
        return None


def _competition(payload: Mapping[str, Any]) -> dict[str, Any]:
    comps = _arr(_obj(payload.get("header")).get("competitions"))
    return dict(comps[0]) if comps and isinstance(comps[0], Mapping) else {}


def _game_meta(payload: Mapping[str, Any]) -> dict[str, Any]:
    """``game_id``, ``season``, ``season_type``, ``game_date``, ``game_date_time`` from the header.

    ``game_date`` is the US/Eastern calendar date of the first pitch, as baseballr takes it.
    """
    header = _obj(payload.get("header"))
    season = _obj(header.get("season"))
    when = _parse_espn_datetime(_competition(payload).get("date"))
    return {
        "game_id": _to_int(header.get("id")),
        "season": _to_int(season.get("year")),
        "season_type": _to_int(season.get("type")),
        "game_date": when.date() if when else None,
        "game_date_time": when,
    }


_META_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int64(),
    "season": pl.Int32(),
    "season_type": pl.Int32(),
    "game_date": pl.Date(),
    "game_date_time": _DATETIME,
}


# --------------------------------------------------------------------------------------------------
# frame assembly
# --------------------------------------------------------------------------------------------------


def _series(name: str, values: list[Any], dtype: pl.DataType) -> pl.Series:
    """One column: text through R's ``as.character``, datetimes kept as US/Eastern instants."""
    if isinstance(dtype, pl.Datetime):
        utc = [v.astimezone(timezone.utc).replace(tzinfo=None) if isinstance(v, datetime) else None for v in values]
        return (
            pl.Series(name, utc, dtype=pl.Datetime("us"))
            .dt.replace_time_zone("UTC")
            .dt.convert_time_zone("America/New_York")
        )
    if dtype == pl.String:
        return pl.Series(name, [_r_chr(v) for v in values], dtype=pl.String)
    return pl.Series(name, values, dtype=dtype, strict=False)


def _frame(
    rows: list[dict[str, Any]], schema: Mapping[str, pl.DataType], order: list[str] | None = None
) -> pl.DataFrame:
    """Rows -> polars frame, the way baseballr's ``dplyr::bind_rows() |> janitor::clean_names()`` does.

    Columns come in ``order`` (default: the documented ``schema`` columns, then every other key in
    first-appearance order); a documented column keeps its ``schema`` dtype and any other is text.
    """
    if order is None:
        seen: dict[str, None] = dict.fromkeys(schema)
        for row in rows:
            seen.update(dict.fromkeys(row))
        order = list(seen)
    return pl.DataFrame(
        [
            _series(new, [row.get(old) for row in rows], schema.get(old, pl.String()))
            for old, new in zip(order, _janitor_names(order), strict=True)
        ]
    )


def _empty(schema: Mapping[str, pl.DataType]) -> pl.DataFrame:
    return pl.DataFrame(schema=dict(schema))


def _to_pandas(frame: pl.DataFrame, return_as_pandas: bool) -> Any:
    """polars by default; pandas with nullable ids (``use_pyarrow_extension_array``) on request."""
    return frame.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else frame


# --------------------------------------------------------------------------------------------------
# team box
# --------------------------------------------------------------------------------------------------

_TEAM_BOX_HEAD: dict[str, pl.DataType] = {
    **_META_SCHEMA,
    "team_id": pl.Int64(),
    "team_uid": pl.String(),
    "team_slug": pl.String(),
    "team_location": pl.String(),
    "team_name": pl.String(),
    "team_abbreviation": pl.String(),
    "team_display_name": pl.String(),
    "team_short_display_name": pl.String(),
    "team_color": pl.String(),
    "team_alternate_color": pl.String(),
    "team_logo": pl.String(),
}
_TEAM_BOX_TAIL: dict[str, pl.DataType] = {
    "home_away": pl.String(),
    "team_score": pl.Int32(),
    "team_winner": pl.Boolean(),
    "opponent_team_id": pl.Int64(),
    "opponent_team_location": pl.String(),
    "opponent_team_name": pl.String(),
    "opponent_team_abbreviation": pl.String(),
    "opponent_team_display_name": pl.String(),
    "opponent_team_logo": pl.String(),
    "opponent_team_color": pl.String(),
    "opponent_team_alternate_color": pl.String(),
    "opponent_team_score": pl.Int32(),
}
#: The documented team-box columns; the ``batting_*`` / ``pitching_*`` / ``fielding_*`` stat
#: columns ESPN sends sit between the head and these tail columns.
TEAM_BOX_SCHEMA: dict[str, pl.DataType] = {**_TEAM_BOX_HEAD, **_TEAM_BOX_TAIL}

_OPPONENT_COLS = (
    "team_id",
    "team_location",
    "team_name",
    "team_abbreviation",
    "team_display_name",
    "team_logo",
    "team_color",
    "team_alternate_color",
    "team_score",
)


def helper_espn_baseball_team_box(payload: Mapping[str, Any] | str | bytes | None) -> pl.DataFrame:
    """One row per team from a summary payload's ``boxscore.teams`` (``helper_espn_mlb_team_box``).

    ESPN groups a baseball team's statistics by side (``batting`` / ``pitching`` / ``fielding``);
    each stat becomes a ``<group>_<stat>`` text column holding its ``displayValue``. A zero-row
    frame with :data:`TEAM_BOX_SCHEMA` when the payload has no team box score.
    """
    game = _as_payload(payload)
    teams = _arr(_obj(game.get("boxscore")).get("teams"))
    if not teams:
        return _empty(TEAM_BOX_SCHEMA)
    meta = _game_meta(game)
    competitors = {_to_int(c.get("id")): c for c in _arr(_competition(game).get("competitors")) if isinstance(c, dict)}
    rows: list[dict[str, Any]] = []
    for tb in (t for t in teams if isinstance(t, Mapping)):
        tm = _obj(tb.get("team"))
        row: dict[str, Any] = {
            **meta,
            "team_id": _to_int(tm.get("id")),
            "team_uid": tm.get("uid"),
            "team_slug": tm.get("slug"),
            "team_location": tm.get("location"),
            "team_name": tm.get("name"),
            "team_abbreviation": tm.get("abbreviation"),
            "team_display_name": tm.get("displayName"),
            "team_short_display_name": tm.get("shortDisplayName"),
            "team_color": tm.get("color"),
            "team_alternate_color": tm.get("alternateColor"),
            "team_logo": tm.get("logo"),
        }
        for grp in (g for g in _arr(tb.get("statistics")) if isinstance(g, Mapping)):
            gname = grp.get("name")
            if gname is None or not grp.get("stats"):
                continue
            for stat in (x for x in grp["stats"] if isinstance(x, Mapping)):
                name = stat.get("name")
                if name is None:
                    continue
                value = stat.get("displayValue")
                key = f"{gname}_{name}"
                if key in TEAM_BOX_SCHEMA:  # janitor keeps both: the stat becomes <name>_2
                    key = f"{key}_2"
                row[key] = _r_chr(value if value is not None else stat.get("value"))
        rows.append(row)
    for row in rows:
        comp = _obj(competitors.get(row["team_id"]))
        row["home_away"] = comp.get("homeAway")
        row["team_score"] = _to_int(comp.get("score"))
        row["team_winner"] = _bool(comp.get("winner"))
    if len(rows) == 2:
        for row, other in ((rows[0], rows[1]), (rows[1], rows[0])):
            for col in _OPPONENT_COLS:
                row[f"opponent_{col}"] = other[col]
    order = list(_TEAM_BOX_HEAD)
    for row in rows:
        order += [k for k in row if k not in TEAM_BOX_SCHEMA and k not in order]
    order += list(_TEAM_BOX_TAIL)
    return _frame(rows, TEAM_BOX_SCHEMA, order)


# --------------------------------------------------------------------------------------------------
# player box
# --------------------------------------------------------------------------------------------------

_PLAYER_BOX_HEAD: dict[str, pl.DataType] = {
    **_META_SCHEMA,
    "stat_group": pl.String(),
    "team_id": pl.Int64(),
    "team_name": pl.String(),
    "team_abbreviation": pl.String(),
    "team_display_name": pl.String(),
    "athlete_id": pl.Int64(),
    "athlete_display_name": pl.String(),
    "athlete_short_name": pl.String(),
    "athlete_position_name": pl.String(),
    "athlete_position_abbreviation": pl.String(),
    "starter": pl.Boolean(),
    "bat_order": pl.Int32(),
    "active": pl.Boolean(),
}
_PLAYER_BOX_STATS = (
    "h_ab", "ab", "r", "h", "rbi", "hr", "bb", "k", "number_p", "avg", "obp", "slg",
    "ip", "er", "pc_st", "era", "pc",
)  # fmt: skip
#: The documented player-box columns (ESPN's batting and pitching box-score columns, as text).
PLAYER_BOX_SCHEMA: dict[str, pl.DataType] = {
    **_PLAYER_BOX_HEAD,
    **{name: pl.String() for name in _PLAYER_BOX_STATS},
}


def helper_espn_baseball_player_box(payload: Mapping[str, Any] | str | bytes | None) -> pl.DataFrame:
    """One row per athlete and side from ``boxscore.players`` (``helper_espn_mlb_player_box``).

    A two-way player has a ``batting`` row and a ``pitching`` row (``stat_group``); the two sides
    share the ``h`` / ``r`` / ``bb`` / ``k`` / ``hr`` columns. A zero-row frame with
    :data:`PLAYER_BOX_SCHEMA` when the payload lists no athletes.
    """
    game = _as_payload(payload)
    players = _arr(_obj(game.get("boxscore")).get("players"))
    meta = _game_meta(game)
    rows: list[dict[str, Any]] = []
    stat_names: dict[str, None] = {}
    for tb in (t for t in players if isinstance(t, Mapping)):
        tm = _obj(tb.get("team"))
        for grp in (g for g in _arr(tb.get("statistics")) if isinstance(g, Mapping)):
            gtype = grp.get("type")
            if gtype is None:
                gtype = grp.get("name")
            names = [str(n) for n in _arr(grp.get("names")) if n is not None]  # R unlist() drops a null
            for a in (x for x in _arr(grp.get("athletes")) if isinstance(x, Mapping)):
                atl = _obj(a.get("athlete"))
                pos = a.get("position")
                if pos is None:
                    pos = atl.get("position")
                pos = _obj(pos)
                stats = a.get("stats") or []
                row: dict[str, Any] = {
                    **meta,
                    "stat_group": gtype,
                    "team_id": _to_int(tm.get("id")),
                    "team_name": tm.get("name"),
                    "team_abbreviation": tm.get("abbreviation"),
                    "team_display_name": tm.get("displayName"),
                    "athlete_id": _to_int(atl.get("id")),
                    "athlete_display_name": atl.get("displayName"),
                    "athlete_short_name": atl.get("shortName"),
                    "athlete_position_name": pos.get("name"),
                    "athlete_position_abbreviation": pos.get("abbreviation"),
                    "starter": _bool(a.get("starter")),
                    "bat_order": _to_int(a.get("batOrder")),
                    "active": _bool(a.get("active")),
                }
                # baseballr pairs the values with ESPN's column names only when the counts agree.
                if names and len(stats) == len(names):
                    clean = _janitor_names([*_PLAYER_BOX_HEAD, *names])[len(_PLAYER_BOX_HEAD) :]
                    for name, value in zip(clean, stats, strict=True):
                        row[name] = _r_chr(value)
                        stat_names[name] = None
                rows.append(row)
    if not rows:
        return _empty(PLAYER_BOX_SCHEMA)
    # the documented box-score columns always, null where ESPN sent none (a game with no pitching
    # group, say), then any further column ESPN sends, as baseballr adds it
    order = [*_PLAYER_BOX_HEAD, *_PLAYER_BOX_STATS, *(n for n in stat_names if n not in PLAYER_BOX_SCHEMA)]
    return _frame(rows, PLAYER_BOX_SCHEMA, order)
