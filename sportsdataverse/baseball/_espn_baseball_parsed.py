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
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from urllib.parse import quote, urlencode
from zoneinfo import ZoneInfo

import polars as pl

from sportsdataverse._codegen_runtime import _cast_ids_int64, _download_json
from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError, FetchTally
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError

__all__: list[str] = []

_EASTERN = ZoneInfo("America/New_York")
_DATETIME = pl.Datetime("us", "America/New_York")

#: ESPN's URL slug per sdv-py league key.
LEAGUE_SLUGS: dict[str, str] = {"mlb": "mlb", "college_baseball": "college-baseball"}

_SUMMARY_URL = "https://site.api.espn.com/apis/site/v2/sports/baseball/{slug}/summary?event={game_id}"
_SITE_URL = "https://site.api.espn.com/apis/site/v2/sports/baseball/{slug}/{path}"
_CORE_URL = "https://sports.core.api.espn.com/v2/sports/baseball/leagues/{slug}/{path}"
#: Items per page of a Core v2 list (ESPN's largest page).
_CORE_PAGE_SIZE = 1000
#: Records fetched at once where a list needs one request per item.
_FETCH_WORKERS = 8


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


def _core_json(
    league: str, *path: int | str, query: Mapping[str, int | str] | None = None, **kwargs: Any
) -> dict[str, Any]:
    """One ESPN Core v2 resource; ``path`` is the route after the league slug, one segment each."""
    route = "/".join(quote(str(part), safe="") for part in path)
    if query:
        route = f"{route}?{urlencode(query)}"
    payload = _espn_json(_CORE_URL.format(slug=LEAGUE_SLUGS[league], path=route), **kwargs)
    return payload if isinstance(payload, dict) else {}


def _core_items(league: str, *path: int | str, limit: int | None = None, **kwargs: Any) -> list[Any]:
    """The ``items`` of an ESPN Core v2 list, every page of it (or the first ``limit`` items)."""
    items: list[Any] = []
    page = 1
    while limit is None or len(items) < limit:
        payload = _core_json(league, *path, query={"limit": _CORE_PAGE_SIZE, "page": page}, **kwargs)
        batch = _arr(payload.get("items"))
        items += batch
        if not batch or page >= (_to_int(payload.get("pageCount")) or 1):
            break
        page += 1
    return items if limit is None else items[:limit]


def _core_records(
    league: str, path: tuple[int | str, ...], ids: list[int], endpoint: str, **kwargs: Any
) -> list[tuple[int, dict[str, Any] | None]]:
    """One Core v2 resource per id (``<path>/<id>``), in order; a failed one is ``None`` with a warning.

    Raises :class:`~sportsdataverse.errors.AssetFetchError` when every one of them failed.
    """
    if not ids:
        return []
    tally = FetchTally(endpoint)
    with ThreadPoolExecutor(max_workers=min(_FETCH_WORKERS, len(ids))) as pool:
        records = pool.map(lambda i: tally.fetch(f"id={i}", lambda: _core_json(league, *path, i, **kwargs)), ids)
        pairs = list(zip(ids, records, strict=True))
    try:
        tally.finish()
    except CrosswalkSourceError as exc:
        raise AssetFetchError(str(exc)) from exc
    return pairs


def _site_team_json(league: str, team_id: int | str, **kwargs: Any) -> dict[str, Any]:
    """ESPN's site ``team`` page of one team, with its current roster."""
    route = f"teams/{quote(str(team_id), safe='')}?enable=roster"
    payload = _espn_json(_SITE_URL.format(slug=LEAGUE_SLUGS[league], path=route), **kwargs)
    return payload if isinstance(payload, dict) else {}


def _site_teams_json(league: str, **kwargs: Any) -> dict[str, Any]:
    """ESPN's site directory of every team in the league."""
    payload = _espn_json(_SITE_URL.format(slug=LEAGUE_SLUGS[league], path="teams?limit=1000"), **kwargs)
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


def _team_stat_columns(tb: Mapping[str, Any]) -> dict[str, Any]:
    """Preserve ESPN statistic order, disambiguating names reserved by the box schema."""
    row: dict[str, Any] = {}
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
    return row


def _team_box_row(tb: Mapping[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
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
    row.update(_team_stat_columns(tb))
    return row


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
    # Missing identifiers on opposite sides of the lookup do not establish
    # that a team's score belongs to this row. A recorded zero stays zero.
    competitors = {
        key: c
        for c in _arr(_competition(game).get("competitors"))
        if isinstance(c, dict) and (key := _to_int(c.get("id"))) is not None
    }
    rows = [_team_box_row(tb, meta) for tb in teams if isinstance(tb, Mapping)]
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
                stats = _arr(a.get("stats"))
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


# --------------------------------------------------------------------------------------------------
# play-by-play
# --------------------------------------------------------------------------------------------------


def _flatten_records(
    records: Sequence[Mapping[str, Any]],
) -> tuple[list[str], list[dict[str, Any]]]:
    """``jsonlite::fromJSON(flatten = TRUE)`` over an array of JSON objects.

    The column set is the union of keys in first-appearance order; a key that holds an object is
    flattened to ``<key>.<subkey>`` and, as jsonlite places nested data frames, moved after every
    scalar column of its level (recursively). Lists stay list cells.
    """

    def layout(rows: Sequence[Mapping[str, Any]]) -> list[tuple[str, ...]]:
        keys: dict[str, None] = {}
        for row in rows:
            keys.update(dict.fromkeys(row))
        scalar: list[tuple[str, ...]] = []
        nested: list[tuple[str, ...]] = []
        for key in keys:
            if not key:
                continue  # an unnamed JSON field: baseballr drops the column it makes
            subs = [row[key] for row in rows if isinstance(row.get(key), Mapping)]
            if subs:
                nested += [(key, *path) for path in layout(subs)]
            else:
                scalar.append((key,))
        return scalar + nested

    def pick(row: Mapping[str, Any], path: tuple[str, ...]) -> Any:
        value: Any = row
        for part in path:
            if not isinstance(value, Mapping):
                return None
            value = value.get(part)
        return value

    paths = layout(records)
    names = [".".join(path) for path in paths]
    rows = [{name: pick(rec, path) for name, path in zip(names, paths, strict=True)} for rec in records]
    return names, rows


def _json_column(name: str, values: list[Any]) -> pl.Series:
    """One flattened JSON column with jsonlite's type: logical, integer, double, character or a list."""
    present = [v for v in values if v is not None]
    if present and all(isinstance(v, bool) for v in present):
        return pl.Series(name, values, dtype=pl.Boolean)
    if present and all(isinstance(v, int) and not isinstance(v, bool) for v in present):
        if all(-(2**31) < v < 2**31 for v in present):
            return pl.Series(name, values, dtype=pl.Int32)
        if (name == "id" or name.endswith(".id")) and all(abs(v) < 2**63 for v in present):
            return pl.Series(name, values, dtype=pl.Int64)  # a double would round an id past 2**53
        return pl.Series(name, values, dtype=pl.Float64)
    if present and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in present):
        return pl.Series(name, values, dtype=pl.Float64)
    if present and all(isinstance(v, list) for v in present):
        return pl.Series(
            name,
            [[_r_chr(x) for x in v] if v is not None else None for v in values],
            dtype=pl.List(pl.String),
        )
    return pl.Series(name, [_r_chr(v) for v in values], dtype=pl.String)


def _with_schema(frame: pl.DataFrame, schema: Mapping[str, pl.DataType]) -> pl.DataFrame:
    """Give the columns ``schema`` names its dtypes, and every id column ``Int64``.

    A payload-driven column takes its dtype from one game's values (a run line of ``8`` reads as an
    integer), so the documented ones are cast to their documented dtype.
    """
    ids = [c for c in frame.columns if (c == "id" or c.endswith("_id") or c.startswith("athlete_id_"))]
    casts = [
        pl.col(c).cast(d, strict=False)
        for c, d in schema.items()
        if c in frame.columns and c not in ids and frame.schema[c] != d and d != pl.List(pl.String())
    ]
    return _cast_ids_int64(frame, ids).with_columns(casts)


def _team_header(payload: Mapping[str, Any]) -> dict[str, Any]:
    """The ``home_team_*`` / ``away_team_*`` columns from the summary header's competitors.

    Each side is read from its own competitor entry (``homeAway``); the logo is the first of the
    team's logos and the dark logo the second; the record is the competitor's first (overall) one.
    """
    out: dict[str, Any] = {}
    competitors = [c for c in _arr(_competition(payload).get("competitors")) if isinstance(c, Mapping)]
    for side in ("home", "away"):
        comp = next((c for c in competitors if c.get("homeAway") == side), {})
        team = _obj(comp.get("team"))
        logos = [lg.get("href") for lg in _arr(team.get("logos")) if isinstance(lg, Mapping)]
        records = [r for r in _arr(comp.get("record")) if isinstance(r, Mapping)]
        out.update(
            {
                f"{side}_team_id": _to_int(team.get("id")),
                f"{side}_team_mascot": team.get("name"),
                f"{side}_team_name": team.get("location"),
                f"{side}_team_abbrev": team.get("abbreviation"),
                f"{side}_team_logo": logos[0] if logos else None,
                f"{side}_team_logo_dark": logos[1] if len(logos) > 1 else None,
                f"{side}_team_full_name": team.get("displayName"),
                f"{side}_team_color": team.get("color"),
                f"{side}_team_alternate_color": team.get("alternateColor"),
                f"{side}_team_score": _to_int(comp.get("score")),
                f"{side}_team_winner": _bool(comp.get("winner")),
                f"{side}_team_record": records[0].get("summary") if records else None,
            }
        )
    return out


_S, _I, _I64, _B = pl.String(), pl.Int32(), pl.Int64(), pl.Boolean()
#: The documented play-by-play columns (baseballr's ``espn_mlb_pbp`` return table). A payload's
#: play fields are flattened as ESPN sends them, so a game can carry columns this list does not
#: name (and lack some it does); a zero-row frame has exactly these.
PBP_SCHEMA: dict[str, pl.DataType] = {
    "id": _I64, "sequence_number": _S, "text": _S, "away_score": _I, "home_score": _I,
    "scoring_play": _B, "score_value": _I, "wallclock": _S, "at_bat_id": _I64, "summary_type": _S,
    "outs": _I, "type": pl.List(pl.String()), "bat_order": _I, "at_bat_pitch_number": _I,
    "pitch_velocity": _I, "trajectory": _S, "alternative_play": _S, "type_id": _I64, "type_text": _S,
    "type_type": _S, "type_alternative_text": _S, "type_abbreviation": _S, "period_type": _S,
    "period_number": _I, "period_display_value": _S, "team_id": _I64, "pitch_count_balls": _I,
    "pitch_count_strikes": _I, "result_count_balls": _I, "result_count_strikes": _I, "bats_type": _S,
    "bats_abbreviation": _S, "bats_display_value": _S, "pitch_coordinate_x": _I, "pitch_coordinate_y": _I,
    "pitch_type_id": _I64, "pitch_type_text": _S, "pitch_type_abbreviation": _S, "hit_coordinate_x": _I,
    "hit_coordinate_y": _I, "alternative_type_id": _I64, "alternative_type_text": _S,
    "alternative_type_abbreviation": _S, "alternative_type_alternative_text": _S,
    "alternative_type_type": _S, "on_first_athlete_id": _I64, "on_second_athlete_id": _I64,
    "on_third_athlete_id": _I64, "play_id": _I64, "athlete_id_1": _I64, "athlete_id_2": _I64,
    "athlete_id_3": _I64, "athlete_id_4": _I64, "athlete_id_5": _I64,
    **{
        f"{side}_team_{col}": dtype
        for side in ("home", "away")
        for col, dtype in (
            ("id", _I64), ("mascot", _S), ("name", _S), ("abbrev", _S), ("logo", _S), ("logo_dark", _S),
            ("full_name", _S), ("color", _S), ("alternate_color", _S), ("score", _I), ("winner", _B),
            ("record", _S),
        )
    },
    **_META_SCHEMA,
}  # fmt: skip

#: baseballr's ``athlete_id_1`` - ``athlete_id_5``: a pitcher, a batter and up to three runners.
_PARTICIPANT_SLOTS = 5


def helper_espn_baseball_pbp(payload: Mapping[str, Any] | str | bytes | None) -> pl.DataFrame:
    """One row per play from a summary payload's ``plays`` (``helper_espn_mlb_pbp``).

    Every play field is flattened the way ``jsonlite::fromJSON(flatten = TRUE)`` does it
    (``pitchCoordinate.x`` -> ``pitch_coordinate_x``), the play's participants become ``type`` (their
    roles, in order) and ``athlete_id_1`` - ``athlete_id_5`` (the first five of them), and the
    home and away teams and the game header are added to every row. A zero-row frame with
    :data:`PBP_SCHEMA` when the payload has no plays.
    """
    game = _as_payload(payload)
    plays = [p for p in _arr(game.get("plays")) if isinstance(p, Mapping)]
    if not plays or _competition(game).get("playByPlaySource") == "none":
        return _empty(PBP_SCHEMA)
    names, rows = _flatten_records(plays)
    has_participants = any("participants" in p for p in plays)
    columns: dict[str, pl.Series] = {}
    for name in names:
        if name == "participants":
            roles = [
                [_r_chr(pt.get("type")) for pt in row["participants"] if isinstance(pt, Mapping)]
                if isinstance(row.get("participants"), list) and row["participants"]
                else None
                for row in rows
            ]
            columns["type"] = pl.Series("type", roles, dtype=pl.List(pl.String))
            continue
        columns[name] = _json_column(name, [row.get(name) for row in rows])
    if has_participants:
        columns["play.id"] = _json_column("play.id", [row.get("id") for row in rows])
        for slot in range(_PARTICIPANT_SLOTS):
            slot_ids: list[int | None] = []
            for play in plays:
                parts = [pt for pt in _arr(play.get("participants")) if isinstance(pt, Mapping)]
                slot_ids.append(_to_int(_obj(parts[slot].get("athlete")).get("id")) if slot < len(parts) else None)
            columns[f"athlete.id.{slot + 1}"] = pl.Series(f"athlete.id.{slot + 1}", slot_ids, dtype=pl.Int64)
    header = _team_header(game)
    for col, value in header.items():
        columns[col] = pl.Series(col, [value] * len(plays), dtype=PBP_SCHEMA[col])
    frame = pl.DataFrame(list(columns.values()))
    frame.columns = _janitor_names(frame.columns)
    meta = _game_meta(game)
    frame = frame.with_columns(
        [
            pl.lit(meta[col], dtype=PBP_SCHEMA[col]).alias(col)
            if col != "game_date_time"
            else _series(col, [meta[col]] * len(plays), _DATETIME)
            for col in _META_SCHEMA
        ]
    )
    return _with_schema(frame, PBP_SCHEMA)
