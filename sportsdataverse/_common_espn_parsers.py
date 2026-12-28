"""sportsdataverse._common_espn_parsers — polars DataFrame parsers for ESPN endpoints.

**Documentation**:

* Overview + parser table: https://py.sportsdataverse.org/docs/parsers/
* Test fixture inventory: https://py.sportsdataverse.org/docs/parsers/fixtures
* Architecture (factory + shim): https://py.sportsdataverse.org/docs/architecture/espn-cross-league
* Reusable patterns: https://py.sportsdataverse.org/docs/architecture/building-blocks

Each parser accepts the raw ``Dict`` returned by the corresponding generated
``espn_<league>_<short>`` wrapper (``return_parsed=False``) and returns a tidy ``polars.DataFrame``.

All parsers:

* Return ``polars.DataFrame`` by default; ``pandas.DataFrame`` via
  ``return_as_pandas=True``.
* Return an *empty* frame (zero rows) rather than raising when the payload
  is empty or malformed — callers must guard the ``height == 0`` case.
* Snake-case output column names via
  :func:`sportsdataverse.dl_utils.underscore`.
* Use :func:`pandas.json_normalize` for nested structures, then convert to
  polars at the end — consistent with the rest of the package.

Endpoint → parser mapping
--------------------------

.. list-table::
   :header-rows: 1

   * - Endpoint family
     - Parser
     - Raw payload key
   * - ``_site_v2_scoreboard``
     - :func:`parse_scoreboard`
     - ``events[]``
   * - ``_site_v2_teams``
     - :func:`parse_teams`
     - ``sports[0].leagues[0].teams[]``
   * - ``_site_v2_alt_standings``
     - :func:`parse_standings`
     - ``children[].standings.entries[]``
   * - ``_site_v2_groups``
     - :func:`parse_groups`
     - ``sports[0].leagues[0].groups[]`` / ``groups[]``
   * - ``_espn_athlete_overview``
     - :func:`parse_athlete_overview`
     - ``statistics.splits[].stats[]``
   * - ``_espn_athlete_stats``
     - :func:`parse_athlete_stats`
     - ``categories[].labels``
   * - ``_espn_athlete_gamelog``
     - :func:`parse_athlete_gamelog`
     - ``seasonTypes[].categories[].events[]``
   * - ``_espn_athlete_splits``
     - :func:`parse_athlete_splits`
     - ``categories[].splits[]``
   * - ``_espn_statistics_byathlete``
     - :func:`parse_leaders`
     - ``athletes[]``
   * - ``_core_v2_season_coaches``
     - :func:`parse_coaches`
     - ``items[]``
   * - ``_core_v2_season_draft``
     - :func:`parse_draft`
     - ``rounds[].picks[]``
   * - ``_core_v2_event_competitor_roster``
     - :func:`parse_event_competitor_roster`
     - ``entries[].athlete``
   * - ``_core_v2_event_competitor_statistics``
     - :func:`parse_event_competitor_statistics`
     - ``splits[].categories[].stats[]``
   * - ``_core_v2_athlete_career_stats``
     - :func:`parse_athlete_career_stats`
     - ``splits.categories[].stats[]``
   * - ``_core_v2_athlete_eventlog``
     - :func:`parse_athlete_eventlog`
     - ``events.items[]``
   * - ``_core_v2_season_type_leaders`` / ``leaders_core`` / ``event_competitor_leaders``
     - :func:`parse_core_leaders`
     - ``categories[].leaders[]``
   * - ``_site_v2_statistics_league``
     - :func:`parse_statistics_league`
     - ``stats.categories[].leaders[]``
   * - ``_site_v2_draft``
     - :func:`parse_site_draft`
     - ``picks[]``
   * - ``_site_v2_team_depthcharts``
     - :func:`parse_team_depthcharts`
     - ``depthchart[].positions{}.athletes[]``
   * - ``_core_v2_event_play_personnel``
     - :func:`parse_event_play_personnel`
     - ``playPersonnel[].entries[]``
   * - ``_core_v2_event_competitor_linescores``
     - :func:`parse_event_competitor_linescores`
     - ``items[]``
   * - ``_core_v2_event_plays``
     - :func:`parse_event_plays`
     - ``items[]``
"""

from __future__ import annotations

import functools
import re
import warnings
from collections.abc import Callable
from typing import (
    Any,
)
from typing import (
    Literal as _Literal,
)
from typing import (
    Protocol as _Protocol,
)
from typing import (
    TypeVar as _TypeVar,
)
from typing import (
    cast as _cast,
)
from typing import (
    overload as _overload,
)

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import (
    _cast_ids_int64,
    _documented_empty,
    _empty_from_schema,
    _pandas_ids,
    _str_or_null,
)
from sportsdataverse._common.espn_scoreboard import (
    _broadcast_names as _broadcast_names,
)
from sportsdataverse._common.espn_scoreboard import (
    _scoreboard_event_parsing as _scoreboard_event_parsing,
)
from sportsdataverse._common.espn_scoreboard import (
    scoreboard_rows as _scoreboard_rows,
)
from sportsdataverse._parser_common import _FROM_PANDAS_ERRORS, _empty_frame, _json_normalize, _rows_frame
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import (
    _SHAPE_ERRORS,
    SchemaDriftWarning,
    _error_envelope_code,
    _first_row,
    _object_rows,
    _warn_schema_drift,
)
from sportsdataverse.espn_snapshots import parse_depthchart_snapshot

# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


class _FrameParser(_Protocol):
    """A one-table parser with a literal-sensitive output backend."""

    @_overload
    def __call__(self, payload: dict, return_as_pandas: _Literal[False] = False) -> pl.DataFrame: ...

    @_overload
    def __call__(self, payload: dict, return_as_pandas: _Literal[True]) -> pd.DataFrame: ...

    @_overload
    def __call__(self, payload: dict, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...


class _DocumentedFrameParser(_Protocol):
    """A parser whose documented-empty wrapper also accepts a table override."""

    @_overload
    def __call__(
        self, payload: dict, return_as_pandas: _Literal[False] = False, *, documented_table: str | None = None
    ) -> pl.DataFrame: ...

    @_overload
    def __call__(
        self, payload: dict, return_as_pandas: _Literal[True], *, documented_table: str | None = None
    ) -> pd.DataFrame: ...

    @_overload
    def __call__(
        self, payload: dict, return_as_pandas: bool, *, documented_table: str | None = None
    ) -> pl.DataFrame | pd.DataFrame: ...


def _documented_frame(parse: Callable[[dict, bool], pl.DataFrame | pd.DataFrame]) -> _DocumentedFrameParser:
    """Expose the keyword consumed by _documented_empty without adding a runtime wrapper."""
    return _cast(_DocumentedFrameParser, parse)


def _single_frame(parse: Callable[[dict, bool], pl.DataFrame | pd.DataFrame]) -> _FrameParser:
    """Expose the shared overloads without wrapping or changing a parser's signature."""
    return _cast(_FrameParser, parse)


_Parser = _TypeVar("_Parser", bound=Callable[..., Any])


def _zero_rows_unless_dict(parse: _Parser) -> _Parser:
    """The parser contract on a body that is not data (A-L17, A-M13): zero rows, never a raise.

    A non-dict body (``None``, ``""``, a list) or ESPN's ``{"code", "message"}`` error
    envelope is parsed as ``{}``, which every wrapped parser turns into its empty result,
    instead of raising ``AttributeError`` or flattening the envelope into a one-row frame.
    """

    @functools.wraps(parse)
    def wrapper(payload: Any, *args: Any, **kwargs: Any) -> Any:
        if not isinstance(payload, dict) or _error_envelope_code(payload) is not None:
            payload = {}
        return parse(payload, *args, **kwargs)

    return _cast(_Parser, wrapper)


def _snake_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename all columns to snake_case via :func:`underscore`.

    Two keys that share one snake_case name become one column with the first value present: an MLB player has
    ``debutYear`` and ``debut: {"year": ...}``, both ``debut_year``.
    """
    df.columns = [underscore(c) for c in df.columns]
    if df.columns.is_unique:
        return df
    for name in df.columns[df.columns.duplicated()].unique():
        twins = [df.iloc[:, i] for i, c in enumerate(df.columns) if c == name]
        merged = twins[0]
        for twin in twins[1:]:
            merged = merged.where(merged.notna(), twin)
        first = list(df.columns).index(name)
        df = df.loc[:, df.columns != name].copy()
        df.insert(first, name, merged)
    return df


#: ESPN id columns that are not integers: kept String at the parser boundary (task 5.2). ``now_id`` is ESPN's
#: content id, ``"1-44686270"`` on every news / summary capture.
_TEXT_IDS = frozenset({"now_id"})


def _is_text_id(col: str) -> bool:
    """An ESPN id that is text by design: ``now_id`` (``"1-44686270"``) and the ``uId`` composites, which
    underscore to ``u_id`` / ``*_u_id`` (``athlete_team_u_id`` = ``"s:40~l:46~t:20"`` on every leaders payload)."""
    return col in _TEXT_IDS or col == "u_id" or col.endswith("_u_id")


def _ids_int64(df: pl.DataFrame) -> pl.DataFrame:
    """Every ESPN ``id`` / ``*_id`` column as ``Int64`` (task 5.2: A-M14, A-M15).

    ESPN ships ids as numeric strings in one payload and integers in the next, and the pandas hop turns an
    integer id with a missing value into ``123.0``, so the dtype is fixed here, from the raw integer
    (``_cast_ids_int64``). An id column the cast refuses (a value that is not an integer) stays as it came
    and warns: that is new payload shape, not an id to force.
    """
    cols = [c for c in df.columns if (c == "id" or c.endswith("_id")) and not _is_text_id(c)]
    out = _cast_ids_int64(df, cols)
    refused = [c for c in cols if out.schema[c] != pl.Int64]
    if refused:
        warnings.warn(
            f"ESPN id columns {refused} hold values that are not integer ids; kept as they came",
            SchemaDriftWarning,
            stacklevel=3,
        )
    return out


def _output_frame(
    frame: pl.DataFrame,
    return_as_pandas: bool,
    *,
    original: pd.DataFrame | None = None,
    arrow: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Return the requested backend after each parser has established the schema.

    For pandas-native inputs, retain nested objects and replace only the ID columns.
    FPI and weekly power index historically expose Arrow-backed pandas columns.
    """
    if not return_as_pandas:
        return frame
    if arrow:
        return frame.to_pandas(use_pyarrow_extension_array=True)
    return _pandas_ids(frame, original)


def _to_output(df: pd.DataFrame, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    """Convert pandas DataFrame to polars (or return pandas if requested).

    Handles the ``object`` dtype that polars cannot infer to a scalar type
    by casting those columns to ``str``. Id columns leave as ``Int64`` (:func:`_ids_int64`); the pandas
    frame keeps its other columns as they are and carries the same ids as pandas' nullable ``Int64``
    (R981-2), read from the polars cast so both outputs agree.
    """
    pdf = df
    if return_as_pandas:
        df = df.copy()  # the stringifying below must not reach the pandas frame returned
    # Replace any remaining pure-Python objects (dicts/lists) with their
    # string representations so polars can ingest them without errors.
    for col in [c for c in df.columns if df[c].dtype == "object"]:
        df[col] = df[col].apply(lambda v: str(v) if isinstance(v, (dict, list)) else v)
    try:
        out = pl.from_pandas(df)
    except _FROM_PANDAS_ERRORS:
        # Last-resort: stringify everything that is still object-typed
        for col in [c for c in df.columns if df[c].dtype == "object"]:
            df[col] = df[col].map(_str_or_null)  # a missing cell stays null, never "nan"
        out = pl.from_pandas(df)
    out = _ids_int64(out)
    return _output_frame(out, return_as_pandas, original=pdf)


# ===========================================================================
# 1. Scoreboard
# ===========================================================================


@_documented_frame
@_documented_empty("scoreboard")
@_zero_rows_unless_dict
def parse_scoreboard(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a scoreboard response into a tidy polars frame.

    Input: raw payload from ``_site_v2_scoreboard()`` (or any per-league
    ``espn_{league}_scoreboard()`` wrapper).
    Output: one row per event with columns covering game_id, date,
    season_year, season_type, status_*, venue_*, home_*, away_*.

    Args:
        payload: Raw JSON dict from the scoreboard endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty or missing
        the ``events`` key.

    Example:
        Parse a pre-fetched payload::

            from sportsdataverse._common_espn_parsers import parse_scoreboard
            from sportsdataverse.nba import espn_nba_scoreboard

            raw = espn_nba_scoreboard(dates=20240101, return_parsed=False)
            df = parse_scoreboard(raw)
            print(df.shape)
    """
    rows = _scoreboard_rows(payload)
    if not rows:
        return _empty_frame(return_as_pandas)
    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 2. Teams (site v2)
# ===========================================================================


@_documented_frame
@_documented_empty("teams")
@_zero_rows_unless_dict
def parse_teams(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a site-v2 teams response into a tidy polars frame.

    Input: raw payload from ``_site_v2_teams()`` (``sports[0].leagues[0].teams[]``).
    Output: one row per team, columns from the ``team`` sub-object flattened
    via ``pd.json_normalize``.

    Args:
        payload: Raw JSON dict from the teams endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.

    Example:
        Parse a pre-fetched payload::

            from sportsdataverse._common_espn_parsers import parse_teams
            raw = _site_v2_teams("basketball", "nba")
            df = parse_teams(raw)
            print(df.select(["team_id", "team_abbreviation"]).head())
    """
    if not payload:
        return _empty_frame(return_as_pandas)
    try:
        sports = payload.get("sports") or []
        if sports:
            leagues = (sports[0] or {}).get("leagues") or []
            teams_raw = (leagues[0] or {}).get("teams") or [] if leagues else []
        else:
            # Alternate shape: top-level "items" (core v2) or "teams"
            teams_raw = payload.get("items") or payload.get("teams") or []

        if not teams_raw:
            return _empty_frame(return_as_pandas)

        # Strip heavy sub-objects that polars can't handle and we don't need
        _drop = {"record", "links", "nextEvent", "standingSummary"}
        cleaned = []
        for entry in _object_rows(teams_raw):  # the row rule: a null team is dropped (4.13)
            t = dict(entry.get("team") or entry)
            for k in _drop:
                t.pop(k, None)
            cleaned.append({"team": t})
    except _SHAPE_ERRORS as exc:  # the walk to the team objects met another shape
        _warn_schema_drift("parse_teams: teams", exc)
        return _empty_frame(return_as_pandas)
    df = _json_normalize(cleaned, sep="_")  # a list of {"team": dict} always normalizes
    return _to_output(_snake_columns(df), return_as_pandas)


# ===========================================================================
# 3. Standings (alt v2)
# ===========================================================================


def _extract_standing_entries(
    children: list[dict],
    parent_name: str = "",
    parent_abbreviation: str = "",
) -> list[dict]:
    """Recursively flatten standings entries from a ``children[]`` list.

    Each entry in ``children`` may have its own ``children`` (e.g. conference
    → division). Recursion stops when ``standings.entries`` is present.
    """
    rows: list[dict] = []
    for child in children:
        group_name = child.get("name") or parent_name
        group_abbr = child.get("abbreviation") or parent_abbreviation
        entries = (child.get("standings") or {}).get("entries") or []
        if entries:
            for entry in entries:
                team = entry.get("team") or {}
                stats_list = entry.get("stats") or []
                row: dict = {
                    "group_name": group_name,
                    "group_abbreviation": group_abbr,
                    "team_id": team.get("id"),
                    "team_name": team.get("name"),
                    "team_abbreviation": team.get("abbreviation"),
                    "team_display_name": team.get("displayName"),
                    "team_location": team.get("location"),
                    "team_logo": team.get("logo"),
                }
                for stat in stats_list:
                    col = underscore(stat.get("name") or stat.get("abbreviation") or "")
                    row[col] = stat.get("value")
                rows.append(row)
        # Recurse into nested children
        sub = child.get("children") or []
        if sub:
            rows.extend(_extract_standing_entries(sub, group_name, group_abbr))
    return rows


@_documented_frame
@_documented_empty("standings")
@_zero_rows_unless_dict
def parse_standings(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a standings (alt v2) response into a tidy polars frame.

    Input: raw payload from ``_site_v2_alt_standings()``.
    Output: one row per team entry, with per-team ``stats[]`` values pivoted
    into individual columns. Carries ``group_name`` (conference/division).

    Args:
        payload: Raw JSON dict from the standings endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.

    Example:
        Parse a pre-fetched payload::

            from sportsdataverse._common_espn_parsers import parse_standings
            raw = _site_v2_alt_standings("basketball", "nba", season=2024)
            df = parse_standings(raw)
            df.select(["team_abbreviation", "wins", "losses"]).head(10)
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    children = payload.get("children") or []
    # Some shapes wrap under "standings" at top level
    if not children:
        entries = (payload.get("standings") or {}).get("entries") or []
        if entries:
            children = [payload]  # treat the top-level as a single group

    if not children:
        return _empty_frame(return_as_pandas)

    rows = _extract_standing_entries(children)
    if not rows:
        return _empty_frame(return_as_pandas)

    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 4. Groups (conferences/divisions)
# ===========================================================================


def _flatten_groups(groups: list[dict], parent_id: str = "", depth: int = 0) -> list[dict]:
    """Recursively flatten a groups list."""
    rows: list[dict] = []
    for g in _object_rows(groups):  # the row rule, at every level (R953-7): raises TypeError on drift
        children = _object_rows(g.get("children") or [])
        row = {
            "group_id": g.get("id") or g.get("groupId"),
            "name": g.get("name"),
            "abbreviation": g.get("abbreviation") or g.get("abbrev"),
            "short_name": g.get("shortName"),
            "is_conference": g.get("isConference", depth == 0),
            "parent_group_id": parent_id or None,
            "depth": depth,
            "children_count": len(children),
        }
        rows.append(row)
        if children:
            rows.extend(_flatten_groups(children, parent_id=row["group_id"] or "", depth=depth + 1))
    return rows


@_documented_frame
@_documented_empty("conferences")
@_zero_rows_unless_dict
def parse_groups(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a groups response into a tidy polars frame.

    Input: raw payload from ``_site_v2_groups()``.
    Output: one row per group (conference or division), with columns
    group_id, name, abbreviation, is_conference, children_count.

    Args:
        payload: Raw JSON dict from the groups endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    # Shape varies: sports[0].leagues[0].groups[] or groups[]
    try:
        sports = payload.get("sports") or []
        if sports:
            leagues = (sports[0] or {}).get("leagues") or []
            groups = (leagues[0] or {}).get("groups") or [] if leagues else []
        else:
            groups = payload.get("groups") or []
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_groups: sports", exc)
        groups = []

    if not groups:
        return _empty_frame(return_as_pandas)

    try:
        rows = _flatten_groups(groups)
    except _SHAPE_ERRORS as exc:  # a group or child that is not an object (a null one is dropped)
        _warn_schema_drift("parse_groups: groups", exc)
        return _empty_frame(return_as_pandas)
    if not rows:
        return _empty_frame(return_as_pandas)

    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 5. Athlete overview
# ===========================================================================


@_documented_frame
@_documented_empty("fpi", arrow=True)
@_zero_rows_unless_dict
def parse_fpi(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an ESPN fitt-v3 ``powerindex`` payload into a tidy team-season frame.

    Input: raw payload from ``espn_{league}_fpi()``.
    Output: one row per team, with a column per FPI field.

    The per-team ``categories`` blocks carry ``values`` as POSITIONAL arrays and
    leave ``names`` null, so the labels are taken from the TOP-LEVEL ``categories``
    metadata. Pair only the shared prefix within each category. ESPN can send
    fewer values than names, and the next category must restart at index zero.

    ``fpirank`` appears in both the ``fpi`` and ``resume`` categories; the second
    occurrence is suffixed rather than overwriting the first, so neither is lost.

    Empty / malformed payloads return a zero-row frame rather than raising.
    """
    teams = (payload or {}).get("teams") or []
    if not teams:
        return _empty_frame(return_as_pandas)

    names_by_cat = {c.get("name"): (c.get("names") or []) for c in (payload or {}).get("categories") or []}
    rows = []
    for entry in teams:
        tm = entry.get("team") or {}
        row: dict[str, Any] = {
            "team_id": tm.get("id"),
            "team_uid": tm.get("uid"),
            "team_abbreviation": tm.get("abbreviation"),
            "team_display_name": tm.get("displayName"),
            "team_short_display_name": tm.get("shortDisplayName"),
            "team_nickname": tm.get("nickname"),
            "season": (payload or {}).get("requestedSeason"),
        }
        for cat in entry.get("categories") or []:
            names = cat.get("names") or names_by_cat.get(cat.get("name")) or []
            values = cat.get("values") or []
            for name, value in zip(names, values, strict=False):
                key = underscore(str(name))
                if key in row:
                    key = f"{key}_{underscore(str(cat.get('name') or 'x'))}"
                row[key] = value
        rows.append(row)

    df = _json_normalize(rows)
    out = _ids_int64(pl.from_pandas(df))
    return _output_frame(out, return_as_pandas, arrow=True)


@_documented_frame
@_documented_empty("season_week_powerindex", arrow=True)
@_zero_rows_unless_dict
def parse_weekly_powerindex(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a core-v2 weekly ``powerindex`` payload into a tidy team-week frame.

    Input: raw payload from ``espn_{league}_season_week_powerindex()``.
    Output: one row per team, one column per FPI field, plus the point-in-time
    stamps that make the row usable as an as-of-week value.

    Unlike the fitt-v3 season table, these values are a genuine weekly snapshot --
    ``lastUpdated`` / ``run_date_time_key`` record when ESPN computed them, and the
    figures move across weeks. The fitt-v3 endpoint accepts a ``week`` parameter
    and silently ignores it, so it cannot substitute for this.

    ``team_id`` is parsed out of the team ``$ref`` rather than fetched, keeping the
    parse to a single request. Fields arrive as ``name``/``value`` pairs under
    ``predictives`` and ``efficiencies``; both are flattened into one row, and a
    name colliding across the two blocks is suffixed rather than overwritten.

    Empty / malformed payloads return a zero-row frame rather than raising.
    """
    items = (payload or {}).get("items") or []
    if not items:
        return _empty_frame(return_as_pandas)

    rows = []
    for it in items:
        ref = ((it or {}).get("team") or {}).get("$ref", "") or ""
        m = re.search(r"/teams/(\d+)", ref)
        row: dict[str, Any] = {
            "team_id": int(m.group(1)) if m else None,
            "season": it.get("season"),
            "last_updated": it.get("lastUpdated"),
            "run_date_time_key": it.get("runDateTimeKey"),
        }
        for block in ("predictives", "efficiencies"):
            for f in it.get(block) or []:
                key = underscore(str(f.get("name") or ""))
                if not key:
                    continue
                if key in row:
                    key = f"{key}_{block[:3]}"
                row[key] = f.get("value")
        rows.append(row)

    out = _ids_int64(pl.from_pandas(_json_normalize(rows)))
    return _output_frame(out, return_as_pandas, arrow=True)


@_documented_frame
@_documented_empty("athlete_overview")
@_zero_rows_unless_dict
def parse_athlete_overview(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an athlete overview response into a tidy polars frame.

    Input: raw payload from ``_espn_athlete_overview()``.
    Output: one row per stats split (season / career / etc.) with columns
    matching the stat labels. Bio fields (name, position, etc.) are carried
    on every row.

    Args:
        payload: Raw JSON dict from the athlete overview endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.

    Note:
        The overview shape varies by sport.  When ``statistics.splits``
        is absent the function falls back to ``pd.json_normalize(payload)``.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    athlete = payload.get("athlete") or {}
    bio = {
        "athlete_id": athlete.get("id"),
        "athlete_display_name": athlete.get("displayName"),
        "athlete_short_name": athlete.get("shortName"),
        "athlete_position": (athlete.get("position") or {}).get("abbreviation"),
        "athlete_jersey": athlete.get("jersey"),
        "athlete_team_id": (athlete.get("team") or {}).get("id"),
        "athlete_team_abbreviation": (athlete.get("team") or {}).get("abbreviation"),
    }

    statistics = payload.get("statistics") or {}
    splits = statistics.get("splits") or []

    rows: list[dict] = []
    for split in splits:
        labels: list[str] = statistics.get("labels") or split.get("labels") or []
        names: list[str] = statistics.get("names") or split.get("names") or labels
        stats: list = split.get("stats") or []
        row = dict(bio)
        row["split_name"] = split.get("name") or split.get("displayName")
        row["split_category"] = split.get("category")
        for i, val in enumerate(stats):
            col = underscore(names[i]) if i < len(names) else f"stat_{i}"
            row[col] = val
        rows.append(row)

    if not rows:
        # Fallback: flatten whatever is in the payload
        df = _json_normalize(payload, sep="_")
        df = _snake_columns(df)
        return _to_output(df, return_as_pandas)

    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 6. Athlete stats
# ===========================================================================


def _stat_split_row(cat_name: str, names: list[str], split: dict) -> dict:
    """One row of a stat category: the split's labels plus its ``stats`` under ``names``.

    A Web v3 per-season row carries ``season`` instead of a name: its label becomes
    ``split_name`` and the row gains ``season`` (end year), ``team_id`` and ``position``.
    """
    season = split.get("season")
    season = season if isinstance(season, dict) else {}
    row = {
        "category": cat_name,
        "split_name": split.get("name") or split.get("displayName") or season.get("displayName"),
        "split_category": split.get("category"),
        "split_value": split.get("value"),
    }
    if season:
        row.update(season=season.get("year"), team_id=split.get("teamId"), position=split.get("position"))
    for i, val in enumerate(split.get("stats") or []):
        row[underscore(names[i]) if i < len(names) else f"stat_{i}"] = val
    return row


def _int64_columns(df: pd.DataFrame, cols: tuple[str, ...]) -> pd.DataFrame:
    """Cast ``cols`` to nullable Int64 on both branches (A-M15): one null (a Career row) must not
    turn a year or an id Float64, and ESPN's ``"20"`` must not stay a string."""
    for col in cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    return df


def _category_rows(cat: dict) -> list[dict]:
    """The rows of one stat category: its named ``splits``, or Web v3's per-season ``statistics``
    followed by a ``"Career"`` row from the category's ``totals`` (season, team and position null)."""
    cat_name = cat.get("name") or cat.get("displayName") or ""
    labels = cat.get("labels") or cat.get("names") or []
    names = cat.get("names") or labels
    # Web v3 answers one row per season and team under ``statistics`` (real capture, 2026-10-18).
    splits = cat.get("splits") or cat.get("statistics") or []
    rows = (
        [_stat_split_row(cat_name, names, sp) for sp in splits if isinstance(sp, dict)]
        if isinstance(splits, list)
        else []
    )
    totals = cat.get("totals")
    if "statistics" in cat and isinstance(totals, list) and totals:
        rows.append(_stat_split_row(cat_name, names, {"name": "Career", "stats": totals}))
    return rows


@_documented_frame
@_documented_empty("athlete_stats")
@_zero_rows_unless_dict
def parse_athlete_stats(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an athlete stats response into a tidy polars frame.

    Input: raw payload from ``_espn_athlete_stats()``.
    Output: one row per (category × split) combination. The parallel
    ``labels``/``names``/``displayNames`` arrays become column names; each
    ``splits[].stats[]`` array becomes the values. The Web v3 payload holds
    its rows under ``categories[].statistics[]``, one per season and team:
    ``split_name`` is then the season label (``"2010-11"``) and the row also
    carries ``season`` (the end year), ``team_id`` and ``position``; each
    category's ``totals`` (the career line) adds a ``split_name="Career"`` row
    whose ``season``, ``team_id`` and ``position`` are null. The stat columns
    are named from each category's ``names``, so they differ by sport.

    Args:
        payload: Raw JSON dict from the athlete stats endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    categories = payload.get("categories") or []
    if not categories:
        # Try direct labels/splits at top level (some sport variants)
        labels = payload.get("labels") or []
        splits = payload.get("splits") or []
        if labels and splits:
            categories = [{"labels": labels, "splits": splits, "name": "default"}]

    if not categories:
        df = _json_normalize(payload, sep="_")
        return _to_output(_snake_columns(df), return_as_pandas)

    rows: list[dict] = []
    for cat in categories if isinstance(categories, list) else []:
        if isinstance(cat, dict):
            rows.extend(_category_rows(cat))

    if not rows:
        return _empty_frame(return_as_pandas)

    return _to_output(_int64_columns(_snake_columns(_rows_frame(rows)), ("season", "team_id")), return_as_pandas)


# ===========================================================================
# 7. Athlete gamelog
# ===========================================================================


def _unique_stat_columns(names: list[str]) -> list[str]:
    """snake_case stat names, suffixed ``_2``, ``_3`` on a repeat (NFL labels repeat ``YDS``/``TD``).

    Suffixes skip any name already emitted, so ``["YDS", "YDS", "YDS_2"]`` gives
    ``yds, yds_2, yds_2_2`` and no stat overwrites another.
    """
    out: list[str] = []
    used: set = set()
    for n in names:
        base = col = underscore(n)
        k = 1
        while col in used:
            k += 1
            col = f"{base}_{k}"
        used.add(col)
        out.append(col)
    return out


def _gamelog_home_away(ev: dict, opp: dict) -> str | None:
    """The athlete's side, from which side the opponent was on (``atVs`` is ``vs`` at neutral sites too)."""
    opp_id = str(opp.get("id") or "")
    if not opp_id:
        return None
    if opp_id == str(ev.get("homeTeamId")):
        return "away"
    if opp_id == str(ev.get("awayTeamId")):
        return "home"
    return None


def _gamelog_seasons(payload: dict, top_events: Any) -> list[dict]:
    """Wrap flat event feeds in the same hierarchy as a season-based game log."""
    season_types: list[dict] = payload.get("seasonTypes") or []
    if not season_types:
        # Fallback: top-level events (a list, or the web v3 map, whose key is the event id)
        if isinstance(top_events, dict):
            events = [
                {"id": k, **v} if isinstance(v, dict) and not (v.get("id") or v.get("eventId")) else v
                for k, v in top_events.items()
            ]
        else:
            events = top_events
        if events:
            season_types = [{"id": None, "name": None, "categories": [{"name": None, "events": events}]}]
    return season_types


@_documented_frame
@_documented_empty("athlete_gamelog")
@_zero_rows_unless_dict
def parse_athlete_gamelog(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an athlete gamelog response into a tidy polars frame.

    Input: raw payload from ``_espn_athlete_gamelog()``.
    Output: one row per game from ``seasonTypes[].categories[].events[]``.
    Carries season_type_id, season_type_name, category + per-event game-stats.

    ESPN's web v3 gamelog keeps the stat ``names``/``labels`` at the top of the
    payload (a category is a month split and carries none) and the per-game
    metadata in a top-level ``events`` map keyed by event id; a category's
    ``events[]`` holds only ``{eventId, stats}``. Both are read from there when
    a category lacks them.

    Args:
        payload: Raw JSON dict from the athlete gamelog endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    top_names: list[str] = payload.get("names") or payload.get("labels") or []
    top_events = payload.get("events") or {}
    # the web v3 shape: a map of event id -> game metadata
    event_meta: dict[str, dict] = top_events if isinstance(top_events, dict) else {}

    season_types = _gamelog_seasons(payload, top_events)

    rows: list[dict] = []
    for st in season_types:
        st_id = st.get("id")
        st_name = st.get("name") or st.get("displayName")
        categories = st.get("categories") or []
        for cat in categories:
            cat_name = cat.get("name") or cat.get("displayName")
            names = _unique_stat_columns(cat.get("names") or cat.get("labels") or top_names)
            events = cat.get("events") or []
            for ev in events:
                if not isinstance(ev, dict):
                    continue
                event_ref = ev.get("eventId") or ev.get("id") or ev.get("event", {}).get("id")
                meta = event_meta.get(str(event_ref))
                # supplemental metadata only: a malformed entry is ignored, never raised on
                if isinstance(meta, dict):
                    ev = {**meta, **ev}
                opp = ev.get("opponent") or {}
                row = {
                    "season_type_id": st_id,
                    "season_type_name": st_name,
                    "category": cat_name,
                    "event_id": event_ref,
                    "event_date": ev.get("date") or ev.get("gameDate"),
                    "home_away": ev.get("homeAway") or _gamelog_home_away(ev, opp),
                    "score": ev.get("score"),
                    "opponent_id": opp.get("id"),
                    "opponent_abbreviation": opp.get("abbreviation"),
                    "opponent_display_name": opp.get("displayName"),
                    "game_result": ev.get("gameResult"),
                    "game_processed": ev.get("gameProcessed"),
                }
                stats: list = ev.get("stats") or []
                for i, val in enumerate(stats):
                    row[names[i] if i < len(names) else f"stat_{i}"] = val
                rows.append(row)

    if not rows:
        return _empty_frame(return_as_pandas)

    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 8. Athlete splits
# ===========================================================================


@_documented_frame
@_documented_empty("athlete_splits")
@_zero_rows_unless_dict
def parse_athlete_splits(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an athlete splits response into a tidy polars frame.

    Input: raw payload from ``_espn_athlete_splits()``.
    Output: one row per split with columns matching the category labels.

    Args:
        payload: Raw JSON dict from the athlete splits endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    categories = payload.get("categories") or []
    rows: list[dict] = []

    for cat in categories:
        cat_name = cat.get("name") or cat.get("displayName") or ""
        labels: list[str] = cat.get("labels") or cat.get("names") or []
        names: list[str] = cat.get("names") or labels
        splits = cat.get("splits") or []
        for split in splits:
            stats: list = split.get("stats") or []
            row = {
                "category": cat_name,
                "split_name": split.get("name") or split.get("displayName"),
                "split_abbreviation": split.get("abbreviation"),
                "split_category": split.get("category"),
                "split_value": split.get("value"),
                "split_description": split.get("description"),
            }
            for i, val in enumerate(stats):
                col = underscore(names[i]) if i < len(names) else f"stat_{i}"
                row[col] = val
            rows.append(row)

    if not rows:
        # Safe fallback
        df = _json_normalize(payload, sep="_")
        return _to_output(_snake_columns(df), return_as_pandas)

    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 9. Leaders (statistics/byathlete)
# ===========================================================================


def _leaders_stat_columns(categories: list[dict]) -> dict[str | None, list[str]]:
    """``{category name: [column per values[] slot]}`` from the payload's top-level ``categories``.

    ``names[i]`` labels ``values[i]`` (``labels`` only where a category ships no ``names``). Labels repeat inside a
    category (``PTS`` is both points and points per game), so a name already taken falls back to ``stat_{i}``
    rather than letting the second value overwrite the first.
    """
    columns: dict[str | None, list[str]] = {}
    for cat in categories:
        if not isinstance(cat, dict):
            continue
        prefix = underscore(cat.get("name") or "")
        cols: list[str] = []
        for i, stat in enumerate(cat.get("names") or cat.get("labels") or []):
            col = f"{prefix}_{underscore(stat)}"
            cols.append(col if col not in cols else f"{prefix}_stat_{i}")
        columns[cat.get("name")] = cols
    return columns


def _leaders_sort_offset(pagination: Any, page_size: int) -> int:
    """Rows before this page in ESPN's order: ``(page - 1) * limit``; the page's own size when ``limit`` is absent."""
    page = pagination if isinstance(pagination, dict) else {}
    try:
        return (int(page.get("page") or 1) - 1) * int(page.get("limit") or page_size)
    except (TypeError, ValueError):
        return 0


@_documented_frame
@_documented_empty("leaders")
@_zero_rows_unless_dict
def parse_leaders(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a statistics-by-athlete leaderboard response into a tidy polars frame.

    Input: raw payload from the web v3 ``statistics/byathlete`` endpoint.
    Output: one row per athlete in ``athletes[]``, in ESPN's sort order, with the
    athlete and team identity plus one column per stat, named
    ``{category}_{stat}`` (``passing_passing_yards``): the stat names come from the
    payload's top-level ``categories[].names[]`` and the values from the athlete's
    ``categories[].values[]``, matched by category name. Every declared stat gets a
    Float64 column, null where no athlete on the page carries that category.

    The stats stay wide and category-prefixed (unlike :func:`parse_athlete_splits`)
    because the same stat name means different things in different categories:
    football ``interceptions`` is thrown under ``passing`` and made under
    ``defensive``. ``sort_order`` is the row's place in ESPN's order across pages,
    ``(page - 1) * limit + n``; it is a position, not a rank (ties still count up).
    ESPN's own per-stat ranks and the page counts stay in the raw payload
    (``return_parsed=False``). A league without a leaderboard (ESPN answers
    ``{currentSeason}`` alone) gives zero rows.

    Args:
        payload: Raw JSON dict from the statistics/byathlete endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: One row per athlete, columns as above (pandas with ``return_as_pandas=True``). The
        generated ``espn_<league>_leaders`` wrappers document the columns in the ``leaders`` returns table
        (``leaders/<league>`` where a league has its own), and give that table's columns at zero rows.
    """
    athletes = payload.get("athletes") if payload else None
    if not isinstance(athletes, list) or not athletes:
        return _empty_frame(return_as_pandas)

    columns = _leaders_stat_columns(payload.get("categories") or [])
    # declared first, so a category no athlete on the page carries still gets its (all-null) columns
    stat_cols = dict.fromkeys(col for cols in columns.values() for col in cols)
    offset = _leaders_sort_offset(payload.get("pagination"), len(athletes))
    rows: list[dict] = []
    for n, entry in enumerate((e for e in athletes if isinstance(e, dict)), start=1):
        athlete = entry.get("athlete") or {}
        row = {
            "sort_order": offset + n,
            "athlete_id": athlete.get("id"),
            "athlete_uid": athlete.get("uid"),
            "athlete_display_name": athlete.get("displayName"),
            "athlete_short_name": athlete.get("shortName"),
            "athlete_first_name": athlete.get("firstName"),
            "athlete_last_name": athlete.get("lastName"),
            "athlete_position": (athlete.get("position") or {}).get("abbreviation"),
            "athlete_status": (athlete.get("status") or {}).get("name"),
            "team_id": athlete.get("teamId"),
            "team_abbreviation": athlete.get("teamShortName"),
            "team_name": athlete.get("teamName"),
        }
        for cat in entry.get("categories") or []:
            cols = columns.get(cat.get("name")) or []
            for i, val in enumerate(cat.get("values") or []):
                # a slot past the declared names (or an undeclared category) keeps its value under stat_{i}
                col = cols[i] if i < len(cols) else f"{underscore(cat.get('name') or '')}_stat_{i}"
                stat_cols[col] = None
                row[col] = val
        rows.append(row)
    if not rows:
        return _empty_frame(return_as_pandas)

    identity = [c for c in rows[0] if c not in stat_cols]
    df = _rows_frame(rows).reindex(columns=[*identity, *stat_cols])
    # values[] is numeric or null; a category no athlete on the page has (all null) must stay Float64,
    # not ride the pandas hop to an all-null String column
    for col in stat_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 10. Coaches (season-scoped)
# ===========================================================================


@_documented_frame
@_documented_empty("season_coaches")
@_zero_rows_unless_dict
def parse_coaches(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a season coaches response into a tidy polars frame.

    Input: raw payload from ``_core_v2_season_coaches()``.
    Output: one row per coach from ``items[]`` (or ``coaches[]``).

    Args:
        payload: Raw JSON dict from the season coaches endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.

    Note:
        The core-v2 coaches endpoint uses ``$ref``-heavy pagination. This
        parser handles the *inline* shape (``items[].id`` present). When
        items contain only ``$ref`` links, the frame has a single ``$ref``
        column; the wrapper's ``follow_links=True`` fetches the coaches first.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    items = payload.get("items") or payload.get("coaches") or []
    if not items:
        return _empty_frame(return_as_pandas)
    items = _object_rows(items, "parse_coaches: items")
    if items is None:
        return _empty_frame(return_as_pandas)

    rows: list[dict] = []
    for item in items:
        # Flatten only scalar fields; drop deep nesting that varies per coach
        row: dict = {}
        for k, v in item.items():
            if isinstance(v, (str, int, float, bool)) or v is None:
                row[k] = v
            elif isinstance(v, dict):
                for k2, v2 in v.items():
                    if isinstance(v2, (str, int, float, bool)) or v2 is None:
                        row[f"{k}_{k2}"] = v2
        rows.append(row)

    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 11. Draft
# ===========================================================================


@_documented_frame
@_documented_empty("season_draft")
@_zero_rows_unless_dict
def parse_draft(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a draft response into a tidy polars frame.

    Input: raw payload from the ``season_draft`` (Core v2) wrapper; the Site v2 ``draft``
    wrapper has its own parser, :func:`parse_site_draft`.
    Output: the Core v2 season draft is an index whose ``rounds`` is a
    ``{"$ref"}`` link, with no picks inline, so it parses to ONE row of the
    draft's own fields (``year``, ``display_name``, ``number_of_rounds``, the
    ``$ref`` links; NFL adds ``needs``). The picks are a separate endpoint. A
    payload that does carry its rounds inline gives one row per pick from
    ``rounds[].picks[]``, falling back to ``items[]`` or ``picks[]``.

    Args:
        payload: Raw JSON dict from the draft endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.

    Note:
        The NBA and NFL season drafts (2024 captures) are the index row. The
        inline ``rounds[].picks[]`` / ``items[]`` / ``picks[]`` shapes have no
        committed capture (the Core v2 ``draft/rounds`` page is :func:`parse_draft_rounds`).
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    rounds = payload.get("rounds") or []
    if isinstance(rounds, dict):  # Core v2: the rounds are a $ref, so this is the draft's index row
        return _single_row(payload, return_as_pandas)
    all_picks: list[dict] = []

    try:
        if rounds:
            for rnd in _object_rows(rounds):  # the row rule, rounds and picks alike, inside the catch
                round_num = rnd.get("number") or rnd.get("round")
                picks = rnd.get("picks") or rnd.get("items") or []
                for pick in _object_rows(picks):
                    p = dict(pick)
                    p.setdefault("round_number", round_num)
                    all_picks.append(p)
        else:
            # Fallback shapes
            all_picks = payload.get("picks") or payload.get("items") or []

        if not all_picks:
            return _empty_frame(return_as_pandas)
        df = _json_normalize(_object_rows(all_picks), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_draft: rounds" if rounds else "parse_draft: all_picks", exc)
        return _empty_frame(return_as_pandas)
    else:
        df = _snake_columns(df)
        return _to_output(df, return_as_pandas)


# ===========================================================================
# 12. Event competitor roster
# ===========================================================================


def _roster_athlete_fields(athlete: dict) -> dict:
    row: dict = {}
    for k, v in athlete.items():
        if isinstance(v, (str, int, float, bool)) or v is None:
            row[k] = v
        elif isinstance(v, dict):
            for k2, v2 in v.items():
                if isinstance(v2, (str, int, float, bool)) or v2 is None:
                    row[f"{k}_{k2}"] = v2
    return row


@_documented_frame
@_documented_empty("event_competitor_roster")
@_zero_rows_unless_dict
def parse_event_competitor_roster(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an event competitor roster response into a tidy polars frame.

    Input: raw payload from ``_core_v2_event_competitor_roster()``.
    Output: one row per athlete from ``entries[].athlete`` (flattened).

    Args:
        payload: Raw JSON dict from the event competitor roster endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    entries = payload.get("entries") or payload.get("items") or []
    if not entries:
        return _empty_frame(return_as_pandas)
    entries = _object_rows(entries, "parse_event_competitor_roster: entries")
    if entries is None:
        return _empty_frame(return_as_pandas)

    rows: list[dict] = []
    for entry in entries:
        athlete = entry.get("athlete") or entry
        row = _roster_athlete_fields(athlete)
        # Also carry entry-level metadata (status, active, etc.)
        for k in ("active", "starter", "didNotPlay", "ejected", "playingTime"):
            if k in entry:
                row.setdefault(k, entry[k])
        rows.append(row)

    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 13. Event competitor statistics
# ===========================================================================


@_documented_frame
@_documented_empty("event_competitor_statistics")
@_zero_rows_unless_dict
def parse_event_competitor_statistics(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an event competitor statistics response into a tidy polars frame.

    Input: raw payload from ``_core_v2_event_competitor_statistics()``.
    Output: one row per stat from ``splits[].categories[].stats[]``.
    Each row carries split_name, category_name, stat_name, stat_abbreviation,
    stat_value, stat_display_value.

    Args:
        payload: Raw JSON dict from the event competitor statistics endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    rows = _split_stat_rows(payload)
    if not rows:
        df = _json_normalize(payload, sep="_")
        return _to_output(_snake_columns(df), return_as_pandas)

    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


def _split_stat_rows(payload: dict) -> list[dict]:
    """One row per stat of a Core v2 statistics payload: ``splits[].categories[].stats[]``.

    ``splits`` is one object ("All Splits") on Core v2, a list elsewhere; a payload with
    ``categories`` at the top level reads as one unnamed split.
    """
    splits = payload.get("splits") or []
    if isinstance(splits, dict):  # Core v2 answers one split object ("All Splits"), not a list
        splits = [splits]
    if not splits:
        # Some endpoints expose categories directly
        cats = payload.get("categories") or []
        if cats:
            splits = [{"name": None, "categories": cats}]

    rows: list[dict] = []
    for split in (s for s in splits if isinstance(s, dict)):
        split_name = split.get("name") or split.get("displayName")
        for cat in (c for c in split.get("categories") or [] if isinstance(c, dict)):
            cat_name = cat.get("name") or cat.get("displayName")
            for stat in (s for s in cat.get("stats") or [] if isinstance(s, dict)):
                rows.append(
                    {
                        "split_name": split_name,
                        "category_name": cat_name,
                        "stat_name": stat.get("name"),
                        "stat_abbreviation": stat.get("abbreviation"),
                        "stat_value": stat.get("value"),
                        "stat_display_value": stat.get("displayValue"),
                        "stat_description": stat.get("description"),
                    },
                )
    return rows


def _ref_id(node: Any, segment: str) -> int | None:
    """The integer id after ``/<segment>/`` in a Core v2 ``{"$ref": url}`` link, or None."""
    ref = node.get("$ref") if isinstance(node, dict) else None
    m = re.search(rf"/{segment}/(\d+)", ref) if isinstance(ref, str) else None
    return int(m.group(1)) if m else None


def _ref_url(node: Any) -> str | None:
    """The URL of a Core v2 ``{"$ref": url}`` link, or None."""
    ref = node.get("$ref") if isinstance(node, dict) else None
    return ref if isinstance(ref, str) else None


def _number(value: Any) -> float | None:
    """``value`` when it is a JSON number, else None: a placeholder such as ``"--"``, a numeric string or a
    boolean is not a stat value, and polars would raise on the first or silently coerce the others."""
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _ref_season(payload: Any) -> tuple[int | None, int | None]:
    """``(season, season_type)`` from a payload's own ``$ref`` (``/seasons/<y>/`` and ``/types/<t>/``), or None."""
    ref = payload.get("$ref") if isinstance(payload, dict) else None
    if not isinstance(ref, str):
        return None, None
    season = re.search(r"/seasons/(\d+)(?:/|\?|$)", ref)
    season_type = re.search(r"/seasons/\d+/types/(\d+)(?:/|\?|$)", ref)
    return (int(season.group(1)) if season else None, int(season_type.group(1)) if season_type else None)


def _typed_frame(rows: list[dict], schema: dict[str, Any], return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    """``rows`` as a frame with exactly ``schema``'s columns and dtypes (zero rows keeps them)."""
    df = pl.DataFrame(rows, schema=schema, strict=False)
    return _output_frame(df, return_as_pandas)


_CAREER_STATS_SCHEMA: dict[str, Any] = {
    "athlete_id": pl.Int64,
    "split_name": pl.String,
    "category_name": pl.String,
    "stat_name": pl.String,
    "stat_abbreviation": pl.String,
    "stat_value": pl.Float64,
    "stat_display_value": pl.String,
    "stat_description": pl.String,
}


@_single_frame
@_zero_rows_unless_dict
def parse_athlete_career_stats(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Core v2 athlete ``statistics`` response into one row per stat.

    Input: raw payload from ``espn_{league}_player_career_stats()``: top-level ``$ref``,
    ``athlete`` (a ``$ref``) and ``splits``, one "All Splits" object whose
    ``categories[].stats[]`` hold the athlete's totals (career totals without a ``stat_type``).

    Output: the rows :func:`parse_event_competitor_statistics` gives for a game, plus
    ``athlete_id`` from the ``athlete`` link, so frames for several athletes stack.

    Args:
        payload: Raw JSON dict from the athlete statistics endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Columns ``athlete_id`` (Int64), ``split_name``, ``category_name``,
        ``stat_name``, ``stat_abbreviation``, ``stat_value`` (Float64), ``stat_display_value``
        and ``stat_description``; zero rows with those columns when the payload has no stats.
    """
    athlete_id = _ref_id(payload.get("athlete"), "athletes")
    # stat_value is a number or null: a non-number ("--", "1.5", true) would raise in or be coerced by polars (_number).
    rows = [
        {"athlete_id": athlete_id, **row, "stat_value": _number(row["stat_value"])} for row in _split_stat_rows(payload)
    ]
    return _typed_frame(rows, _CAREER_STATS_SCHEMA, return_as_pandas)


_VS_ATHLETE_SCHEMA: dict[str, Any] = {"athlete_id": pl.Int64, "opposing_athlete_id": pl.Int64, **_CAREER_STATS_SCHEMA}
_QBR_SCHEMA: dict[str, Any] = {"athlete_id": pl.Int64, "team_id": pl.Int64, **_CAREER_STATS_SCHEMA}


@_single_frame
@_zero_rows_unless_dict
def parse_athlete_vs_athlete(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Core v2 ``athletes/{id}/vsathlete/{opp_id}`` response into one row per stat.

    Input: ``athlete`` and ``opposingAthlete`` links and the ``splits`` of the head-to-head (MLB answers a
    batter-versus-pitcher career split, ``bvpCareer``). Output: :func:`parse_athlete_career_stats`'s rows
    plus ``opposing_athlete_id`` from the ``opposingAthlete`` link.

    Args:
        payload: Raw JSON dict from the ``athlete_vs_athlete`` wrapper.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: ``athlete_id``, ``opposing_athlete_id`` and the career-stats columns; zero rows with
        those columns when the payload has no stats.
    """
    ids = {
        "athlete_id": _ref_id(payload.get("athlete"), "athletes"),
        "opposing_athlete_id": _ref_id(payload.get("opposingAthlete"), "athletes"),
    }
    rows = [{**ids, **row, "stat_value": _number(row["stat_value"])} for row in _split_stat_rows(payload)]
    return _typed_frame(rows, _VS_ATHLETE_SCHEMA, return_as_pandas)


@_single_frame
@_zero_rows_unless_dict
def parse_season_qbr(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Core v2 season or week ``qbr/{split}`` page into one row per passer and stat.

    Input: ``items[]``, one per qualified passer: ``athlete`` and ``team`` links and ``splits.categories[].stats[]``
    (``qbr``, ``schedAdjQBR``, ``qbpaa``, the clutch-weighted EPA parts, ...). Output: the
    :func:`parse_athlete_career_stats` rows of every item, with ``team_id`` from the item's team link.

    Warns:
        UserWarning: the payload is one page of several (``pageCount > 1``), so passers are missing; the
            wrapper's ``limit`` fetches them.

    Args:
        payload: Raw JSON dict from the ``season_qbr`` or ``season_qbr_week`` wrapper.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: ``athlete_id``, ``team_id`` and the career-stats columns; zero rows with those columns
        when the page lists no passer.
    """
    pages = payload.get("pageCount")
    if type(pages) is int and pages > 1:  # one page of several: passers are missing
        warnings.warn(
            f"ESPN returned page {payload.get('pageIndex', '?')} of {pages} ({len(payload.get('items') or [])} of "
            f"{payload.get('count', '?')} passers); pass the wrapper's limit= to fetch the rest",
            UserWarning,
            stacklevel=3,  # past the _zero_rows_unless_dict wrapper to the parser's caller
        )
    rows = [
        {
            "athlete_id": _ref_id(item.get("athlete"), "athletes"),
            "team_id": _ref_id(item.get("team"), "teams"),
            **row,
            "stat_value": _number(row["stat_value"]),
        }
        # ponytail: one page, warned above when short (the wrapper asks for 500; FBS is ~135 passers).
        for item in _object_rows(payload.get("items") or [], "parse_season_qbr: items") or []
        for row in _split_stat_rows(item)
    ]
    return _typed_frame(rows, _QBR_SCHEMA, return_as_pandas)


_EVENTLOG_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "event_id": pl.Int64,
    "competition_id": pl.Int64,
    "team_id": pl.Int64,
    "played": pl.Boolean,
    "event_ref": pl.String,
    "competition_ref": pl.String,
    "statistics_ref": pl.String,
    "count": pl.Int64,
    "page_count": pl.Int64,
}


@_single_frame
@_zero_rows_unless_dict
def parse_athlete_eventlog(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Core v2 athlete ``eventlog`` response into one row per game.

    Input: raw payload from ``espn_{league}_player_eventlog()``: top-level ``$ref``,
    ``teams`` and ``events``, a page envelope (``count``, ``pageIndex``, ``pageSize``,
    ``pageCount``) whose ``items[]`` each carry ``event``, ``competition`` and
    ``statistics`` links plus ``teamId`` and ``played``. ESPN serves the athlete's current
    season (the payload's ``$ref`` names it), 25 games a page.

    The game's box line is not inline: ``statistics_ref`` is the Core v2 link to the
    athlete's statistics for that game (one more request per game).

    Args:
        payload: Raw JSON dict from the athlete eventlog endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Columns ``season`` (Int64, from the payload's ``$ref``), ``event_id``,
        ``competition_id``, ``team_id`` (Int64, from the links and ``teamId``), ``played`` (Boolean), ``event_ref``, ``competition_ref``,
        ``statistics_ref``, and the page envelope's ``count`` (games across every page) and
        ``page_count`` as Int64 constants; zero rows with those columns when there are no games.

    Warns:
        UserWarning: a later page holds more games (``pageIndex < pageCount``); the wrapper's
            ``page`` query parameter (``params={"page": 2}``) fetches it.
    """
    events = payload.get("events")
    events = events if isinstance(events, dict) else {}
    items = [it for it in events.get("items") or [] if isinstance(it, dict)]
    pages = events.get("pageCount")
    index = events.get("pageIndex")
    if items and type(pages) is int and type(index) is int and index < pages:
        warnings.warn(
            f"ESPN returned page {index} of {pages} ({len(items)} of "
            f"{events.get('count', '?')} games); pass params={{'page': n}} to fetch the rest",
            UserWarning,
            stacklevel=3,  # past _zero_rows_unless_dict, to the parser's caller
        )
    season, _ = _ref_season(payload)
    count = events.get("count") if type(events.get("count")) is int else None
    page_count = pages if type(pages) is int else None
    rows = []
    for it in items:
        team = it.get("teamId")
        rows.append(
            {
                "season": season,
                "event_id": _ref_id(it.get("event"), "events"),
                "competition_id": _ref_id(it.get("competition"), "competitions"),
                "team_id": int(team) if isinstance(team, (int, str)) and str(team).isdigit() else None,
                "played": it.get("played") if isinstance(it.get("played"), bool) else None,
                "event_ref": _ref_url(it.get("event")),
                "competition_ref": _ref_url(it.get("competition")),
                "statistics_ref": _ref_url(it.get("statistics")),
                "count": count,
                "page_count": page_count,
            }
        )
    return _typed_frame(rows, _EVENTLOG_SCHEMA, return_as_pandas)


_CORE_LEADERS_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "season_type": pl.Int64,
    "event_id": pl.Int64,
    "category_name": pl.String,
    "category_display_name": pl.String,
    "category_short_display_name": pl.String,
    "category_abbreviation": pl.String,
    "sort_order": pl.Int64,
    "athlete_id": pl.Int64,
    "team_id": pl.Int64,
    "value": pl.Float64,
    "display_value": pl.String,
    "short_display_value": pl.String,
    "active": pl.Boolean,
    "athlete_ref": pl.String,
    "team_ref": pl.String,
    "statistics_ref": pl.String,
}


@_single_frame
@_zero_rows_unless_dict
def parse_core_leaders(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Core v2 ``leaders`` response into one row per category and leader.

    Input: raw payload from ``espn_{league}_season_type_leaders()``: top-level ``$ref``, ``id``,
    ``name``, ``abbreviation``, ``type`` and ``categories[]``, each a stat (``pointsPerGame``)
    with its ``leaders[]``: ``value``, ``displayValue`` (soccer adds ``shortDisplayValue``) and
    ``athlete``, ``team`` and ``statistics`` links. ESPN lists 25 leaders a category. The
    all-time ``leaders_core`` and the per-game ``event_competitor_leaders`` answer the same shape;
    their ``$ref`` names no season, so ``season`` and ``season_type`` are null there. ``event_id``
    comes from the per-game payload's ``$ref`` (null elsewhere), and ``active`` is the all-time
    leaders' flag for a player still active (null where ESPN gives none).

    ``sort_order`` is the leader's place in the category's list, from 1. It is a position, not a
    rank: tied values still count up. The athlete and team names are not inline; ``athlete_id``
    and ``team_id`` come from the links (``team_id`` is null where ESPN gives no team link: every
    row of an individual sport such as PGA golf, and some MLB leaders).

    Args:
        payload: Raw JSON dict from the Core v2 season-type leaders endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Columns ``season``, ``season_type`` and ``event_id`` (Int64, from the payload's
        ``$ref``), ``category_name``, ``category_display_name``,
        ``category_short_display_name``, ``category_abbreviation``, ``sort_order``, ``athlete_id``,
        ``team_id`` (Int64), ``value`` (Float64), ``display_value``, ``short_display_value``,
        ``active`` (Boolean), ``athlete_ref``, ``team_ref`` and ``statistics_ref``; zero rows with those columns when no
        category lists a leader.
    """
    season, season_type = _ref_season(payload)
    event_id = _ref_id(payload, "events")
    rows = []
    for cat in (c for c in payload.get("categories") or [] if isinstance(c, dict)):
        identity = {
            "season": season,
            "season_type": season_type,
            "event_id": event_id,
            "category_name": cat.get("name"),
            "category_display_name": cat.get("displayName"),
            "category_short_display_name": cat.get("shortDisplayName"),
            "category_abbreviation": cat.get("abbreviation"),
        }
        leaders = (ld for ld in cat.get("leaders") or [] if isinstance(ld, dict))
        for n, leader in enumerate(leaders, start=1):
            rows.append(
                {
                    **identity,
                    "sort_order": n,
                    "athlete_id": _ref_id(leader.get("athlete"), "athletes"),
                    "team_id": _ref_id(leader.get("team"), "teams"),
                    "value": _number(leader.get("value")),
                    "display_value": leader.get("displayValue"),
                    "short_display_value": leader.get("shortDisplayValue"),
                    "active": leader.get("active") if isinstance(leader.get("active"), bool) else None,
                    "athlete_ref": _ref_url(leader.get("athlete")),
                    "team_ref": _ref_url(leader.get("team")),
                    "statistics_ref": _ref_url(leader.get("statistics")),
                }
            )
    return _typed_frame(rows, _CORE_LEADERS_SCHEMA, return_as_pandas)


def _int_or_none(value: Any) -> int | None:
    """``value`` as an int when it is a JSON integer or a string of digits (ESPN's ``"33"`` ids), else None."""
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return int(value) if isinstance(value, str) and value.strip().isdigit() else None


_STATISTICS_LEAGUE_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "season_type": pl.Int64,
    "split_name": pl.String,
    "category_name": pl.String,
    "category_display_name": pl.String,
    "category_short_display_name": pl.String,
    "category_abbreviation": pl.String,
    "sort_order": pl.Int64,
    "athlete_id": pl.Int64,
    "athlete_display_name": pl.String,
    "athlete_short_name": pl.String,
    "athlete_jersey": pl.String,
    "team_id": pl.Int64,
    "team_abbreviation": pl.String,
    "team_display_name": pl.String,
    "value": pl.Float64,
    "display_value": pl.String,
    "short_display_value": pl.String,
}


@_single_frame
@_zero_rows_unless_dict
def parse_statistics_league(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Site v2 league ``statistics`` response into one row per category and leader.

    Input: raw payload from ``espn_{league}_statistics_league()``: top-level ``league``,
    ``season`` (``year``, ``type``), ``status``, ``timestamp`` and ``stats``. In the NFL, NHL, WNBA,
    MLB, college football and men's college basketball ``stats`` is one split (``name``: ``"TOTAL"`` /
    ``"Season"``) whose ``categories[]`` each list up to 50 ``leaders[]`` with ``value``,
    ``displayValue`` and inline ``athlete`` and ``team`` objects. Soccer sends ``stats`` as the
    category list itself (goals, assists), with no split, the team only on the athlete, and a
    ``shortDisplayValue``. The NBA, G League, NBL, Olympic and Summer League basketball, college hockey,
    college baseball and softball, the UFL, XFL, CFL and the Women's World Cup answer without ``stats``
    (zero rows); FIBA answers 400 and women's college basketball 404. The WNBA, MLB and men's college
    basketball are intermittent: each answered rows on one probe and 404 on another (2026-12-15). A leader
    with no ``team`` on the leader or the athlete (seven WNBA free agents in the off season) has a null
    ``team_id``.

    ``sort_order`` is the leader's place in the category's list, from 1: a position, not a rank.

    Args:
        payload: Raw JSON dict from the Site v2 statistics endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Columns ``season``, ``season_type`` (Int64), ``split_name``, ``category_name``,
        ``category_display_name``, ``category_short_display_name``, ``category_abbreviation``,
        ``sort_order``, ``athlete_id`` (Int64), ``athlete_display_name``, ``athlete_short_name``,
        ``athlete_jersey``, ``team_id`` (Int64), ``team_abbreviation``, ``team_display_name``,
        ``value`` (Float64), ``display_value`` and ``short_display_value`` (soccer only); zero rows with
        those columns when no category lists a leader.
    """
    season = _dict(payload.get("season"))
    stats = payload.get("stats")
    # soccer: stats IS the category list; elsewhere one split object holding categories[]
    categories = stats if isinstance(stats, list) else _dict(stats).get("categories") or []
    split_name = _dict(stats).get("name")
    rows = []
    for cat in (c for c in categories if isinstance(c, dict)):
        leaders = (ld for ld in cat.get("leaders") or [] if isinstance(ld, dict))
        for n, leader in enumerate(leaders, start=1):
            athlete = _dict(leader.get("athlete"))
            team = _dict(leader.get("team")) or _dict(athlete.get("team"))
            rows.append(
                {
                    "season": _int_or_none(season.get("year")),
                    "season_type": _int_or_none(season.get("type")),
                    "split_name": split_name,
                    "category_name": cat.get("name"),
                    "category_display_name": cat.get("displayName"),
                    "category_short_display_name": cat.get("shortDisplayName"),
                    "category_abbreviation": cat.get("abbreviation"),
                    "sort_order": n,
                    "athlete_id": _int_or_none(athlete.get("id")),
                    "athlete_display_name": athlete.get("displayName"),
                    "athlete_short_name": athlete.get("shortName"),
                    "athlete_jersey": athlete.get("jersey"),
                    "team_id": _int_or_none(team.get("id")),
                    "team_abbreviation": team.get("abbreviation"),
                    "team_display_name": team.get("displayName"),
                    "value": _number(leader.get("value")),
                    "display_value": leader.get("displayValue"),
                    "short_display_value": leader.get("shortDisplayValue"),
                }
            )
    return _typed_frame(rows, _STATISTICS_LEAGUE_SCHEMA, return_as_pandas)


_SITE_DRAFT_SCHEMA: dict[str, Any] = {
    "year": pl.Int64,
    "round": pl.Int64,
    "pick": pl.Int64,
    "overall": pl.Int64,
    "team_id": pl.Int64,
    "team_abbreviation": pl.String,
    "team_display_name": pl.String,
    "traded": pl.Boolean,
    "trade_note": pl.String,
    "pick_status": pl.String,
    "athlete_id": pl.Int64,
    "prospect_id": pl.Int64,
    "athlete_display_name": pl.String,
    "position_id": pl.Int64,
    "position_abbreviation": pl.String,
    "athlete_height": pl.String,
    "athlete_weight": pl.String,
    "prior_team_abbreviation": pl.String,
    "prior_team_location": pl.String,
    "prior_team_name": pl.String,
    "league_affiliation": pl.String,
    "position_rank": pl.Int64,
    "overall_rank": pl.Int64,
    "grade": pl.Int64,
}


@_single_frame
@_zero_rows_unless_dict
def parse_site_draft(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Site v2 ``draft`` response into one row per pick.

    Input: raw payload from ``espn_{league}_draft()``: top-level ``year``, ``rounds`` (a count),
    ``status``, ``teams[]``, ``positions[]`` and ``picks[]``, each with ``round``, ``pick``,
    ``overall``, ``teamId``, ``traded`` (plus ``tradeNote``), ``status`` and, once made, the
    drafted ``athlete``. The team and position names are looked up from ``teams[]`` and
    ``positions[]``. Pass ``season=`` for a past draft; without it ESPN answers the next one,
    whose picks carry no athlete yet (or no picks at all).

    ``athlete_id`` is the ESPN athlete id (the athlete's ``alternativeId``, else the ``a:`` part of
    its ``uid``), the one every other ESPN route takes; ``prospect_id`` is the draft-prospect record's
    own ``id``. ``position_rank``, ``overall_rank`` and ``grade`` are ESPN's pre-draft prospect ranks.
    NHL picks carry no ``athlete`` at all (2025 and 2026), so every athlete column is null there.

    Args:
        payload: Raw JSON dict from the Site v2 draft endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: One row per pick with the columns of the ``draft`` returns table; zero rows
        with those columns when the draft lists no picks.
    """
    teams = {str(t.get("id")): t for t in payload.get("teams") or [] if isinstance(t, dict)}
    positions = {str(p.get("id")): p for p in payload.get("positions") or [] if isinstance(p, dict)}
    rows = []
    for pick in (p for p in payload.get("picks") or [] if isinstance(p, dict)):
        athlete = _dict(pick.get("athlete"))
        prior = _dict(athlete.get("team"))
        position_id = _dict(athlete.get("position")).get("id")
        team = teams.get(str(pick.get("teamId")), {})
        uid = re.search(r"~a:(\d+)", athlete["uid"]) if isinstance(athlete.get("uid"), str) else None
        attrs = {
            a.get("name"): _int_or_none(a.get("displayValue"))
            for a in athlete.get("attributes") or []
            if isinstance(a, dict)
        }
        rows.append(
            {
                "year": _int_or_none(payload.get("year")),
                "round": _int_or_none(pick.get("round")),
                "pick": _int_or_none(pick.get("pick")),
                "overall": _int_or_none(pick.get("overall")),
                "team_id": _int_or_none(pick.get("teamId")),
                "team_abbreviation": team.get("abbreviation"),
                "team_display_name": team.get("displayName"),
                "traded": pick.get("traded") if isinstance(pick.get("traded"), bool) else None,
                "trade_note": pick.get("tradeNote"),
                "pick_status": pick.get("status"),
                "athlete_id": _int_or_none(athlete.get("alternativeId")) or (int(uid.group(1)) if uid else None),
                "prospect_id": _int_or_none(athlete.get("id")),
                "athlete_display_name": athlete.get("displayName"),
                "position_id": _int_or_none(position_id),
                "position_abbreviation": positions.get(str(position_id), {}).get("abbreviation"),
                "athlete_height": athlete.get("displayHeight"),
                "athlete_weight": athlete.get("displayWeight"),
                "prior_team_abbreviation": prior.get("abbreviation"),
                "prior_team_location": prior.get("location"),
                "prior_team_name": prior.get("name"),
                "league_affiliation": athlete.get("leagueAffiliation"),
                "position_rank": attrs.get("rank"),
                "overall_rank": attrs.get("overall"),
                "grade": attrs.get("grade"),
            }
        )
    return _typed_frame(rows, _SITE_DRAFT_SCHEMA, return_as_pandas)


#: ``parse_depthchart_snapshot``'s columns less the two a snapshot stamps on (``as_of_date``, ``league``).
_SNAPSHOT_ONLY = ("as_of_date", "league")


@_single_frame
def parse_team_depthcharts(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Site v2 team ``depthcharts`` response into one row per athlete slot.

    Input: raw payload from ``espn_{league}_team_depthcharts()``: top-level ``season``, ``team``,
    ``timestamp`` and ``depthchart[]``, each a group (NFL: an offensive package, a defensive front and
    special teams; NHL: "Default", "Power Play" and "Penalty Kill") whose ``positions`` map a slot key
    (``wr1``) to a ``position`` and its ordered ``athletes[]``. The WNBA, college football and college
    basketball answer without ``depthchart`` (zero rows, 2026-12-15).

    This is :func:`sportsdataverse.espn_snapshots.parse_depthchart_snapshot` without the two columns a
    snapshot stamps on (``as_of_date``, ``league``): ``depth_rank`` is the athlete's place in the slot's
    list, from 1, and ``position_slot`` (ESPN's slot key) is what tells NFL's ``wr1``/``wr2``/``wr3`` apart.

    Args:
        payload: Raw JSON dict from the Site v2 team depthcharts endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Columns ``season``, ``season_type``, ``team_id`` (Int64), ``team_display_name``,
        ``team_abbreviation``, ``group_id`` (Int64), ``group_name``, ``position_slot``, ``position_id``
        (Int64), ``position_abbreviation``, ``position_name``, ``depth_rank``, ``athlete_id`` (Int64),
        ``athlete_display_name``, ``athlete_short_name`` and ``espn_timestamp``; zero rows with those
        columns when the team publishes no depth chart.
    """
    df = parse_depthchart_snapshot(payload if isinstance(payload, dict) else None, league="").drop(_SNAPSHOT_ONLY)
    return _output_frame(df, return_as_pandas)


_PLAY_PERSONNEL_SCHEMA: dict[str, Any] = {
    "event_id": pl.Int64,
    "competition_id": pl.Int64,
    "play_id": pl.Int64,
    "team_id": pl.Int64,
    "athlete_id": pl.Int64,
    "position_id": pl.Int64,
    "whereabouts_id": pl.Int64,
    "whereabouts_name": pl.String,
    "whereabouts_description": pl.String,
    "athlete_ref": pl.String,
    "statistics_ref": pl.String,
}


@_single_frame
@_zero_rows_unless_dict
def parse_event_play_personnel(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Core v2 play ``personnel`` response into one row per athlete on the play.

    Input: raw payload from ``espn_{league}_event_play_personnel()``: top-level ``$ref`` and
    ``playPersonnel[]``, one per competitor (a ``competitor`` link) with its ``entries[]``: the
    ``athlete``, ``position`` and ``statistics`` links and a ``whereabouts`` object
    (``ROSTER_WHEREABOUTS_IN_PLAY``). NHL plays list the skaters on the ice; NBA, WNBA, college
    basketball and MLB plays answer with empty ``entries`` (zero rows), and NFL / college football
    plays answer 404.

    The ids come from the links: ``event_id``, ``competition_id`` and ``play_id`` from the payload's
    own ``$ref``, ``team_id`` from the competitor's, ``athlete_id`` and ``position_id`` from the entry's.

    Args:
        payload: Raw JSON dict from the Core v2 play personnel endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Columns ``event_id``, ``competition_id``, ``play_id``, ``team_id``, ``athlete_id``,
        ``position_id``, ``whereabouts_id`` (Int64), ``whereabouts_name``, ``whereabouts_description``,
        ``athlete_ref`` and ``statistics_ref``; zero rows with those columns when no entry is listed.
    """
    play = {
        "event_id": _ref_id(payload, "events"),
        "competition_id": _ref_id(payload, "competitions"),
        "play_id": _ref_id(payload, "plays"),
    }
    rows = []
    for side in (s for s in payload.get("playPersonnel") or [] if isinstance(s, dict)):
        team_id = _ref_id(side.get("competitor"), "competitors")
        for entry in (e for e in side.get("entries") or [] if isinstance(e, dict)):
            where = _dict(entry.get("whereabouts"))
            rows.append(
                {
                    **play,
                    "team_id": team_id,
                    "athlete_id": _ref_id(entry.get("athlete"), "athletes"),
                    "position_id": _ref_id(entry.get("position"), "positions"),
                    "whereabouts_id": _int_or_none(where.get("id")),
                    "whereabouts_name": where.get("name"),
                    "whereabouts_description": where.get("description"),
                    "athlete_ref": _ref_url(entry.get("athlete")),
                    "statistics_ref": _ref_url(entry.get("statistics")),
                }
            )
    return _typed_frame(rows, _PLAY_PERSONNEL_SCHEMA, return_as_pandas)


# ===========================================================================
# 14. Event competitor linescores
# ===========================================================================


@_single_frame
@_zero_rows_unless_dict
def parse_event_competitor_linescores(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an event competitor linescores response into a tidy polars frame.

    Input: raw payload from ``_core_v2_event_competitor_linescores()``.
    Output: one row per period from ``items[]``.

    Args:
        payload: Raw JSON dict from the event competitor linescores endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    items = payload.get("items") or payload.get("linescores") or []
    if not items:
        return _empty_frame(return_as_pandas)

    rows: list[dict] = []
    for i, item in enumerate(items):
        row: dict[str, str | int | float | None] = {"period": i + 1}
        for k, v in item.items():
            if isinstance(v, (str, int, float, bool)) or v is None:
                row[k] = v
            elif isinstance(v, dict):
                for k2, v2 in v.items():
                    if isinstance(v2, (str, int, float, bool)) or v2 is None:
                        row[f"{k}_{k2}"] = v2
        rows.append(row)

    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# 15. Event plays
# ===========================================================================


def _event_play_row(play: dict) -> dict:
    """Flatten scalar values up to three levels, retaining lists only at the root."""
    row: dict = {}

    def collect(values: dict, prefix: str, depth: int) -> None:
        for key, value in values.items():
            if depth == 1 and key in {"participants", "athletesInvolved", "drive"}:
                continue
            column = f"{prefix}{key}"
            if value is None or isinstance(value, (str, int, float, bool)):
                row[column] = value
            elif depth < 3 and isinstance(value, dict):
                collect(value, f"{column}_", depth + 1)
            elif depth == 1 and isinstance(value, list):
                row[column] = str(value)

    collect(play, "", 1)
    return row


def _event_play_links(play: dict, links: dict[str, list[int | None]]) -> None:
    """Append one id per column without moving a later athlete into a missing slot."""
    people = play.get("participants")
    people = [p.get("athlete") for p in people if isinstance(p, dict)] if isinstance(people, list) else []
    links["team_id"].append(_ref_id(play.get("team"), "teams"))
    for i, col in enumerate(("athlete_id", "athlete2_id")):
        links[col].append(_ref_id(people[i], "athletes") if len(people) > i else None)


@_documented_frame
@_documented_empty("event_plays")
@_zero_rows_unless_dict
def parse_event_plays(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an event plays response into a tidy polars frame.

    Input: raw payload from ``_core_v2_event_plays()``.
    Output: one row per play from ``items[]``.

    Args:
        payload: Raw JSON dict from the event plays endpoint.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: Tidy frame; zero rows if payload is empty.

    Warns:
        UserWarning: the payload is one page of several (``pageCount > 1``), so plays are missing; the
            wrapper's ``page`` fetches the others. An Australian football game has about 1,600 plays; the
            wrapper asks for 1,000 a page.

    Note:
        ``probability`` and ``start``/``end`` are flattened. ``team_id``, ``athlete_id`` and
        ``athlete2_id`` are read from the ESPN links: the team, and the first two entries of
        ``participants[]`` in ESPN's order, which differs by sport (shooter then assister in basketball,
        pitcher then batter in baseball). They come last, null when ESPN names nobody; a payload with an id column of its own keeps that one. Any further participants and ``athletesInvolved[]`` are left out.
    """
    if not payload:
        return _empty_frame(return_as_pandas)

    items = payload.get("items") or payload.get("plays") or []
    if not items:
        return _empty_frame(return_as_pandas)
    items = _object_rows(items, "parse_event_plays: items")
    if items is None:
        return _empty_frame(return_as_pandas)

    pages = payload.get("pageCount")
    if type(pages) is int and pages > 1:
        warnings.warn(
            f"ESPN returned page {payload.get('pageIndex', '?')} of {pages} ({len(items)} of "
            f"{payload.get('count', '?')} plays); pass the wrapper's page= to fetch the rest",
            UserWarning,
            stacklevel=4,  # past the two wrappers to the parser's caller
        )

    rows: list[dict] = []
    links: dict[str, list[int | None]] = {"team_id": [], "athlete_id": [], "athlete2_id": []}
    for play in items:
        rows.append(_event_play_row(play))
        _event_play_links(play, links)

    df = _snake_columns(_rows_frame(rows))
    for col, ids in links.items():
        if rows and col not in df.columns:  # a payload that carries the id itself keeps its own column
            df[col] = pd.array([n if n is not None and n < 2**63 else None for n in ids], dtype="Int64")
    return _to_output(df, return_as_pandas)


# ===========================================================================
# Generic Core v2 paginated items
# ===========================================================================


# Keys that hold the row list in ESPN paginated / list payloads. Tried
# in priority order — the first one that resolves to a non-empty list
# is the row source.
_LIST_PAYLOAD_KEYS = (
    "items",  # Core v2 paginated default
    "entries",  # Core v2 athlete statisticslog
    "events",  # site v2 schedules, scoreboards as fallback
    "athletes",  # team rosters as fallback
)


def _documented_or_bare_empty(documented_table: str | None, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    """The empty result of a parser that serves many tables: ``documented_table``'s columns, else none.

    On pandas the page-envelope columns take nullable ``Int64``, as a non-empty :func:`parse_items` page does.
    A column documented as ``character`` that a full page fills with lists is ``str`` here but ``object``
    on a full pandas page (the polars dtypes match).
    """
    if not documented_table:
        return _empty_frame(return_as_pandas)
    if not return_as_pandas:
        return _empty_from_schema(documented_table)
    df = _empty_from_schema(documented_table, return_as_pandas=True)
    return df.astype(dict.fromkeys([c for c in ("count", "page_count") if c in df.columns], "Int64"))


@_overload
def parse_items(
    payload: dict, return_as_pandas: _Literal[False] = False, documented_table: str | None = None
) -> pl.DataFrame: ...


@_overload
def parse_items(
    payload: dict, return_as_pandas: _Literal[True], documented_table: str | None = None
) -> pd.DataFrame: ...


@_overload
def parse_items(
    payload: dict, return_as_pandas: bool, documented_table: str | None = None
) -> pl.DataFrame | pd.DataFrame: ...


def parse_items(
    payload: dict, return_as_pandas: bool = False, documented_table: str | None = None
) -> pl.DataFrame | pd.DataFrame:
    """Parse an ESPN paginated / list response into a tidy frame.

    Walks ``payload`` for the first non-empty list under one of the
    well-known row keys (``items`` → ``entries`` → ``events`` →
    ``athletes``), flattens with :func:`pandas.json_normalize`, and
    snake-cases the columns.

    Many Core v2 ``items`` are just ``{"$ref": "<url>"}`` pointers — this
    parser does NOT auto-resolve them; it returns one row per item, so
    ``$ref``-only items yield a frame with a single ``$ref`` column. The
    wrapper's ``follow_links=True`` fetches them first.

    Args:
        payload: Raw JSON dict from any Core v2 paginated list endpoint
            (``venues``, ``franchises``, ``events``, ``awards``,
            ``athletes_index``, ``athlete_statisticslog``, …).
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.
        documented_table: The returns table an empty result takes (``teams_core``), which the
            generated wrapper passes as its reference page documents it. Without one an empty result
            has no columns, since this parser serves many tables.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per item, plus two Int64
        constant columns from the page envelope: ``count`` (items across every
        page) and ``page_count`` (pages at the requested ``limit``), null when
        the payload is not paginated. Zero rows when no list key resolves (an
        empty page) or no item has any keys (all null or {}): the ``documented_table`` columns,
        or none without one.

    Warns:
        UserWarning: the payload is one page of several (``pageCount > 1``), so
            rows are missing from the frame; the wrapper's ``limit`` / ``page``
            arguments fetch the rest (A-H1).
    """
    if not payload or not isinstance(payload, dict):
        return _documented_or_bare_empty(documented_table, return_as_pandas)
    rows = None
    for key in _LIST_PAYLOAD_KEYS:
        candidate = payload.get(key)
        if isinstance(candidate, list) and candidate:
            rows = candidate
            break
    if rows is None:
        return _documented_or_bare_empty(documented_table, return_as_pandas)
    pages = payload.get("pageCount")
    if isinstance(pages, int) and pages > 1:
        # ponytail: warn, never auto-page (ESPN Core v2 403s under load); a page_all= can follow.
        warnings.warn(
            f"ESPN returned page {payload.get('pageIndex', '?')} of {pages} ({len(rows)} of "
            f"{payload.get('count', '?')} items); pass the wrapper's limit= or page= to fetch the rest",
            UserWarning,
            stacklevel=2,
        )
    try:
        df = _json_normalize(_object_rows(rows), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_items: items", exc)
        return _documented_or_bare_empty(documented_table, return_as_pandas)
    if df.empty and not len(df.columns):  # no item had any keys (null or {})
        return _documented_or_bare_empty(documented_table, return_as_pandas)
    df = _snake_columns(df)
    # ponytail: a polars frame has no metadata slot (R-028), so the page envelope rides as two constant columns.
    for col, key in (("count", "count"), ("page_count", "pageCount")):
        value = payload.get(key)
        df[col] = pd.array([value if type(value) is int else None] * len(df), dtype="Int64")
    return _to_output(df, return_as_pandas)


# ===========================================================================
# Team-scoped Site v2 payloads
# ===========================================================================


@_documented_frame
@_documented_empty("team_schedule")
def parse_team_schedule(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Site v2 ``team/{id}/schedule`` response into a tidy frame.

    Input: raw payload with shape::

        {"events": [...], "season": {...}, "team": {...},
         "requestedSeason": {...}, "byeWeek": ...}

    One row per event with columns covering ``event_id``, ``date``,
    ``name``, ``short_name``, ``season_*``, ``competitions_*``.

    Args:
        payload: Raw JSON dict from ``espn_{league}_team_schedule()``.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per scheduled event.
    """
    if not payload or not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    events = payload.get("events")
    if not isinstance(events, list) or not events:
        return _empty_frame(return_as_pandas)
    try:
        df = _json_normalize(_object_rows(events), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_team_schedule: events", exc)
        return _empty_frame(return_as_pandas)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("team_roster")
def parse_team_roster(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Site v2 ``team/{id}/roster`` response into a tidy frame.

    ESPN ships **two roster shapes**:

    * **Flat** (NBA, WNBA, MBB, WBB, CFB): ``athletes`` is a list of
      athlete dicts directly. This parser flattens them as-is.
    * **Position-grouped** (MLB, NFL, NHL): ``athletes`` is a list of
      ``{position: "<group name>", items: [<athletes>...]}`` dicts. This
      parser unrolls each group's ``items[]`` and tags every resulting
      player row with a ``position_group`` column ("Pitchers",
      "offense", "Centers", etc.) carried over from the parent group.

    The shape is detected automatically by inspecting the first element
    of ``athletes`` — if it has both ``position`` and ``items`` keys (and
    ``items`` is a list), the grouped shape is assumed. Coaches are
    available via ``payload["coach"]``; this parser intentionally only
    surfaces the athlete rows.

    Args:
        payload: Raw JSON dict from ``espn_{league}_team_roster()``.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per athlete on the
        roster. For the grouped shape, includes a ``position_group``
        column.
    """
    if not payload or not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    athletes = payload.get("athletes")
    if not isinstance(athletes, list) or not athletes:
        return _empty_frame(return_as_pandas)

    # Detect grouped shape: first element has ``position`` + ``items``
    # keys, and ``items`` is a list. MLB / NFL / NHL use this shape;
    # NBA / WNBA / MBB / WBB / CFB use the flat shape.
    first = _first_row(athletes)  # a leading null row must not decide the shape (R953-2)
    is_grouped = isinstance(first, dict) and "position" in first and isinstance(first.get("items"), list)

    if is_grouped:
        groups = _object_rows(athletes, "parse_team_roster: athletes")
        if groups is None:
            return _empty_frame(return_as_pandas)
        rows = []
        for group in groups:
            players = _object_rows(
                group.get("items") or [], f"parse_team_roster: athletes[{group.get('position')}].items"
            )
            if players is None:
                return _empty_frame(return_as_pandas)
            rows += [{"position_group": group.get("position"), **player} for player in players]
        if not rows:
            return _empty_frame(return_as_pandas)
        df = _json_normalize(rows, sep="_")  # rows built here are objects: this always normalizes
    else:
        try:
            df = _json_normalize(_object_rows(athletes), sep="_")
        except _SHAPE_ERRORS as exc:
            _warn_schema_drift("parse_team_roster: athletes", exc)
            return _empty_frame(return_as_pandas)

    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# News / injuries (Site v2 league-wide + team / athlete scoped)
# ===========================================================================


@_documented_frame
@_documented_empty("news")
def parse_news(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Site v2 ``news`` response into a tidy frame.

    Input: raw payload from any of ``espn_{league}_news()``,
    ``espn_{league}_team_news()``, or ``espn_{league}_athlete_news()`` —
    shape::

        {"header": "<title>", "link": {...}, "articles": [...]}

    One row per article with columns flattened from the article object
    (``id``, ``headline``, ``description``, ``published``, ``type``,
    ``byline``, ``links_*``, …).

    Args:
        payload: Raw JSON dict from any news wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per article.
    """
    if not payload or not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    articles = payload.get("articles")
    if not isinstance(articles, list) or not articles:
        return _empty_frame(return_as_pandas)
    try:
        df = _json_normalize(_object_rows(articles), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_news: articles", exc)
        return _empty_frame(return_as_pandas)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("transactions")
def parse_transactions(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Site v2 ``transactions`` response into a tidy frame.

    Input: raw payload from ``espn_{league}_transactions()`` -- shape::

        {"count": N, "pageIndex": 1, "season": {...}, "transactions": [
            {"date": "...", "description": "...", "team": {...}}, ...]}

    The records live under ``transactions``, not the ``items`` list the generic
    :func:`parse_items` reads.

    Args:
        payload: Raw JSON dict from a transactions wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per transaction: ``date``,
        ``description`` and the team flattened to ``team_id``, ``team_abbreviation``,
        ``team_display_name``, colors and links. A zero-row frame when the payload
        carries no transactions.
    """
    if not payload or not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    records = payload.get("transactions")
    if not isinstance(records, list) or not records:
        return _empty_frame(return_as_pandas)
    try:
        df = _json_normalize(_object_rows(records), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_transactions: records", exc)
        return _empty_frame(return_as_pandas)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("injuries")
def parse_injuries(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Site v2 ``injuries`` response into a tidy frame.

    Input: raw payload with shape::

        {"injuries": [{"id": "<team-id>",
                       "displayName": "<team-name>",
                       "injuries": [<per-player injury>...]}],
         "season": {...}}

    The **outer** ``injuries`` list is per-team; each team carries a
    nested ``injuries`` sub-list of per-player records. This parser
    returns the **outer** rows (one per team) with the nested list left
    as a list-typed column — call ``df.explode("injuries")`` on the
    pandas frame to drill in.

    Args:
        payload: Raw JSON dict from any injuries wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per team that has
        injuries reported.
    """
    if not payload or not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    teams = payload.get("injuries")
    if not isinstance(teams, list) or not teams:
        return _empty_frame(return_as_pandas)
    try:
        df = _json_normalize(_object_rows(teams), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_injuries: teams", exc)
        return _empty_frame(return_as_pandas)
    # Keep the per-player nested list column as a string so polars can ingest.
    for col in df.columns:
        if df[col].apply(lambda v: isinstance(v, list)).any():
            df[col] = df[col].apply(lambda v: str(v) if isinstance(v, list) else v)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ===========================================================================
# Site v2 summary — multi-section dispatcher + per-section parsers
# ===========================================================================
#
# The Site v2 ``summary`` endpoint
# (``espn_{league}_summary(event_id=...)``) returns a single huge payload
# with ~19 top-level sections: ``boxscore``, ``gameInfo``, ``leaders``,
# ``injuries``, ``plays``, ``winprobability``, ``news``, ``seasonseries``,
# ``againstTheSpread``, ``header``, ``standings``, ``article``, etc.
#
# Rather than collapse that into one parser, each section gets its own
# targeted ``parse_summary_*`` parser; ``parse_summary`` is the
# dispatcher that returns a dict of sub-frames keyed by section name.
#
# The boxscore-player parser does the most work — ESPN ships the stats
# block as parallel arrays (``keys`` / ``labels`` / ``stats``) which need
# to be zipped per athlete to produce a tidy long-form frame.


def _label_keys(stat_block: dict, team_stats: list[dict]) -> list[str]:
    """Column names for a player block that ships ``labels`` and ``descriptions`` but no ``keys`` (the AFL).

    A label takes the name the team statistics give the same abbreviation or label (``K`` -> ``kicks``); one the
    team list lacks takes its own description (``FA`` -> ``free_kicks_against``).
    """
    labels = stat_block.get("labels") or []
    descriptions = stat_block.get("descriptions") or []
    named = {str(s.get(k)): str(s["name"]) for k in ("label", "abbreviation") for s in team_stats if s.get("name")}
    out = []
    for i, label in enumerate(labels):
        text = str(descriptions[i]) if i < len(descriptions) else str(label)
        out.append(named.get(str(label)) or named.get(text) or text.strip().lower().replace(" ", "_"))
    return out


def _athlete_named_stats(athlete_row: dict) -> dict:
    """The named statistics an athlete carries in its own blocks (rugby union and league), by ESPN name."""
    blocks = athlete_row.get("statistics") or []
    return {s["name"]: s.get("value") for b in blocks for s in b.get("stats") or [] if s.get("name")}


@_documented_frame
@_documented_empty("summary:boxscore_player")
def parse_summary_boxscore_player(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract per-athlete boxscore stats from a Site v2 summary payload.

    Walks ``payload["boxscore"]["players"]`` (one entry per team), zips
    each ``statistics`` block's ``keys`` / ``athletes[].stats`` parallel
    arrays into one row per athlete with stat columns named by the
    block's ``keys`` (e.g. ``min``, ``fg``, ``3pt``, ``ft``, ``reb``,
    ``ast``, ``stl``, ``blk``, ``to``, ``pf``, ``pm``, ``pts``).

    Rugby and rugby league nest named statistics under each athlete
    instead, and the AFL sends labels without ``keys``; both come out as
    the same one-column-per-statistic row.

    Args:
        payload: Raw JSON dict from any ``espn_{league}_summary()``
            wrapper (or :func:`_site_v2_summary` core call).
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per (team × athlete)
        plus columns for team identifiers, athlete identifiers, and the
        flat stat values. Zero rows when the payload lacks
        ``boxscore.players``.
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    bs = payload.get("boxscore") or {}
    teams = bs.get("players") or []
    if not isinstance(teams, list) or not teams:
        return _empty_frame(return_as_pandas)
    team_stats = [s for t in bs.get("teams") or [] for s in (t or {}).get("statistics") or []]

    rows = []
    for entry in teams:
        team = (entry or {}).get("team") or {}
        team_row_base = {
            "team_id": team.get("id"),
            "team_abbreviation": team.get("abbreviation"),
            "team_display_name": team.get("displayName"),
            "team_location": team.get("location"),
        }
        for stat_block in entry.get("statistics") or []:
            keys = stat_block.get("keys") or stat_block.get("names") or _label_keys(stat_block, team_stats)
            for athlete_row in stat_block.get("athletes") or []:
                ath = athlete_row.get("athlete") or {}
                row = dict(team_row_base)
                row.update(
                    {
                        "athlete_id": ath.get("id"),
                        "athlete_display_name": ath.get("displayName"),
                        "athlete_short_name": ath.get("shortName"),
                        "athlete_jersey": ath.get("jersey"),
                        "athlete_position": (ath.get("position") or {}).get("abbreviation"),
                        "starter": athlete_row.get("starter"),
                        "active": athlete_row.get("active"),
                        "did_not_play": athlete_row.get("didNotPlay"),
                        "ejected": athlete_row.get("ejected"),
                        "reason": athlete_row.get("reason"),
                    },
                )
                stats = athlete_row.get("stats") or []
                # Keep partial or DNP rows even if a player lacks trailing stats.
                for k, v in zip(keys, stats, strict=False):
                    row[k] = v
                row.update(_athlete_named_stats(athlete_row))
                rows.append(row)

    if not rows:
        return _empty_frame(return_as_pandas)
    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("summary:boxscore_team")
def parse_summary_boxscore_team(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract per-team boxscore stats from a Site v2 summary payload.

    Walks ``payload["boxscore"]["teams"]`` (one entry per team) and
    unrolls each team's ``statistics`` array into one row per
    (team × stat) with ``team_*`` identifiers plus ``stat_name``,
    ``stat_label``, ``stat_display_value``. Rugby and rugby league nest
    the list under one block named ``general``, which is unrolled.

    Args:
        payload: Raw JSON dict from any ``espn_{league}_summary()`` wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per (team × stat).
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    bs = payload.get("boxscore") or {}
    teams = bs.get("teams") or []
    if not isinstance(teams, list) or not teams:
        return _empty_frame(return_as_pandas)

    rows = []
    for entry in teams:
        team = (entry or {}).get("team") or {}
        team_row_base = {
            "team_id": team.get("id"),
            "team_abbreviation": team.get("abbreviation"),
            "team_display_name": team.get("displayName"),
            "home_away": entry.get("homeAway"),
            "display_order": entry.get("displayOrder"),
        }
        team_stats = entry.get("statistics") or []
        if len(team_stats) == 1 and team_stats[0].get("name") == "general":
            team_stats = team_stats[0].get("stats") or []
        for stat in team_stats:
            row = dict(team_row_base)
            row.update(
                {
                    "stat_name": stat.get("name"),
                    "stat_label": stat.get("label") or stat.get("shortDisplayName"),
                    "stat_display_value": stat.get("displayValue"),
                    "stat_value": stat.get("value"),
                },
            )
            rows.append(row)

    if not rows:
        return _empty_frame(return_as_pandas)
    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("summary:plays")
def parse_summary_plays(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract the play-by-play list from a Site v2 summary payload.

    Site v2 ``summary`` ships a complete PBP at ``payload["plays"]``
    (typically 350-500 rows per game). One row per play with id,
    sequenceNumber, type, text, awayScore, homeScore, period, clock,
    scoringPlay, scoreValue, team identifiers.

    Args:
        payload: Raw JSON dict from any ``espn_{league}_summary()`` wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per play.
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    plays = payload.get("plays")
    if not isinstance(plays, list) or not plays:
        return _empty_frame(return_as_pandas)
    try:
        df = _json_normalize(_object_rows(plays), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_summary_plays: plays", exc)
        return _empty_frame(return_as_pandas)
    # Stringify the participants list so polars accepts the frame.
    for col in df.columns:
        if df[col].apply(lambda v: isinstance(v, list)).any():
            df[col] = df[col].apply(lambda v: str(v) if isinstance(v, list) else v)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("summary:winprobability")
def parse_summary_winprobability(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract win-probability over time from a Site v2 summary payload.

    Site v2 ``summary`` ships per-play win probabilities at
    ``payload["winprobability"]`` (parallel array to ``plays``, same
    length, joined by ``play_id``).

    Args:
        payload: Raw JSON dict from any ``espn_{league}_summary()`` wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per probability tick
        carrying ``home_win_percentage``, ``tie_percentage``, ``play_id``.
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    wp = payload.get("winprobability")
    if not isinstance(wp, list) or not wp:
        return _empty_frame(return_as_pandas)
    try:
        df = _json_normalize(_object_rows(wp), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift("parse_summary_winprobability: wp", exc)
        return _empty_frame(return_as_pandas)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("summary:leaders")
def parse_summary_leaders(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract per-game stat leaders from a Site v2 summary payload.

    Site v2 ``summary`` ships per-team-per-category leaders at
    ``payload["leaders"]``. Shape: ``[{team, leaders: [{name, displayName,
    leaders: [{athlete, displayValue, value, statistics, mainStat,
    summary}, ...]}, ...]}, ...]``. This parser walks the 3-level
    nesting to produce one row per (team × category × leader).

    Args:
        payload: Raw JSON dict from any ``espn_{league}_summary()`` wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per (team × category ×
        leader-rank).
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    teams = payload.get("leaders")
    if not isinstance(teams, list) or not teams:
        return _empty_frame(return_as_pandas)

    rows = []
    for team_entry in teams:
        team = (team_entry or {}).get("team") or {}
        team_row_base = {
            "team_id": team.get("id"),
            "team_abbreviation": team.get("abbreviation"),
        }
        for category in team_entry.get("leaders") or []:
            cat_name = category.get("name")
            cat_display = category.get("displayName")
            for leader in category.get("leaders") or []:
                ath = leader.get("athlete") or {}
                row = dict(team_row_base)
                row.update(
                    {
                        "category_name": cat_name,
                        "category_display_name": cat_display,
                        "athlete_id": ath.get("id"),
                        "athlete_display_name": ath.get("displayName"),
                        "athlete_position": (ath.get("position") or {}).get("abbreviation"),
                        "value": leader.get("value"),
                        "display_value": leader.get("displayValue"),
                        "main_stat": leader.get("mainStat"),
                        "summary": leader.get("summary"),
                    },
                )
                rows.append(row)

    if not rows:
        return _empty_frame(return_as_pandas)
    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


def _single_row(payload_dict: object, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    """Flatten a dict to a single-row frame; zero-row frame on empty."""
    if not isinstance(payload_dict, dict) or not payload_dict:
        return _empty_frame(return_as_pandas)
    df = _json_normalize(payload_dict, sep="_")
    # Stringify any list-valued cells so polars can ingest.
    for col in df.columns:
        if df[col].apply(lambda v: isinstance(v, list)).any():
            df[col] = df[col].apply(lambda v: str(v) if isinstance(v, list) else v)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


def _row_per_item(items: object, return_as_pandas: bool, where: str) -> pl.DataFrame | pd.DataFrame:
    """Flatten a list-of-dicts to one row per item; zero-row on empty."""
    if not isinstance(items, list) or not items:
        return _empty_frame(return_as_pandas)
    try:
        df = _json_normalize(_object_rows(items), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift(where, exc)
        return _empty_frame(return_as_pandas)
    for col in df.columns:
        if df[col].apply(lambda v: isinstance(v, list)).any():
            df[col] = df[col].apply(lambda v: str(v) if isinstance(v, list) else v)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("summary:game_info")
@_zero_rows_unless_dict
def parse_summary_game_info(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract the venue + attendance from a summary payload's ``gameInfo``.

    ``gameInfo`` carries ``{venue: {...}, attendance: int, officials: [...]}``.
    This parser returns a single-row frame with the venue / attendance
    flattened; call :func:`parse_summary_officials` for the officials list.
    """
    info = (payload or {}).get("gameInfo") or {}
    if not info:
        return _empty_frame(return_as_pandas)
    flat = {"attendance": info.get("attendance")}
    venue = info.get("venue") or {}
    for k, v in venue.items():
        if isinstance(v, (str, int, float, bool)) or v is None:
            flat[f"venue_{k}"] = v
        elif isinstance(v, dict):
            for k2, v2 in v.items():
                if isinstance(v2, (str, int, float, bool)) or v2 is None:
                    flat[f"venue_{k}_{k2}"] = v2
    return _single_row(flat, return_as_pandas)


@_documented_frame
@_documented_empty("summary:officials")
@_zero_rows_unless_dict
def parse_summary_officials(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract the per-game officials list from ``gameInfo.officials``.

    One row per official with ``full_name``, ``display_name``,
    ``position``, ``order``.
    """
    officials = ((payload or {}).get("gameInfo") or {}).get("officials")
    return _row_per_item(officials, return_as_pandas, where="parse_summary_officials: officials")


@_documented_frame
@_documented_empty("summary:header")
def parse_summary_header(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract the single-row game header from ``payload["header"]``.

    The ``header`` carries event id / uid / season / league plus a
    ``competitions[0]`` sub-dict with the game state. The competitions
    list is one element per game and is flattened as
    ``competitions_0_*`` columns.
    """
    return _single_row(payload.get("header") if isinstance(payload, dict) else None, return_as_pandas)


@_documented_frame
@_documented_empty("summary:season_series")
@_zero_rows_unless_dict
def parse_summary_season_series(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract head-to-head season series context from ``payload["seasonseries"]``.

    Each entry summarizes a head-to-head series between the two teams
    with ``type``, ``title``, ``description``, ``summary``, ``completed``,
    ``totalCompetitions``, ``seriesLabel``, ``seriesScore``. One row per
    series entry.
    """
    series = (payload or {}).get("seasonseries")
    return _row_per_item(series, return_as_pandas, where="parse_summary_season_series: series")


@_documented_frame
@_documented_empty("summary:against_the_spread")
@_zero_rows_unless_dict
def parse_summary_against_the_spread(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract per-team ATS records from ``payload["againstTheSpread"]``.

    Shape: ``[{team: {...}, records: [{...}, ...]}, ...]``. Walks both
    levels to produce one row per (team × record) with ``team_id`` /
    ``team_abbreviation`` plus the flattened record fields.
    """
    teams = (payload or {}).get("againstTheSpread")
    if not isinstance(teams, list) or not teams:
        return _empty_frame(return_as_pandas)
    rows = []
    for entry in teams:
        team = (entry or {}).get("team") or {}
        team_base = {
            "team_id": team.get("id"),
            "team_abbreviation": team.get("abbreviation"),
            "team_display_name": team.get("displayName"),
        }
        for rec in entry.get("records") or []:
            row = dict(team_base)
            for k, v in (rec or {}).items():
                if isinstance(v, (str, int, float, bool)) or v is None:
                    row[k] = v
                elif isinstance(v, dict):
                    for k2, v2 in v.items():
                        if isinstance(v2, (str, int, float, bool)) or v2 is None:
                            row[f"{k}_{k2}"] = v2
            rows.append(row)
    if not rows:
        return _empty_frame(return_as_pandas)
    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("summary:standings")
@_zero_rows_unless_dict
def parse_summary_standings(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract a standings snapshot from ``payload["standings"]``.

    The ``standings`` section ships
    ``{header, groups: [{standings: {entries: [...]}, ...}, ...]}``.
    Each group's ``standings.entries[]`` is one row per team; this
    parser stacks all groups, adding a ``group_header`` /
    ``conference_header`` / ``division_header`` column to identify
    which conference/division each row belongs to.
    """
    st = (payload or {}).get("standings") or {}
    groups = st.get("groups") or []
    if not isinstance(groups, list) or not groups:
        return _empty_frame(return_as_pandas)
    rows = []
    for grp in groups:
        if not isinstance(grp, dict):
            continue
        grp_base = {
            "group_header": grp.get("header"),
            "conference_header": grp.get("conferenceHeader"),
            "division_header": grp.get("divisionHeader"),
        }
        for entry in (grp.get("standings") or {}).get("entries") or []:
            row = dict(grp_base)
            # Standings entries put team identifiers at the top level
            # and the team's *display location* in the ``team`` string
            # (e.g. "Boston").  The team-dict shape lives on the
            # leaders / boxscore endpoints, not here.
            team_field = entry.get("team")
            row["team_id"] = entry.get("id")
            row["team_uid"] = entry.get("uid")
            row["team_location"] = team_field if isinstance(team_field, str) else None
            if isinstance(team_field, dict):
                row["team_abbreviation"] = team_field.get("abbreviation")
                row["team_display_name"] = team_field.get("displayName")
            for stat in entry.get("stats") or []:
                key = stat.get("name") or stat.get("type")
                if key:
                    row[key] = stat.get("displayValue", stat.get("value"))
            rows.append(row)
    if not rows:
        return _empty_frame(return_as_pandas)
    df = _rows_frame(rows)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


@_documented_frame
@_documented_empty("summary:broadcasts")
@_zero_rows_unless_dict
def parse_summary_broadcasts(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract TV broadcast info from ``payload["broadcasts"]``.

    Site v2 ``summary`` ships ``broadcasts: [...]`` (often empty for
    past games). Each entry typically has ``type, market, media, lang,
    region``. One row per broadcast; zero-row frame when the list is
    absent or empty.
    """
    return _row_per_item(
        (payload or {}).get("broadcasts"), return_as_pandas, where="parse_summary_broadcasts: broadcasts"
    )


@_documented_frame
@_documented_empty("summary:format")
def parse_summary_format(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract the game format from ``payload["format"]``.

    ``format`` carries ``{regulation: {periods, displayName, slug, clock},
    overtime: {displayName, slug, clock}}``. Flattens to a single-row
    frame with ``regulation_*`` and ``overtime_*`` columns.
    """
    return _single_row(payload.get("format") if isinstance(payload, dict) else None, return_as_pandas)


@_documented_frame
@_documented_empty("summary:pickcenter")
@_zero_rows_unless_dict
def parse_summary_pickcenter(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract pre-game odds / picks from ``payload["pickcenter"]``.

    ``pickcenter`` ships one entry per book / provider with line, odds,
    spread, over/under, and team-specific moneylines. Empty for many
    past games; this parser returns a zero-row frame when the list is
    absent.
    """
    return _row_per_item(
        (payload or {}).get("pickcenter"), return_as_pandas, where="parse_summary_pickcenter: pickcenter"
    )


@_documented_frame
@_documented_empty("summary:odds")
@_zero_rows_unless_dict
def parse_summary_odds(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract odds entries from ``payload["odds"]``.

    Similar shape to ``pickcenter`` but typically a flatter list of
    provider × market entries.  Empty for many past games.
    """
    return _row_per_item((payload or {}).get("odds"), return_as_pandas, where="parse_summary_odds: odds")


@_documented_frame
@_documented_empty("summary:article")
def parse_summary_article(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract the recap article metadata from ``payload["article"]``.

    The ``article`` section is a single rich dict (~27 fields) with
    ``id, headline, description, byline, published, links, images``.
    Flattens to one row.
    """
    return _single_row(payload.get("article") if isinstance(payload, dict) else None, return_as_pandas)


@_documented_frame
@_documented_empty("summary:injuries")
@_zero_rows_unless_dict
def parse_summary_injuries(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract per-team injuries from ``payload["injuries"]``.

    Same shape as the standalone ``espn_{league}_injuries()`` payload —
    each row is one team with a nested ``injuries`` list (stringified
    for polars). Call ``parse_injuries(payload)`` on the standalone
    endpoint or on ``{"injuries": payload["injuries"]}`` for the same
    output; this parser is a convenience that handles the unwrap.
    """
    return _row_per_item((payload or {}).get("injuries"), return_as_pandas, where="parse_summary_injuries: injuries")


@_documented_frame
@_documented_empty("summary:news")
@_zero_rows_unless_dict
def parse_summary_news(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract the embedded news feed from ``payload["news"]``.

    ``summary.news`` has the same shape as the standalone
    ``espn_{league}_news()`` payload (``{header, link, articles}``).
    Returns one row per article from ``news.articles``.
    """
    news = (payload or {}).get("news") or {}
    return _row_per_item(news.get("articles"), return_as_pandas, where="parse_summary_news: articles")


@_single_frame
@_zero_rows_unless_dict
def parse_single_entity(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Generic single-row flattener for any ESPN single-entity payload.

    ESPN's Core v2 ships ~30 endpoints that return a single resource —
    one team, one venue, one franchise, one event, one athlete, one
    coach, one award, one position — as a flat dict (or a dict with a
    couple of nested sub-dicts).  This parser flattens the payload one
    level deep with :func:`pandas.json_normalize`, stringifies any
    list-valued cells, snake-cases the columns, and returns a single-row
    frame.

    Mirrors :func:`parse_summary_header` and friends but is exposed as a
    generic so any of the dozens of Core v2 single-entity short names
    (``team``, ``team_core``, ``venue``, ``franchise``, ``coach``,
    ``award``, ``position``, ``season_info``, ``athlete_core``, etc.)
    can register against it.

    Args:
        payload: Raw JSON dict from any ESPN single-entity wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row of the flattened
        payload. Zero-row frame on empty / non-dict input.
    """
    return _single_row(payload if isinstance(payload, dict) else None, return_as_pandas)


_CALENDAR_DATES_SCHEMA: dict[str, Any] = {
    "date": pl.String,
    "calendar_type": pl.String,
    "start_date": pl.String,
    "end_date": pl.String,
}
_CALENDAR_SECTIONS_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "season_type": pl.Int64,
    "section_label": pl.String,
    "section_detail": pl.String,
    "section_start_date": pl.String,
    "section_end_date": pl.String,
    "week": pl.Int64,
    "week_label": pl.String,
    "week_alternate_label": pl.String,
    "week_detail": pl.String,
    "week_start_date": pl.String,
    "week_end_date": pl.String,
}


def _link(node: Any) -> str | None:
    """The ``$ref`` URL of a Core v2 link object, or None."""
    return node.get("$ref") if isinstance(node, dict) else None


def _dicts(value: Any) -> list[dict]:
    """The dict items of ``value`` when it is a list, else none."""
    return [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []


@_zero_rows_unless_dict
def parse_league_calendar(payload: dict, return_as_pandas: bool = False) -> dict[str, pl.DataFrame | pd.DataFrame]:
    """Parse a Core v2 ``calendar/{calendar_type}`` response into ``{"dates": ..., "sections": ...}``.

    Input: ``{"type", "startDate", "endDate", "season", "eventDate": {"type": "ondays", "dates": [...]},
    "sections": [...]}``. Each section is a season type (``label`` "Regular Season", ``startDate``,
    ``endDate``; NBA-style leagues add ``detail`` and a ``seasonType`` link, football a ``value``) and,
    for week-based leagues, its ``entries``: one per week (``label`` "Week 1", ``alternateLabel``,
    ``detail`` "Sep 6-15", ``value``, ``startDate``, ``endDate``), the week labels and ranges the Site v2
    calendar carried.

    Args:
        payload: Raw JSON dict from the ``league_calendar`` wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` s instead of polars.

    Returns:
        dict: ``dates``, one row per listed date in ESPN's order (``date``, ``calendar_type`` and the window's
        ``start_date`` / ``end_date``); ``sections``, one row per week of each section, or one row with null week
        columns for a section without weeks. Both keep their columns and dtypes at zero rows.
    """
    event_date = _dict(payload.get("eventDate"))
    raw_dates = event_date.get("dates")
    if not isinstance(raw_dates, list):
        raw_dates = []
    window = {
        "calendar_type": event_date.get("type"),
        "start_date": payload.get("startDate"),
        "end_date": payload.get("endDate"),
    }
    dates = [{"date": str(d), **window} for d in raw_dates if d is not None]
    season = _ref_id(payload.get("season"), "seasons")
    sections: list[dict] = []
    for sec in _dicts(payload.get("sections")):
        head = {
            "season": season,
            "season_type": _ref_id(sec.get("seasonType"), "types") or _int_or_none(sec.get("value")),
            "section_label": sec.get("label"),
            "section_detail": sec.get("detail"),
            "section_start_date": sec.get("startDate"),
            "section_end_date": sec.get("endDate"),
        }
        weeks = [
            {
                **head,
                "week": _int_or_none(w.get("value")),
                "week_label": w.get("label"),
                "week_alternate_label": w.get("alternateLabel"),
                "week_detail": w.get("detail"),
                "week_start_date": w.get("startDate"),
                "week_end_date": w.get("endDate"),
            }
            for w in _dicts(sec.get("entries"))
        ]
        sections += weeks or [head]
    return {
        "dates": _typed_frame(dates, _CALENDAR_DATES_SCHEMA, return_as_pandas),
        "sections": _typed_frame(sections, _CALENDAR_SECTIONS_SCHEMA, return_as_pandas),
    }


_DRAFT_ROUNDS_SCHEMA: dict[str, Any] = {
    "round_number": pl.Int64,
    "pick": pl.Int64,
    "overall": pl.Int64,
    "traded": pl.Boolean,
    "trade_note": pl.String,
    "status_id": pl.Int64,
    "status_name": pl.String,
    "status_description": pl.String,
    "athlete_$ref": pl.String,
    "team_$ref": pl.String,
}


@_single_frame
@_zero_rows_unless_dict
def parse_draft_rounds(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Core v2 ``seasons/{season}/draft/rounds`` page into one row per pick.

    Input: ``items[]``, one per round (``number``, ``picks[]``); a pick carries ``pick``, ``overall``,
    ``traded``, ``tradeNote``, ``status`` and ``athlete`` / ``team`` links. The ``athlete`` link is the
    draft profile (``.../draft/athletes/<id>``), whose id is not the athlete id.

    Args:
        payload: Raw JSON dict from the ``season_draft_rounds`` wrapper.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: One row per pick, round by round; zero rows with the same columns when ESPN lists no
        rounds (college leagues, MLB and the NHL).
    """
    rows = []
    for rnd in _dicts(payload.get("items")):
        for pick in _dicts(rnd.get("picks")):
            status = _dict(pick.get("status"))
            rows.append(
                {
                    "round_number": _int_or_none(rnd.get("number")),
                    "pick": _int_or_none(pick.get("pick")),
                    "overall": _int_or_none(pick.get("overall")),
                    "traded": pick.get("traded") if isinstance(pick.get("traded"), bool) else None,
                    "trade_note": pick.get("tradeNote"),
                    "status_id": _int_or_none(status.get("id")),
                    "status_name": status.get("name"),
                    "status_description": status.get("description"),
                    "athlete_$ref": _link(pick.get("athlete")),
                    "team_$ref": _link(pick.get("team")),
                }
            )
    return _typed_frame(rows, _DRAFT_ROUNDS_SCHEMA, return_as_pandas)


@_zero_rows_unless_dict
def parse_athlete_bio(payload: dict, return_as_pandas: bool = False) -> dict[str, pl.DataFrame | pd.DataFrame]:
    """Parse a Web v3 ``athletes/{id}/bio`` response into ``{"team_history": ..., "awards": ...}``.

    Input: ``{"teamHistory": [...], "awards": [...]}``: every team the athlete played for (one entry
    per team, whose ``seasons`` lists every stint) and, where ESPN lists any, the athlete's awards (``name``,
    ``displayCount``, ``seasons``). A league with no awards for the athlete omits ``awards``.

    Args:
        payload: Raw JSON dict from the ``athlete_bio`` wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` s instead of polars.

    Returns:
        dict: ``team_history`` and ``awards`` frames, one row per entry; a missing section is a zero-row frame
        with the documented columns.
    """
    out = {
        "team_history": _row_per_item(payload.get("teamHistory"), return_as_pandas, "parse_athlete_bio: teamHistory"),
        "awards": _row_per_item(payload.get("awards"), return_as_pandas, "parse_athlete_bio: awards"),
    }
    # a section ESPN omits (most athletes have no awards) keeps the documented columns
    if not len(out["team_history"].columns):
        out["team_history"] = _empty_from_schema("athlete_bio:team_history", return_as_pandas=return_as_pandas)
    if not len(out["awards"].columns):
        out["awards"] = _empty_from_schema("athlete_bio:awards", return_as_pandas=return_as_pandas)
    return out


@_documented_frame
@_documented_empty("summary:drives")
@_zero_rows_unless_dict
def parse_summary_drives(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract per-drive context from ``payload["drives"]`` (NFL / CFB).

    Football summary payloads don't expose a top-level ``plays`` list —
    they expose ``drives: {previous: [...drives...]}`` instead, with
    each drive carrying its own ``plays`` sub-list, ``team``, ``start``,
    ``end``, ``timeElapsed``, ``displayResult``, ``isScore``.

    This parser walks ``drives.previous[]`` and returns one row per
    drive with the high-level metadata flattened (the per-drive
    ``plays`` sub-lists are stringified to keep the frame one row per
    drive; pass each drive's payload through :func:`parse_event_plays`
    to drill into the plays).

    Args:
        payload: Raw JSON dict from any football ``espn_{league}_summary()``
            wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per drive; zero rows
        for non-football summary payloads that lack ``drives.previous``.
    """
    drives = (payload or {}).get("drives") or {}
    previous = drives.get("previous") if isinstance(drives, dict) else None
    return _row_per_item(previous, return_as_pandas, where="parse_summary_drives: previous")


@_documented_frame
@_documented_empty("summary:scoring_plays")
@_zero_rows_unless_dict
def parse_summary_scoring_plays(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Extract the scoring-plays summary from ``payload["scoringPlays"]``.

    NFL / CFB summary payloads ship a dedicated ``scoringPlays`` list
    (one row per scoring play) alongside the per-drive PBP.  Non-football
    sports either don't have this section or return empty.

    Returns one row per scoring play; zero rows when the section is
    absent or empty.
    """
    return _row_per_item(
        (payload or {}).get("scoringPlays"), return_as_pandas, where="parse_summary_scoring_plays: scoringPlays"
    )


@_documented_frame
@_documented_empty("summary:drive_plays")
@_zero_rows_unless_dict
def parse_summary_drive_plays(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Explode NFL / CFB ``drives.previous[].plays[]`` into long-form rows.

    Football summary payloads don't ship a top-level ``plays[]`` array
    (that's the NBA / MLB / NHL / WNBA convention). Instead, every play
    is nested under a parent drive in ``drives.previous[i].plays[]``.
    :func:`parse_summary_drives` returns one row per drive with the
    plays sub-list stringified to keep the output single-row-per-drive;
    this parser unrolls those plays into a true one-row-per-play frame
    with a ``drive_id`` column carried over from the parent drive so
    callers can join back.

    Args:
        payload: Raw JSON dict from any football ``espn_{league}_summary()``
            wrapper.
        return_as_pandas: Return ``pandas.DataFrame`` instead of polars.

    Returns:
        ``pl.DataFrame`` (or pandas) with one row per play across every
        drive. Includes ``drive_id``, ``drive_sequence`` (1-based index
        into ``drives.previous``), plus the full play schema (id,
        sequenceNumber, type, text, scores, period, clock,
        scoringPlay, ...). Zero rows for non-football summary payloads
        that lack ``drives.previous``.
    """
    drives = (payload or {}).get("drives") or {}
    previous = drives.get("previous") if isinstance(drives, dict) else None
    if not isinstance(previous, list) or not previous:
        return _empty_frame(return_as_pandas)
    rows = []
    for drive_seq, drive in enumerate(previous, start=1):
        if not isinstance(drive, dict):
            continue
        drive_id = drive.get("id")
        for play in drive.get("plays") or []:
            if not isinstance(play, dict):
                continue
            row = {"drive_id": drive_id, "drive_sequence": drive_seq}
            for k, v in play.items():
                row[k] = v
            rows.append(row)
    return _row_per_item(rows, return_as_pandas, where="parse_summary_drive_plays: rows")


@_zero_rows_unless_dict
def parse_summary(
    payload: dict, section: str | None = None, return_as_pandas: bool = False, documented_table: str | None = None
) -> pl.DataFrame | pd.DataFrame | dict[str, pl.DataFrame | pd.DataFrame]:
    """Dispatcher: parse one section of a Site v2 summary payload.

    With ``section=None`` (default), returns a ``dict`` of every parsable
    sub-frame keyed by section name (21 sections currently). Sections
    that are empty in the payload are still present with zero-row frames
    so downstream code can rely on the key set.

    With ``section="<name>"``, returns just that one frame.

    Args:
        payload: Raw JSON dict from any ``espn_{league}_summary()`` wrapper.
        section: Optional section name; see :data:`SUMMARY_SECTION_PARSERS`
            for the full list.
        return_as_pandas: Return pandas instead of polars.
        documented_table: The league's summary returns table (``summary/mbb``) an empty section takes its
            columns from; the generated league wrappers pass it.

    Returns:
        Dict[str, pl.DataFrame] (or pandas) when ``section`` is None;
        a single DataFrame when a section name is provided.

    Raises:
        ValueError: If ``section`` is not a recognized name.
    """
    if section is not None:
        if section not in SUMMARY_SECTION_PARSERS:
            raise ValueError(
                f"Unknown summary section {section!r}. "
                f"Choose one of {sorted(SUMMARY_SECTION_PARSERS)} or pass "
                f"section=None for the full dict.",
            )
        return _summary_section(section, payload, return_as_pandas, documented_table)
    return {
        name: _summary_section(name, payload, return_as_pandas, documented_table) for name in SUMMARY_SECTION_PARSERS
    }


def _summary_section(
    name: str, payload: dict, return_as_pandas: bool, documented_table: str | None = None
) -> pl.DataFrame | pd.DataFrame:
    """One section, passed its league's table (``summary/mbb:plays``) when the wrapper named one (R978-1)."""
    kwargs = {"documented_table": f"{documented_table}:{name}"} if documented_table else {}
    return SUMMARY_SECTION_PARSERS[name](payload, return_as_pandas=return_as_pandas, **kwargs)


# Map summary section name -> parser. Used by parse_summary() and exposed
# so callers can introspect the section list.
SUMMARY_SECTION_PARSERS = {
    "boxscore_player": parse_summary_boxscore_player,
    "boxscore_team": parse_summary_boxscore_team,
    "plays": parse_summary_plays,
    "winprobability": parse_summary_winprobability,
    "leaders": parse_summary_leaders,
    "game_info": parse_summary_game_info,
    "officials": parse_summary_officials,
    "header": parse_summary_header,
    "season_series": parse_summary_season_series,
    "against_the_spread": parse_summary_against_the_spread,
    "standings": parse_summary_standings,
    "broadcasts": parse_summary_broadcasts,
    "format": parse_summary_format,
    "pickcenter": parse_summary_pickcenter,
    "odds": parse_summary_odds,
    "article": parse_summary_article,
    "injuries": parse_summary_injuries,
    "news": parse_summary_news,
    # NFL / CFB only — return zero-row frames for other sports
    "drives": parse_summary_drives,
    "drive_plays": parse_summary_drive_plays,
    "scoring_plays": parse_summary_scoring_plays,
}


# ===========================================================================
# ESPN CDN (cdn.espn.com/core/{league}/{page}?xhr=1) page payloads
# ===========================================================================


def _cdn_content(payload: Any) -> dict:
    """The ``content`` block of a CDN page payload, or ``{}``."""
    content = payload.get("content") if isinstance(payload, dict) else None
    return content if isinstance(content, dict) else {}


def parse_cdn_game(
    payload: dict, section: str | None = None, return_as_pandas: bool = False, documented_table: str | None = None
) -> pl.DataFrame | pd.DataFrame | dict[str, pl.DataFrame | pd.DataFrame]:
    """Parse a CDN ``playbyplay`` / ``boxscore`` page through :func:`parse_summary`.

    The page's ``gamepackageJSON`` block is a Site v2 summary payload, so this is
    the summary dispatcher run on that block. The page's ``__gamepackage__.playerHash``
    (athlete id -> display name) is not parsed; read it from the raw payload.

    Args:
        payload: Raw JSON dict from an ``espn_{league}_cdn_playbyplay()`` or
            ``espn_{league}_cdn_boxscore()`` wrapper.
        section: Optional summary section name (see :data:`SUMMARY_SECTION_PARSERS`).
        return_as_pandas: Return pandas instead of polars.
        documented_table: The league's summary returns table an empty section takes its columns from.

    Returns:
        Dict of summary sub-frames when ``section`` is None, else that one frame.
        A payload without ``gamepackageJSON`` yields zero-row frames.

    Raises:
        ValueError: If ``section`` is not a recognized summary section name.

    Example:
        Parse a game's play-by-play page::

            from sportsdataverse.nba import espn_nba_cdn_playbyplay
            from sportsdataverse._common_espn_parsers import parse_cdn_game

            raw = espn_nba_cdn_playbyplay(game_id=401705127, return_parsed=False)
            plays = parse_cdn_game(raw, section="plays")
            print(plays.shape)
    """
    gp = payload.get("gamepackageJSON") if isinstance(payload, dict) else None
    return parse_summary(
        gp if isinstance(gp, dict) else {},
        section=section,
        return_as_pandas=return_as_pandas,
        documented_table=documented_table,
    )


@_documented_frame
@_documented_empty("cdn_scoreboard")
def parse_cdn_scoreboard(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a CDN ``scoreboard`` page: its ``content.sbData`` block is a Site v2 scoreboard.

    Args:
        payload: Raw JSON dict from an ``espn_{league}_cdn_scoreboard()`` wrapper.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: One row per game, the :func:`parse_scoreboard` columns; zero
        rows when the page carries no ``sbData``.

    Example:
        Parse one day's scoreboard page::

            from sportsdataverse.nba import espn_nba_cdn_scoreboard
            from sportsdataverse._common_espn_parsers import parse_cdn_scoreboard

            raw = espn_nba_cdn_scoreboard(date="20250115", return_parsed=False)
            print(parse_cdn_scoreboard(raw).shape)
    """
    sb = _cdn_content(payload).get("sbData")
    return parse_scoreboard(sb if isinstance(sb, dict) else {}, return_as_pandas=return_as_pandas)


@_documented_frame
@_documented_empty("cdn_scoreboard")
def parse_cdn_schedule(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a CDN ``schedule`` page: every day's ``games`` flattened into one frame.

    ``content.schedule`` maps a ``YYYYMMDD`` key to that day's block, whose ``games``
    are scoreboard-shaped events, so each one goes through :func:`parse_scoreboard`'s
    row builder.

    Args:
        payload: Raw JSON dict from an ``espn_{league}_cdn_schedule()`` wrapper.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: One row per game across every day on the page; zero rows when
        the page carries no schedule.

    Example:
        Parse a schedule page::

            from sportsdataverse.nba import espn_nba_cdn_schedule
            from sportsdataverse._common_espn_parsers import parse_cdn_schedule

            raw = espn_nba_cdn_schedule(date="20250115", return_parsed=False)
            print(parse_cdn_schedule(raw).shape)
    """
    sch = _cdn_content(payload).get("schedule")
    days = sch.values() if isinstance(sch, dict) else []
    games = [g for day in days if isinstance(day, dict) for g in (day.get("games") or []) if isinstance(g, dict)]
    return parse_scoreboard({"events": games}, return_as_pandas=return_as_pandas)


_TEAM_ID_FROM_URL = r"/id/(\d+)"


@_single_frame
def parse_cdn_rankings(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a CDN ``rankings`` page into one row per poll entry.

    ``content.data.rankings`` is a list of polls, each with ``ranks`` (the ranked
    teams) and ``others`` (teams receiving votes, which carry only a name and
    points). Both are emitted, told apart by ``ranked``. ``team_id`` (a string, as
    across the ESPN parsers) is read from the team page URL, so it is null on the
    vote-receiving rows and on teams ESPN does not link (most Division II / III entries).

    Args:
        payload: Raw JSON dict from ``espn_cfb_cdn_rankings()``.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: One row per (poll, team); zero rows when the page carries no polls.

    Example:
        Parse the AP poll for one week::

            import polars as pl
            from sportsdataverse.cfb import espn_cfb_cdn_rankings
            from sportsdataverse._common_espn_parsers import parse_cdn_rankings

            raw = espn_cfb_cdn_rankings(season=2024, week=5, season_type=2, return_parsed=False)
            df = parse_cdn_rankings(raw)
            df.filter(pl.col("poll_name") == "AP Top 25").head()
    """
    data = _cdn_content(payload).get("data")
    polls = data.get("rankings") if isinstance(data, dict) else None
    rows = []
    for poll in polls if isinstance(polls, list) else []:
        if not isinstance(poll, dict):
            continue
        head = {"poll_id": poll.get("id"), "poll_name": poll.get("name"), "poll_short_name": poll.get("short_name")}
        for ranked, key in ((True, "ranks"), (False, "others")):
            for entry in poll.get(key) or []:
                if isinstance(entry, dict):
                    rows.append({**head, "ranked": ranked, **entry})
    if not rows:
        return _empty_frame(return_as_pandas)
    # Built in polars, not pandas: the vote-receiving rows have no rank, and a
    # pandas frame would turn rank / previous_rank / first_place_votes into floats.
    df = pl.DataFrame(rows, infer_schema_length=None)
    df = df.rename({c: underscore(c) for c in df.columns})
    # Read from the team URL as text (the Utf8 cast keeps an all-null team_url, polars dtype Null, from
    # breaking .str), then Int64 like every ESPN id this parser layer emits (task 5.2).
    if "team_url" in df.columns:
        team_id = pl.col("team_url").cast(pl.Utf8).str.extract(_TEAM_ID_FROM_URL, 1)
    else:
        team_id = pl.lit(None, dtype=pl.Utf8)
    lead = ["poll_id", "poll_name", "poll_short_name", "ranked", "team_id"]
    df = _ids_int64(df.with_columns(team_id.alias("team_id")).select(*lead, pl.exclude(lead)))
    return _output_frame(df, return_as_pandas)


def _dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


# parse_rankings' columns in order (documented in tools/codegen/schemas/rankings.yaml).
# poll_id and team_id are integers, like parse_cdn_rankings' and every ESPN id (task 5.2).
_RANKINGS_SCHEMA = {
    "poll_id": pl.Int64,
    "poll_name": pl.Utf8,
    "poll_short_name": pl.Utf8,
    "poll_type": pl.Utf8,
    "season": pl.Int64,
    "season_type": pl.Int64,
    "week": pl.Int64,
    "week_display": pl.Utf8,
    "poll_date": pl.Utf8,
    "ranked": pl.Boolean,
    "team_id": pl.Int64,
    "rank": pl.Int64,
    "previous_rank": pl.Int64,
    "points": pl.Float64,
    "first_place_votes": pl.Int64,
    "trend": pl.Utf8,
    "record_summary": pl.Utf8,
    "team_uid": pl.Utf8,
    "team_location": pl.Utf8,
    "team_name": pl.Utf8,
    "team_nickname": pl.Utf8,
    "team_abbreviation": pl.Utf8,
    "team_color": pl.Utf8,
    "team_logo": pl.Utf8,
    "last_updated": pl.Utf8,
}


@_documented_frame
@_documented_empty("rankings")
def parse_rankings(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a Site v2 ``rankings`` payload into one row per poll entry.

    The top-level ``rankings`` list holds one poll per entry (AP, Coaches, FCS, USCHO,
    ...), each with ``ranks`` (the ranked teams) and ``others`` (teams receiving
    votes). Both are emitted, told apart by ``ranked``. ``droppedOut`` is not: it
    lists last week's teams, most of which reappear under ``others``. ``rank`` is null
    on the vote-receiving rows (ESPN ships ``0``); ``previous_rank`` keeps ESPN's
    ``0`` for a team unranked in the previous poll. ``week`` is the poll's week
    within its ``season_type``, the value ESPN's own Core v2 rankings URL uses.

    Args:
        payload: Raw JSON dict from ``espn_cfb_rankings()`` (or the mbb / wbb /
            mch / wch wrapper).
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        pl.DataFrame: One row per (poll, team), always with the same 25 columns and dtypes; zero
        rows (with those columns) when the payload carries no polls.

    Example:
        Current AP poll::

            import polars as pl
            from sportsdataverse.cfb import espn_cfb_rankings

            df = espn_cfb_rankings()
            df.filter(pl.col("poll_name") == "AP Top 25").head()

        Vote-receiving teams only::

            df.filter(pl.col("ranked") == False)
    """
    polls = payload.get("rankings") if isinstance(payload, dict) else None
    rows = []
    for poll in polls if isinstance(polls, list) else []:
        if not isinstance(poll, dict):
            continue
        season, occurrence = _dict(poll.get("season")), _dict(poll.get("occurrence"))
        head = {
            "poll_id": poll.get("id"),
            "poll_name": poll.get("name"),
            "poll_short_name": poll.get("shortName"),
            "poll_type": poll.get("type"),
            "season": season.get("year"),
            "season_type": _dict(season.get("type")).get("type"),
            "week": occurrence.get("value"),
            "week_display": occurrence.get("displayValue"),
            "poll_date": poll.get("date"),
        }
        for ranked, key in ((True, "ranks"), (False, "others")):
            entries = poll.get(key)
            for entry in entries if isinstance(entries, list) else []:
                if not isinstance(entry, dict):
                    continue
                team = _dict(entry.get("team"))
                color = team.get("color")
                rows.append(
                    {
                        **head,
                        "ranked": ranked,
                        "team_id": team.get("id"),
                        "rank": entry.get("current") if ranked else None,
                        "previous_rank": entry.get("previous"),
                        "points": entry.get("points"),
                        "first_place_votes": entry.get("firstPlaceVotes"),
                        "trend": entry.get("trend"),
                        "record_summary": entry.get("recordSummary"),
                        "team_uid": team.get("uid"),
                        "team_location": team.get("location"),
                        "team_name": team.get("name"),
                        "team_nickname": team.get("nickname"),
                        "team_abbreviation": team.get("abbreviation"),
                        # ESPN ships the literal string "NULL" for some teams with no color.
                        "team_color": None if color == "NULL" else color,
                        "team_logo": team.get("logo"),
                        "last_updated": entry.get("lastUpdated"),
                    }
                )
    if rows:
        df = (
            pl.DataFrame(rows, infer_schema_length=None)
            .with_columns(pl.col("poll_id", "week").cast(pl.Utf8).cast(pl.Int64, strict=False))
            # The declared dtypes, so a column a league never fills (wch ships no team
            # colors) is not left as a Null column.
            .cast(_RANKINGS_SCHEMA)
        )
    else:
        df = pl.DataFrame(schema=_RANKINGS_SCHEMA)
    return _output_frame(df, return_as_pandas)


# ===========================================================================
# Endpoint -> parser registry
# ===========================================================================
#
# Maps the *short name* of each ESPN endpoint (the ``short:`` keys of the
# ``tools/codegen/endpoints/espn_*.yaml`` families) to the parser that turns
# its raw payload into a tidy polars DataFrame.
#
# Every generated ``espn_<league>_<short>`` wrapper looks its parser up here
# for ``return_parsed=True``; a short name without a registered parser passes
# through as raw Dict.


def parse_leaderboard(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Golf leaderboard / scoreboard field: one row per player per event (the ``leaderboard`` registry entry).

    Delegates to :func:`sportsdataverse.golf.golf_espn_parsers.parse_golf_leaderboard`, imported on
    first call: the golf package imports this module through its generated wrappers, so a
    module-level import here would be circular.

    Args:
        payload: The raw ESPN golf ``leaderboard`` or ``scoreboard`` JSON ``Dict``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the ``GOLF_LEADERBOARD_SCHEMA`` columns; zero rows for an empty payload.
    """
    from sportsdataverse.golf.golf_espn_parsers import parse_golf_leaderboard

    return parse_golf_leaderboard(payload, return_as_pandas=return_as_pandas)


def parse_tourschedule(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Tennis tour calendar: one row per tournament of a season (the ``tourschedule`` registry entry).

    Delegates to :func:`sportsdataverse.tennis.tennis_espn_parsers.parse_tennis_tourschedule`, imported on
    first call for the same reason as :func:`parse_leaderboard`.

    Args:
        payload: The raw ESPN tennis ``tourschedule`` JSON ``Dict``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the ``TENNIS_TOURSCHEDULE_SCHEMA`` columns; zero rows for an empty payload.
    """
    from sportsdataverse.tennis.tennis_espn_parsers import parse_tennis_tourschedule

    return parse_tennis_tourschedule(payload, return_as_pandas=return_as_pandas)


ENDPOINT_PARSERS: dict[str, Callable[..., object]] = {
    # Site v2 (rich nested)
    "scoreboard": parse_scoreboard,
    # golf-only (scope: golf): the golf field-of-players parser, imported on first use
    "leaderboard": parse_leaderboard,
    # tennis-only (scope: tennis), or tennis, MMA and racing (scope: individual): the wrappers of the reshaped
    # payloads call the sport's own parse_<sport>_* functions
    # (generate._SPORT_PARSER_OVERRIDES); these are the generic shapes behind them
    "tourschedule": parse_tourschedule,
    "event_competitions": parse_items,
    "tournament": parse_single_entity,
    "tournament_seasons": parse_items,
    "tournament_season": parse_single_entity,
    "season_week_ranking": parse_single_entity,
    "season_athlete": parse_single_entity,
    "season_athlete_eventlog": parse_athlete_eventlog,
    "season_athlete_statistics": parse_athlete_career_stats,
    # racing-only (scope: racing) and MMA-only (scope: mma), likewise
    "circuits": parse_items,
    "circuit": parse_single_entity,
    "season_manufacturers": parse_items,
    "season_manufacturer": parse_single_entity,
    "season_type_standings": parse_items,
    "season_type_standing": parse_single_entity,
    "event_statistics": parse_event_competitor_statistics,
    "event_competitor_status": parse_single_entity,
    "athlete_fights": parse_single_entity,
    "athlete_record": parse_items,
    "teams_site": parse_teams,
    # summary is the dispatcher — returns dict of sub-frames by default
    "summary": parse_summary,
    # Site v2 standings. Core v2 /standings answers one $ref to the season's standings.
    "standings": parse_standings,
    "standings_core": parse_single_entity,
    # Groups / conferences
    "conferences": parse_groups,
    # Web v3 athlete deep dives
    "athlete_overview": parse_athlete_overview,
    "fpi": parse_fpi,
    "season_week_powerindex": parse_weekly_powerindex,
    "athlete_stats": parse_athlete_stats,
    "athlete_gamelog": parse_athlete_gamelog,
    "athlete_splits": parse_athlete_splits,
    "leaders": parse_leaders,
    # Core v2 catalog (one-shot); /teams is a paginated index of team $refs
    "teams_core": parse_items,
    "coaches": parse_coaches,
    "season_coaches": parse_coaches,
    "season_draft": parse_draft,
    "season_draft_rounds": parse_draft_rounds,
    # Event-competitor surface
    "event_competitor_roster": parse_event_competitor_roster,
    "event_competitor_statistics": parse_event_competitor_statistics,
    "event_competitor_linescores": parse_event_competitor_linescores,
    "event_plays": parse_event_plays,
    # Team-scoped Site v2
    "team_schedule": parse_team_schedule,
    "team_roster": parse_team_roster,
    # News (league-wide + team + athlete scoped)
    "news": parse_news,
    "team_news": parse_news,
    "athlete_news": parse_news,
    # Injuries: Site v2 league-wide + team. Core v2 athlete_injuries (seasons/{season}/athletes/{id}/injuries)
    # answers paginated injury objects.
    "injuries": parse_injuries,
    "team_injuries": parse_injuries,
    "athlete_injuries": parse_items,
    # Core v2 paginated list endpoints — parse_items returns a frame of
    # raw items (often $ref-only on Core v2). The generic shape covers
    # ~30 short names; only the well-known ones are registered here.
    "venues": parse_items,
    "franchises": parse_items,
    "events": parse_items,
    "athletes_index": parse_items,
    "seasons": parse_items,
    "season_types": parse_items,
    "season_groups": parse_items,
    "season_group_teams": parse_items,
    "season_teams": parse_items,
    "season_athletes": parse_items,
    "season_weeks": parse_items,
    "season_week_events": parse_items,
    "season_awards": parse_items,
    "season_recruits": parse_items,
    "recruiting_years": parse_items,
    "recruiting_athletes": parse_items,
    "recruiting_rankings": parse_items,
    "season_futures": parse_items,
    "season_freeagents": parse_items,
    "season_draft_round_picks": parse_items,
    "awards": parse_items,
    "tournaments": parse_items,
    "positions": parse_items,
    "transactions": parse_transactions,
    "team_transactions": parse_items,
    "team_record": parse_items,
    "team_history": parse_items,
    "athlete_career_stats": parse_athlete_career_stats,
    "athlete_statisticslog": parse_items,
    "athlete_eventlog": parse_athlete_eventlog,
    "athlete_contracts": parse_items,
    "athlete_awards": parse_items,
    "athlete_seasons": parse_items,
    "athlete_records": parse_items,
    "athlete_vs_athlete": parse_athlete_vs_athlete,
    "league_calendar": parse_league_calendar,
    # ---- Site v2 list payloads (calendar variants, NCAA / football extras) ----
    "calendar": parse_items,
    "calendar_offseason": parse_items,
    "calendar_regular_season": parse_items,
    "calendar_postseason": parse_items,
    "calendar_ondays": parse_items,
    "draft": parse_site_draft,
    "statistics_league": parse_statistics_league,
    "team_depthcharts": parse_team_depthcharts,
    "team_leaders": parse_items,
    "rankings": parse_rankings,
    "season_qbr": parse_season_qbr,
    "season_qbr_week": parse_season_qbr,
    "athlete_notes": parse_items,
    "league_notes": parse_items,
    "talentpicks": parse_items,
    # ---- Core v2 list payloads (more) ----
    "leaders_core": parse_core_leaders,
    "season_powerindex": parse_items,
    "season_powerindex_leaders": parse_items,
    "season_type_corrections": parse_items,
    "season_type_leaders": parse_core_leaders,
    "season_week_rankings": parse_items,
    "season_group_children": parse_items,
    # ---- Event-scoped list payloads ----
    "event_broadcasts": parse_items,
    "event_competitors": parse_items,
    "event_competitor_leaders": parse_core_leaders,
    "event_competitor_record": parse_items,
    "event_leaders": parse_core_leaders,
    "event_odds": parse_items,
    "event_officials": parse_items,
    "event_play_personnel": parse_event_play_personnel,
    "event_probabilities": parse_items,
    "event_propbets": parse_items,
    "event_scoringplays": parse_items,
    # ---- Core v2 single-entity payloads (one row per call) ----
    "team": parse_single_entity,
    "team_core": parse_single_entity,
    "venue": parse_single_entity,
    "franchise": parse_single_entity,
    "coach": parse_single_entity,
    "coach_record": parse_single_entity,
    "coach_season": parse_single_entity,
    "position": parse_single_entity,
    "award": parse_single_entity,
    "league_root": parse_single_entity,
    "athlete_core": parse_single_entity,
    "athlete_info": parse_single_entity,
    "athlete_bio": parse_athlete_bio,
    "athlete_hotzones": parse_single_entity,
    "season_pointer": parse_single_entity,
    "season_info": parse_single_entity,
    "season_type": parse_single_entity,
    "season_group": parse_single_entity,
    "season_week": parse_single_entity,
    "season_team": parse_single_entity,
    # ---- Event-scoped single-entity payloads ----
    "event": parse_single_entity,
    "event_competition": parse_single_entity,
    "event_competitor": parse_single_entity,
    "event_play": parse_single_entity,
    "event_situation": parse_single_entity,
    "event_status": parse_single_entity,
    "event_predictor": parse_single_entity,
    "event_powerindex": parse_single_entity,
    "event_official_detail": parse_single_entity,
    # ---- ESPN CDN page payloads (cdn.espn.com/core) ----
    "cdn_playbyplay": parse_cdn_game,
    "cdn_boxscore": parse_cdn_game,
    "cdn_schedule": parse_cdn_schedule,
    "cdn_scoreboard": parse_cdn_scoreboard,
    "cdn_rankings": parse_cdn_rankings,
}


def parser_for(short_name: str) -> Callable[..., object] | None:
    """Return the registered parser for an endpoint short name, or None.

    Args:
        short_name: First element of the tuple in any ``_*_WRAPPERS`` table
            (e.g. ``"scoreboard"``, ``"teams_site"``, ``"athlete_overview"``).

    Returns:
        The parser callable, or ``None`` if the endpoint has no registered
        parser yet.
    """
    return ENDPOINT_PARSERS.get(short_name)
