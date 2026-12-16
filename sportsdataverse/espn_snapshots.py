"""Daily snapshots of ESPN endpoints that report CURRENT STATE ONLY.

ESPN's league-level ``injuries`` feed answers "who is hurt right now". It carries
no history: yesterday's report is gone the moment ESPN updates it. History
therefore exists only if it is **snapshotted**, so every frame this module emits
is stamped with an ``as_of_date`` and is meant to be **appended** to the
previously-collected rows — never to overwrite them.

Why the league endpoint and not the game summary
------------------------------------------------
ESPN's per-game ``summary`` payload has an ``injuries`` key, and a producer stage
built on it can never emit a row: the key is present but always ``[]``. That is
why the ``espn_cfb_injuries`` release tag sat at zero assets while a correctly
wired per-game stage ran daily. The **league** endpoint
(``site.api.espn.com/apis/site/v2/sports/{sport}/{league}/injuries``) is the only
route to real injury records — do not re-wire the per-game path.

Cost: the endpoint takes **no arguments** and returns every team in one response,
so a full multi-league snapshot is one request per league per day.

The team ``depthcharts`` endpoint is the module's second surface and has the same
character -- current state, no history -- but is priced per team rather than per
league (NFL 32, NBA 30, MLB 30, NHL 32). ESPN publishes no depth chart at all for the
WNBA or college football: those answer 200 with the ``depthchart`` key absent.

The third surface is the scoreboard's ``probables`` (NHL starting goalies, MLB starting
pitchers), read by :func:`parse_probables_snapshot`. A pregame capture keeps these at
sub-daily resolution, stamped by the caller with the capture time, and stores each state as a
``valid_from`` / ``valid_to`` interval; :func:`pregame_state_as_of` reads such a table at a
decision time without seeing anything published after it.

The remaining surfaces are daily, league-level and current-state as well: the league
``transactions`` feed (:func:`espn_transactions_snapshot`, the transaction ledger's source),
the season's head coaches (:func:`espn_coaches_snapshot`), Core v2 ``futures``
(:func:`espn_futures_snapshot`) and the scoreboard's per-event ``odds``
(:func:`espn_event_odds_snapshot`). Yahoo is a second host for injuries, game odds and team
transactions (:func:`yahoo_injuries_snapshot`, :func:`yahoo_odds_snapshot`,
:func:`yahoo_transactions_snapshot`); its ids stay in ``yahoo_*`` columns and reach an ESPN
id column only where the two ids are a documented identity.

Example:
    Snapshot one league::

        from sportsdataverse.espn_snapshots import espn_injuries_snapshot
        df = espn_injuries_snapshot("nfl")
        print(df.select("as_of_date", "team_id", "athlete_id", "status").head())

    Snapshot every league that reports injuries::

        df = espn_injuries_snapshot(["nfl", "nba", "nhl", "mlb", "wnba", "cfb"])

    Parse a payload you already captured (offline, no network)::

        from sportsdataverse.espn_snapshots import parse_injuries_snapshot
        df = parse_injuries_snapshot(payload, league="nfl", as_of_date=date(2026, 9, 2))

    See Also:
        * `cfbfastR`_ -- the R college-football sister package
        * `hoopR`_ -- the R men's-basketball sister package

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _hoopR: https://hoopR.sportsdataverse.org
"""

from __future__ import annotations

import hashlib
import importlib
import math
import os
import re
import time
import warnings
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Union
from zoneinfo import ZoneInfo

import polars as pl

from sportsdataverse._codegen_runtime import _get, _pandas_ids
from sportsdataverse.errors import AssetFetchError, NoDataError, SchemaDriftWarning

__all__ = [
    "COACH_SNAPSHOT_SCHEMA",
    "DEPTHCHART_SNAPSHOT_SCHEMA",
    "ESPN_COACH_LEAGUES",
    "ESPN_DEPTHCHART_LEAGUES",
    "ESPN_EVENT_ODDS_LEAGUES",
    "ESPN_FUTURES_LEAGUES",
    "ESPN_INJURY_LEAGUES",
    "ESPN_TRANSACTION_LEAGUES",
    "EVENT_ODDS_SNAPSHOT_SCHEMA",
    "FUTURES_SNAPSHOT_SCHEMA",
    "INJURY_SNAPSHOT_SCHEMA",
    "PROBABLES_SNAPSHOT_SCHEMA",
    "TRANSACTION_SNAPSHOT_SCHEMA",
    "YAHOO_INJURY_SNAPSHOT_SCHEMA",
    "YAHOO_ODDS_SNAPSHOT_SCHEMA",
    "YAHOO_TRANSACTION_SNAPSHOT_SCHEMA",
    "espn_coaches_snapshot",
    "espn_depthcharts_snapshot",
    "espn_event_odds_snapshot",
    "espn_futures_snapshot",
    "espn_injuries_snapshot",
    "espn_transactions_snapshot",
    "parse_coaches_snapshot",
    "parse_depthchart_snapshot",
    "parse_event_odds_snapshot",
    "parse_futures_snapshot",
    "parse_injuries_snapshot",
    "parse_probables_snapshot",
    "parse_transactions_snapshot",
    "parse_yahoo_injuries_snapshot",
    "parse_yahoo_odds_snapshot",
    "parse_yahoo_transactions_snapshot",
    "pregame_state_as_of",
    "yahoo_injuries_snapshot",
    "yahoo_odds_snapshot",
    "yahoo_transactions_snapshot",
]

#: Leagues whose ESPN league-level ``injuries`` endpoint exists. Measured live on
#: 2026-09-02: ``nfl`` 32 teams / 800 athlete rows, ``mlb`` 30 / 280, ``nba`` 27 / 76,
#: ``nhl`` 26 / 95, ``wnba`` 13 / 40, ``cfb`` 3 / 3, ``mbb`` 0, ``wbb`` 0. The two
#: college-basketball leagues answer 200 with an empty list out of season; they are
#: kept in the tuple because an empty answer is a legitimate observation, and the
#: caller — not this module — decides not to persist a zero-row day.
ESPN_INJURY_LEAGUES: tuple[str, ...] = (
    "nfl",
    "nba",
    "wnba",
    "nhl",
    "mlb",
    "cfb",
    "mbb",
    "wbb",
)

#: The frame contract. An empty payload yields these columns with zero rows, so a
#: caller can concat/append without null-checking the shape first.
#:
#: Every id is ``Int64``, like every ESPN id the package emits (task 5.2, B-M15). ESPN
#: ships them as numeric strings here and as ints in other ESPN families; :func:`_as_id`
#: reads the integer at this boundary and never goes through ``float``.
INJURY_SNAPSHOT_SCHEMA: Dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "team_id": pl.Int64,
    "team_display_name": pl.Utf8,
    "injury_id": pl.Int64,
    "athlete_id": pl.Int64,
    "athlete_display_name": pl.Utf8,
    "athlete_short_name": pl.Utf8,
    "athlete_position": pl.Utf8,
    "athlete_position_name": pl.Utf8,
    "status": pl.Utf8,
    "injury_date": pl.Utf8,
    "type_id": pl.Int64,
    "type_name": pl.Utf8,
    "type_abbreviation": pl.Utf8,
    "type_description": pl.Utf8,
    "detail_type": pl.Utf8,
    "detail_location": pl.Utf8,
    "detail_detail": pl.Utf8,
    "detail_side": pl.Utf8,
    "detail_return_date": pl.Utf8,
    "detail_fantasy_status": pl.Utf8,
    "short_comment": pl.Utf8,
    "long_comment": pl.Utf8,
    "source_id": pl.Int64,
    "source_description": pl.Utf8,
}

#: ESPN omits ``athlete.id`` from this payload entirely (verified: 0 of 800 NFL
#: records carry it on 2026-09-02). The athlete id survives only inside the
#: player-card link, so it is recovered from there rather than left null — an
#: injury row with no athlete id cannot be joined to a roster.
_ATHLETE_ID_RE = re.compile(r"/id/(\d+)")

#: Second recovery route, for the day the player-card link shape changes. It has
#: never been needed (0 of 1,291 injury records across all 8 leagues lacked a
#: link id on 2026-09-02) but 98.7% of those records also carry a headshot, so it
#: is a real backstop rather than a hypothetical one — and a null athlete id is
#: an unjoinable row, not a cosmetic gap.
_HEADSHOT_ID_RE = re.compile(r"/(\d+)\.png")


#: The largest value an ``Int64`` column holds; a bigger id cannot be kept and reads as null.
_INT64_MAX = 2**63 - 1

#: An integer id as ESPN writes one: no leading zero ("007" is not the id 7), optional minus.
_INTEGER_ID = re.compile(r"-?(?:0|[1-9]\d*)")


def _as_id(value: Any, field: str, outcome: str = "read as null") -> Optional[int]:
    """Read the ESPN id ``field`` as an ``int``, never via ``float``.

    A numeric string (ESPN's injury ids are negative: ``"-1975351"``) and an int are read as
    they are; a float id is kept only when it is integral, so ``123.0`` is ``123`` and never
    ``"123.0"``. A missing or blank id is ``None``. Anything else -- text, ``12.5``, a
    zero-padded ``"007"`` (reading it as 7 would change the id), a ``bool``, an id past the
    ``Int64`` range -- is ``None`` with a
    :class:`~sportsdataverse.errors.SchemaDriftWarning` naming ``field`` and the value (R981-4):
    the column is ``Int64``, so the value cannot be kept, and an append-only snapshot must not
    lose it silently. ``outcome`` is what the warning says happens next (R981-10).
    """
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    number: Optional[int] = None
    if isinstance(value, str) and _INTEGER_ID.fullmatch(value.strip()):
        number = int(value.strip())
    elif isinstance(value, int) and not isinstance(value, bool):
        number = value
    elif isinstance(value, float) and value.is_integer():
        number = int(value)
    if number is not None and -_INT64_MAX - 1 <= number <= _INT64_MAX:
        return number
    warnings.warn(
        f"ESPN snapshot id {field}: {value!r} is not an integer id; {outcome}",
        SchemaDriftWarning,
        stacklevel=3,
    )
    return None


def _mapping(value: Any) -> Mapping[str, Any]:
    """A nested object as a Mapping, or an empty one.

    ``value or {}`` is not enough: a truthy non-dict (ESPN collapsing an object to
    a scalar) survives it and then raises ``AttributeError`` on ``.get``.
    """
    return value if isinstance(value, Mapping) else {}


def _list(value: Any) -> List[Any]:
    """A nested array as a list, or an empty one.

    Anything that is not a list is dropped rather than iterated. A truthy scalar
    raises ``TypeError`` when iterated, and a truthy *iterable* non-list (a str,
    a dict) iterates over characters or keys and silently yields nothing useful —
    both are malformed input, and this parser's contract is to degrade to zero
    rows on malformed input rather than raise.
    """
    return value if isinstance(value, list) else []


def _athlete_id(athlete: Mapping[str, Any]) -> Optional[int]:
    """Athlete id from ``athlete.id``, else the player-card link, else the headshot.

    ESPN omits ``athlete.id`` from the injuries payload on every record, so the
    id is *recovered* rather than read — which makes it fragile in one specific
    way: if the link shape changes, every id silently becomes null and the rows
    stay joinable-looking. The headshot URL carries the same id and is the
    fallback for that day.
    """
    recovered, source = None, None
    for link in _list(athlete.get("links")):
        match = _ATHLETE_ID_RE.search(str(_mapping(link).get("href") or ""))
        if match:
            recovered, source = int(match.group(1)), "player link"
            break
    if recovered is None:
        headshot = _HEADSHOT_ID_RE.search(str(_mapping(athlete.get("headshot")).get("href") or ""))
        if headshot:
            recovered, source = int(headshot.group(1)), "headshot"
    # R981-10 / R981-12: a bad athlete.id the link or headshot still recovers is not "read as null"; the warning
    # names the source that gave the id
    outcome = "read as null" if recovered is None else f"the {source} gives {recovered}"
    direct = _as_id(athlete.get("id"), "athlete.id", outcome)
    return direct if direct is not None else recovered


def _text(container: Any, key: str) -> Optional[str]:
    """A string field from a possibly-absent nested dict."""
    if not isinstance(container, Mapping):
        return None
    value = container.get(key)
    return None if value is None else str(value)


def parse_injuries_snapshot(
    payload: Optional[Mapping[str, Any]],
    *,
    league: str,
    as_of_date: Optional[date] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten one league-level ``injuries`` payload to one row per athlete injury.

    The raw payload is one row per TEAM with a nested per-athlete ``injuries``
    list; this explodes it to the athlete grain and stamps every row with
    ``as_of_date`` so appended snapshots stay distinguishable.

    Args:
        payload: Raw JSON dict from ``espn_{league}_injuries(return_parsed=False)``.
            ``None`` or a malformed payload yields a zero-row frame.
        league: League slug written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`INJURY_SNAPSHOT_SCHEMA`'s columns — zero rows when the
        payload reports no injuries, never a raise.

    Example:
        Parse a captured payload::

            df = parse_injuries_snapshot(payload, league="nfl")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    teams = _list(_mapping(payload).get("injuries"))
    rows: List[Dict[str, Any]] = []
    for team in teams:
        if not isinstance(team, Mapping):
            continue
        team_id = _as_id(team.get("id"), "team.id")
        team_name = _text(team, "displayName")
        for record in _list(team.get("injuries")):
            if not isinstance(record, Mapping):
                continue
            athlete = _mapping(record.get("athlete"))
            position = _mapping(athlete.get("position"))
            type_ = _mapping(record.get("type"))
            details = _mapping(record.get("details"))
            fantasy = _mapping(details.get("fantasyStatus"))
            source = _mapping(record.get("source"))
            rows.append(
                {
                    "as_of_date": stamp,
                    "league": league,
                    "team_id": team_id,
                    "team_display_name": team_name,
                    "injury_id": _as_id(record.get("id"), "injury.id"),
                    "athlete_id": _athlete_id(athlete),
                    "athlete_display_name": _text(athlete, "displayName"),
                    "athlete_short_name": _text(athlete, "shortName"),
                    "athlete_position": _text(position, "abbreviation"),
                    "athlete_position_name": _text(position, "displayName"),
                    "status": _text(record, "status"),
                    "injury_date": _text(record, "date"),
                    "type_id": _as_id(type_.get("id"), "injury.type.id"),
                    "type_name": _text(type_, "name"),
                    "type_abbreviation": _text(type_, "abbreviation"),
                    "type_description": _text(type_, "description"),
                    "detail_type": _text(details, "type"),
                    "detail_location": _text(details, "location"),
                    "detail_detail": _text(details, "detail"),
                    "detail_side": _text(details, "side"),
                    "detail_return_date": _text(details, "returnDate"),
                    "detail_fantasy_status": _text(fantasy, "description"),
                    "short_comment": _text(record, "shortComment"),
                    "long_comment": _text(record, "longComment"),
                    "source_id": _as_id(source.get("id"), "injury.source.id"),
                    "source_description": _text(source, "description"),
                }
            )
    df = pl.DataFrame(rows, schema=INJURY_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def _gather(
    keys: Sequence[Any], fetch_one: Callable[[Any], pl.DataFrame], *, request_delay: float, label: str
) -> list[pl.DataFrame]:
    """Fetch every key in order, ``request_delay`` apart, keeping the others when one fails.

    A current-state snapshot cannot be re-taken, so one failed league or team must not
    discard the frames already fetched: the failures are named in one warning and the rest
    are kept. Only when every key failed is the last error raised -- an all-failed day is an
    outage, and returning zero rows for it would read as "nothing to report".
    """
    frames: list[pl.DataFrame] = []
    failed: list[str] = []
    last: Exception | None = None
    for index, key in enumerate(keys):
        if index and request_delay > 0:
            time.sleep(request_delay)
        try:
            frames.append(fetch_one(key))
        except (AssetFetchError, NoDataError) as exc:
            failed.append(str(key))
            last = exc
    if last is not None:
        if not frames:
            raise last
        warnings.warn(
            f"{label}: {len(failed)} of {len(keys)} fetches failed ({', '.join(failed)}); "
            f"the snapshot keeps the other {len(frames)}. Last error: {last}",
            stacklevel=3,
        )
    return frames


def espn_injuries_snapshot(
    leagues: Union[str, Sequence[str]] = ESPN_INJURY_LEAGUES,
    *,
    as_of_date: Optional[date] = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch today's injury report for one or more leagues, stamped with the date.

    One request per league, issued **sequentially** with ``request_delay`` seconds
    between them: ESPN answers aggressive polling with 403, and this endpoint is
    cheap enough (one call per league per day) that there is nothing to gain from
    concurrency.

    A league whose payload reports nothing contributes zero rows rather than a
    null-filled placeholder row, so an empty observation can never be counted or
    persisted as data.

    Args:
        leagues: One league slug or a sequence of them; defaults to
            :data:`ESPN_INJURY_LEAGUES`.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between league requests.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`INJURY_SNAPSHOT_SCHEMA`'s columns, long over league.

    Raises:
        ValueError: If a league slug has no ``espn_{league}_injuries`` wrapper.

    Example:
        Today's NFL report::

            df = espn_injuries_snapshot("nfl")

        Every league that reports injuries::

            df = espn_injuries_snapshot(["nfl", "nba", "nhl", "mlb", "wnba", "cfb"])
    """
    slugs = [leagues] if isinstance(leagues, str) else list(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()

    def _one(slug: str) -> pl.DataFrame:
        try:
            from sportsdataverse import _MOVED  # a moved league (nbl -> basketball.nbl) imports from its home

            module = importlib.import_module(f"sportsdataverse.{_MOVED.get(slug, slug)}")
            fetch = getattr(module, f"espn_{slug}_injuries")
        except (ImportError, AttributeError) as exc:
            raise ValueError(
                f"no espn_{slug}_injuries wrapper -- known leagues: {', '.join(ESPN_INJURY_LEAGUES)}"
            ) from exc
        return parse_injuries_snapshot(fetch(return_parsed=False), league=slug, as_of_date=stamp)

    frames = _gather(slugs, _one, request_delay=request_delay, label="espn_injuries_snapshot")
    df = pl.concat(frames, how="vertical") if frames else pl.DataFrame(schema=INJURY_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


#: Leagues whose ESPN ``teams/{team_id}/depthcharts`` payload carries a
#: ``depthchart`` block. Measured live on 2026-09-02: ``nfl`` 3 groups / ~68
#: athletes per team, ``mlb`` 1 group / ~76, ``nba`` 1 / ~39. ``nhl`` answered
#: without the key then (preseason) and with 3 groups (Default, Power Play,
#: Penalty Kill) / ~43 athletes on teams 1, 4, 10 and 25 on 2026-12-15. ``wnba``
#: and ``college-football`` answer 200 with the key absent entirely (re-checked
#: 2026-12-15) -- ESPN publishes no depth chart for them, so polling those leagues
#: is wasted requests, not an empty dataset. Re-probe before adding one.
ESPN_DEPTHCHART_LEAGUES: tuple[str, ...] = ("nfl", "nba", "mlb", "nhl")

#: One row per athlete SLOT. A depth chart is a group (NFL ships three -- an
#: offensive package, a defensive front and special teams) of positions, each an
#: ordered list of athletes, and that order IS the depth. ``depth_rank`` makes it
#: explicit rather than leaving it to the row order of a parquet file.
#:
#: ``position_slot`` is ESPN's own key for the slot and is what makes the grain
#: unique: NFL's "3WR 1TE" group has THREE slots -- ``wr1``/``wr2``/``wr3`` --
#: that all carry position id ``1`` and abbreviation ``WR``, so a row keyed only
#: on the position cannot say which receiver spot it describes.
#:
#: Ids are ``Int64`` for the same reason as the injuries schema (task 5.2): ESPN's own
#: wire form, read as an integer and never through ``float``.
DEPTHCHART_SNAPSHOT_SCHEMA: Dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "season": pl.Int64,
    "season_type": pl.Int64,
    "team_id": pl.Int64,
    "team_display_name": pl.Utf8,
    "team_abbreviation": pl.Utf8,
    "group_id": pl.Int64,
    "group_name": pl.Utf8,
    "position_slot": pl.Utf8,
    "position_id": pl.Int64,
    "position_abbreviation": pl.Utf8,
    "position_name": pl.Utf8,
    "depth_rank": pl.Int64,
    "athlete_id": pl.Int64,
    "athlete_display_name": pl.Utf8,
    "athlete_short_name": pl.Utf8,
    "espn_timestamp": pl.Utf8,
}


def _as_int(value: Any) -> Optional[int]:
    """Coerce to ``int``, or ``None`` -- never a partially-parsed number, nor one past ``Int64``."""
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    return number if -_INT64_MAX - 1 <= number <= _INT64_MAX else None


def parse_depthchart_snapshot(
    payload: Optional[Mapping[str, Any]],
    *,
    league: str,
    as_of_date: Optional[date] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten one team's ``depthcharts`` payload to one row per athlete slot.

    Args:
        payload: Raw JSON dict from
            ``espn_{league}_team_depthcharts(team_id=..., return_parsed=False)``.
            ``None``, a malformed payload, or a league that publishes no depth
            chart yields a zero-row frame.
        league: League slug written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`DEPTHCHART_SNAPSHOT_SCHEMA`'s columns -- zero rows
        when the team publishes no depth chart, never a raise.

    Example:
        Parse a captured payload::

            from sportsdataverse.espn_snapshots import parse_depthchart_snapshot
            df = parse_depthchart_snapshot(payload, league="nfl")

        Starters only::

            df.filter(pl.col("depth_rank") == 1)

    See Also:
        * `nflreadpy`_ -- the NFL sister package
        * `hoopR`_ -- the R men's-basketball sister package

    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    root = _mapping(payload)
    season = _mapping(root.get("season"))
    team = _mapping(root.get("team"))
    timestamp = root.get("timestamp")
    rows: List[Dict[str, Any]] = []
    for group in _list(root.get("depthchart")):
        group_map = _mapping(group)
        for slot_key, slot in _mapping(group_map.get("positions")).items():
            slot_map = _mapping(slot)
            position = _mapping(slot_map.get("position"))
            for rank, athlete in enumerate(_list(slot_map.get("athletes")), start=1):
                if not isinstance(athlete, Mapping):
                    # A malformed entry is not a depth slot. `_mapping` would turn it
                    # into an all-null row that still counts as one -- the same rule
                    # the injuries parser applies to its records. `rank` keeps
                    # enumerating the ORIGINAL positions, so skipping an entry leaves
                    # a gap rather than silently promoting everyone behind it.
                    continue
                athlete_map = athlete
                rows.append(
                    {
                        "as_of_date": stamp,
                        "league": league,
                        "season": _as_int(season.get("year")),
                        "season_type": _as_int(season.get("type")),
                        "team_id": _as_id(team.get("id"), "team.id"),
                        "team_display_name": _text(team, "displayName"),
                        "team_abbreviation": _text(team, "abbreviation"),
                        "group_id": _as_id(group_map.get("id"), "depthchart.id"),
                        "group_name": _text(group_map, "name"),
                        "position_slot": str(slot_key),
                        "position_id": _as_id(position.get("id"), "position.id"),
                        "position_abbreviation": _text(position, "abbreviation"),
                        "position_name": _text(position, "displayName"),
                        "depth_rank": rank,
                        "athlete_id": _athlete_id(athlete_map),
                        "athlete_display_name": _text(athlete_map, "displayName"),
                        "athlete_short_name": _text(athlete_map, "shortName"),
                        "espn_timestamp": None if timestamp is None else str(timestamp),
                    }
                )
    df = pl.DataFrame(rows, schema=DEPTHCHART_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def espn_depthcharts_snapshot(
    league: str,
    *,
    team_ids: Optional[Sequence[Union[str, int]]] = None,
    as_of_date: Optional[date] = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch today's depth chart for every team in a league, stamped with the date.

    Unlike ``injuries``, this endpoint is **per team**, so a league costs one
    request per team -- NFL 32, NBA 30, MLB 30, NHL 32. Requests are issued
    **sequentially** with ``request_delay`` seconds between them because ESPN
    answers aggressive polling with 403.

    A team that publishes no depth chart contributes zero rows rather than a
    null-filled placeholder, so an empty observation can never be counted or
    persisted as data.

    Args:
        league: League slug; see :data:`ESPN_DEPTHCHART_LEAGUES`.
        team_ids: Teams to fetch. Defaults to every team from
            ``espn_{league}_teams()`` (one extra request).
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between team requests.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`DEPTHCHART_SNAPSHOT_SCHEMA`'s columns, long over team.

    Raises:
        ValueError: If the league has no ``espn_{league}_team_depthcharts`` wrapper,
            or if ``team_ids`` was not supplied and ``espn_{league}_teams()`` returned
            no teams -- an empty directory is an upstream outage, and reporting it as
            zero rows would be indistinguishable from a league ESPN publishes no depth
            chart for. Passing ``team_ids=[]`` explicitly is a no-op, not an error.

    Example:
        Today's NFL depth charts::

            from sportsdataverse.espn_snapshots import espn_depthcharts_snapshot
            df = espn_depthcharts_snapshot("nfl")

        Two teams only::

            df = espn_depthcharts_snapshot("nba", team_ids=[1, 2])

    See Also:
        * `nflreadpy`_ -- the NFL sister package
        * `hoopR`_ -- the R men's-basketball sister package

    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    try:
        from sportsdataverse import _MOVED  # a moved league imports from its home, not the warning alias

        module = importlib.import_module(f"sportsdataverse.{_MOVED.get(league, league)}")
        fetch = getattr(module, f"espn_{league}_team_depthcharts")
        # resolved in the same guard: a league missing its teams wrapper must
        # fail with the same clear error, not an AttributeError three lines later
        list_teams = None if team_ids is not None else getattr(module, f"espn_{league}_teams")
    except (ImportError, AttributeError) as exc:
        raise ValueError(
            f"no espn_{league}_team_depthcharts wrapper -- leagues with depth charts: "
            f"{', '.join(ESPN_DEPTHCHART_LEAGUES)}"
        ) from exc
    if list_teams is not None:
        team_ids = list_teams()["team_id"].to_list()
        if not team_ids:
            # An empty directory is an ESPN outage, not an observation. Left alone
            # it yields zero rows -- indistinguishable from the leagues ESPN
            # publishes no depth chart for, which is the one distinction this
            # dataset is built on. Callers passing team_ids=[] still get a no-op.
            raise ValueError(
                f"espn_{league}_teams() returned no teams -- refusing to report an empty"
                " snapshot that would read as 'this league has no depth charts'"
            )
    frames = _gather(
        list(team_ids or []),
        lambda team_id: parse_depthchart_snapshot(
            fetch(team_id=str(team_id), return_parsed=False), league=league, as_of_date=stamp
        ),
        request_delay=request_delay,
        label=f"espn_depthcharts_snapshot({league})",
    )
    df = pl.concat(frames, how="vertical") if frames else pl.DataFrame(schema=DEPTHCHART_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


#: One row per probable starter a scoreboard event lists: NHL's ``probableStartingGoalie``,
#: MLB's ``probableStartingPitcher``. ``role`` is ESPN's own key, kept as-is so one frame serves
#: both. ``status`` is ESPN's ``Expected`` / ``Confirmed`` and is itself a pregame state: a goalie
#: moves from Expected to Confirmed in the hours before puck drop. ``event_state`` is ``pre``,
#: ``in`` or ``post`` at fetch time. The frame carries no capture stamp; the caller that stores
#: it records when it was fetched.
PROBABLES_SNAPSHOT_SCHEMA: dict[str, Any] = {
    "league": pl.Utf8,
    "event_id": pl.Int64,
    "event_date": pl.Utf8,
    "event_state": pl.Utf8,
    "team_id": pl.Int64,
    "team_abbreviation": pl.Utf8,
    "home_away": pl.Utf8,
    "role": pl.Utf8,
    "athlete_id": pl.Int64,
    "athlete_display_name": pl.Utf8,
    "status": pl.Utf8,
}


def parse_probables_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten a scoreboard payload's ``probables`` to one row per listed starter.

    :func:`sportsdataverse._common_espn_parsers.parse_scoreboard` returns one row per event
    and drops ``competitions[].competitors[].probables[]``; this reads it. ESPN fills it
    days before the game (on 2026-11-25 every NHL game through 2026-11-28 listed both
    goalies) and keeps it after the final, so a stored capture is pregame only when it was
    fetched before the event started, that is ``event_state == "pre"`` at fetch time.

    Args:
        payload: Raw JSON dict from ``espn_{league}_scoreboard(dates=..., return_parsed=False)``.
            ``None`` or a malformed payload yields a zero-row frame.
        league: League slug written into the ``league`` column.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`PROBABLES_SNAPSHOT_SCHEMA`'s columns; zero rows when no event
        lists a probable, never a raise.

    Example:
        Tonight's probable goalies::

            import polars as pl
            from sportsdataverse.nhl import espn_nhl_scoreboard
            from sportsdataverse.espn_snapshots import parse_probables_snapshot

            raw = espn_nhl_scoreboard(dates=20261125, return_parsed=False)
            df = parse_probables_snapshot(raw, league="nhl")

        Confirmed starters for games not yet started::

            df.filter((pl.col("event_state") == "pre") & (pl.col("status") == "Confirmed"))

    See Also:
        * `fastRhockey`_ -- the R hockey sister package
        * `baseballr`_ -- the R baseball sister package

    .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    rows: list[dict[str, Any]] = []
    for event in _list(_mapping(payload).get("events")):
        if not isinstance(event, Mapping):
            continue
        event_id = _as_id(event.get("id"), "event.id")
        state = _text(_mapping(_mapping(event.get("status")).get("type")), "state")
        for comp in _list(event.get("competitions"))[:1]:
            for side in _list(_mapping(comp).get("competitors")):
                side_map = _mapping(side)
                team = _mapping(side_map.get("team"))
                for probable in _list(side_map.get("probables")):
                    if not isinstance(probable, Mapping):
                        continue
                    athlete = _mapping(probable.get("athlete"))
                    rows.append(
                        {
                            "league": league,
                            "event_id": event_id,
                            "event_date": _text(event, "date"),
                            "event_state": state,
                            "team_id": _as_id(team.get("id"), "team.id"),
                            "team_abbreviation": _text(team, "abbreviation"),
                            "home_away": _text(side_map, "homeAway"),
                            "role": _text(probable, "name"),
                            "athlete_id": _athlete_id(athlete),
                            "athlete_display_name": _text(athlete, "displayName"),
                            "status": _text(_mapping(probable.get("status")), "name"),
                        }
                    )
    df = pl.DataFrame(rows, schema=PROBABLES_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def pregame_state_as_of(snapshots: Any, t: datetime | pl.Expr) -> Any:
    """Keep the snapshot rows that were known at decision time ``t``.

    A snapshot table stores each observed state as an interval: ``valid_from`` is the first
    capture that showed it, ``valid_to`` the first capture that no longer did (null while it
    is still current). A state is known at ``t`` iff ``valid_from <= t < valid_to``, with a
    null ``valid_to`` read as open-ended. A row whose ``valid_from`` is after ``t`` is never
    returned, so a model that reads only this function's output cannot see a starter or an
    injury published after its decision time. The intervals already carry their end, so this
    is a filter, not an as-of join.

    Args:
        snapshots: A polars ``DataFrame`` or ``LazyFrame`` with timezone-aware ``valid_from``
            and ``valid_to`` datetime columns (any zone; compared as UTC instants), such as the
            ``nhl_pregame_snapshots`` release.
        t: The decision time. A timezone-aware ``datetime`` applies one time to every row; a
            ``pl.Expr`` gives each row its own, for example puck drop minus three hours after a
            join to the schedule. The expression must also be timezone-aware.

    Returns:
        The rows of ``snapshots`` valid at ``t``, with the input's columns and frame type.

    Raises:
        ValueError: If ``valid_from`` or ``valid_to`` is missing, or ``t`` is a naive
            ``datetime`` (a naive time compared with a UTC column is a silent offset bug). A
            naive ``valid_from`` / ``valid_to`` column or ``pl.Expr`` raises polars' own error.

    Example:
        The state three hours before a fixed time::

            from datetime import datetime, timedelta, timezone
            import polars as pl
            from sportsdataverse.espn_snapshots import pregame_state_as_of
            from sportsdataverse.nhl import load_nhl_pregame_snapshots

            snapshots = load_nhl_pregame_snapshots(seasons=2027)
            t = datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc) - timedelta(hours=3)
            known = pregame_state_as_of(snapshots, t)

        Each game's own lead, puck drop minus three hours::

            known = pregame_state_as_of(snapshots, pl.col("start_time_utc") - pl.duration(hours=3))

    See Also:
        * `fastRhockey`_ -- the R hockey sister package

    .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """
    names = snapshots.collect_schema().names() if isinstance(snapshots, pl.LazyFrame) else snapshots.columns
    missing = [c for c in ("valid_from", "valid_to") if c not in names]
    if missing:
        raise ValueError(f"pregame_state_as_of: snapshots lack {', '.join(missing)}")
    if isinstance(t, datetime):
        if t.tzinfo is None:
            raise ValueError("pregame_state_as_of: t must be timezone-aware (the intervals are UTC)")
        t = pl.lit(t.astimezone(timezone.utc))
    else:
        t = t.dt.convert_time_zone("UTC")
    start = pl.col("valid_from").dt.convert_time_zone("UTC")
    end = pl.col("valid_to").dt.convert_time_zone("UTC")
    return snapshots.filter((start <= t) & (end.is_null() | (t < end)))


# ---------------------------------------------------------------------------
# Transactions, coaches, futures and event odds (ESPN); injuries, odds and
# transactions (Yahoo). All current-state, all appended one as_of_date a day.
# ---------------------------------------------------------------------------

#: ESPN's ``{sport}/{league}`` path pair for each league slug this module snapshots.
_ESPN_PATHS: Dict[str, tuple[str, str]] = {
    "nfl": ("football", "nfl"),
    "nba": ("basketball", "nba"),
    "wnba": ("basketball", "wnba"),
    "nhl": ("hockey", "nhl"),
    "mlb": ("baseball", "mlb"),
    "cfb": ("football", "college-football"),
    "mbb": ("basketball", "mens-college-basketball"),
    "wbb": ("basketball", "womens-college-basketball"),
}
_SITE = "https://site.api.espn.com/apis/site/v2/sports"
#: Rows asked for per page of the site ``transactions`` feed (``limit``).
_TRANSACTION_PAGE = 500
_CORE = "https://sports.core.api.espn.com/v2/sports"

#: Leagues whose site ``transactions?limit=500`` feed carries rows. Measured live on
#: 2026-12-15: ``nfl`` 2,565 rows (page 1 of 500 spans 2026-11-04..12-14, 40 days), ``nhl``
#: 1,673 (page 1: 65 days), ``mlb`` 3,527 (page 1: 97 days), ``nba`` 456 and ``wnba`` 126 (one
#: page each). ``cfb``, ``mbb`` and ``wbb`` answer 200 with ``count: 0`` -- ESPN keeps no
#: college transactions -- so they are left out. Page 1 usually spans weeks; on a day busy
#: enough to fill it :func:`espn_transactions_snapshot` reads further pages (``page=2`` verified
#: 2026-12-15) until it reaches the day before ``as_of_date``.
#: :data:`TRANSACTION_SNAPSHOT_SCHEMA`'s ``transaction_key`` dedupes the overlap between days.
ESPN_TRANSACTION_LEAGUES: tuple[str, ...] = ("nfl", "nba", "wnba", "nhl", "mlb")

#: Leagues whose Core v2 ``seasons/{season}/coaches`` list answers. Measured live on
#: 2026-12-15: ``nfl`` 32, ``nba`` 30, ``wnba`` 13, ``nhl`` 32, ``mlb`` 30, ``cfb`` 269, ``mbb``
#: 381, ``wbb`` 378. Each item is a ``$ref`` that costs one more request, so the college leagues
#: cost 270-382 requests a snapshot; the caller decides whether that is worth it daily.
ESPN_COACH_LEAGUES: tuple[str, ...] = ("nfl", "nba", "wnba", "nhl", "mlb", "cfb", "mbb", "wbb")

#: Leagues whose Core v2 ``seasons/{season}/futures`` lists markets. Measured live on
#: 2026-12-15: ``nfl`` 21 markets / 245 prices, ``nba`` 16 / 348, ``mbb`` 13 / 404, ``nhl`` 1 /
#: 85, ``mlb`` 3 / 60, ``cfb`` 3 / 36, ``wnba`` 1 / 15. ``wbb`` answered 200 with no items; it is
#: kept because an empty market list is an observation (zero rows), not an error.
ESPN_FUTURES_LEAGUES: tuple[str, ...] = ("nfl", "nba", "wnba", "nhl", "mlb", "cfb", "mbb", "wbb")

#: Leagues whose site scoreboard carries ``competitions[0].odds``. Measured live on 2026-12-15
#: (single ``dates=YYYYMMDD``): ``nba`` 2 of 2 events, ``nhl`` 11 of 11, ``cfb`` 2 of 2, ``nfl``
#: 1 of 1 on 2026-12-17, and ``mbb`` 35 of 45 with ``groups=50`` (5 of 5 without it: ESPN's
#: default college scoreboard is a featured subset, hence :data:`_SCOREBOARD_PARAMS`), every
#: one priced by DraftKings. ``wnba``, ``mlb`` and ``wbb`` had no priced event that day and
#: are kept on the same endpoint shape. The ``dates=YYYYMMDD-YYYYMMDD`` range form answered
#: HTTP 400 ("Failed to get events endpoint") for all eight leagues on both ``site.api`` and
#: ``site.web.api`` that day, so :func:`espn_event_odds_snapshot` asks one date at a time.
ESPN_EVENT_ODDS_LEAGUES: tuple[str, ...] = ("nfl", "nba", "wnba", "nhl", "mlb", "cfb", "mbb", "wbb")

#: Extra scoreboard parameters so a college date lists every Division I game, not ESPN's featured
#: subset; the same ``groups`` the package's own ``cfb`` / ``mbb`` schedule functions send.
_SCOREBOARD_PARAMS: Dict[str, Dict[str, Any]] = {
    "cfb": {"groups": 80, "limit": 1000},
    "mbb": {"groups": 50, "limit": 1000},
    "wbb": {"groups": 50, "limit": 1000},
}

#: Yahoo's league key for each league slug (``nfl.t.22``, ``ncaab.g.<id>``).
_YAHOO_LEAGUES: Dict[str, str] = {
    "nfl": "nfl",
    "nba": "nba",
    "wnba": "wnba",
    "nhl": "nhl",
    "mlb": "mlb",
    "cfb": "ncaaf",
    "mbb": "ncaab",
    "wbb": "ncaaw",
}

#: Leagues where a Yahoo team number IS the ESPN team id, so ``espn_*team_id`` is filled from
#: ``yahoo_*team_id``. NFL: 32 of 32 clubs (``nfl/yahoo_pbp/to_espn_summary._espn_team_number``);
#: NBA: the 30 franchises (``nba/nba_crosswalk._yahoo_team_id``). Nowhere else -- in college
#: football Kentucky is Yahoo 69 and ESPN 96 -- so other leagues keep the ESPN column null. The
#: values are the ESPN ids the identity covers (NFL 1-30, 33 BAL, 34 HOU; NBA 1-30); any other
#: number is left null rather than guessed.
_YAHOO_ESPN_TEAM_IDENTITY: Dict[str, frozenset[int]] = {
    "nfl": frozenset({*range(1, 31), 33, 34}),
    "nba": frozenset(range(1, 31)),
}

_UTC = pl.Datetime("us", "UTC")

#: One row per feed entry. ESPN files ONE entry per team per day and bundles that day's moves
#: in its ``description`` (on 2026-12-15 no (date, team) pair repeated in 2,082 rows across the
#: five leagues, and 280 of 500 NFL descriptions list several moves). ``transaction_key`` is
#: therefore a sha1 of ``transaction_date|team_id`` as ESPN wrote them, not of the description:
#: when ESPN adds a move to a day's entry the key stays, and the row with the latest
#: ``as_of_date`` carries the complete description. ``season`` is the season the feed is filed
#: under (the NBA feed says 2027 for rows back to 2026-01-02), not each row's own season.
TRANSACTION_SNAPSHOT_SCHEMA: Dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "season": pl.Int64,
    "transaction_date": _UTC,
    "team_id": pl.Int64,
    "team_abbreviation": pl.Utf8,
    "team_display_name": pl.Utf8,
    "description": pl.Utf8,
    "transaction_key": pl.Utf8,
}

#: One row per head coach a league lists for a season. ``team_id`` is parsed from the coach's
#: ``team.$ref``; ``experience`` is null where ESPN omits it (the MBB coach object captured on 2026-12-15).
COACH_SNAPSHOT_SCHEMA: Dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "season": pl.Int64,
    "coach_id": pl.Int64,
    "first_name": pl.Utf8,
    "last_name": pl.Utf8,
    "team_id": pl.Int64,
    "experience": pl.Int64,
}

#: One row per priced outcome in a futures market. Exactly one of ``athlete_id`` / ``team_id`` is
#: set, from the book's ``$ref``. ``value`` is ESPN's raw price; ``odds_american`` is it read as an
#: integer and null when it is not one.
FUTURES_SNAPSHOT_SCHEMA: Dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "season": pl.Int64,
    "future_id": pl.Int64,
    "future_name": pl.Utf8,
    "provider_id": pl.Int64,
    "provider_name": pl.Utf8,
    "athlete_id": pl.Int64,
    "team_id": pl.Int64,
    "value": pl.Utf8,
    "odds_american": pl.Int64,
}

#: One row per (event, provider) price. ``spread`` and ``over_under`` are ESPN's headline numbers;
#: the ``*_open`` / ``*_close`` columns read the moneyline, the home point-spread line and the total
#: line (and their prices) where ESPN publishes them. ``home_spread_*`` is the home side's line
#: (``+4.5`` -> ``4.5``); ``total_*`` is the over line (``o224.5`` -> ``224.5``). ESPN's ``close``
#: is the line at capture time, not a closing line (NFL 401873124 on 2026-12-15, state ``pre``:
#: home spread open -2.5, ``close`` +10.5), and a final event carries no odds at all (15 of 15
#: NFL and 4 of 4 MBB finals that day), so the closing line is whatever the last capture before
#: the start saw.
EVENT_ODDS_SNAPSHOT_SCHEMA: Dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "event_id": pl.Int64,
    "event_date": _UTC,
    "status_state": pl.Utf8,
    "provider_id": pl.Int64,
    "provider_name": pl.Utf8,
    "details": pl.Utf8,
    "spread": pl.Float64,
    "over_under": pl.Float64,
    "home_team_id": pl.Int64,
    "away_team_id": pl.Int64,
    "home_favorite": pl.Boolean,
    "away_favorite": pl.Boolean,
    "home_moneyline_open": pl.Int64,
    "home_moneyline_close": pl.Int64,
    "away_moneyline_open": pl.Int64,
    "away_moneyline_close": pl.Int64,
    "home_spread_open": pl.Float64,
    "home_spread_close": pl.Float64,
    "home_spread_odds_open": pl.Int64,
    "home_spread_odds_close": pl.Int64,
    "away_spread_odds_open": pl.Int64,
    "away_spread_odds_close": pl.Int64,
    "total_open": pl.Float64,
    "total_close": pl.Float64,
    "over_odds_open": pl.Int64,
    "over_odds_close": pl.Int64,
    "under_odds_open": pl.Int64,
    "under_odds_close": pl.Int64,
}

#: One row per injured player on Yahoo's league injury report. ``yahoo_*`` ids are Yahoo's own
#: strings (``nfl.t.22``, ``nfl.p.33175``); ``espn_team_id`` is set only where the ids are a
#: documented identity (NFL, NBA).
YAHOO_INJURY_SNAPSHOT_SCHEMA: Dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "yahoo_team_id": pl.Utf8,
    "espn_team_id": pl.Int64,
    "team_abbreviation": pl.Utf8,
    "team_display_name": pl.Utf8,
    "yahoo_player_id": pl.Utf8,
    "player_display_name": pl.Utf8,
    "player_position": pl.Utf8,
    "injury_type_id": pl.Utf8,
    "injury_type_name": pl.Utf8,
    "injury_description": pl.Utf8,
    "injury_start_date": pl.Date,
}

#: One row per (game, bet, option) on Yahoo's playbook odds: a two-way market is two rows. Yahoo
#: prices one consensus line (``provider`` ``ACTION_NETWORK`` on 2026-12-15) per bet type
#: (``MONEY_LINE`` / ``SPREAD`` / ``OVER_UNDER``) and phase: a game that has started keeps its
#: ``PREGAME`` bet and adds a ``LIVE`` one (``bet_event_state``; every final NFL game on
#: 2026-12-15 carried both, 6 bets a game). ``option_value`` is the points or total line (null
#: for a moneyline), ``option_key`` names it (``points`` / ``over`` / ``under``).
YAHOO_ODDS_SNAPSHOT_SCHEMA: Dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "yahoo_game_id": pl.Utf8,
    "game_status": pl.Utf8,
    "start_time": _UTC,
    "season": pl.Int64,
    "yahoo_home_team_id": pl.Utf8,
    "yahoo_away_team_id": pl.Utf8,
    "espn_home_team_id": pl.Int64,
    "espn_away_team_id": pl.Int64,
    "bet_id": pl.Int64,
    "bet_type": pl.Utf8,
    "bet_status": pl.Utf8,
    "bet_event_state": pl.Utf8,
    "provider": pl.Utf8,
    "option_id": pl.Int64,
    "option_name": pl.Utf8,
    "yahoo_option_team_id": pl.Utf8,
    "espn_option_team_id": pl.Int64,
    "option_key": pl.Utf8,
    "option_value": pl.Float64,
    "odds_american": pl.Int64,
    "odds_decimal": pl.Float64,
    "wager_percentage": pl.Float64,
}

#: One row per transaction on one Yahoo team's page. Yahoo serves transactions per team only
#: (NFL: 32 requests, ~186 KB each, the whole season -- 290 rows for ARI on 2026-12-15).
#: ``transaction_key`` is a sha1 of ``transaction_date|yahoo_team_id|yahoo_player_id|type_id|comment``.
YAHOO_TRANSACTION_SNAPSHOT_SCHEMA: Dict[str, Any] = {
    "as_of_date": pl.Date,
    "league": pl.Utf8,
    "transaction_date": pl.Date,
    "yahoo_team_id": pl.Utf8,
    "espn_team_id": pl.Int64,
    "yahoo_team_from_id": pl.Utf8,
    "yahoo_team_to_id": pl.Utf8,
    "type_id": pl.Utf8,
    "type_short_name": pl.Utf8,
    "type_name": pl.Utf8,
    "comment": pl.Utf8,
    "yahoo_player_id": pl.Utf8,
    "player_display_name": pl.Utf8,
    "player_position": pl.Utf8,
    "transaction_key": pl.Utf8,
}

_AMERICAN = re.compile(r"[+-]?\d+")
_LINE = re.compile(r"[ouOU]?([+-]?\d+(?:\.\d+)?)")
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
_ASCII_NUMBER = re.compile(r"[1-9][0-9]{0,5}")


def _ref_id(value: Any, kind: str) -> Optional[int]:
    """The id after ``/{kind}/`` in a Core v2 ``$ref`` (a ``{"$ref": url}`` object or the url itself)."""
    url = value.get("$ref") if isinstance(value, Mapping) else value
    match = re.search(rf"/{kind}/(\d+)(?:[/?]|$)", url) if isinstance(url, str) else None
    number = int(match.group(1)) if match else None
    return number if number is not None and number <= _INT64_MAX else None


def _american(value: Any) -> Optional[int]:
    """An American price (``"+450"``, ``"-400"``, ``-115``, ``"EVEN"``) as an int, else ``None``.

    Never raises: a price is data to keep, not a reason to drop the row. ``EVEN`` / ``EV`` is
    ``+100``. A value inside (-100, 100), or past +/-1,000,000 (no book quotes it, and it could
    overflow the ``Int64`` column), is not an American price and reads as ``None``.
    """
    text = value.strip() if isinstance(value, str) else None
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        number = value
    elif text is not None and text.upper() in ("EVEN", "EV"):
        return 100
    elif text is not None and _AMERICAN.fullmatch(text):
        number = int(text)
    else:
        return None
    return number if 100 <= abs(number) <= 1_000_000 else None


def _line(value: Any) -> Optional[float]:
    """A spread or total line (``"+4.5"``, ``"o224.5"``, ``4.5``, ``"PK"``) as a float, else ``None``."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = value
    elif not isinstance(value, str):
        return None
    elif value.strip().upper() in ("PK", "PICK", "EVEN"):
        return 0.0
    else:
        match = _LINE.fullmatch(value.strip())
        if match is None:
            return None
        number = match.group(1)
    try:
        line = float(number)
    except OverflowError:
        return None
    return line if math.isfinite(line) else None


def _utc(value: Any) -> Optional[datetime]:
    """An ISO timestamp (``2026-12-14T08:00Z``, ``2026-12-15T19:00:00-06:00``) as an aware UTC datetime."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (ValueError, OverflowError):  # malformed, or a year-1 time shifted out of range
        return None


def _day(value: Any) -> Optional[date]:
    """The calendar date leading a Yahoo date string (``2026-12-07-08:00`` -> 2026-12-07)."""
    text = value.strip() if isinstance(value, str) else ""
    if not _ISO_DATE.match(text):
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:  # the shape of a date but not a real one: 2026-02-30
        return None


def _key(*parts: Any) -> str:
    """A stable dedupe key: sha1 of the parts as text, ``|``-joined (``None`` as empty)."""
    return hashlib.sha1("|".join("" if p is None else str(p) for p in parts).encode("utf-8")).hexdigest()


def _yahoo_espn_team_id(yahoo_team_id: Any, league: str) -> Optional[int]:
    """The ESPN team id for a Yahoo ``{league}.t.{n}`` id where the two are the same number."""
    covered = _YAHOO_ESPN_TEAM_IDENTITY.get(league)
    if covered is None or not isinstance(yahoo_team_id, str):
        return None
    prefix, _, number = yahoo_team_id.rpartition(".")
    if prefix != f"{_YAHOO_LEAGUES[league]}.t" or not _ASCII_NUMBER.fullmatch(number):
        return None
    return int(number) if int(number) in covered else None


def _espn_path(league: str, label: str, roster: Sequence[str]) -> tuple[str, str]:
    """``(sport, league)`` for an ESPN slug, or a ``ValueError`` naming the leagues ``label`` knows."""
    if league not in _ESPN_PATHS:
        raise ValueError(f"{label}: unknown league {league!r} -- known leagues: {', '.join(roster)}")
    return _ESPN_PATHS[league]


def _slugs(leagues: Union[str, Sequence[str]]) -> List[str]:
    """One key or a sequence of them as a list; a bare string is one key, never its characters."""
    return [leagues] if isinstance(leagues, str) else list(leagues)


def _frame(frames: Sequence[pl.DataFrame], schema: Mapping[str, Any], return_as_pandas: bool) -> Any:
    df = pl.concat(frames, how="vertical") if frames else pl.DataFrame(schema=dict(schema))
    return _pandas_ids(df) if return_as_pandas else df


def _core_delay(request_delay: Optional[float]) -> float:
    """Seconds between Core v2 requests: the argument, else ``SDV_PY_ESPN_CORE_DELAY``, else 0.5."""
    if request_delay is not None:
        return request_delay
    try:
        return float(os.environ.get("SDV_PY_ESPN_CORE_DELAY", "0.5"))
    except ValueError:
        return 0.5


def _warn_short_page(payload: Any, items: Sequence[Any], label: str) -> None:
    """Warn when a Core v2 list says it holds more items (``count``) than this page returned."""
    count = _as_int(_mapping(payload).get("count"))
    if count is not None and count > len(items):
        warnings.warn(
            f"{label}: ESPN lists {count} items but returned {len(items)}; the snapshot is incomplete",
            stacklevel=3,
        )


def _current_season(league: str) -> int:
    """The season ESPN's Core v2 league object calls current (one request).

    Raises:
        AssetFetchError: The league object carries no ``season.year`` -- the season is unknown,
            and guessing one would request the wrong season's data.
    """
    sport, slug = _ESPN_PATHS[league]
    year = _as_int(_mapping(_mapping(_get(f"{_CORE}/{sport}/leagues/{slug}")).get("season")).get("year"))
    if year is None:
        raise AssetFetchError(f"ESPN {league} league object has no season.year; pass season= explicitly")
    return year


def parse_transactions_snapshot(
    payload: Optional[Mapping[str, Any]],
    *,
    league: str,
    as_of_date: Optional[date] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten one league ``transactions`` payload to one row per transaction.

    Args:
        payload: Raw JSON dict from ``.../{sport}/{league}/transactions?limit=500``
            (``espn_nfl_transactions(return_parsed=False)``). ``None`` or a malformed
            payload yields a zero-row frame.
        league: League slug written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`TRANSACTION_SNAPSHOT_SCHEMA`'s columns; zero rows when the feed
        lists nothing, never a raise.

    Example:
        Parse a captured payload::

            from sportsdataverse.espn_snapshots import parse_transactions_snapshot
            df = parse_transactions_snapshot(payload, league="nfl")

        New since yesterday, given yesterday's keys::

            df.filter(pl.col("transaction_key").is_in(seen_keys).not_())
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    root = _mapping(payload)
    season = _as_int(_mapping(root.get("season")).get("year"))
    rows: List[Dict[str, Any]] = []
    for record in _list(root.get("transactions")):
        if not isinstance(record, Mapping):
            continue
        team = _mapping(record.get("team"))
        team_id = _as_id(team.get("id"), "transaction.team.id")
        when, description = _text(record, "date"), _text(record, "description")
        rows.append(
            {
                "as_of_date": stamp,
                "league": league,
                "season": season,
                "transaction_date": _utc(when),
                "team_id": team_id,
                "team_abbreviation": _text(team, "abbreviation"),
                "team_display_name": _text(team, "displayName"),
                "description": description,
                "transaction_key": _key(when, team_id),
            }
        )
    df = pl.DataFrame(rows, schema=TRANSACTION_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def espn_transactions_snapshot(
    leagues: Union[str, Sequence[str]] = ESPN_TRANSACTION_LEAGUES,
    *,
    as_of_date: Optional[date] = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch the league ``transactions`` feed (500 rows a page) for one or more leagues.

    Usually one request per league: page 1 spans weeks (NFL 40 days on 2026-12-15). While a
    page's oldest row is not yet older than the day before ``as_of_date`` and the feed's
    ``pageIndex`` is below its ``pageCount``, the next page is read too, so a daily snapshot
    misses no row. Requests (leagues and pages) are sequential, ``request_delay`` apart. A
    failed later page keeps the pages already read, with a warning. Pages that overlap are
    deduped on ``transaction_key`` and ``description``.

    Args:
        leagues: One league slug or a sequence; defaults to :data:`ESPN_TRANSACTION_LEAGUES`.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between requests (leagues and pages).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`TRANSACTION_SNAPSHOT_SCHEMA`'s columns, long over league.

    Warns:
        UserWarning: A later page failed, or a page that needed a successor had no
            ``pageIndex`` / ``pageCount``, or a ``pageIndex`` that did not advance.

    Raises:
        ValueError: If a league slug is not one ESPN snapshots know (before any request).
            The host answering HTTP 400 / 422 also raises ``ValueError``, and ends the snapshot.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Today's ledger rows for every league::

            from sportsdataverse.espn_snapshots import espn_transactions_snapshot
            df = espn_transactions_snapshot()

    See Also:
        * `nflreadpy`_ -- the NFL sister package
        * `hoopR`_ -- the R men's-basketball sister package

    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    slugs = _slugs(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()
    paths = {slug: _espn_path(slug, "espn_transactions_snapshot", ESPN_TRANSACTION_LEAGUES) for slug in slugs}

    def _one(slug: str) -> pl.DataFrame:
        sport, path = paths[slug]
        url = f"{_SITE}/{sport}/{path}/transactions"
        # page 1 is the request verified with no page argument; page=2.. verified 2026-12-15
        raw = _get(url, params={"limit": _TRANSACTION_PAGE})
        pages = [parse_transactions_snapshot(raw, league=slug, as_of_date=stamp)]
        while True:
            oldest = pages[-1]["transaction_date"].min()
            if oldest is None or oldest.date() < stamp - timedelta(days=1):
                break  # this page already reaches past yesterday (or is empty)
            index, count = (_as_int(_mapping(raw).get(k)) for k in ("pageIndex", "pageCount"))
            if index is None or count is None or index != len(pages):
                # no page count, or a page index that did not advance (ESPN ignoring ``page``
                # would otherwise loop forever): stop, and say the last day may be incomplete
                warnings.warn(
                    f"espn_transactions_snapshot({slug}): page {len(pages)} is still recent but its "
                    f"pageIndex/pageCount ({index}/{count}) cannot say whether page {len(pages) + 1} "
                    "exists; older rows of the last day may be missing",
                    stacklevel=2,
                )
                break
            if index >= count:
                break
            if request_delay > 0:
                time.sleep(request_delay)
            try:
                raw = _get(url, params={"limit": _TRANSACTION_PAGE, "page": index + 1})
            except (AssetFetchError, NoDataError) as exc:
                warnings.warn(
                    f"espn_transactions_snapshot({slug}): page {index + 1} of {count} failed; keeping "
                    f"the {len(pages)} read. Error: {exc}",
                    stacklevel=2,
                )
                break
            pages.append(parse_transactions_snapshot(raw, league=slug, as_of_date=stamp))
        return pl.concat(pages, how="vertical").unique(
            subset=["transaction_key", "description"], keep="first", maintain_order=True
        )

    frames = _gather(slugs, _one, request_delay=request_delay, label="espn_transactions_snapshot")
    return _frame(frames, TRANSACTION_SNAPSHOT_SCHEMA, return_as_pandas)


def parse_coaches_snapshot(
    coaches: Optional[Sequence[Mapping[str, Any]]],
    *,
    league: str,
    season: Optional[int] = None,
    as_of_date: Optional[date] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten dereferenced Core v2 coach objects to one row per coach.

    Args:
        coaches: A list or tuple of the coach objects each ``seasons/{season}/coaches`` item's
            ``$ref`` points to (``{id, firstName, lastName, experience, team: {$ref}}``).
            ``None``, any other container, or malformed entries yield no rows.
        league: League slug written into the ``league`` column.
        season: Season written into the ``season`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`COACH_SNAPSHOT_SCHEMA`'s columns, never a raise.

    Example:
        Parse captured coach objects::

            from sportsdataverse.espn_snapshots import parse_coaches_snapshot
            df = parse_coaches_snapshot([coach], league="nfl", season=2026)
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: List[Dict[str, Any]] = []
    for coach in coaches if isinstance(coaches, (list, tuple)) else []:
        if not isinstance(coach, Mapping):
            continue
        rows.append(
            {
                "as_of_date": stamp,
                "league": league,
                "season": season,
                "coach_id": _as_id(coach.get("id"), "coach.id"),
                "first_name": _text(coach, "firstName"),
                "last_name": _text(coach, "lastName"),
                "team_id": _ref_id(coach.get("team"), "teams"),
                "experience": _as_int(coach.get("experience")),
            }
        )
    df = pl.DataFrame(rows, schema=COACH_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def espn_coaches_snapshot(
    league: str,
    *,
    season: Optional[int] = None,
    as_of_date: Optional[date] = None,
    request_delay: Optional[float] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch a season's head coaches: the Core v2 list, then each coach's ``$ref`` in turn.

    The list is ``$ref``-only, so a league costs one request per coach plus the list (NFL 33,
    MBB 382 on 2026-12-15). The dereferences run **sequentially**, ``request_delay`` apart,
    because Core v2 answers aggressive polling with 403. A coach whose fetch fails is named in
    one warning and the rest are kept.

    Args:
        league: League slug; see :data:`ESPN_COACH_LEAGUES`.
        season: Season to list; defaults to the season ESPN's league object calls current
            (one extra request).
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds between Core v2 requests; defaults to the
            ``SDV_PY_ESPN_CORE_DELAY`` environment variable, else 0.5.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`COACH_SNAPSHOT_SCHEMA`'s columns.

    Warns:
        UserWarning: The list reports more coaches (``count``) than it returned, so the
            snapshot is incomplete.

    Raises:
        ValueError: If the league slug is not one ESPN snapshots know (before any request).
            The host answering HTTP 400 / 422 also raises ``ValueError``, and ends the snapshot.
        AssetFetchError: The season lookup or the coach list failed, the league object had no
            ``season.year``, or every dereference failed (when only some fail, one warning names
            them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        This season's NFL head coaches::

            from sportsdataverse.espn_snapshots import espn_coaches_snapshot
            df = espn_coaches_snapshot("nfl")

    See Also:
        * `cfbfastR`_ -- the R college-football sister package
        * `hoopR`_ -- the R men's-basketball sister package

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    sport, path = _espn_path(league, "espn_coaches_snapshot", ESPN_COACH_LEAGUES)
    stamp = as_of_date or datetime.now(timezone.utc).date()
    delay = _core_delay(request_delay)
    year = season
    if year is None:
        year = _current_season(league)
        if delay > 0:
            time.sleep(delay)
    listing = _get(f"{_CORE}/{sport}/leagues/{path}/seasons/{year}/coaches", params={"limit": 500})
    items = _list(_mapping(listing).get("items"))
    _warn_short_page(listing, items, f"espn_coaches_snapshot({league})")
    refs = [
        str(item["$ref"]).replace("http://", "https://", 1)
        for item in items
        if isinstance(item, Mapping) and isinstance(item.get("$ref"), str)
    ]
    if refs and delay > 0:
        time.sleep(delay)
    frames = _gather(
        refs,
        lambda ref: parse_coaches_snapshot([_get(ref)], league=league, season=year, as_of_date=stamp),
        request_delay=delay,
        label=f"espn_coaches_snapshot({league})",
    )
    return _frame(frames, COACH_SNAPSHOT_SCHEMA, return_as_pandas)


def parse_futures_snapshot(
    payload: Optional[Mapping[str, Any]],
    *,
    league: str,
    season: Optional[int] = None,
    as_of_date: Optional[date] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten a Core v2 ``seasons/{season}/futures`` payload to one row per priced outcome.

    Args:
        payload: Raw JSON dict (``espn_nfl_season_futures(season=..., return_parsed=False)``).
            ``None`` or a malformed payload yields a zero-row frame.
        league: League slug written into the ``league`` column.
        season: Season written into the ``season`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`FUTURES_SNAPSHOT_SCHEMA`'s columns, never a raise; an
        unparseable price keeps its row with ``odds_american`` null.

    Example:
        Super Bowl prices from a captured payload::

            from sportsdataverse.espn_snapshots import parse_futures_snapshot
            df = parse_futures_snapshot(payload, league="nfl", season=2026)
            df.filter(pl.col("future_name") == "NFL - Super Bowl Winner")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: List[Dict[str, Any]] = []
    for market in _list(_mapping(payload).get("items")):
        if not isinstance(market, Mapping):
            continue
        future_id = _as_id(market.get("id"), "future.id")
        for future in _list(market.get("futures")):
            provider = _mapping(_mapping(future).get("provider"))
            for book in _list(_mapping(future).get("books")):
                if not isinstance(book, Mapping):
                    continue
                value = book.get("value")
                rows.append(
                    {
                        "as_of_date": stamp,
                        "league": league,
                        "season": season,
                        "future_id": future_id,
                        "future_name": _text(market, "name"),
                        "provider_id": _as_id(provider.get("id"), "future.provider.id"),
                        "provider_name": _text(provider, "name"),
                        "athlete_id": _ref_id(book.get("athlete"), "athletes"),
                        "team_id": _ref_id(book.get("team"), "teams"),
                        "value": None if value is None else str(value),
                        "odds_american": _american(value),
                    }
                )
    df = pl.DataFrame(rows, schema=FUTURES_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def espn_futures_snapshot(
    leagues: Union[str, Sequence[str]] = ESPN_FUTURES_LEAGUES,
    *,
    season: Optional[int] = None,
    as_of_date: Optional[date] = None,
    request_delay: Optional[float] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch the Core v2 futures markets for one or more leagues.

    Markets come inline, so a league costs one request, plus one for its current season when
    ``season`` is not given. Requests are sequential, ``request_delay`` apart.

    Args:
        leagues: One league slug or a sequence; defaults to :data:`ESPN_FUTURES_LEAGUES`.
        season: Season for every league; defaults to each league's current season.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds between Core v2 requests; defaults to the
            ``SDV_PY_ESPN_CORE_DELAY`` environment variable, else 0.5.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`FUTURES_SNAPSHOT_SCHEMA`'s columns, long over league.

    Warns:
        UserWarning: A league reports more markets (``count``) than it returned.

    Raises:
        ValueError: If a league slug is not one ESPN snapshots know (before any request).
            The host answering HTTP 400 / 422 also raises ``ValueError``, and ends the snapshot.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Today's NFL and NBA futures::

            from sportsdataverse.espn_snapshots import espn_futures_snapshot
            df = espn_futures_snapshot(["nfl", "nba"])

    See Also:
        * `nflreadpy`_ -- the NFL sister package
        * `hoopR`_ -- the R men's-basketball sister package

    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    slugs = _slugs(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()
    delay = _core_delay(request_delay)
    paths = {slug: _espn_path(slug, "espn_futures_snapshot", ESPN_FUTURES_LEAGUES) for slug in slugs}

    def _one(slug: str) -> pl.DataFrame:
        sport, path = paths[slug]
        year = season
        if year is None:
            year = _current_season(slug)
            if delay > 0:
                time.sleep(delay)
        raw = _get(f"{_CORE}/{sport}/leagues/{path}/seasons/{year}/futures", params={"limit": 500})
        _warn_short_page(raw, _list(_mapping(raw).get("items")), f"espn_futures_snapshot({slug})")
        return parse_futures_snapshot(raw, league=slug, season=year, as_of_date=stamp)

    frames = _gather(slugs, _one, request_delay=delay, label="espn_futures_snapshot")
    return _frame(frames, FUTURES_SNAPSHOT_SCHEMA, return_as_pandas)


def _odds_side(market: Mapping[str, Any], side: str, phase: str, field: str) -> Any:
    return _mapping(_mapping(_mapping(market.get(side)).get(phase))).get(field)


def parse_event_odds_snapshot(
    payload: Optional[Mapping[str, Any]],
    *,
    league: str,
    as_of_date: Optional[date] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten a scoreboard payload's ``competitions[0].odds`` to one row per (event, provider).

    Args:
        payload: Raw JSON dict from ``espn_{league}_scoreboard(dates=..., return_parsed=False)``.
            ``None`` or a malformed payload yields a zero-row frame.
        league: League slug written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`EVENT_ODDS_SNAPSHOT_SCHEMA`'s columns. An event without odds
        contributes no row; an unparseable price is null, never a raise.

    Example:
        Tonight's NBA lines from a captured scoreboard::

            from sportsdataverse.espn_snapshots import parse_event_odds_snapshot
            df = parse_event_odds_snapshot(payload, league="nba")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: List[Dict[str, Any]] = []
    for event in _list(_mapping(payload).get("events")):
        if not isinstance(event, Mapping):
            continue
        state = _text(_mapping(_mapping(event.get("status")).get("type")), "state")
        for comp in _list(event.get("competitions"))[:1]:
            for odds in _list(_mapping(comp).get("odds")):
                if not isinstance(odds, Mapping):
                    continue
                provider = _mapping(odds.get("provider"))
                home, away = (_mapping(odds.get("homeTeamOdds")), _mapping(odds.get("awayTeamOdds")))
                ml, ps, tot = (_mapping(odds.get(k)) for k in ("moneyline", "pointSpread", "total"))
                home_fav, away_fav = home.get("favorite"), away.get("favorite")
                rows.append(
                    {
                        "as_of_date": stamp,
                        "league": league,
                        "event_id": _as_id(event.get("id"), "event.id"),
                        "event_date": _utc(event.get("date")),
                        "status_state": state,
                        "provider_id": _as_id(provider.get("id"), "odds.provider.id"),
                        "provider_name": _text(provider, "name"),
                        "details": _text(odds, "details"),
                        "spread": _line(odds.get("spread")),
                        "over_under": _line(odds.get("overUnder")),
                        "home_team_id": _as_id(_mapping(home.get("team")).get("id"), "odds.home.team.id"),
                        "away_team_id": _as_id(_mapping(away.get("team")).get("id"), "odds.away.team.id"),
                        "home_favorite": home_fav if isinstance(home_fav, bool) else None,
                        "away_favorite": away_fav if isinstance(away_fav, bool) else None,
                        "home_moneyline_open": _american(_odds_side(ml, "home", "open", "odds")),
                        "home_moneyline_close": _american(_odds_side(ml, "home", "close", "odds")),
                        "away_moneyline_open": _american(_odds_side(ml, "away", "open", "odds")),
                        "away_moneyline_close": _american(_odds_side(ml, "away", "close", "odds")),
                        "home_spread_open": _line(_odds_side(ps, "home", "open", "line")),
                        "home_spread_close": _line(_odds_side(ps, "home", "close", "line")),
                        "home_spread_odds_open": _american(_odds_side(ps, "home", "open", "odds")),
                        "home_spread_odds_close": _american(_odds_side(ps, "home", "close", "odds")),
                        "away_spread_odds_open": _american(_odds_side(ps, "away", "open", "odds")),
                        "away_spread_odds_close": _american(_odds_side(ps, "away", "close", "odds")),
                        "total_open": _line(_odds_side(tot, "over", "open", "line")),
                        "total_close": _line(_odds_side(tot, "over", "close", "line")),
                        "over_odds_open": _american(_odds_side(tot, "over", "open", "odds")),
                        "over_odds_close": _american(_odds_side(tot, "over", "close", "odds")),
                        "under_odds_open": _american(_odds_side(tot, "under", "open", "odds")),
                        "under_odds_close": _american(_odds_side(tot, "under", "close", "odds")),
                    }
                )
    df = pl.DataFrame(rows, schema=EVENT_ODDS_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def espn_event_odds_snapshot(
    leagues: Union[str, Sequence[str]] = ESPN_EVENT_ODDS_LEAGUES,
    *,
    start_date: Optional[date] = None,
    days: int = 7,
    as_of_date: Optional[date] = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch the scoreboard odds for ``start_date`` .. ``start_date + days`` in each league.

    ESPN rejected the ``dates=YYYYMMDD-YYYYMMDD`` range with HTTP 400 for every league on
    2026-12-15, so each date is one request: ``len(leagues) * (days + 1)`` requests in all
    (64 for all eight leagues at the default), sequential and ``request_delay`` apart. The
    default eight-day window reaches the next NFL game week in season. An event listed on two dates is
    kept once per provider.

    Args:
        leagues: One league slug or a sequence; defaults to :data:`ESPN_EVENT_ODDS_LEAGUES`.
        start_date: First scoreboard date; defaults to today in US Eastern time, the zone ESPN
            files scoreboard dates on.
        days: Days after ``start_date`` to include.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between requests.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`EVENT_ODDS_SNAPSHOT_SCHEMA`'s columns, long over league.

    Raises:
        ValueError: If a league slug is not one ESPN snapshots know, or ``days`` is negative
            (before any request).
            The host answering HTTP 400 / 422 also raises ``ValueError``, and ends the snapshot.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        This week's NFL lines::

            from sportsdataverse.espn_snapshots import espn_event_odds_snapshot
            df = espn_event_odds_snapshot("nfl")

    See Also:
        * `nflreadpy`_ -- the NFL sister package
        * `hoopR`_ -- the R men's-basketball sister package

    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    if days < 0:
        raise ValueError(f"espn_event_odds_snapshot: days must be >= 0, got {days}")
    slugs = _slugs(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()
    # ESPN files scoreboard dates on US Eastern time: after 00:00 UTC the UTC date is already
    # tomorrow while tonight's games are still on today's Eastern date
    first = start_date or datetime.now(ZoneInfo("America/New_York")).date()
    paths = {slug: _espn_path(slug, "espn_event_odds_snapshot", ESPN_EVENT_ODDS_LEAGUES) for slug in slugs}
    keys = [
        f"{slug}:{(first + timedelta(days=offset)).strftime('%Y%m%d')}" for slug in slugs for offset in range(days + 1)
    ]

    def _one(key: str) -> pl.DataFrame:
        slug, day = key.split(":")
        sport, path = paths[slug]
        params = {"dates": day, **_SCOREBOARD_PARAMS.get(slug, {})}
        raw = _get(f"{_SITE}/{sport}/{path}/scoreboard", params=params)
        return parse_event_odds_snapshot(raw, league=slug, as_of_date=stamp)

    frames = _gather(keys, _one, request_delay=request_delay, label="espn_event_odds_snapshot")
    df = _frame(frames, EVENT_ODDS_SNAPSHOT_SCHEMA, False).unique(
        subset=["league", "event_id", "provider_id"], keep="first", maintain_order=True
    )
    return _pandas_ids(df) if return_as_pandas else df


def _yahoo_league(league: str, label: str) -> str:
    if league not in _YAHOO_LEAGUES:
        raise ValueError(f"{label}: unknown league {league!r} -- known leagues: {', '.join(_YAHOO_LEAGUES)}")
    return _YAHOO_LEAGUES[league]


def _yahoo_get(query: str, params: Mapping[str, Any]) -> Any:
    from sportsdataverse.providers.yahoo.yahoo_shangrila_runtime import _get as _yget

    return _yget(f"https://graphite-secure.sports.yahoo.com/v1/query/shangrila/{query}", params=dict(params))


def _first_position(player: Mapping[str, Any]) -> Optional[str]:
    positions = _list(player.get("positions"))
    return _text(positions[0], "abbreviation") if positions else None


def parse_yahoo_injuries_snapshot(
    payload: Optional[Mapping[str, Any]],
    *,
    league: str,
    as_of_date: Optional[date] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten Yahoo's ``leagueInjuries`` payload to one row per injured player.

    Args:
        payload: Raw JSON dict from ``yahoo_league_injuries(league_id=..., return_parsed=False)``.
            ``None`` or a malformed payload yields a zero-row frame.
        league: League slug (``nfl``, ``nba``, ...) written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`YAHOO_INJURY_SNAPSHOT_SCHEMA`'s columns, never a raise.

    Example:
        Parse a captured payload::

            from sportsdataverse.espn_snapshots import parse_yahoo_injuries_snapshot
            df = parse_yahoo_injuries_snapshot(payload, league="nfl")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: List[Dict[str, Any]] = []
    for lg in _list(_mapping(_mapping(payload).get("data")).get("leagues")):
        for team in _list(_mapping(lg).get("teams")):
            if not isinstance(team, Mapping):
                continue
            team_id = _text(team, "teamId")
            for player in _list(team.get("players")):
                if not isinstance(player, Mapping):
                    continue
                injury = _mapping(player.get("injury"))
                rows.append(
                    {
                        "as_of_date": stamp,
                        "league": league,
                        "yahoo_team_id": team_id,
                        "espn_team_id": _yahoo_espn_team_id(team_id, league),
                        "team_abbreviation": _text(team, "abbreviation"),
                        "team_display_name": _text(team, "fullName"),
                        "yahoo_player_id": _text(player, "playerId"),
                        "player_display_name": _text(player, "displayName"),
                        "player_position": _first_position(player),
                        "injury_type_id": _text(injury, "typeId"),
                        "injury_type_name": _text(injury, "typeName"),
                        "injury_description": _text(injury, "description"),
                        "injury_start_date": _day(injury.get("startDate")),
                    }
                )
    df = pl.DataFrame(rows, schema=YAHOO_INJURY_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def yahoo_injuries_snapshot(
    leagues: Union[str, Sequence[str]] = ("nfl",),
    *,
    as_of_date: Optional[date] = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch Yahoo's league injury report for one or more leagues (one request each).

    Measured on 2026-12-15 for ``nfl`` only (32 teams, 459 players); other leagues use the same
    persisted query with Yahoo's league key and are unverified.

    Args:
        leagues: One league slug or a sequence; defaults to ``("nfl",)``.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between league requests.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`YAHOO_INJURY_SNAPSHOT_SCHEMA`'s columns, long over league.

    Raises:
        ValueError: If a league slug has no Yahoo league key (before any request).
            The host answering HTTP 400 / 422 also raises ``ValueError``, and ends the snapshot.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Today's NFL report from Yahoo::

            from sportsdataverse.espn_snapshots import yahoo_injuries_snapshot
            df = yahoo_injuries_snapshot("nfl")

    See Also:
        * `cfbfastR`_ -- the R college-football sister package
        * `nflreadpy`_ -- the NFL sister package

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    slugs = _slugs(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()
    keys = {slug: _yahoo_league(slug, "yahoo_injuries_snapshot") for slug in slugs}
    frames = _gather(
        slugs,
        lambda slug: parse_yahoo_injuries_snapshot(
            _yahoo_get("leagueInjuries", {"leagueId": keys[slug]}), league=slug, as_of_date=stamp
        ),
        request_delay=request_delay,
        label="yahoo_injuries_snapshot",
    )
    return _frame(frames, YAHOO_INJURY_SNAPSHOT_SCHEMA, return_as_pandas)


def _as_float(value: Any) -> Optional[float]:
    """A finite float, else ``None`` (a bool, text, ``inf`` / ``nan`` or an overflow)."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def parse_yahoo_odds_snapshot(
    payload: Optional[Mapping[str, Any]],
    *,
    league: str,
    as_of_date: Optional[date] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten Yahoo's ``playbookLeagueOdds`` payload to one row per (game, bet, option).

    Args:
        payload: Raw JSON dict from ``yahoo_playbook_league_odds(league=..., return_parsed=False)``.
            The games sit under ``data.leagues[].{league}Games``; ``None`` or a malformed
            payload yields a zero-row frame.
        league: League slug (``nfl``, ``nba``, ...) written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`YAHOO_ODDS_SNAPSHOT_SCHEMA`'s columns; a game without bets
        contributes no row, never a raise.

    Example:
        Moneylines only::

            from sportsdataverse.espn_snapshots import parse_yahoo_odds_snapshot
            df = parse_yahoo_odds_snapshot(payload, league="nba")
            df.filter(pl.col("bet_type") == "MONEY_LINE")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: List[Dict[str, Any]] = []
    for lg in _list(_mapping(_mapping(payload).get("data")).get("leagues")):
        lg_map = _mapping(lg)
        games = [g for key, value in lg_map.items() if key.endswith("Games") for g in _list(value)]
        for game in games:
            if not isinstance(game, Mapping):
                continue
            home_id, away_id = _text(game, "homeTeamId"), _text(game, "awayTeamId")
            base = {
                "as_of_date": stamp,
                "league": league,
                "yahoo_game_id": _text(game, "gameId"),
                "game_status": _text(game, "status"),
                "start_time": _utc(game.get("startTime")),
                "season": _as_int(game.get("season")),
                "yahoo_home_team_id": home_id,
                "yahoo_away_team_id": away_id,
                "espn_home_team_id": _yahoo_espn_team_id(home_id, league),
                "espn_away_team_id": _yahoo_espn_team_id(away_id, league),
            }
            for bet in _list(game.get("bets")):
                if not isinstance(bet, Mapping):
                    continue
                for option in _list(bet.get("options")):
                    if not isinstance(option, Mapping):
                        continue
                    team_ids = _list(option.get("teamIds"))
                    option_team = team_ids[0] if team_ids and isinstance(team_ids[0], str) else None
                    detail = _mapping((_list(option.get("optionDetails")) or [None])[0])
                    rows.append(
                        {
                            **base,
                            "bet_id": _as_id(bet.get("id"), "yahoo.bet.id"),
                            "bet_type": _text(bet, "type"),
                            "bet_status": _text(bet, "status"),
                            "bet_event_state": _text(bet, "eventState"),
                            "provider": _text(bet, "provider"),
                            "option_id": _as_id(option.get("id"), "yahoo.option.id"),
                            "option_name": _text(option, "name"),
                            "yahoo_option_team_id": option_team,
                            "espn_option_team_id": _yahoo_espn_team_id(option_team, league),
                            "option_key": _text(detail, "key"),
                            "option_value": _as_float(detail.get("value")),
                            "odds_american": _american(option.get("americanOdds")),
                            "odds_decimal": _as_float(option.get("decimalOdds")),
                            "wager_percentage": _as_float(option.get("wagerPercentage")),
                        }
                    )
    df = pl.DataFrame(rows, schema=YAHOO_ODDS_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def yahoo_odds_snapshot(
    leagues: Union[str, Sequence[str]] = ("nfl", "nba"),
    *,
    as_of_date: Optional[date] = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch Yahoo's playbook game odds for one or more leagues (one request each).

    With no date argument Yahoo serves its current slate: on 2026-12-15 ``nfl`` returned the
    15 games of the week just played (all ``FINAL``, 90 bets) and ``nba`` the 2 games that
    night (``PREGAME``). Other leagues are unverified.

    Args:
        leagues: One league slug or a sequence; defaults to ``("nfl", "nba")``.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between league requests.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`YAHOO_ODDS_SNAPSHOT_SCHEMA`'s columns, long over league.

    Raises:
        ValueError: If a league slug has no Yahoo league key (before any request).
            The host answering HTTP 400 / 422 also raises ``ValueError``, and ends the snapshot.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Tonight's NBA consensus lines::

            from sportsdataverse.espn_snapshots import yahoo_odds_snapshot
            df = yahoo_odds_snapshot("nba")

    See Also:
        * `cfbfastR`_ -- the R college-football sister package
        * `nflreadpy`_ -- the NFL sister package

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    slugs = _slugs(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()
    keys = {slug: _yahoo_league(slug, "yahoo_odds_snapshot") for slug in slugs}
    frames = _gather(
        slugs,
        lambda slug: parse_yahoo_odds_snapshot(
            _yahoo_get("playbookLeagueOdds", {"league": keys[slug]}), league=slug, as_of_date=stamp
        ),
        request_delay=request_delay,
        label="yahoo_odds_snapshot",
    )
    return _frame(frames, YAHOO_ODDS_SNAPSHOT_SCHEMA, return_as_pandas)


def parse_yahoo_transactions_snapshot(
    payload: Optional[Mapping[str, Any]],
    *,
    league: str,
    as_of_date: Optional[date] = None,
    return_as_pandas: bool = False,
) -> Any:
    """Flatten Yahoo's ``teamTransactions`` payload to one row per transaction.

    Args:
        payload: Raw JSON dict from ``yahoo_team_transactions(team_id=..., return_parsed=False)``.
            ``None`` or a malformed payload yields a zero-row frame.
        league: League slug (``nfl``, ``nba``, ...) written into the ``league`` column.
        as_of_date: Observation date; defaults to today (UTC).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with :data:`YAHOO_TRANSACTION_SNAPSHOT_SCHEMA`'s columns, never a raise.

    Example:
        Parse a captured team page::

            from sportsdataverse.espn_snapshots import parse_yahoo_transactions_snapshot
            df = parse_yahoo_transactions_snapshot(payload, league="nfl")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: List[Dict[str, Any]] = []
    for team in _list(_mapping(_mapping(payload).get("data")).get("teams")):
        if not isinstance(team, Mapping):
            continue
        team_id = _text(team, "teamId")
        for record in _list(team.get("transactions")):
            if not isinstance(record, Mapping):
                continue
            type_ = _mapping(record.get("type"))
            player = _mapping(record.get("player"))
            when, type_id, comment = (_text(record, "transactionDate"), _text(type_, "id"), _text(record, "comment"))
            player_id = _text(player, "playerId")
            rows.append(
                {
                    "as_of_date": stamp,
                    "league": league,
                    "transaction_date": _day(when),
                    "yahoo_team_id": team_id,
                    "espn_team_id": _yahoo_espn_team_id(team_id, league),
                    "yahoo_team_from_id": _text(_mapping(record.get("teamFrom")), "teamId"),
                    "yahoo_team_to_id": _text(_mapping(record.get("teamTo")), "teamId"),
                    "type_id": type_id,
                    "type_short_name": _text(type_, "shortName"),
                    "type_name": _text(type_, "longName"),
                    "comment": comment,
                    "yahoo_player_id": player_id,
                    "player_display_name": _text(player, "displayName"),
                    "player_position": _first_position(player),
                    "transaction_key": _key(when, team_id, player_id, type_id, comment),
                }
            )
    df = pl.DataFrame(rows, schema=YAHOO_TRANSACTION_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def yahoo_transactions_snapshot(
    league: str,
    yahoo_team_ids: Union[str, Sequence[str]],
    *,
    as_of_date: Optional[date] = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> Any:
    """Fetch Yahoo's per-team transaction pages for the given teams.

    Yahoo has no league-level transaction feed: each team is one request (NFL 32, ~186 KB and
    the whole season each), sequential and ``request_delay`` apart. The ESPN league feed
    (:func:`espn_transactions_snapshot`) is one request per league, so this is the costlier
    second source; the caller decides whether to run it daily.

    Args:
        league: League slug (``nfl``, ``nba``, ...).
        yahoo_team_ids: One Yahoo team id (``nfl.t.22``) or a sequence of them.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        request_delay: Seconds to sleep between team requests.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`YAHOO_TRANSACTION_SNAPSHOT_SCHEMA`'s columns, long over team.

    Raises:
        ValueError: If the league slug has no Yahoo league key (before any request).
            The host answering HTTP 400 / 422 also raises ``ValueError``, and ends the snapshot.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Every NFL club (Yahoo's NFL team number is the ESPN team id)::

            from sportsdataverse.espn_snapshots import yahoo_transactions_snapshot
            df = yahoo_transactions_snapshot("nfl", [f"nfl.t.{n}" for n in range(1, 35) if n not in (31, 32)])

    See Also:
        * `cfbfastR`_ -- the R college-football sister package
        * `nflreadpy`_ -- the NFL sister package

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    _yahoo_league(league, "yahoo_transactions_snapshot")
    stamp = as_of_date or datetime.now(timezone.utc).date()
    frames = _gather(
        _slugs(yahoo_team_ids),
        lambda team_id: parse_yahoo_transactions_snapshot(
            _yahoo_get("teamTransactions", {"teamId": team_id}), league=league, as_of_date=stamp
        ),
        request_delay=request_delay,
        label=f"yahoo_transactions_snapshot({league})",
    )
    return _frame(frames, YAHOO_TRANSACTION_SNAPSHOT_SCHEMA, return_as_pandas)
