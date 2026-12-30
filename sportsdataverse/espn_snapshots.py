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

Transactions, head coaches, futures and scoreboard odds live in
:mod:`sportsdataverse.espn_daily_snapshots`, and the Yahoo second host in
:mod:`sportsdataverse.yahoo_snapshots`; their public names still import from here.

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

import importlib
import inspect
import re
import time
import warnings
from datetime import date, datetime, timezone
from typing import Any, Literal, Protocol, cast
from collections.abc import Callable, Mapping, Sequence

import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids
from sportsdataverse.errors import AssetFetchError, NoDataError, SchemaDriftWarning

__all__ = [
    "DEPTHCHART_SNAPSHOT_SCHEMA",
    "ESPN_DEPTHCHART_LEAGUES",
    "ESPN_INJURY_LEAGUES",
    "INJURY_SNAPSHOT_SCHEMA",
    "PROBABLES_SNAPSHOT_SCHEMA",
    "espn_depthcharts_snapshot",
    "espn_injuries_snapshot",
    "parse_depthchart_snapshot",
    "parse_injuries_snapshot",
    "parse_probables_snapshot",
    "pregame_state_as_of",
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
INJURY_SNAPSHOT_SCHEMA: dict[str, Any] = {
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


def _as_id(value: Any, field: str, outcome: str = "read as null") -> int | None:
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
    number: int | None = None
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


def _list(value: Any) -> list[Any]:
    """A nested array as a list, or an empty one.

    Anything that is not a list is dropped rather than iterated. A truthy scalar
    raises ``TypeError`` when iterated, and a truthy *iterable* non-list (a str,
    a dict) iterates over characters or keys and silently yields nothing useful —
    both are malformed input, and this parser's contract is to degrade to zero
    rows on malformed input rather than raise.
    """
    return value if isinstance(value, list) else []


def _athlete_id(athlete: Mapping[str, Any]) -> int | None:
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


def _text(container: Any, key: str) -> str | None:
    """A string field from a possibly-absent nested dict."""
    if not isinstance(container, Mapping):
        return None
    value = container.get(key)
    return None if value is None else str(value)


def parse_injuries_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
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
    rows: list[dict[str, Any]] = []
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
    outage, and returning zero rows for it would read as "nothing to report". An HTTP
    400 / 422 (``ValueError``) counts as a failed key: callers check their slugs first.
    """
    frames: list[pl.DataFrame] = []
    failed: list[str] = []
    last: Exception | None = None
    for index, key in enumerate(keys):
        if index and request_delay > 0:
            time.sleep(request_delay)
        try:
            frames.append(fetch_one(key))
        except (AssetFetchError, NoDataError, ValueError) as exc:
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


class _InjuryLoader(Protocol):
    """The raw response mode shared by the league injury wrappers."""

    def __call__(self, *, return_parsed: Literal[False]) -> Mapping[str, Any] | None: ...


def espn_injuries_snapshot(
    leagues: str | Sequence[str] = ESPN_INJURY_LEAGUES,
    *,
    as_of_date: date | None = None,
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
        ValueError: If a league slug has no ``espn_{league}_injuries`` wrapper (before any request).

    Example:
        Today's NFL report::

            df = espn_injuries_snapshot("nfl")

        Every league that reports injuries::

            df = espn_injuries_snapshot(["nfl", "nba", "nhl", "mlb", "wnba", "cfb"])
    """
    slugs = [leagues] if isinstance(leagues, str) else list(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()

    def _wrapper(slug: str) -> _InjuryLoader:
        try:
            from sportsdataverse import _MOVED  # a moved league (nbl -> basketball.nbl) imports from its home

            module = importlib.import_module(f"sportsdataverse.{_MOVED.get(slug, slug)}")
            loader = getattr(module, f"espn_{slug}_injuries")
        except (ImportError, AttributeError) as exc:
            raise ValueError(
                f"no espn_{slug}_injuries wrapper -- known leagues: {', '.join(ESPN_INJURY_LEAGUES)}"
            ) from exc

        try:
            inspect.signature(loader).bind(return_parsed=False)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"espn_{slug}_injuries must accept return_parsed=False") from exc
        return cast(_InjuryLoader, loader)

    fetchers = {slug: _wrapper(slug) for slug in slugs}  # a bad slug raises here, not as a failed fetch
    frames = _gather(
        slugs,
        lambda slug: parse_injuries_snapshot(fetchers[slug](return_parsed=False), league=slug, as_of_date=stamp),
        request_delay=request_delay,
        label="espn_injuries_snapshot",
    )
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
DEPTHCHART_SNAPSHOT_SCHEMA: dict[str, Any] = {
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


def _as_int(value: Any) -> int | None:
    """Coerce to ``int``, or ``None`` -- never a partially-parsed number, nor one past ``Int64``."""
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    return number if -_INT64_MAX - 1 <= number <= _INT64_MAX else None


def parse_depthchart_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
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
    rows: list[dict[str, Any]] = []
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
    team_ids: Sequence[str | int] | None = None,
    as_of_date: date | None = None,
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


#: Public names that moved to their own modules, still importable from here (resolved on first
#: use, so neither module imports the other at load time and there is no import cycle).
_REHOMED: dict[str, str] = {
    **dict.fromkeys(
        (
            "COACH_SNAPSHOT_SCHEMA",
            "CoachesSkippedWarning",
            "ESPN_COACH_LEAGUES",
            "ESPN_EVENT_ODDS_LEAGUES",
            "ESPN_FUTURES_LEAGUES",
            "ESPN_TRANSACTION_LEAGUES",
            "EVENT_ODDS_SNAPSHOT_SCHEMA",
            "FUTURES_SNAPSHOT_SCHEMA",
            "TRANSACTION_SNAPSHOT_SCHEMA",
            "espn_coaches_snapshot",
            "espn_event_odds_snapshot",
            "espn_futures_snapshot",
            "espn_transactions_snapshot",
            "parse_coaches_snapshot",
            "parse_event_odds_snapshot",
            "parse_futures_snapshot",
            "parse_transactions_snapshot",
        ),
        "sportsdataverse.espn_daily_snapshots",
    ),
    **dict.fromkeys(
        (
            "YAHOO_INJURY_SNAPSHOT_SCHEMA",
            "YAHOO_ODDS_SNAPSHOT_SCHEMA",
            "YAHOO_TRANSACTION_SNAPSHOT_SCHEMA",
            "parse_yahoo_injuries_snapshot",
            "parse_yahoo_odds_snapshot",
            "parse_yahoo_transactions_snapshot",
            "yahoo_injuries_snapshot",
            "yahoo_odds_snapshot",
            "yahoo_transactions_snapshot",
        ),
        "sportsdataverse.yahoo_snapshots",
    ),
}


def __getattr__(name: str) -> Any:
    """Resolve a public name that moved to ``espn_daily_snapshots`` or ``yahoo_snapshots``."""
    home = _REHOMED.get(name)
    if home is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return getattr(importlib.import_module(home), name)


def __dir__() -> list[str]:
    """This module's names plus the ones that moved, so ``dir()`` and tab completion still list them."""
    return sorted({*globals(), *_REHOMED})
