"""Daily snapshots of ESPN's transactions, head coaches, futures and scoreboard odds.

Like :mod:`sportsdataverse.espn_snapshots` (injuries, depth charts, probables), every surface
here reports CURRENT STATE ONLY, so each frame is stamped with an ``as_of_date`` and is meant to
be **appended** one day at a time: the league ``transactions`` feed
(:func:`espn_transactions_snapshot`, the transaction ledger's source), the season's head coaches
(:func:`espn_coaches_snapshot`), Core v2 ``futures`` (:func:`espn_futures_snapshot`) and the
scoreboard's per-event ``odds`` (:func:`espn_event_odds_snapshot`). Each fetcher has a pure
``parse_*`` flattener for a payload captured elsewhere. Yahoo, the second host, is
:mod:`sportsdataverse.yahoo_snapshots`.

Example:
    Today's transactions for every league that keeps them::

        from sportsdataverse.espn_daily_snapshots import espn_transactions_snapshot
        df = espn_transactions_snapshot()

    See Also:
        * `nflreadpy`_ -- the NFL sister package
        * `hoopR`_ -- the R men's-basketball sister package

    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    .. _hoopR: https://hoopR.sportsdataverse.org
"""

from __future__ import annotations

import hashlib
import math
import os
import re
import time
import warnings
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from functools import partial
from typing import Any, Literal, overload
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _get, _pandas_ids
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.espn_snapshots import _as_id, _as_int, _gather, _list, _mapping, _text

__all__ = [
    "COACH_SNAPSHOT_SCHEMA",
    "ESPN_COACH_LEAGUES",
    "ESPN_EVENT_ODDS_LEAGUES",
    "ESPN_FUTURES_LEAGUES",
    "ESPN_TRANSACTION_LEAGUES",
    "EVENT_ODDS_SNAPSHOT_SCHEMA",
    "FUTURES_SNAPSHOT_SCHEMA",
    "TRANSACTION_SNAPSHOT_SCHEMA",
    "CoachesSkippedWarning",
    "espn_coaches_snapshot",
    "espn_event_odds_snapshot",
    "espn_futures_snapshot",
    "espn_transactions_snapshot",
    "parse_coaches_snapshot",
    "parse_event_odds_snapshot",
    "parse_futures_snapshot",
    "parse_transactions_snapshot",
]

#: ESPN's ``{sport}/{league}`` path pair for each league slug this module snapshots.
_ESPN_PATHS: dict[str, tuple[str, str]] = {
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
_SCOREBOARD_PARAMS: dict[str, dict[str, Any]] = {
    "cfb": {"groups": 80, "limit": 1000},
    "mbb": {"groups": 50, "limit": 1000},
    "wbb": {"groups": 50, "limit": 1000},
}


_UTC = pl.Datetime("us", "UTC")


#: One row per feed entry. ESPN files ONE entry per team per day and bundles that day's moves
#: in its ``description`` (on 2026-12-15 no (date, team) pair repeated in 2,082 rows across the
#: five leagues, and 280 of 500 NFL descriptions list several moves). ``transaction_key`` is
#: therefore a sha1 of ``transaction_date|team_id`` as ESPN wrote them, not of the description:
#: when ESPN adds a move to a day's entry the key stays, and the row with the latest
#: ``as_of_date`` carries the complete description. A row without ``team.id`` (none of the
#: 2,082 rows on 2026-12-15 lacked one) is keyed on the team's abbreviation, else its display
#: name, else the description, so id-less rows on one day share a key only when those match;
#: such a row gets a new key if ESPN later fills in the id.
#: ``season`` is the season the feed is filed under (the NBA feed says 2027 for rows back to
#: 2026-01-02), not each row's own season.
TRANSACTION_SNAPSHOT_SCHEMA: dict[str, Any] = {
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
COACH_SNAPSHOT_SCHEMA: dict[str, Any] = {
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
FUTURES_SNAPSHOT_SCHEMA: dict[str, Any] = {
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
EVENT_ODDS_SNAPSHOT_SCHEMA: dict[str, Any] = {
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


_AMERICAN = re.compile(r"[+-]?\d+")


_LINE = re.compile(r"[ouOU]?([+-]?\d+(?:\.\d+)?)")


_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _ref_id(value: Any, kind: str) -> int | None:
    """The id after ``/{kind}/`` in a Core v2 ``$ref`` (a ``{"$ref": url}`` object or the url itself)."""
    url = value.get("$ref") if isinstance(value, Mapping) else value
    if not isinstance(url, str):
        return None
    try:
        path = urlsplit(url).path
    except ValueError:
        return None
    # Query parameters and fragments may themselves contain paths to unrelated objects.
    match = re.search(rf"/{re.escape(kind)}/([0-9]+)(?:/|$)", path)
    return _as_int(match.group(1)) if match else None


def _american(value: Any) -> int | None:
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


def _line(value: Any) -> float | None:
    """A spread or total line (``"+4.5"``, ``"o224.5"``, ``4.5``, ``"PK"``) as a float, else ``None``."""
    if isinstance(value, bool):
        return None
    number: float | str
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


def _utc(value: Any) -> datetime | None:
    """An ISO timestamp (``2026-12-14T08:00Z``, ``2026-12-15T19:00:00-06:00``) as an aware UTC datetime."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (ValueError, OverflowError):  # malformed, or a year-1 time shifted out of range
        return None


def _day(value: Any) -> date | None:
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


def _espn_path(league: str, label: str, roster: Sequence[str]) -> tuple[str, str]:
    """``(sport, league)`` for an ESPN slug, or a ``ValueError`` naming the leagues ``label`` knows."""
    if league not in _ESPN_PATHS:
        raise ValueError(f"{label}: unknown league {league!r} -- known leagues: {', '.join(roster)}")
    return _ESPN_PATHS[league]


def _slugs(leagues: str | Sequence[str]) -> list[str]:
    """One key or a sequence of them as a list; a bare string is one key, never its characters."""
    return [leagues] if isinstance(leagues, str) else list(leagues)


@overload
def _frame(
    frames: Sequence[pl.DataFrame], schema: Mapping[str, Any], return_as_pandas: Literal[False]
) -> pl.DataFrame: ...


@overload
def _frame(
    frames: Sequence[pl.DataFrame], schema: Mapping[str, Any], return_as_pandas: Literal[True]
) -> pd.DataFrame: ...


@overload
def _frame(
    frames: Sequence[pl.DataFrame], schema: Mapping[str, Any], return_as_pandas: bool
) -> pl.DataFrame | pd.DataFrame: ...


def _frame(
    frames: Sequence[pl.DataFrame], schema: Mapping[str, Any], return_as_pandas: bool
) -> pl.DataFrame | pd.DataFrame:
    df = pl.concat(frames, how="vertical") if frames else pl.DataFrame(schema=dict(schema))
    return _pandas_ids(df) if return_as_pandas else df


def _core_delay(request_delay: float | None) -> float:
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


def _team_tag(team: Mapping[str, Any], description: str | None) -> str:
    """What names a transaction's team when ESPN gives no ``team.id``, tagged by its source."""
    for field, tag in (("abbreviation", "abbr"), ("displayName", "name")):
        value = _text(team, field)
        if value:
            return f"{tag}:{value}"
    return f"desc:{description or ''}"


@overload
def parse_transactions_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def parse_transactions_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


@overload
def parse_transactions_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame: ...


def parse_transactions_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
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

            from sportsdataverse.espn_daily_snapshots import parse_transactions_snapshot
            df = parse_transactions_snapshot(payload, league="nfl")

        New since yesterday, given yesterday's keys::

            df.filter(pl.col("transaction_key").is_in(seen_keys).not_())
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    root = _mapping(payload)
    season = _as_int(_mapping(root.get("season")).get("year"))
    rows: list[dict[str, Any]] = []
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
                "transaction_key": _key(when, team_id)
                if team_id is not None
                else _key(when, _team_tag(team, description)),
            }
        )
    df = pl.DataFrame(rows, schema=TRANSACTION_SNAPSHOT_SCHEMA)
    return _pandas_ids(df) if return_as_pandas else df


def _pager_stop(
    raw: Any, pages: list[pl.DataFrame], since: date, *, strict: bool, max_pages: int, earlier: int = 0
) -> tuple[bool, str | None]:
    """Whether one year's pager stops after ``pages[-1]``, and the warning it owes if so.

    ``strict`` is set when the caller asked for ``since`` and no older year is read after this one;
    ``earlier`` counts the pages of newer years, which ``max_pages`` covers too.
    """
    read, page = len(pages), _mapping(raw)
    oldest = pages[-1]["transaction_date"].min()
    if oldest is not None and oldest.date() < since:
        return True, None  # this page already reaches past since
    if oldest is None and read == 1:
        listed = _as_int(page.get("count"))
        dated = f"page 1 gave no dated row though the feed counts {listed}"
        return True, dated if listed or pages[0].height else None  # else the league lists nothing
    index, count = _as_int(page.get("pageIndex")), _as_int(page.get("pageCount"))
    if index is None or count is None or index != read:
        # no page count, or a page index that did not advance (ESPN ignoring ``page`` would
        # otherwise loop forever): stop, and say the last day may be incomplete
        return True, (
            f"page {read} is still recent but its pageIndex/pageCount ({index}/{count}) cannot say whether "
            f"page {read + 1} exists; older rows of the last day may be missing"
        )
    if oldest is None or index >= count:
        # an exhausted feed is normal on a quiet league's daily run: warn when a page that should
        # hold rows is empty, or when the caller asked for a day it does not reach
        short = oldest is None or (strict and oldest.date() > since)
        ran_out = f"the feed ran out at page {index} of {count} before since_date={since}; older rows may be missing"
        return True, ran_out if short else None
    if earlier + read >= max_pages:
        return True, (
            f"stopped at max_pages={max_pages} with the oldest row on {oldest.date()}, not yet before "
            f"since_date={since}; raise max_pages to reach it"
        )
    return False, None


def _year_pages(
    read_page: Callable[[int], Any], first: Any, parse: Callable[[Any], pl.DataFrame], since: date, **stop_args: Any
) -> tuple[list[pl.DataFrame], str | None]:
    """One calendar year's pages from its page 1 (``first``) back to ``since``, and any warning."""
    raw, pages = first, [parse(first)]
    while True:
        stop, note = _pager_stop(raw, pages, since, **stop_args)
        if stop:
            return pages, note
        try:
            raw = read_page(len(pages) + 1)
        except (AssetFetchError, NoDataError, ValueError) as exc:  # ValueError: HTTP 400 / 422
            return pages, (
                f"page {len(pages) + 1} of {_mapping(raw).get('pageCount')} failed; keeping the {len(pages)} read. "
                f"Error: {exc}"
            )
        pages.append(parse(raw))


def _transaction_pages(
    slug: str, url: str, stamp: date, since_date: date | None, max_pages: int, request_delay: float
) -> pl.DataFrame:
    """One league's transactions, newest calendar year first, back to ``since_date``.

    ESPN files the feed by calendar year: the default request answers for the current year only and
    ends at January 1, and ``season=<year>`` answers for an earlier one (checked 2026-12-25).
    """

    def _read(year: int | None, page: int) -> Any:
        # the newest year's page 1 is the bare request; page=2.. verified 2026-12-15
        params = (
            {"limit": _TRANSACTION_PAGE} | ({"season": year} if year else {}) | ({"page": page} if page > 1 else {})
        )
        return _get(url, params=params)

    def _later(year: int | None, page: int) -> Any:
        if request_delay > 0:
            time.sleep(request_delay)
        return _read(year, page)

    def _parse(raw: Any) -> pl.DataFrame:
        return parse_transactions_snapshot(raw, league=slug, as_of_date=stamp)

    first = _read(None, 1)
    newest = _as_int(_mapping(_mapping(first).get("requestedYear")).get("year")) or stamp.year
    since = since_date or stamp - timedelta(days=1)
    # a January snapshot reads December's newest page too: ESPN posts moves days late, and through
    # the rest of the year page 1 reaches back weeks
    oldest_year = min(since.year, newest - 1 if stamp.year == newest and stamp.month == 1 else newest)
    frames: list[pl.DataFrame] = []
    for year in range(newest, oldest_year - 1, -1):
        if year < newest:
            try:
                if len(frames) >= max_pages:
                    raise AssetFetchError(f"max_pages={max_pages} was already read")
                first = _later(year, 1)
            except (AssetFetchError, NoDataError, ValueError) as exc:
                warnings.warn(
                    f"espn_transactions_snapshot({slug}): the {year} feed was not read, so moves before "
                    f"{year + 1}-01-01 may be missing. Error: {exc}",
                    stacklevel=5,
                )
                break
        pages, note = _year_pages(
            partial(_later, year if year < newest else None),
            first,
            _parse,
            max(since, date(year, 1, 1)) if year > oldest_year else since,
            strict=since_date is not None and year == oldest_year,
            max_pages=max_pages,
            earlier=len(frames),
        )
        frames += pages
        if note:
            # one year's trouble does not cost the earlier year: its own check above covers max_pages
            warnings.warn(f"espn_transactions_snapshot({slug}): {note}", stacklevel=5)
    return pl.concat(frames, how="vertical").unique(
        subset=["transaction_key", "description"], keep="first", maintain_order=True
    )


@overload
def espn_transactions_snapshot(
    leagues: str | Sequence[str] = ESPN_TRANSACTION_LEAGUES,
    *,
    as_of_date: date | None = None,
    since_date: date | None = None,
    max_pages: int = 20,
    request_delay: float = 1.5,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def espn_transactions_snapshot(
    leagues: str | Sequence[str] = ESPN_TRANSACTION_LEAGUES,
    *,
    as_of_date: date | None = None,
    since_date: date | None = None,
    max_pages: int = 20,
    request_delay: float = 1.5,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


@overload
def espn_transactions_snapshot(
    leagues: str | Sequence[str] = ESPN_TRANSACTION_LEAGUES,
    *,
    as_of_date: date | None = None,
    since_date: date | None = None,
    max_pages: int = 20,
    request_delay: float = 1.5,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame: ...


def espn_transactions_snapshot(
    leagues: str | Sequence[str] = ESPN_TRANSACTION_LEAGUES,
    *,
    as_of_date: date | None = None,
    since_date: date | None = None,
    max_pages: int = 20,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Fetch the league ``transactions`` feed (500 rows a page) for one or more leagues.

    Usually one request per league: page 1 spans weeks (NFL 40 days on 2026-12-15). While a
    page's oldest row is not yet older than ``since_date`` and the feed's ``pageIndex`` is below
    its ``pageCount``, the next page is read too, up to ``max_pages``, so a snapshot reads back
    to ``since_date`` (after an outage, pass the last day collected) or warns that it could not.
    ESPN files the feed by calendar year, so the default request ends at January 1. An older
    ``since_date`` reads the earlier years too, and every January snapshot also reads the newest
    page of the year before, where late-December moves are. Requests (leagues and pages) are
    sequential, ``request_delay`` apart.
    A failed later page keeps the pages already read, with a warning. Pages that overlap are
    deduped on ``transaction_key`` and ``description``.

    Args:
        leagues: One league slug or a sequence; defaults to :data:`ESPN_TRANSACTION_LEAGUES`.
        as_of_date: Observation date stamped on every row; defaults to today (UTC).
        since_date: Oldest transaction date the snapshot must reach; defaults to the day
            before ``as_of_date``.
        max_pages: Most pages read per league, all years together (a hard cap; NFL had 6 for 2026
            on 2026-12-15).
        request_delay: Seconds to sleep between requests (leagues and pages).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One frame with :data:`TRANSACTION_SNAPSHOT_SCHEMA`'s columns, long over league.

    Warns:
        UserWarning: A later page failed, or a page that needed a successor had no
            ``pageIndex`` / ``pageCount``, or a ``pageIndex`` that did not advance, or
            ``max_pages`` or the feed itself ran out before ``since_date``, or page 1 gave no
            dated row though the feed counts some, or an earlier year's feed could not be read.

    Raises:
        ValueError: If a league slug is not one ESPN snapshots know, or ``max_pages`` is below
            1 (before any request).
            Also the last error when no request succeeded and it was an HTTP 400 / 422.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Today's ledger rows for every league::

            from sportsdataverse.espn_daily_snapshots import espn_transactions_snapshot
            df = espn_transactions_snapshot()

    See Also:
        * `nflreadpy`_ -- the NFL sister package
        * `hoopR`_ -- the R men's-basketball sister package

    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    if max_pages < 1:
        raise ValueError(f"espn_transactions_snapshot: max_pages must be >= 1, got {max_pages}")
    slugs = _slugs(leagues)
    stamp = as_of_date or datetime.now(timezone.utc).date()
    paths = {slug: _espn_path(slug, "espn_transactions_snapshot", ESPN_TRANSACTION_LEAGUES) for slug in slugs}

    def _one(slug: str) -> pl.DataFrame:
        sport, path = paths[slug]
        return _transaction_pages(
            slug, f"{_SITE}/{sport}/{path}/transactions", stamp, since_date, max_pages, request_delay
        )

    frames = _gather(slugs, _one, request_delay=request_delay, label="espn_transactions_snapshot")
    return _frame(frames, TRANSACTION_SNAPSHOT_SCHEMA, return_as_pandas)


class CoachesSkippedWarning(UserWarning):
    """Some coach ``$ref`` fetches failed and those coaches are missing from the snapshot.

    Attributes:
        league: League slug.
        coaches_skipped: How many coaches were skipped.
        coaches_total: How many the list named.
        skipped_refs: The ``$ref`` URLs that failed.
        last_error: The last failure.
    """

    def __init__(self, league: str, skipped_refs: list[str], coaches_total: int, last_error: Exception) -> None:
        self.league = league
        self.skipped_refs = skipped_refs
        self.coaches_skipped = len(skipped_refs)
        self.coaches_total = coaches_total
        self.last_error = last_error
        super().__init__(
            f"espn_coaches_snapshot({league}): coaches_skipped={self.coaches_skipped} of {coaches_total}; "
            f"kept the other {coaches_total - self.coaches_skipped}. Last error: {last_error}. "
            f"Skipped: {', '.join(skipped_refs)}"
        )

    def __reduce__(self) -> tuple[Any, ...]:
        return type(self), (self.league, self.skipped_refs, self.coaches_total, self.last_error)


@overload
def parse_coaches_snapshot(
    coaches: Sequence[Mapping[str, Any]] | None,
    *,
    league: str,
    season: int | None = None,
    as_of_date: date | None = None,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def parse_coaches_snapshot(
    coaches: Sequence[Mapping[str, Any]] | None,
    *,
    league: str,
    season: int | None = None,
    as_of_date: date | None = None,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


@overload
def parse_coaches_snapshot(
    coaches: Sequence[Mapping[str, Any]] | None,
    *,
    league: str,
    season: int | None = None,
    as_of_date: date | None = None,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame: ...


def parse_coaches_snapshot(
    coaches: Sequence[Mapping[str, Any]] | None,
    *,
    league: str,
    season: int | None = None,
    as_of_date: date | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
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

            from sportsdataverse.espn_daily_snapshots import parse_coaches_snapshot
            df = parse_coaches_snapshot([coach], league="nfl", season=2026)
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: list[dict[str, Any]] = []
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


def _coach_frames(league: str, season: int, refs: list[str], stamp: date, delay: float) -> list[pl.DataFrame]:
    """Each coach ``$ref`` as a one-row frame; failed ones end up in one ``CoachesSkippedWarning``."""
    frames: list[pl.DataFrame] = []
    skipped: list[str] = []
    last: Exception | None = None
    for ref in refs:
        if delay > 0:
            time.sleep(delay)  # after the list, then between dereferences
        try:
            frame = parse_coaches_snapshot([_get(ref)], league=league, season=season, as_of_date=stamp)
            if frame["coach_id"].null_count() or frame.is_empty():
                raise NoDataError(f"{ref} answered no coach id")  # an empty 204 body, say
            frames.append(frame)
        except (AssetFetchError, NoDataError, ValueError) as exc:  # ValueError: HTTP 400 / 422 on that ref
            skipped.append(ref)
            last = exc
    if last is not None:
        if not frames:
            raise last
        warnings.warn(CoachesSkippedWarning(league, skipped, len(refs), last), stacklevel=3)
    return frames


@overload
def espn_coaches_snapshot(
    league: str,
    *,
    season: int | None = None,
    as_of_date: date | None = None,
    request_delay: float | None = None,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def espn_coaches_snapshot(
    league: str,
    *,
    season: int | None = None,
    as_of_date: date | None = None,
    request_delay: float | None = None,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


@overload
def espn_coaches_snapshot(
    league: str,
    *,
    season: int | None = None,
    as_of_date: date | None = None,
    request_delay: float | None = None,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame: ...


def espn_coaches_snapshot(
    league: str,
    *,
    season: int | None = None,
    as_of_date: date | None = None,
    request_delay: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Fetch a season's head coaches: the Core v2 list, then each coach's ``$ref`` in turn.

    The list is ``$ref``-only, so a league costs one request per coach plus the list (NFL 33,
    MBB 382 on 2026-12-15). The dereferences run **sequentially**, ``request_delay`` apart,
    because Core v2 answers aggressive polling with 403. A coach whose fetch fails for any
    reason (an HTTP 400 included) is skipped and the rest are kept; one
    :class:`CoachesSkippedWarning` carries the ``coaches_skipped`` count and the failed refs.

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
        CoachesSkippedWarning: Some coach dereferences failed; the snapshot keeps the rest.
        UserWarning: The list reports more coaches (``count``) than it returned, so the
            snapshot is incomplete, or it answered no coach list at all.

    Raises:
        ValueError: If the league slug is not one ESPN snapshots know (before any request), or
            the season lookup or the coach list answered HTTP 400 / 422, or every dereference
            did (the last error).
        AssetFetchError: The season lookup or the coach list failed, the league object had no
            ``season.year``, or every dereference failed (the last error is raised).
            ``NoDataError`` when it was a 404 or an empty answer.

    Example:
        This season's NFL head coaches::

            from sportsdataverse.espn_daily_snapshots import espn_coaches_snapshot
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
    if not refs and (items or not isinstance(_mapping(listing).get("items"), list)):
        warnings.warn(f"espn_coaches_snapshot({league}): the answer held no coach refs", stacklevel=2)
    frames = _coach_frames(league, year, refs, stamp, delay)
    return _frame(frames, COACH_SNAPSHOT_SCHEMA, return_as_pandas)


@overload
def parse_futures_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    season: int | None = None,
    as_of_date: date | None = None,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def parse_futures_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    season: int | None = None,
    as_of_date: date | None = None,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


@overload
def parse_futures_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    season: int | None = None,
    as_of_date: date | None = None,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame: ...


def parse_futures_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    season: int | None = None,
    as_of_date: date | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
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

            from sportsdataverse.espn_daily_snapshots import parse_futures_snapshot
            df = parse_futures_snapshot(payload, league="nfl", season=2026)
            df.filter(pl.col("future_name") == "NFL - Super Bowl Winner")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: list[dict[str, Any]] = []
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


@overload
def espn_futures_snapshot(
    leagues: str | Sequence[str] = ESPN_FUTURES_LEAGUES,
    *,
    season: int | None = None,
    as_of_date: date | None = None,
    request_delay: float | None = None,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def espn_futures_snapshot(
    leagues: str | Sequence[str] = ESPN_FUTURES_LEAGUES,
    *,
    season: int | None = None,
    as_of_date: date | None = None,
    request_delay: float | None = None,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


@overload
def espn_futures_snapshot(
    leagues: str | Sequence[str] = ESPN_FUTURES_LEAGUES,
    *,
    season: int | None = None,
    as_of_date: date | None = None,
    request_delay: float | None = None,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame: ...


def espn_futures_snapshot(
    leagues: str | Sequence[str] = ESPN_FUTURES_LEAGUES,
    *,
    season: int | None = None,
    as_of_date: date | None = None,
    request_delay: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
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
            Also the last error when no request succeeded and it was an HTTP 400 / 422.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        Today's NFL and NBA futures::

            from sportsdataverse.espn_daily_snapshots import espn_futures_snapshot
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


@overload
def parse_event_odds_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def parse_event_odds_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


@overload
def parse_event_odds_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame: ...


def parse_event_odds_snapshot(
    payload: Mapping[str, Any] | None,
    *,
    league: str,
    as_of_date: date | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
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

            from sportsdataverse.espn_daily_snapshots import parse_event_odds_snapshot
            df = parse_event_odds_snapshot(payload, league="nba")
    """
    stamp = as_of_date or datetime.now(timezone.utc).date()
    rows: list[dict[str, Any]] = []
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


@overload
def espn_event_odds_snapshot(
    leagues: str | Sequence[str] = ESPN_EVENT_ODDS_LEAGUES,
    *,
    start_date: date | None = None,
    days: int = 7,
    as_of_date: date | None = None,
    request_delay: float = 1.5,
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def espn_event_odds_snapshot(
    leagues: str | Sequence[str] = ESPN_EVENT_ODDS_LEAGUES,
    *,
    start_date: date | None = None,
    days: int = 7,
    as_of_date: date | None = None,
    request_delay: float = 1.5,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


@overload
def espn_event_odds_snapshot(
    leagues: str | Sequence[str] = ESPN_EVENT_ODDS_LEAGUES,
    *,
    start_date: date | None = None,
    days: int = 7,
    as_of_date: date | None = None,
    request_delay: float = 1.5,
    return_as_pandas: bool,
) -> pl.DataFrame | pd.DataFrame: ...


def espn_event_odds_snapshot(
    leagues: str | Sequence[str] = ESPN_EVENT_ODDS_LEAGUES,
    *,
    start_date: date | None = None,
    days: int = 7,
    as_of_date: date | None = None,
    request_delay: float = 1.5,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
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
            Also the last error when no request succeeded and it was an HTTP 400 / 422.
        AssetFetchError: Every request failed (the last error is raised; when only some fail,
            one warning names them and the rest are kept). ``NoDataError`` when it was a 404.

    Example:
        This week's NFL lines::

            from sportsdataverse.espn_daily_snapshots import espn_event_odds_snapshot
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
