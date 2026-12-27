"""Build ``{league}_game_weather_{season}.parquet``: the weather during each outdoor football, MLB and NHL game.

Three rows per game, the first being its start, the last its end (:data:`SLICES_OF`): ``kickoff``, ``q3`` (the first
play of the second half) and ``final`` in football, ``first_pitch``, ``inning_5`` and ``final`` in baseball,
``puck_drop``, ``period_2`` and ``final`` in hockey. The weather is read from free sources that allow commercial use
(:data:`sportsdataverse.venues.weather.ATTRIBUTION`):

* **Where:** ``load_game_locations`` with ``load_espn_venues`` (``tools/data/mlb_venues.csv`` for MLB). A game at a site
  the venue table cannot place gets no rows. For the NFL, nflverse's schedule says game by game whether the roof was
  open, and its word beats the venue table's, which only fills the games it has no roof for. College games in an indoor
  venue are left out: nobody records whether a retractable roof was open. MLB writes "Roof Closed" or "Dome" as the
  weather of each game played under one (:func:`mlb_games`). The NHL's outdoor games are the ones whose venue is not
  indoor, plus :data:`OPENED_ROOFS`.
* **When:** the plays' own clock (``wallclock`` in the ESPN play-by-play releases, 2014 on). ESPN's clock is wrong in
  three ways that :func:`play_times` undoes. Plays after midnight UTC often carry the day before, plays with no clock
  carry midnight, and 2014 to 2016 are off by New York's UTC offset (:data:`CLOCK_SHIFT`). A moment without a usable
  clock takes the league's typical time after the last one that has it, or after the scheduled kickoff
  (:data:`TYPICAL`), and ``time_source`` says so. Most overtimes have none, so those games end no earlier than the
  last play that has one. MLB's plays carry a full UTC timestamp from 2010 on (:func:`mlb_times`), and the NHL's
  official report gives the local time every period began and ended (:func:`nhl_times`).
* **What:** the nearest US airport's report within :data:`NEAR` of that moment, else the next nearest of
  :data:`STATIONS` airports within 50 km, else (and always abroad) ERA5 reanalysis at the venue. An airport whose
  readings its neighbours contradict is passed over (:data:`TEMP_APART`).

An empty ``precip_mm`` means the airport reported no amount, not that it was dry: in 2008 the archive leaves 84% of
reports without one, in 2014 and later almost none.

An observation is what happened, never a pregame model feature: ``weather_kind`` is always ``observed``.

Each NFL season is compared with the kickoff temperatures of nflverse's schedule (:func:`agreement`), a source the build
does not use for weather. A season that disagrees is not written and the run ends red: a clock hours off or an airport
in the wrong state shows up there. An MLB season is held to the temperature MLB itself reports for each game in the
same way. No such record exists for college games, which take the same path, nor for the NHL's few a season. College
games were checked once against ERA5 (24 games each of 2015 and 2023, 2026-12-23): 1.6 to 2.7 °F apart on average at
kickoff and at the end, 5.7 to 7.8 °F with the clock moved five hours either way.

Run::

    uv run python -m tools.build_game_weather --out build/game_weather --league nfl --season 2023
    uv run python -m tools.build_game_weather --out build/game_weather --current --upload
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import math
import re
import sys
import time
from functools import lru_cache
from pathlib import Path
from typing import Final

import polars as pl

from sportsdataverse._codegen_runtime import _read_release_parquet, _text_body, _transport_errors
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mlb import mlb_schedule
from sportsdataverse.nfl import load_nfl_schedule
from sportsdataverse.release import DEFAULT_REPO
from sportsdataverse.venues import load_espn_venues, load_game_locations
from sportsdataverse.venues import weather as wx
from tools.build_game_locations import current_season, own_venues, upload

RELEASES: Final = f"https://github.com/{DEFAULT_REPO}/releases/download"
TAG: Final = "game_weather"
NOTES: Final = (
    "Weather at the start, around the middle and at the end of outdoor college football, NFL, MLB and NHL games:"
    " airport reports near the stadium in the US, ERA5 reanalysis elsewhere. Observed after the fact, so not a"
    " pregame forecast. Built by sportsdataverse-py's tools/build_game_weather.py.\n\n"
    + wx.ATTRIBUTION["metar_station"]
    + "\n\n"
    + wx.ATTRIBUTION["era5_reanalysis"].format(year=f"2006-{dt.date.today():%Y}")
)
#: Each league's first season: the first NFL season ``load_game_locations`` covers, and the first college season whose
#: plays carry a clock (earlier college kickoff times are often placeholders). MLB's plays have none in 2001, 2004 and
#: 2008, and all of them do from 2010 on. The NHL's first is the first ``load_game_locations`` covers.
FIRST_SEASONS: Final[dict[str, int]] = {"cfb": 2014, "nfl": 2006, "mlb": 2010, "nhl": 2011}
LEAGUES: Final = ("cfb", "nfl", "mlb", "nhl")
SLICES: Final = ("kickoff", "q3", "final")
#: Each league's three moments: the start, the first play of the second half, fifth inning or second period, the end.
SLICES_OF: Final[dict[str, tuple[str, str, str]]] = {
    "cfb": SLICES,
    "nfl": SLICES,
    "mlb": ("first_pitch", "inning_5", "final"),
    "nhl": ("puck_drop", "period_2", "final"),
}
#: First season whose plays carry a clock (checked 2026-12-23: 2010 to 2013 have none).
CLOCK_FROM: Final = 2014
#: Minutes from the scheduled start to each slice, for a game without play clocks: the medians of the games that
#: have them (9,985 college and 3,248 NFL games, 2014 to 2025, measured 2026-12-23; MLB games of 2010 to 2022 and the
#: NHL's 40 outdoor games to October 2026, measured 2026-12-25).
TYPICAL: Final[dict[str, dict[str, int]]] = {
    "cfb": {"kickoff": 6, "q3": 118, "final": 205},
    "nfl": {"kickoff": 2, "q3": 101, "final": 187},
    "mlb": {"first_pitch": 1, "inning_5": 80, "final": 184},
    "nhl": {"puck_drop": 22, "period_2": 82, "final": 184},
}
#: How many times New York's UTC offset is wrongly added to a season's clocks: 2014 and 2015 college clocks are New
#: York's own time labelled UTC, and 2016 college and 2014 to 2016 NFL clocks were converted twice. It is one habit a
#: season: of 2,565 college and 801 NFL games in those years, 3 disagree (measured 2026-12-23).
CLOCK_SHIFT: Final[dict[tuple[str, int], int]] = {
    ("cfb", 2014): -1,
    ("cfb", 2015): -1,
    ("cfb", 2016): 1,
    ("nfl", 2014): 1,
    ("nfl", 2015): 1,
    ("nfl", 2016): 1,
}
#: Minutes a play may sit from its period's median clock. Under the four or five hours of a missed conversion.
STRAY: Final = 180.0
#: Minutes the kickoff may sit from its schedule, and the other slices from the kickoff. The upper ends allow a
#: lightning delay; the lower end of the kickoff a game moved forward.
PLAUSIBLE: Final[dict[str, tuple[int, int]]] = {"kickoff": (-180, 720), "q3": (60, 480), "final": (120, 600)}
#: The same for MLB. Its own record of the first pitch bears out none of the first plays logged more than half an hour
#: early (18 games of 2010 to 2026, measured 2026-12-25), and no complete game took under 75 minutes.
MLB_PLAUSIBLE: Final[dict[str, tuple[int, int]]] = {
    "first_pitch": (-30, 720),
    "inning_5": (30, 480),
    "final": (75, 600),
}
#: What MLB writes as the weather of a game under a closed roof. In 2010 to 2026 every game in a dome has one, no game
#: in an open park has, and 4,923 of 8,360 in a park with a retractable roof have (measured 2026-12-25).
MLB_ROOFED: Final = ("Roof Closed", "Dome")
#: MLB's names for the places whose airports are in the US archive.
MLB_COUNTRIES: Final = {"USA": "US", "Puerto Rico": "PR"}
#: NHL games in a building with a retractable roof that was open: the Winter Classics of 2024 (Seattle) and 2026 (Miami).
OPENED_ROOFS: Final = (2023020573, 2025020641)
NHL_REPORT: Final = "https://www.nhl.com/scores/htmlreports/{years}/PL{game}.HTM"
#: UTC offset in hours of each zone the NHL's reports name.
NHL_ZONES: Final = {
    f"{zone}{light}T": hours + (light == "D")
    for zone, hours in {"A": -4, "E": -5, "C": -6, "M": -7, "P": -8}.items()
    for light in "SD"
}
#: Times of day ESPN writes for a play with no clock: midnight, in UTC or (before about 2018) in New York.
NO_CLOCK: Final = [dt.time(0), dt.time(4), dt.time(5)]
#: Farthest a report may be from the moment it stands for. Airports report hourly.
NEAR: Final = dt.timedelta(minutes=45)
#: Share of an NFL season's kickoff temperatures that must be within 5 °F of nflverse's, and of an MLB season's of MLB's.
AGREE: Final = 0.9
#: Compared games from which a season is held to :data:`AGREE` itself (a full one has 189 to 214). With fewer, one or
#: two misses put a sound season under it (2014 on 17 of its 60 dates), so it is refused only when a source that
#: agrees :data:`AGREE` of the time would do as badly less than once in a hundred.
FULL_SEASON: Final = 150
CHANCE: Final = 0.01
#: How far an airport may be from the median of the (three or more) airports near a stadium, in °C and knots, before
#: its readings are taken as broken and it is left out of the game. 99.9% of 6,134 readings are within 6.7 °C and
#: 11 knots; beyond are a Miami University airport 10 °C too warm all day and winds typed ten times too high
#: (measured 2026-12-23).
TEMP_APART: Final = 7.0
WIND_APART: Final = 25.0
#: A steady wind this strong (knots) always gusts higher; without a higher gust in the report it is a typing error.
GUSTS_FROM: Final = 40.0
#: How far from its usual minute an airport's hourly report can come and still be the one that closes the hour.
OFF_THE_HOUR: Final = dt.timedelta(minutes=10)
#: ERA5 reaches the store about a week late. Only an hour newer than this may be missing from it.
ERA5_LAG: Final = dt.timedelta(days=21)
#: Airports asked per stadium, nearest first, and how far they may be from it.
STATIONS: Final = 4
MAX_STATION_KM: Final = 50.0
#: Airports per request: one request covers every game of a day, and IEM takes one a second.
BATCH: Final = 200
#: Seconds left after each of IEM's answers, and after it says 429 (too many requests), up to :data:`TRIES` times. It
#: allows about one request a second; a gap of one second from start to start still drew a 429 after 200 requests.
PAUSE: Final = 2.0
COOL_DOWN: Final = 60.0
TRIES: Final = 5
_KT_TO_KPH: Final = 1.852
_IN_TO_MM: Final = 25.4
_UTC = pl.Datetime("us", "UTC")

SCHEMA: Final[dict[str, pl.DataType]] = {
    "game_id": pl.Int64(),
    "season": pl.Int64(),
    "slice": pl.String(),
    "time_utc": _UTC,
    "time_source": pl.String(),
    "venue_id": pl.Int64(),
    "roof": pl.String(),
    "temp_c": pl.Float64(),
    "humidity_pct": pl.Float64(),
    "wind_kph": pl.Float64(),
    "wind_dir_deg": pl.Float64(),
    "gust_kph": pl.Float64(),
    "precip_mm": pl.Float64(),
    "wx_codes": pl.String(),
    "weather_source": pl.String(),
    "weather_kind": pl.String(),
    "station": pl.String(),
    "distance_km": pl.Float64(),
    "observed_at": _UTC,
}


def _minutes(later: str, earlier: str) -> pl.Expr:
    return (pl.col(later) - pl.col(earlier)).dt.total_seconds() / 60


def play_times(plays: pl.DataFrame, games: pl.DataFrame, shift: int = 0) -> pl.DataFrame:
    """Each game's kickoff, second-half and final times from its plays' clocks.

    Only the time of day of a clock is trusted: each play is put on the day that follows three hours before the
    scheduled kickoff. A slice is the first or last play of its period, among the plays within :data:`STRAY` of that
    period's median clock, so one play logged hours off cannot move it. The last period is the last one played, clock or
    no clock: overtime without a usable clock leaves ``final`` null, never the end of regulation.

    Args:
        plays: ``game_id``, ``period``, ``wallclock`` (ISO text, UTC as ESPN labels it), one row per play.
        games: ``game_id``, ``start_utc``.
        shift: how many times New York's UTC offset was wrongly added to the clocks (:data:`CLOCK_SHIFT`).

    Returns:
        pl.DataFrame: ``game_id``, ``kickoff``, ``q3``, ``final`` and ``last``, the latest play with a usable clock in
        any period. One outside :data:`PLAUSIBLE` is null.
    """
    day, lead = 1440.0, 180.0
    clock = pl.col("wallclock").str.to_datetime("%Y-%m-%dT%H:%M:%SZ", time_unit="us", time_zone="UTC", strict=False)
    ny = pl.col("start_utc").dt.convert_time_zone("America/New_York")
    offset = (ny.dt.base_utc_offset() + ny.dt.dst_offset()).dt.total_minutes()
    timed = (
        plays.with_columns(clock.alias("_w"), _last=pl.col("period") == pl.col("period").max().over("game_id"))
        .filter(~pl.col("_w").dt.time().is_in(NO_CLOCK))
        .join(games.select("game_id", "start_utc"), on="game_id", how="inner")
        .with_columns(((_minutes("_w", "start_utc") + shift * offset + lead) % day - lead).alias("_m"))
        .filter((pl.col("_m") - pl.col("_m").median().over("game_id", "period")).abs() <= STRAY)
    )
    out = timed.group_by("game_id").agg(
        pl.col("start_utc").first(),
        pl.col("_m").filter(pl.col("period") == 1).min().alias("kickoff"),
        pl.col("_m").filter(pl.col("period") == 3).min().alias("q3"),
        pl.col("_m").filter(pl.col("_last"), pl.col("period") >= 4).max().alias("final"),
        pl.col("_m").max().alias("last"),
    )
    since = {"kickoff": pl.lit(0.0), "q3": pl.col("kickoff"), "final": pl.col("kickoff"), "last": pl.col("kickoff")}
    return out.select(
        "game_id",
        *(
            pl.when((pl.col(s) - since[s]).is_between(*PLAUSIBLE["final" if s == "last" else s]))
            .then(pl.col("start_utc") + pl.duration(seconds=(pl.col(s) * 60).round().cast(pl.Int64)))
            .alias(s)
            for s in since
        ),
    )


def mlb_times(plays: pl.DataFrame, games: pl.DataFrame) -> pl.DataFrame:
    """Each game's first pitch, first play of the fifth inning and last play, from its plays' own UTC times.

    Two faults of MLB's clock are left out: a start several plays of a game share (222 games of 2011, mostly an hour
    or more before the game) and a play more than :data:`STRAY` minutes from its inning's median. A game with one
    moment outside :data:`MLB_PLAUSIBLE` has a clock that is off as a whole, so it keeps none of its times.

    Args:
        plays: ``game_id``, ``inning``, ``start_time``, ``end_time`` (ISO text, UTC), one row per plate appearance.
        games: ``game_id``, ``start_utc``.

    Returns:
        pl.DataFrame: ``game_id``, ``first_pitch``, ``inning_5``, ``final`` and ``last`` (the same as ``final``).
    """
    start, middle, final = SLICES_OF["mlb"]
    timed = (
        plays.with_columns(
            pl.col(c).str.to_datetime(time_unit="us", time_zone="UTC", strict=False) for c in ("start_time", "end_time")
        )
        .filter(pl.col("start_time").is_not_null(), ~pl.struct("game_id", "start_time").is_duplicated())
        .join(games.select("game_id", "start_utc"), on="game_id", how="inner")
        .with_columns(_minutes("start_time", "start_utc").alias("_s"), _minutes("end_time", "start_utc").alias("_e"))
        .with_columns(pl.col("_s").median().over("game_id", "inning").alias("_usual"))
        .filter((pl.col("_s") - pl.col("_usual")).abs() <= STRAY, (pl.col("_e") - pl.col("_usual")).abs() <= STRAY)
    )
    return (
        timed.group_by("game_id")
        .agg(
            pl.col("start_utc").first(),
            pl.col("_s").filter(pl.col("inning") == 1).min().alias(start),
            pl.col("_s").filter(pl.col("inning") == 5).min().alias(middle),
            pl.col("_e").max().alias(final),
        )
        .filter(
            pl.col(start).is_between(*MLB_PLAUSIBLE[start]),
            (pl.col(middle) - pl.col(start)).is_between(*MLB_PLAUSIBLE[middle]),
            (pl.col(final) - pl.col(start)).is_between(*MLB_PLAUSIBLE[final]),
        )
        .select(
            "game_id",
            *(
                (pl.col("start_utc") + pl.duration(seconds=(pl.col(s) * 60).round().cast(pl.Int64))).alias(s)
                for s in (start, middle, final)
            ),
        )
        .with_columns(pl.col(final).alias("last"))
    )


def nhl_periods(report: str, start: dt.datetime) -> list[dt.datetime]:
    """When each period of a game began and ended, in UTC, from its official play-by-play report.

    The report writes local time with its zone and no AM or PM ("Period Start- Local time: 8:17 EST"). The first is
    the one within an hour before or eleven after the schedule; each later one is the next time a clock reads so.
    """
    said = re.findall(r"Period (?:Start|End)- Local time: (\d+):(\d\d) (\w+)", report)
    out: list[dt.datetime] = []
    for hour, minute, zone in said:
        if zone not in NHL_ZONES:
            raise ValueError(f"the game's report gives its times in {zone}, which NHL_ZONES does not have")
        utc = (int(hour) - NHL_ZONES[zone]) * 60 + int(minute)
        since = out[-1] if out else start - dt.timedelta(hours=1)
        out.append(since + dt.timedelta(minutes=(utc - since.hour * 60 - since.minute) % 720))
    return out


def nhl_times(games: pl.DataFrame) -> pl.DataFrame:
    """Each game's puck drop, start of the second period and end, from its official report; none without a report."""
    rows = []
    for game_id, start in games.select("game_id", "start_utc").iter_rows():
        year, game = divmod(game_id, 1_000_000)
        url = NHL_REPORT.format(years=f"{year}{year + 1}", game=f"{game:06d}")
        try:
            with _transport_errors(url):
                report = _text_body(wx.download(url=url), url, html=True)
        except NoDataError:
            continue
        periods = nhl_periods(report, start)
        if not periods:  # an error page, or a report written another way: neither says the game has no report
            raise AssetFetchError(f"{url} answered with a page that gives no period times")
        # three periods, each with its end; a report cut short does not say when the game ended
        if len(periods) >= 6 and len(periods) % 2 == 0:
            rows.append((game_id, periods[0], periods[2], periods[-1], periods[-1]))
    return pl.DataFrame(
        rows, schema={"game_id": pl.Int64} | {s: _UTC for s in (*SLICES_OF["nhl"], "last")}, orient="row"
    )


def slices(league: str, games: pl.DataFrame, times: pl.DataFrame | None) -> pl.DataFrame:
    """Three rows per game: ``slice``, ``time_utc`` and ``time_source`` (``play_clock``, ``game_report`` or ``typical``).

    A slice without a clock is :data:`TYPICAL` minutes after the last earlier one that has it, so a delayed kickoff
    moves the rest of the game too. The end is never put before a play whose clock is known: ESPN logs most overtimes
    without one, and they start after a regulation that has it. Midnight in New York is how ESPN writes a kickoff
    nobody announced, and also 6 pm in Hawaii: a game scheduled then counts only when its plays say when it began.
    """
    typical, names = TYPICAL[league], SLICES_OF[league]
    clock = "game_report" if league == "nhl" else "play_clock"
    if times is None:
        clocked = games.with_columns(pl.lit(None, _UTC).alias(s) for s in (*names, "last"))
    else:
        clocked = games.join(times, on="game_id", how="left", validate="1:1")
    unannounced = pl.col("start_utc").dt.convert_time_zone("America/New_York").dt.time() == dt.time(0)
    clocked = clocked.filter(~unannounced | pl.col(names[0]).is_not_null())
    long = []
    for i, name in enumerate(names):
        earlier = [pl.col(e) + pl.duration(minutes=typical[name] - typical[e]) for e in reversed(names[:i])]
        scheduled = pl.col("start_utc") + pl.duration(minutes=typical[name])
        typically = pl.coalesce(*earlier, scheduled)
        if name == "final":
            typically = pl.max_horizontal(typically, "last")
        source = pl.when(pl.col(name).is_not_null()).then(pl.lit(clock)).otherwise(pl.lit("typical"))
        long.append(
            clocked.select(
                *games.columns,
                pl.lit(name).alias("slice"),
                pl.coalesce(name, typically).alias("time_utc"),
                source.alias("time_source"),
            )
        )
    return pl.concat(long)


def nfl_roofs(season: int) -> pl.DataFrame:
    """``game_id`` (ESPN's) and nflverse's ``roof``: ``outdoors``, ``open``, ``closed`` or ``dome``."""
    sched = load_nfl_schedule([season])
    assert isinstance(sched, pl.DataFrame)
    return sched.select(pl.col("espn").cast(pl.Int64).alias("game_id"), "roof").drop_nulls().unique("game_id")


@lru_cache(maxsize=1)
def mlb_games(season: int) -> pl.DataFrame:
    """What MLB's schedule says of each played game: ``game_id``, ``roof``, ``country``, ``temp`` (°F).

    ``roof`` is ``closed`` for a game under one (:data:`MLB_ROOFED`), ``open`` in a park with a retractable roof and
    ``outdoors`` in the others. A suspended game, finished on another day, is left out.
    """
    fields = (
        "dates,games,gamePk,resumeDate,resumedFrom,status,detailedState,venue,location,country,fieldInfo,roofType,"
        "weather,condition,temp"
    )
    said = mlb_schedule(
        season=season, game_type="R,F,D,L,W", hydrate="weather,venue(location,fieldInfo)", fields=fields
    )
    listed = [game for day in said["dates"] for game in day["games"]]
    suspended = {g["gamePk"] for g in listed if g.get("resumeDate") or g.get("resumedFrom")}
    rows = []
    for g in listed:
        condition, temp = g.get("weather", {}).get("condition"), g.get("weather", {}).get("temp")
        if (
            g["status"]["detailedState"] not in ("Final", "Completed Early")
            or g["gamePk"] in suspended
            or condition is None
        ):
            continue
        retractable = g["venue"]["fieldInfo"]["roofType"] == "Retractable"
        roof = "closed" if condition in MLB_ROOFED else "open" if retractable else "outdoors"
        country = g["venue"]["location"]["country"]
        rows.append((g["gamePk"], roof, MLB_COUNTRIES.get(country, country), float(temp) if temp else None))
    schema = {"game_id": pl.Int64, "roof": pl.String, "country": pl.String, "temp": pl.Float64}
    return pl.DataFrame(rows, schema=schema, orient="row").unique("game_id", keep="last", maintain_order=True)


def outdoor_games(league: str, season: int) -> pl.DataFrame:
    """The season's games under the sky at a known site.

    Returns:
        pl.DataFrame: ``game_id``, ``season``, ``start_utc``, ``venue_id``, ``roof``, ``latitude``, ``longitude``,
        ``country``.
    """
    places = load_game_locations(league, season)
    assert isinstance(places, pl.DataFrame)
    games = places.unique("game_id", keep="first", maintain_order=True).select(
        "game_id", "season", "start_utc", "venue_id"
    )
    if league == "mlb":
        site = own_venues("mlb").select("venue_id", "latitude", "longitude")
        return (
            games.join(site, on="venue_id", how="inner", validate="m:1")
            .join(mlb_games(season).filter(pl.col("roof") != "closed"), on="game_id", how="inner", validate="1:1")
            .drop_nulls(["start_utc", "latitude", "longitude"])
            .select("game_id", "season", "start_utc", "venue_id", "roof", "latitude", "longitude", "country")
        )
    venues = load_espn_venues()
    assert isinstance(venues, pl.DataFrame)
    games = games.join(
        venues.select("venue_id", "latitude", "longitude", "country", "tz", "indoor"), on="venue_id", how="inner"
    ).drop_nulls(["start_utc", "latitude", "longitude", "country", "tz"])
    if league == "nfl":
        games = games.join(nfl_roofs(season), on="game_id", how="left", validate="1:1")
        under_sky = pl.col("roof").fill_null(pl.when("indoor").then(pl.lit("dome")).otherwise(pl.lit("outdoors")))
        games = games.with_columns(under_sky.alias("roof")).filter(pl.col("roof").is_in(["outdoors", "open"]))
    else:
        opened = pl.col("game_id").is_in(OPENED_ROOFS) & (league == "nhl")
        roof = pl.when(opened).then(pl.lit("open")).otherwise(pl.lit("outdoors"))
        games = games.filter(~pl.col("indoor") | opened).with_columns(roof.alias("roof"))
    return games.drop("indoor", "tz")


def _airports(games: pl.DataFrame) -> pl.DataFrame:
    """``venue_id``, ``icao`` for the airports near each US venue."""
    us = games.filter(pl.col("country").is_in(list(wx._US_COUNTRIES))).unique("venue_id").sort("venue_id")
    rows = [
        (venue, icao)
        for venue, lat, lon in us.select("venue_id", "latitude", "longitude").iter_rows()
        for icao, _ in wx._nearest_us_stations(lat, lon, MAX_STATION_KM, STATIONS)
    ]
    schema = {"venue_id": pl.Int64, "icao": pl.String}
    return pl.DataFrame(rows, schema=schema, orient="row")


def fetch_reports(icaos: list[str], start: dt.datetime, end: dt.datetime, cache: Path | None = None) -> pl.DataFrame:
    """Every report of these airports in the window, :data:`BATCH` airports a request, with the ``icao`` asked for.

    ``cache`` keeps each answer on disk, so a season stopped halfway asks IEM only for the days it lacks.
    """
    frames = []
    for i in range(0, len(icaos), BATCH):
        batch = icaos[i : i + BATCH]
        key = hashlib.sha256(f"{start:%Y%m%d%H%M}|{end:%Y%m%d%H%M}|{','.join(batch)}".encode()).hexdigest()[:20]
        kept = None if cache is None else cache / f"asos_{start:%Y%m%d}_{key}.parquet"
        if kept is not None and kept.exists():
            frames.append(pl.read_parquet(kept))
            continue
        for left in reversed(range(TRIES)):
            try:
                frames.append(wx._observed_frame(batch, start, end))
                break
            except AssetFetchError as exc:
                if "HTTP 429" not in str(exc) or not left:
                    raise
                time.sleep(COOL_DOWN)
        if kept is not None:
            kept.parent.mkdir(parents=True, exist_ok=True)
            frames[-1].write_parquet(kept)
        time.sleep(PAUSE)
    # IEM names a contiguous-US airport without its K
    ids = pl.DataFrame({"icao": icaos}).with_columns(pl.col("icao").str.replace(r"^K", "").alias("station"))
    return pl.concat(frames).join(ids, on="station", how="inner")


def hourly_rain(reports: pl.DataFrame) -> pl.DataFrame:
    """``icao``, ``_closes``, ``_rain``: each airport's hourly reports and what fell in the hour each one closes.

    A report's precipitation counts from the airport's last hourly report, so a special report ten minutes into the
    hour has ten minutes of rain. The most any report of an hour shows is the hour's total. The hourly report comes
    near the same minute, the one the airport reports at most often; an observer can be some minutes off it.
    """
    usual = (
        reports.group_by("icao", pl.col("valid_time").dt.minute().cast(pl.Int64).alias("_minute"))
        .agg(pl.len().alias("_n"), pl.col("precip_1h_in").sum().alias("_wet"))
        .sort("icao", "_n", "_wet", "_minute", descending=[False, True, True, True])
        .unique("icao", keep="first", maintain_order=True)
        .select("icao", "_minute")
    )
    seconds = pl.col("valid_time").dt.epoch("s") - pl.col("_minute") * 60
    hourly = (
        reports.join(usual, on="icao", how="inner", validate="m:1")
        .with_columns(_hour=((seconds + 1800) // 3600))
        .with_columns(_off=(seconds - pl.col("_hour") * 3600).abs())
        .filter(pl.col("_off") <= OFF_THE_HOUR.total_seconds())
        .sort("icao", "_hour", "_off", "valid_time")
        .unique(["icao", "_hour"], keep="first", maintain_order=True)
        .select("icao", _closes="valid_time")
    )
    return (
        _closing(reports.select("icao", "valid_time", "precip_1h_in"), "valid_time", hourly)
        .drop_nulls("_closes")
        .group_by("icao", "_closes")
        .agg(pl.col("precip_1h_in").max().alias("_rain"))
    )


def _closing(df: pl.DataFrame, moment: str, hourly: pl.DataFrame) -> pl.DataFrame:
    """``df`` with ``_closes``, the airport's first hourly report at or after each moment; null when it is missing."""
    return df.sort(moment).join_asof(
        hourly.select("icao", "_closes").sort("_closes"),
        left_on=moment,
        right_on="_closes",
        by="icao",
        strategy="forward",
        tolerance=dt.timedelta(hours=1) + OFF_THE_HOUR,
        coalesce=False,
        check_sortedness=False,
    )


def _not_broken(pairs: pl.DataFrame) -> pl.DataFrame:
    """``pairs`` without the airports whose reports the others near the stadium contradict during that game."""
    at = ["game_id", "slice"]
    one_each = pairs.sort(pl.col("_off").abs(), "valid_time").unique([*at, "icao"], keep="first", maintain_order=True)

    def apart(column: str) -> pl.Expr:
        return (pl.col(column) - pl.col(column).median().over(at)).abs()

    broken = one_each.filter(
        pl.len().over(at) >= 3, (apart("temp_c") > TEMP_APART) | (apart("wind_speed_kt") > WIND_APART)
    )
    return pairs.join(broken.select("game_id", "icao").unique(), on=["game_id", "icao"], how="anti")


def nearest_reports(wanted: pl.DataFrame, airports: pl.DataFrame, reports: pl.DataFrame) -> pl.DataFrame:
    """The report standing for each ``(game_id, slice)``: nearest airport first, then nearest in time.

    A report without a temperature or a wind speed cannot stand for a slice, nor can one with a steady wind above its
    gust or :data:`GUSTS_FROM` knots without any, nor any from an airport :func:`_not_broken` leaves out.
    Precipitation is the total of the airport's reporting hour that holds the moment (:func:`hourly_rain`).
    """
    near = wanted.select(
        "game_id", "slice", "time_utc", "venue_id", pl.col("latitude").alias("_lat"), pl.col("longitude").alias("_lon")
    ).join(airports, on="venue_id", how="inner")
    pairs = wx._reported_near(
        near.join(reports, on="icao", how="inner"), pl.col("_lat"), pl.col("_lon"), MAX_STATION_KM
    ).with_columns((pl.col("valid_time") - pl.col("time_utc")).alias("_off"))
    wind, gust = pl.col("wind_speed_kt"), pl.col("wind_gust_kt")
    usable = pairs.filter(
        pl.col("_off").abs() <= NEAR,
        pl.col("temp_c").is_not_null(),
        pl.when(gust.is_null()).then(wind < GUSTS_FROM).otherwise(wind <= gust),
    )
    best = (
        _not_broken(usable)
        .sort("game_id", "slice", "distance_km", pl.col("_off").abs(), "valid_time")
        .unique(["game_id", "slice"], keep="first", maintain_order=True)
    )
    rain = hourly_rain(reports)
    return (
        _closing(best, "time_utc", rain)
        .join(rain, on=["icao", "_closes"], how="left", validate="m:1")
        .with_columns(pl.col("_rain").alias("precip_1h_in"))
        .drop("_rain", "_closes", "_off", "_lat", "_lon")
    )


def reanalysis(wanted: pl.DataFrame, now: dt.datetime) -> tuple[pl.DataFrame, int]:
    """ERA5 at the venue for each slice, at the nearest whole hour, and how many slices are too new for it.

    The store trails real time by about a week, so a game newer than that stays without rows until a later run. Any
    other failure raises: a file short of the games it once had must not replace the published one.
    """
    frames, missing = [], 0
    for row in wanted.iter_rows(named=True):
        hour = (row["time_utc"] + dt.timedelta(minutes=30)).replace(minute=0, second=0, microsecond=0)
        try:
            got = wx._era5_frame(row["latitude"], row["longitude"], hour, hour + dt.timedelta(hours=1))
        except AssetFetchError as exc:
            if "HTTP 404" not in str(exc) or hour < now - ERA5_LAG:
                raise
            print(f"  no ERA5 yet for game {row['game_id']} at {hour:%Y-%m-%d %H:%M}Z: {exc}", flush=True)
            missing += 1
            continue
        frames.append(got.with_columns(game_id=pl.lit(row["game_id"], pl.Int64), slice=pl.lit(row["slice"])))
    return (pl.concat(frames) if frames else pl.DataFrame()), missing


def shape(wanted: pl.DataFrame, observed: pl.DataFrame) -> pl.DataFrame:
    """The file's columns and units, from the slices and the weather that stands for them."""
    seen = observed.select(
        "game_id",
        "slice",
        "temp_c",
        pl.col("rel_humidity_pct").alias("humidity_pct"),
        (pl.col("wind_speed_kt") * _KT_TO_KPH).alias("wind_kph"),
        "wind_dir_deg",
        (pl.col("wind_gust_kt") * _KT_TO_KPH).alias("gust_kph"),
        (pl.col("precip_1h_in") * _IN_TO_MM).alias("precip_mm"),
        "wx_codes",
        pl.col("source").alias("weather_source"),
        "weather_kind",
        "station",
        "distance_km",
        pl.col("valid_time").alias("observed_at"),
    )
    order = pl.col("slice").replace_strict(
        {s: i for names in SLICES_OF.values() for i, s in enumerate(names)}, return_dtype=pl.Int64
    )
    return (
        wanted.join(seen, on=["game_id", "slice"], how="inner", validate="1:1")
        .with_columns(pl.col(pl.Float64).round(2))
        .sort("game_id", order)
        .select(pl.col(c).cast(t) for c, t in SCHEMA.items())
    )


def plays_of(league: str, season: int) -> pl.DataFrame | None:
    """``game_id``, ``period``, ``wallclock`` of the season's plays; None before plays carried a clock."""
    if season < CLOCK_FROM:
        return None
    url = f"{RELEASES}/espn_{league}_pbp/play_by_play_{season}.parquet"
    pbp = _read_release_parquet(url)
    if pbp is None:
        raise AssetFetchError(f"no play-by-play file at {url}")
    return pbp.select(pl.col("game_id").cast(pl.Int64), "period", "wallclock")


def times_of(league: str, season: int, games: pl.DataFrame) -> pl.DataFrame:
    """The MLB or NHL games' own times of their three slices."""
    if league == "nhl":
        return nhl_times(games)
    url = f"{RELEASES}/mlb_pbp/mlb_pbp_{season}.parquet"
    pbp = _read_release_parquet(url)
    if pbp is None:
        raise AssetFetchError(f"no play-by-play file at {url}")
    return mlb_times(pbp.select(pl.col("game_pk").alias("game_id"), "inning", "start_time", "end_time"), games)


def agreement(df: pl.DataFrame, schedule: pl.DataFrame) -> tuple[int, float]:
    """How many games have a starting temperature in this schedule too, and the share within 5 °F of it.

    ``schedule`` has ``temp`` in °F and the game's id in ``espn`` (nflverse's) or ``game_id`` (MLB's).
    """
    game = pl.col("espn" if "espn" in schedule.columns else "game_id").cast(pl.Int64).alias("game_id")
    theirs = schedule.select(game, "temp").drop_nulls().unique("game_id")
    both = df.filter(pl.col("slice").is_in([names[0] for names in SLICES_OF.values()])).join(
        theirs, on="game_id", how="inner", validate="1:1"
    )
    close = both.select(((pl.col("temp_c") * 1.8 + 32 - pl.col("temp")).abs() <= 5).mean()).item()
    return both.height, 1.0 if close is None else float(close)


def disagrees(checked: int, close: float) -> bool:
    """Whether a season is too far from the temperatures of another source to be right (:data:`FULL_SEASON`)."""
    if checked >= FULL_SEASON:
        return close < AGREE
    within = round(checked * close)
    luck = sum(math.comb(checked, k) * AGREE**k * (1 - AGREE) ** (checked - k) for k in range(within + 1))
    return luck < CHANCE


def dropped(df: pl.DataFrame, name: str) -> list[int]:
    """The games the published file has and this build of it does not."""
    published = _read_release_parquet(f"{RELEASES}/{TAG}/{name}")
    return [] if published is None else sorted(set(published["game_id"]) - set(df["game_id"]))


def build(
    league: str,
    season: int,
    *,
    now: dt.datetime | None = None,
    limit: int | None = None,
    cache: Path | None = None,
) -> pl.DataFrame:
    """One season's file. ``limit`` keeps the first games only, for a quick look."""
    if season < FIRST_SEASONS[league]:
        raise ValueError(f"{league} weather starts in {FIRST_SEASONS[league]}")
    now = now or dt.datetime.now(dt.timezone.utc)
    games = outdoor_games(league, season).filter(pl.col("start_utc") < now - dt.timedelta(hours=8))
    games = games.sort("start_utc", "game_id").head(limit or games.height)
    plays = plays_of(league, season) if games.height and league in ("cfb", "nfl") else None
    times = None if plays is None else play_times(plays, games, CLOCK_SHIFT.get((league, season), 0))
    if games.height and league in ("mlb", "nhl"):
        times = times_of(league, season, games)
    if league == "cfb" and plays is not None:  # a game without plays has no page, and its kickoff may be a placeholder
        games = games.join(plays.select("game_id").unique(), on="game_id", how="semi")
    wanted = slices(league, games, times)
    games = games.join(wanted, on="game_id", how="semi")
    airports = _airports(games)
    found = []
    # a night game belongs with the day it started on in America
    days = wanted.with_columns((pl.col("start_utc") - pl.duration(hours=9)).dt.date().alias("_day"))
    for (_, *_rest), day in days.sort("_day").group_by("_day", maintain_order=True):
        near = airports.filter(pl.col("venue_id").is_in(day["venue_id"].implode()))
        if near.is_empty():
            continue
        first, last = day["time_utc"].min(), day["time_utc"].max()
        assert isinstance(first, dt.datetime) and isinstance(last, dt.datetime)
        pad = dt.timedelta(minutes=70)
        icaos = near["icao"].unique().sort().to_list()
        found.append(nearest_reports(day, near, fetch_reports(icaos, first - pad, last + pad, cache)))
    keys = ["game_id", "slice"]
    seen = pl.concat(found) if found else None
    rest = wanted if seen is None else wanted.join(seen.select(keys), on=keys, how="anti")
    modelled, missing = reanalysis(rest, now)
    parts = [f.select(*keys, *wx.VENUE_OBSERVED_SCHEMA) for f in (seen, modelled) if f is not None and f.height]
    out = shape(wanted, pl.concat(parts)) if parts else pl.DataFrame(schema=SCHEMA)
    # a game waits for ERA5 whole: one with an airport at kickoff and nothing yet at the end is not in the file
    out = out.filter(pl.len().over("game_id") == len(SLICES_OF[league]))
    clocks = wanted.filter(pl.col("time_source") != "typical").height
    print(
        f"{league} {season}: {games.height:,} outdoor games, {out.height:,} of {wanted.height:,} rows"
        f" ({clocks:,} on the game's own clock, {modelled.height:,} from ERA5, {missing:,} with no weather)",
        flush=True,
    )
    if league in ("nfl", "mlb") and out.height:
        sched = load_nfl_schedule([season]) if league == "nfl" else mlb_games(season)
        assert isinstance(sched, pl.DataFrame)
        theirs = {"nfl": "nflverse's", "mlb": "MLB's"}[league]
        games_checked, close = agreement(out, sched)
        start = SLICES_OF[league][0]
        print(f"  {close:.1%} of {games_checked} {start} temperatures within 5 °F of {theirs}", flush=True)
        if league == "mlb" and not games_checked:  # MLB gives one for every game, so the ids did not match
            raise ValueError(
                f"none of the {out['game_id'].n_unique()} games has a temperature of MLB's to compare with"
            )
        if disagrees(games_checked, close):
            raise ValueError(
                f"only {close:.1%} of {games_checked} {start} temperatures are within 5 °F of {theirs},"
                f" need {AGREE:.0%}"
            )
    return out


def main(argv: list[str] | None = None) -> int:
    """Build the asked-for files, and upload the ones that changed with ``--upload``."""
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--league", nargs="+", choices=LEAGUES, default=list(LEAGUES))
    when = ap.add_mutually_exclusive_group(required=True)
    when.add_argument("--season", nargs="+", type=int)
    when.add_argument("--current", action="store_true", help="only the season being played")
    when.add_argument("--all", action="store_true", help="every season from the league's first")
    ap.add_argument("--cache", type=Path, help="keep IEM's answers here, so a stopped run resumes")
    ap.add_argument("--limit", type=int, help="only the season's first N games")
    ap.add_argument("--upload", action="store_true", help=f"upload the files that changed to the {TAG} release")
    ap.add_argument("--allow-drops", action="store_true", help="upload a season even when it loses published games")
    args = ap.parse_args(argv)
    if args.upload and args.limit:
        ap.error("--limit builds part of a season, which must not be uploaded")
    args.out.mkdir(parents=True, exist_ok=True)
    failed, files = 0, []
    for league in args.league:
        now = current_season(league, dt.date.today())
        for season in args.season or ([now] if args.current else range(FIRST_SEASONS[league], now + 1)):
            try:
                df = build(league, season, limit=args.limit, cache=args.cache)
                name = f"{league}_game_weather_{season}.parquet"
                gone = dropped(df, name) if args.upload and not args.allow_drops else []
                if gone:
                    raise ValueError(f"{len(gone)} published games are missing, such as {gone[:5]}; see --allow-drops")
            except (
                AssetFetchError,
                NoDataError,
                ValueError,
            ) as exc:  # the other files are still written; the run ends red
                print(f"::error::{league} {season}: {exc}", flush=True)
                failed += 1
                continue
            if df.is_empty():  # a season whose first games are still ahead, or newer than ERA5
                continue
            files.append(args.out / name)
            df.write_parquet(files[-1])
    if args.upload and files:
        upload(files, TAG, NOTES, pkg_function=None)
    return int(failed > 0)


if __name__ == "__main__":
    sys.exit(main())
