"""Build ``{league}_game_locations_{season}.parquet`` for the ``game_locations`` sportsdataverse-data release.

Turns each league's published schedule into the frame :func:`~sportsdataverse.venues.team_game_locations` reads,
and writes what it returns, one file per league and season. What each league needs beyond that:

* **NBA, WNBA, men's and women's college basketball, college football:** the ESPN schedule releases. Exhibition
  teams (All-Star sides) are dropped, and the 2020 bubbles are marked neutral, which ESPN does not do. ESPN names 1%
  of the women's college sites before 2012, so those files start there.
* **NFL:** ESPN's scoreboard, because no published schedule carries ESPN's venue ids. It names 11% of the sites of
  2002 to 2005, so the files start in 2006.
* **NHL:** the ``nhl_schedules`` release, whose game and team ids the files keep; it names venues without ids, so
  each game takes the venue of the same game on ESPN's scoreboard.
* **MLB:** the ``mlb_schedules`` release and its StatsAPI venue ids, placed by ``tools/data/mlb_venues.csv``. A game is
  neutral when the park is a regular home of neither club.
* **PWHL:** HockeyTech's schedule feed and its venue ids, placed by ``tools/data/pwhl_venues.csv``. The feed marks no
  neutral games: a game :data:`PWHL_NEUTRAL_KM` or more from the host's usual rink is one, which finds the Takeover
  Tour (:data:`PWHL_NEUTRAL` names the one played closer).

**Home venues.** A few seasons put some games in a third club's building (:data:`WRONG_BUILDINGS`); those count
as unnamed. Where a season names the venue of fewer than half of a team's home games, ESPN's own fallback is
the team's building of today. The team's home in its nearest season that does name them is used instead (the later
one on a tie): the 2003 Detroit Shock play in Auburn Hills, not in Tulsa. ``tools/data/former_homes.csv`` names the
home of a team that has no such season, or had moved by then: the Sacramento Monarchs folded before ESPN named one.

**Sites the schedule leaves out.** ``tools/data/game_sites.csv`` places neutral college games of 2011-12 and 2012-13
the schedules name no site for. ESPN's page of each game names the arena, and a second source agrees: the event's
Wikipedia article, or a school at home there within a day. An arena only ESPN names is left out. Both tables give
their source on every row.

Run::

    uv run python tools/build_game_locations.py --out build/game_locations --league nba --season 2026
    uv run python tools/build_game_locations.py --out build/game_locations --current --upload   # the daily job
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import Any, Final, NamedTuple

import polars as pl

from sportsdataverse._codegen_runtime import _download_json, _read_release_parquet
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import SportsDataverseError
from sportsdataverse.hockeytech import hockeytech_api
from sportsdataverse.hockeytech._parsers import parse_seasons
from sportsdataverse.release import DEFAULT_REPO, _GhCliError, _invoke_gh, sportsdataverse_upload
from sportsdataverse.venues import load_espn_venues, team_game_locations
from sportsdataverse.venues.geo import _haversine_km
from sportsdataverse.venues.locations import MIN_PLACED, NOT_PLAYED
from sportsdataverse.venues.venues_loaders import FIRST_SEASONS

TAG: Final = "game_locations"
REPO: Final = DEFAULT_REPO
RELEASES: Final = f"https://github.com/{REPO}/releases/download"
NOTES: Final = (
    "Where each team played each game: site, distance and elevation against home, rest and travel. One row per team "
    "and game, one file per league and season: {league}_game_locations_{season}.parquet for nba, wnba "
    "and mbb (2002 on), wbb (2012 on), cfb and mlb (2001 on), nfl (2006 on), nhl (2011 on) and pwhl (2024 on). Ids are those of the league's schedule (ESPN's; the "
    "NHL's, MLB's and PWHL's own for those three). Venues come from the venues release; MLB's from its Stats API ids "
    "and the PWHL's from its HockeyTech ids."
)
#: Leagues whose venue ids are their own, not ESPN's, and the table that places them.
OWN_VENUES: Final = {lg: Path(__file__).parent / "data" / f"{lg}_venues.csv" for lg in ("mlb", "pwhl")}
#: Homes a team's nearest named season gets wrong or cannot give, one row per team and spell of seasons.
FORMER_HOMES: Final = Path(__file__).parent / "data" / "former_homes.csv"
#: Sites of games whose schedule names none, by league and the schedule's game id.
GAME_SITES: Final = Path(__file__).parent / "data" / "game_sites.csv"
SCOREBOARD: Final = "https://site.web.api.espn.com/apis/site/v2/sports/{path}/scoreboard"

#: Share of games whose site the venue table may lack: it is refreshed weekly, so a new venue is missing for days.
MAX_UNKNOWN: Final = 0.02

#: A pro team with fewer games in a season is an exhibition side (All-Stars, Rising Stars, a Pro Bowl conference).
MIN_CLUB_GAMES: Final = 10

COLUMNS: Final[dict[str, type[pl.DataType]]] = {
    "game_id": pl.Int64,
    "season": pl.Int64,
    "season_type": pl.Int64,
    "date": pl.String,
    "game_date": pl.Date,
    "home_id": pl.Int64,
    "away_id": pl.Int64,
    "neutral_site": pl.Boolean,
    "venue_id": pl.Int64,
    "home_venue_id": pl.Int64,
    "away_venue_id": pl.Int64,
    "status_type_name": pl.String,
}


class League(NamedTuple):
    """Where a league's schedule comes from."""

    ending_year: bool  #: the season is named for the year it ends in
    months: str  #: calendar months it plays in, in season order
    schedule: str = ""  #: release tag/file of the schedule
    scoreboard: str = ""  #: ESPN sport/league path, where the schedule has no venue ids
    hockeytech: str = ""  #: HockeyTech league, where its feed is the schedule
    pro: bool = True


LEAGUES: Final[dict[str, League]] = {
    "nba": League(True, "10 11 12 1 2 3 4 5 6", "espn_nba_schedules/nba_schedule"),
    "wnba": League(False, "5 6 7 8 9 10", "espn_wnba_schedules/wnba_schedule"),
    "mbb": League(True, "11 12 1 2 3 4", "espn_mens_college_basketball_schedules/mbb_schedule", pro=False),
    "wbb": League(True, "11 12 1 2 3 4", "espn_womens_college_basketball_schedules/wbb_schedule", pro=False),
    "cfb": League(False, "8 9 10 11 12 1", "cfb_schedules/cfb_schedules", pro=False),
    "nfl": League(False, "9 10 11 12 1 2", scoreboard="football/nfl"),
    "nhl": League(True, "9 10 11 12 1 2 3 4 5 6 7 8", "nhl_schedules/nhl_schedule", "hockey/nhl"),
    "mlb": League(False, "3 4 5 6 7 8 9 10 11", "mlb_schedules/mlb_schedule"),
    "pwhl": League(True, "11 12 1 2 3 4 5 6", hockeytech="pwhl"),
}

#: A PWHL game this far (km) from the host's usual rink is neutral. Through 2026-27 the clubs' own second rinks are at
#: most 68 km out (Bridgeport) and the Takeover Tour's stops, but for one, at least 237 (Quebec City).
PWHL_NEUTRAL_KM: Final = 100

#: The Takeover Tour stop nearer than that: Toronto and Seattle in Hamilton on January 3, 2026.
PWHL_NEUTRAL: Final = (245,)

#: HockeyTech's venue id of a game whose rink is not announced ("TBD").
PWHL_TBD: Final = 10

#: Bubble sites ESPN lists as ordinary home games: league, season, venue ids, first day.
BUBBLES: Final = (
    ("nba", 2020, (4066,), dt.date(2020, 7, 1)),
    ("wnba", 2020, (7097,), dt.date(2020, 7, 1)),
    ("nhl", 2020, (1838, 5282), dt.date(2020, 8, 1)),
)

#: Venue ids ESPN gives the wrong building: league, listed id, played id. Its O2 Arena of 2010 and 2019 is London's,
#: but the NHL opened those seasons in Prague.
MISNAMED: Final = (("nhl", 2590, 6029),)

#: Months a season ran past its league's usual ones: the 2020 Stanley Cup was won on September 28.
LATE_MONTHS: Final = {("nhl", 2020): ("202009",)}

#: Seasons in which ESPN puts some games in a third club's building (51 games of November 2010, say). There, a home
#: game in another club's building is read as unplaced, so it falls back to the host's own. Left alone everywhere
#: else, where such a game is real: the 49ers' last home games of 2020 in Arizona, the Saints' 2021 opener in
#: Jacksonville.
WRONG_BUILDINGS: Final = (("nba", 2004), ("nba", 2011), ("nba", 2020), ("nhl", 2016))

#: Games ESPN gives the wrong site or none, by league and the schedule's game id. None is no named site: a home game
#: falls back to the host's own building, and a neutral one stays unplaced (its site is not in the venue table).
PLAYED_AT: Final[dict[str, dict[int, int | None]]] = {
    "cfb": {
        272442006: 3679,  # Akron and Army at Cleveland's NFL stadium, listed in Providence
        273282755: 3493,  # Grambling and Southern's Bayou Classic in the Superdome, listed in Michigan
        283410201: 3622,  # the 2008 Big 12 title game in Kansas City, listed at Oklahoma's stadium
        313300239: 3687,  # Baylor and Texas Tech at the Cowboys' stadium, listed in Waco
        401553037: 7513,  # Eastern (PA), listed at Eastern New Mexico's field
        401777990: 11539,  # Jamestown (ND), listed at John Carroll's stadium in Ohio
        # Webber International's Legion Field, in Lake Wales, FL; listed at Birmingham's
        **dict.fromkeys((283202691, 292482691), 3804),
        # at War Memorial Stadium in Little Rock, listed at the one in Laramie
        **dict.fromkeys((401834154, 401834155, 401834156, 401934267, 401934269, 401934270), 3983),
        # bowls of the 2002 season
        223602649: 3727,  # Motor City, Detroit
        223600204: 4251,  # Insight, Phoenix
        223620275: 3604,  # Alamo, San Antonio
        223640135: 3810,  # Music City, Nashville
        223650068: 3653,  # Humanitarian, Boise
        223650259: 4112,  # San Francisco, in the baseball park
        # bowls of the 2003 season
        233500249: 3493,  # New Orleans
        233520097: 3797,  # GMAC, Mobile
        233562305: 4013,  # Tangerine, Orlando
        233570068: 3616,  # Fort Worth
        233600189: 3727,  # Motor City
        233610258: 3628,  # Continental Tire, Charlotte
        233630158: 3604,  # Alamo
        233642641: 3891,  # Houston
        233640278: 3935,  # Silicon Valley, San Jose
        233650002: 3810,  # Music City
        240010057: 3886,  # Outback, Tampa
        240010052: 3948,  # Orange, Miami Gardens
        240030202: 3653,  # Humanitarian
        # bowls of the 2004 season
        243560059: 4013,  # Champs Sports, Orlando
        243582132: 3616,  # Fort Worth
        243590005: 3610,  # Hawai'i, Honolulu
        243620278: 3653,  # MPC Computers, Boise
        243622649: 3727,  # Motor City
        243630066: 3766,  # Independence, Shreveport
        243650153: 3628,  # Continental Tire
        243652426: 4112,  # Emerald, in San Francisco's baseball park
        243650025: 3932,  # Holiday, San Diego
        250010130: 1056,  # Rose, Pasadena
        250010275: 3886,  # Outback
        250040030: 3948,  # Orange
        253610164: 4251,  # the 2005 season's Insight, Phoenix
    },
    "mbb": {
        220612029: 2105,  # Arkansas-Pine Bluff, listed at the Nassau Coliseum
        220612448: 2066,  # North Carolina A&T, listed at Wisconsin's Kohl Center
        # the 2003 SWAC first round, on campus: ESPN lists each of the three games at another host's
        230702011: 2204,  # Alabama State
        230702400: 1988,  # Mississippi Valley State
        230702640: 2165,  # Texas Southern
        240192561: 20,  # Siena in Albany, listed at Madison Square Garden
        263640057: 1840,  # Florida and UAB at the Orange Bowl Classic in Sunrise, listed at Miami's arena
        263642390: 1840,  # Miami and Nebraska there the same day; ESPN names no site
        400990419: 2470,  # Troy in Dothan, listed in Radford, VA
    },
    # tournaments of 2011-12 and 2012-13 in the host's own arena, which ESPN lists in another school's
    "wbb": {
        **dict.fromkeys(  # Saint Joseph's, the Atlantic 10 tournaments of both seasons included
            (
                *(320622184, 320622325, 320622429, 320630179, 320630218, 320630257, 320632168, 320640179, 320640218),
                *(320650179, 323632378, 323642681, 330670045, 330672086, 330672184, 330672752, 330682168, 330682230),
                *(330682429, 330682603, 330692168, 330692230),
            ),
            2150,
        ),
        **dict.fromkeys(  # the 2012 Big 12 tournament in Kansas City's Municipal Auditorium
            (
                *(320670197, 320670251, 320680066, 320680201, 320680239, 320680245, 320690201, 320690239),
                *(320700239,),
            ),
            2181,
        ),
        **dict.fromkeys((313630002, 313640399, 323280277, 323302294, 323640059, 323650111), 2216),  # FIU
        **dict.fromkeys((313630261, 313642325, 323640048, 323650048, 323650222), 2004),  # Dartmouth
        **dict.fromkeys((313630104, 313642426, 323640036, 323650322), 2007),  # Fordham
        **dict.fromkeys((323360179, 323552261, 323560339), 2116),  # Toledo
        **dict.fromkeys((323280213, 323292174), 586),  # Cal State Northridge
        **dict.fromkeys((323222166, 323230338), 2174),  # Morehead State
        **dict.fromkeys((313502466, 313512466), 2040),  # Southeastern Louisiana
        **dict.fromkeys((320642172, 320642226), 3471),  # the 2012 Sun Belt tournament in Hot Springs, AR
        323292617: 812,  # Cal Poly
        323570302: 2112,  # Cal State Bakersfield
    },
    "nba": {401313155: None},  # Toronto's 2020-21 home was Tampa for the whole season
    "nhl": {
        2011020022: 11593,  # Buffalo and Los Angeles in Berlin (now the Uber Arena), listed in San Antonio
        # listed in Edmonton's Rogers Place, which opened in September 2016
        **dict.fromkeys((2015020140, 2015020160, 2015021139, 2015021140, 2015021158)),
        # outdoors, with no site on ESPN
        2010020566: 3752,  # Pittsburgh's football stadium
        2010020890: 1009,  # McMahon Stadium, Calgary
        2015020565: 3738,  # Foxborough
        2015020884: 3953,  # the University of Minnesota's stadium
        2015020927: 4259,  # Coors Field, Denver
        2019020168: 3845,  # Mosaic Stadium, Regina
        2019020626: 499,  # the Cotton Bowl
        2019020902: 3713,  # the Air Force Academy
    },
}

#: Teams whose own home games ESPN lists in another school's arena, often one with a similar name: league, team,
#: listed venue, the team's venue (None where the venue table lacks it), first and last season (None while ESPN still
#: does it). Basketball games ESPN calls neutral keep their venue: Sam Houston did play two of a 2013 tournament in
#: Nacogdoches (2079). Football ones do not: before 2010 ESPN calls most of these teams' home games neutral.
WRONG_ARENAS: Final[tuple[tuple[str, int, int, int | None, int, int | None], ...]] = (
    ("cfb", 13, 3851, 1027, 2003, 2003),  # Cal Poly: Mustang Stadiums, in Owings Mills, MD and San Luis Obispo
    ("cfb", 302, 3603, 3602, 2008, 2008),  # UC Davis: Aggie Stadiums, in Greensboro and Davis
    ("cfb", 326, 3643, 3644, 2004, 2008),  # Texas State: Bobcat Stadiums, in Bozeman and San Marcos
    ("cfb", 2448, 3601, 3603, 2004, 2008),  # North Carolina A&T: in Las Cruces and Greensboro
    ("cfb", 2586, 3878, None, 2021, None),  # Southwest Baptist (Bolivar, MO), listed at Missouri State's stadium
    ("cfb", 2803, 3660, 3661, 2009, 2009),  # Bryant: Bulldog Stadiums, in Fresno and Smithfield, RI
    ("cfb", 2911, 3990, 4753, 2026, None),  # William Jewell: both are Greene Stadiums, in Washington and Liberty, MO
    ("cfb", 101161, 3877, None, 2024, None),  # Lyon (Batesville, AR): Pioneer Stadiums, listed at Alfred State's
    ("mbb", 151, 2094, 2201, 2002, 2013),  # East Carolina: Williams Arenas, in Minneapolis and Greenville, NC
    ("mbb", 2066, 1916, 1924, 2002, 2002),  # Binghamton
    ("mbb", 2296, 2130, 1945, 2002, 2002),  # Jackson State
    ("mbb", 2529, 1825, 1916, 2002, 2002),  # Sacred Heart
    ("mbb", 2534, 2079, 4585, 2014, 2014),  # Sam Houston: Johnson Coliseums, in Nacogdoches and Huntsville
    ("wbb", 13, 3413, 812, 2012, 2013),  # Cal Poly
    ("wbb", 70, 789, 2230, 2018, 2019),  # Idaho: Memorial Gymnasiums, in San Francisco and Moscow
    ("wbb", 84, 2205, 2092, 2012, 2013),  # Indiana
    ("wbb", 96, 3479, 2100, 2012, 2013),  # Kentucky
    ("wbb", 139, 2567, 1947, 2012, 2013),  # Saint Louis
    ("wbb", 140, 2124, 4052, 2012, 2013),  # Kansas City
    ("wbb", 159, 1242, 2004, 2012, 2013),  # Dartmouth
    ("wbb", 160, 2112, 1936, 2012, 2013),  # New Hampshire
    ("wbb", 249, 2223, 1938, 2012, 2013),  # North Texas
    ("wbb", 324, 1905, 4308, 2012, 2013),  # Coastal Carolina
    ("wbb", 2011, 2229, 2204, 2012, 2013),  # Alabama State
    ("wbb", 2032, 1911, 2033, 2012, 2013),  # Arkansas State
    ("wbb", 2083, 3092, 2208, 2012, 2013),  # Bucknell
    ("wbb", 2097, 2219, 1906, 2012, 2013),  # Campbell
    ("wbb", 2217, 2176, 2148, 2012, 2012),  # Fairfield: Alumni Halls, in Annapolis and Fairfield
    ("wbb", 2229, 2221, 2216, 2012, 2013),  # FIU
    ("wbb", 2230, 3050, 2007, 2012, 2013),  # Fordham
    ("wbb", 2413, 3440, 2174, 2012, 2013),  # Morehead State
    ("wbb", 2463, 2230, 586, 2012, 2013),  # Cal State Northridge
    ("wbb", 2507, 2176, 4691, 2012, 2013),  # Providence: Alumni Halls again
    ("wbb", 2523, 3714, 2069, 2012, 2013),  # Robert Morris
    ("wbb", 2545, 1974, 2040, 2012, 2013),  # Southeastern Louisiana
    ("wbb", 2603, 2030, 2150, 2012, 2013),  # Saint Joseph's
    ("wbb", 2649, 684, 2116, 2012, 2013),  # Toledo
    ("wbb", 2674, 3373, 2159, 2012, 2013),  # Valparaiso
    ("wbb", 2934, 4042, 2112, 2012, 2013),  # Cal State Bakersfield
)

#: ESPN's abbreviations for NHL clubs that differ from the NHL's; a club that moved keeps one name on both sides.
NHL_ABBRS: Final[dict[str, str]] = {
    "LA": "LAK", "NJ": "NJD", "SJ": "SJS", "TB": "TBL", "UTAH": "UTA", "PHX": "ARI", "WAS": "WSH", "MON": "MTL",
}  # fmt: skip
#: NHL abbreviation -> the NHL's own team id.
NHL_TEAM_IDS: Final[dict[str, int]] = {
    "NJD": 1, "NYI": 2, "NYR": 3, "PHI": 4, "PIT": 5, "BOS": 6, "BUF": 7, "MTL": 8, "OTT": 9, "TOR": 10, "ATL": 11,
    "CAR": 12, "FLA": 13, "TBL": 14, "WSH": 15, "CHI": 16, "DET": 17, "NSH": 18, "STL": 19, "CGY": 20, "COL": 21,
    "EDM": 22, "VAN": 23, "ANA": 24, "DAL": 25, "LAK": 26, "PHX": 27, "SJS": 28, "CBJ": 29, "MIN": 30, "WPG": 52,
    "ARI": 53, "VGK": 54, "SEA": 55,
}  # fmt: skip


def _season_ids(abbr: pl.Expr) -> pl.Expr:
    """The NHL's team id for an abbreviation; Utah's changed with its name in 2025-26."""
    utah = pl.when(pl.col("season") >= 2026).then(68).otherwise(59)
    return pl.when(abbr == "UTA").then(utah).otherwise(abbr.replace_strict(NHL_TEAM_IDS, default=None))


def _eastern_date(utc: pl.Expr) -> pl.Expr:
    """The date in New York of a UTC timestamp string (``...T00:20Z`` is the evening before)."""
    day = utc.str.slice(0, 16).str.to_datetime("%Y-%m-%dT%H:%M", time_unit="us")
    return day.dt.replace_time_zone("UTC").dt.convert_time_zone("America/New_York").dt.date()


def scoreboard_games(payload: dict) -> pl.DataFrame:
    """One row per game of an ESPN scoreboard answer, in :data:`COLUMNS`, with both teams' abbreviations.

    Args:
        payload: The ``scoreboard`` endpoint's JSON.

    Returns:
        pl.DataFrame: Regular-season and postseason games.
    """
    rows = []
    for event in payload.get("events") or []:
        comp = event["competitions"][0]
        side = {t["homeAway"]: t["team"] for t in comp["competitors"]}
        if event["season"]["type"] not in (2, 3) or set(side) != {"home", "away"}:
            continue
        rows.append(
            {
                "game_id": event["id"],
                "season": event["season"]["year"],
                "season_type": event["season"]["type"],
                "date": event["date"],
                "home_id": side["home"]["id"],
                "away_id": side["away"]["id"],
                "neutral_site": comp.get("neutralSite"),
                "venue_id": (comp.get("venue") or {}).get("id"),
                "home_venue_id": (side["home"].get("venue") or {}).get("id"),
                "away_venue_id": (side["away"].get("venue") or {}).get("id"),
                "status_type_name": comp["status"]["type"]["name"],
                "home_abbr": side["home"].get("abbreviation"),
                "away_abbr": side["away"].get("abbreviation"),
            }
        )
    schema = {c: pl.String if t == pl.Int64 else t for c, t in COLUMNS.items() if c != "game_date"}
    schema |= {"season": pl.Int64, "season_type": pl.Int64, "home_abbr": pl.String, "away_abbr": pl.String}
    out = pl.DataFrame(rows, schema=schema)
    return out.with_columns(
        *(pl.col(c).cast(t) for c, t in COLUMNS.items() if t == pl.Int64),
        _eastern_date(pl.col("date")).alias("game_date"),
    )


def _scoreboard_season(league: str, season: int) -> pl.DataFrame:
    lg = LEAGUES[league]
    months = [int(m) for m in lg.months.split()]
    dates = [
        f"{season - (lg.ending_year and m >= months[0]) + (not lg.ending_year and m < months[0])}{m:02d}"
        for m in months
    ]
    frames = []
    for date in [*dates, *LATE_MONTHS.get((league, season), ())]:
        url = f"{SCOREBOARD.format(path=lg.scoreboard)}?dates={date}&limit=1000"
        frames.append(scoreboard_games(_download_json(download, url)))
        time.sleep(0.5)
    return pl.concat(frames).filter(pl.col("season") == season).unique("game_id", keep="last", maintain_order=True)


def _espn(df: pl.DataFrame) -> pl.DataFrame:
    """An ESPN basketball schedule release: already in ESPN's columns."""
    return df.with_columns(pl.col("game_date").cast(pl.Date))


def _cfb(df: pl.DataFrame) -> pl.DataFrame:
    """``cfb_schedules``: the regular season and postseason, without spring and off-season games."""
    return df.filter(pl.col("season_type_id").is_in([2, 3])).with_columns(
        pl.col("season_type_id").alias("season_type"),
        pl.col("start_date").alias("date"),
        _eastern_date(pl.col("start_date")).alias("game_date"),
        pl.col("status").alias("status_type_name"),
    )


def _nhl(df: pl.DataFrame, espn: pl.DataFrame) -> pl.DataFrame:
    """``nhl_schedules`` with the venue ESPN gives the same game (same two clubs on the same evening)."""

    def club(col: str) -> pl.Expr:
        return pl.col(col).replace(NHL_ABBRS)

    sites = espn.select(
        "game_date",
        club("home_abbr").alias("home"),
        club("away_abbr").alias("away"),
        "venue_id",
        "neutral_site",
        "home_venue_id",
        "away_venue_id",
        "status_type_name",
    )
    sites = sites.filter(~pl.col("status_type_name").is_in(NOT_PLAYED)).with_columns(pl.lit(True).alias("on_espn"))
    out = (
        df.filter(pl.col("game_type").is_in(["R", "P"]))
        .with_columns(
            pl.col("game_type").replace_strict({"R": 2, "P": 3}).alias("season_type"),
            pl.col("game_time").alias("date"),
            _eastern_date(pl.col("game_time")).alias("game_date"),
            club("home_team_abbr").alias("home"),
            club("away_team_abbr").alias("away"),
            _season_ids(pl.col("home_team_abbr")).alias("home_id"),
            _season_ids(pl.col("away_team_abbr")).alias("away_id"),
        )
        .join(sites.unique(["game_date", "home", "away"]), on=["game_date", "home", "away"], how="left", validate="1:1")
    )
    unmatched = out["on_espn"].is_null()
    if unmatched.mean() > MAX_UNKNOWN:
        raise ValueError(f"{unmatched.sum()} of {out.height} NHL games are not on ESPN's scoreboard")
    # ESPN names every building but those of a few outdoor games: not the host's own arena
    outdoors = pl.col("on_espn") & pl.col("venue_id").is_null()
    return out.with_columns((pl.col("neutral_site").fill_null(False) | outdoors.fill_null(False)).alias("neutral_site"))


def _mlb(df: pl.DataFrame) -> pl.DataFrame:
    """``mlb_schedules``: regular season and postseason; a suspended game, listed on both its days, keeps the first."""
    df = (
        df.filter(
            pl.col("game_type").is_in(["R", "F", "D", "L", "W"]),
            ~pl.col("detailed_state").str.starts_with("Postponed") & (pl.col("detailed_state") != "Cancelled"),
        )
        .sort("game_date", "game_datetime")
        .unique("game_pk", keep="first", maintain_order=True)
    )
    hosted = df.group_by(pl.col("home_team_id").alias("team"), "venue_id").len().filter(pl.col("len") >= MIN_CLUB_GAMES)
    homes = {(t, v) for t, v, _ in hosted.iter_rows()}
    games = df.select("home_team_id", "away_team_id", "venue_id").iter_rows()
    return df.with_columns(
        pl.Series("neutral_site", [(h, v) not in homes and (a, v) not in homes for h, a, v in games], dtype=pl.Boolean),
        pl.col("game_pk").alias("game_id"),
        pl.when(pl.col("game_type") == "R").then(2).otherwise(3).alias("season_type"),
        pl.col("game_datetime").alias("date"),
        pl.col("game_date").str.slice(0, 10).str.to_date(),
        pl.col("home_team_id").alias("home_id"),
        pl.col("away_team_id").alias("away_id"),
    )


def hockeytech_games(payloads: dict[int, dict]) -> pl.DataFrame:
    """One row per game of HockeyTech ``modulekit/schedule`` answers, keyed by season type (2 or 3)."""
    rows = [
        {
            "game_id": int(g["game_id"]),
            "season_type": season_type,
            "date": g["GameDateISO8601"],
            "game_date": dt.date.fromisoformat(g["date_played"]),
            "home_id": int(g["home_team"]),
            "away_id": int(g["visiting_team"]),
            "venue_id": int(g["location"]),
        }
        for season_type, payload in payloads.items()
        for g in payload["SiteKit"]["Schedule"]
    ]
    columns = ("game_id", "season_type", "date", "game_date", "home_id", "away_id", "venue_id")
    df = pl.DataFrame(rows, schema={c: COLUMNS[c] for c in columns})
    start = pl.col("date").str.to_datetime("%Y-%m-%dT%H:%M:%S%z", time_zone="UTC")
    return df.with_columns(start.dt.strftime("%Y-%m-%dT%H:%MZ").alias("date"))


def _hockeytech_season(league: str, season: int) -> pl.DataFrame:
    """The regular season and playoffs, two feeds; no rows when neither is listed."""
    seasons = parse_seasons(hockeytech_api(league, "modulekit", "seasons", {}))
    assert isinstance(seasons, pl.DataFrame)
    if seasons.is_empty():  # HockeyTech answers a refused key with nothing, which is not "no such season"
        raise ValueError(f"HockeyTech lists no {league} seasons")
    types = {"regular": 2, "playoffs": 3}
    listed = seasons.filter(pl.col("season_yr") == season, pl.col("game_type_label").is_in(list(types)))
    return hockeytech_games(
        {
            types[label]: hockeytech_api(league, "modulekit", "schedule", {"season_id": sid})
            for sid, label in listed.select("season_id", "game_type_label").iter_rows()
        }
    ).with_columns(pl.lit(season, pl.Int64).alias("season"))


def _pwhl(df: pl.DataFrame) -> pl.DataFrame:
    """HockeyTech's schedule with the neutral games marked.

    Raises:
        ValueError: If a game is at a rink the venue table lacks.
    """
    df = df.with_columns(pl.col("venue_id").replace(PWHL_TBD, None))
    site = own_venues("pwhl").select("venue_id", "latitude", "longitude")
    new = set(df["venue_id"].drop_nulls()) - set(site["venue_id"])
    if new:  # unplaced, a tour stop would pass for a home game
        raise ValueError(f"add HockeyTech venues {sorted(new)} to {OWN_VENUES['pwhl'].name}")
    usual = (
        _host_homes(df.with_columns(pl.lit(False).alias("neutral_site")))
        .join(site, on="venue_id", how="left", validate="m:1")
        .select(home_id="team_id", home_lat="latitude", home_lon="longitude")
    )
    away = _haversine_km(pl.col("home_lat"), pl.col("home_lon"), pl.col("latitude"), pl.col("longitude"))
    return (
        df.join(site, on="venue_id", how="left", validate="m:1")
        .join(usual, on="home_id", how="left", validate="m:1")
        .with_columns(
            ((away >= PWHL_NEUTRAL_KM).fill_null(False) | pl.col("game_id").is_in(PWHL_NEUTRAL)).alias("neutral_site")
        )
    )


def _clubs_only(df: pl.DataFrame) -> pl.DataFrame:
    """Without exhibition sides."""
    teams = pl.concat([df["home_id"], df["away_id"]]).value_counts(name="n")
    clubs = teams.filter(pl.col("n") >= MIN_CLUB_GAMES)["home_id"]
    return df.filter(pl.col("home_id").is_in(clubs.implode()) & pl.col("away_id").is_in(clubs.implode()))


def _own_building(df: pl.DataFrame) -> pl.DataFrame:
    """Without the venue of a home game listed in another club's building."""
    homes = _host_homes(df).drop_nulls("venue_id").select("team_id", "venue_id")
    mine = homes.rename({"team_id": "home_id"}).with_columns(pl.lit(True).alias("mine"))
    wrong = (
        ~pl.col("neutral_site").fill_null(False)
        & pl.col("venue_id").is_in(homes["venue_id"].implode())
        & pl.col("mine").is_null()
    )
    return (
        df.join(mine, on=["home_id", "venue_id"], how="left", validate="m:1")
        .with_columns(pl.when(wrong).then(None).otherwise("venue_id").alias("venue_id"))
        .drop("mine")
    )


def _known_sites(league: str, df: pl.DataFrame) -> pl.DataFrame:
    """With the venue :data:`GAME_SITES` gives a game that has none; a site the schedule names stays."""
    sites = pl.read_csv(GAME_SITES).filter(pl.col("league") == league).select("game_id", known="venue_id")
    return (
        df.join(sites, on="game_id", how="left", validate="m:1", maintain_order="left")
        .with_columns(pl.col("venue_id").fill_null(pl.col("known")))
        .drop("known")
    )


def shape(league: str, season: int, schedule: pl.DataFrame, espn: pl.DataFrame | None = None) -> pl.DataFrame:
    """A league's schedule in :data:`COLUMNS`, one row per game that counts.

    Args:
        league: A key of :data:`LEAGUES`.
        season: The season the schedule is of.
        schedule: The published schedule (for the NFL, :func:`scoreboard_games`; for the PWHL,
            :func:`hockeytech_games`).
        espn: ESPN's scoreboard of the same season; the NHL needs it.

    Returns:
        pl.DataFrame: The columns of :data:`COLUMNS`; one the source lacks is null.
    """
    if league == "nhl":
        if espn is None:
            raise ValueError("the NHL schedule names no venue ids; pass ESPN's scoreboard games")
        df = _nhl(schedule, espn)
    elif league == "nfl":
        df = schedule
    else:
        df = {"cfb": _cfb, "mlb": _mlb, "pwhl": _pwhl}.get(league, _espn)(schedule)
    df = df.select((pl.col(c) if c in df.columns else pl.lit(None)).cast(t).alias(c) for c, t in COLUMNS.items())
    # a bracket game whose teams are not known yet has placeholder ids
    df = df.filter(pl.col("home_id") > 0, pl.col("away_id") > 0)
    if LEAGUES[league].pro:
        df = _clubs_only(df)
    for lg, listed, played in MISNAMED:
        if lg == league:
            df = df.with_columns(pl.col("venue_id").replace(listed, played))
    movable = pl.lit(True) if league == "cfb" else ~pl.col("neutral_site").fill_null(False)
    for lg, team, listed, own, first, last in WRONG_ARENAS:
        if lg == league and first <= season <= (last or season):
            wrong = (pl.col("home_id") == team) & (pl.col("venue_id") == listed) & movable
            df = df.with_columns(pl.when(wrong).then(pl.lit(own, pl.Int64)).otherwise("venue_id").alias("venue_id"))
    if league in PLAYED_AT:
        df = df.with_columns(
            pl.col("game_id").replace_strict(PLAYED_AT[league], default=pl.col("venue_id")).alias("venue_id")
        )
    df = _known_sites(league, df)
    for lg, year, venues, start in BUBBLES:
        if (lg, year) == (league, season):
            bubble = pl.col("venue_id").is_in(venues) & (pl.col("game_date") >= start)
            df = df.with_columns((pl.col("neutral_site").fill_null(False) | bubble).alias("neutral_site"))
    return _own_building(df) if (league, season) in WRONG_BUILDINGS else df


class Schedules:
    """Seasons of schedules, each fetched once."""

    def __init__(self) -> None:
        self._seen: dict[tuple[str, int], pl.DataFrame | None] = {}

    def get(self, league: str, season: int) -> pl.DataFrame | None:
        """The season's games from :func:`shape`; None when its schedule is not published."""
        if (league, season) not in self._seen:
            self._seen[league, season] = self._read(league, season)
        return self._seen[league, season]

    def _read(self, league: str, season: int) -> pl.DataFrame | None:
        lg = LEAGUES[league]
        if season < FIRST_SEASONS[league]:
            return None
        games = _hockeytech_season(lg.hockeytech, season) if lg.hockeytech else None
        if lg.schedule:
            games = _read_release_parquet(f"{RELEASES}/{lg.schedule}_{season}.parquet")
            if games is None:
                return None
        espn = _scoreboard_season(league, season) if lg.scoreboard else None
        out = shape(league, season, espn if games is None else games, espn)
        return None if out.is_empty() else out


def _host_homes(games: pl.DataFrame) -> pl.DataFrame:
    """``team_id``, ``venue_id``, ``placed``: each host's most-used venue and the share of its home games placed."""
    hosted = games.filter(~pl.col("neutral_site").fill_null(False)).select(
        pl.col("home_id").alias("team_id"), "venue_id", "game_date"
    )
    top = (
        hosted.drop_nulls("venue_id")
        .group_by("team_id", "venue_id")
        .agg(pl.len().alias("n"), pl.col("game_date").max().alias("last"))
        .sort("n", "last", "venue_id", descending=[True, True, False])
        .unique("team_id", keep="first", maintain_order=True)
    )
    placed = hosted.group_by("team_id").agg(pl.col("venue_id").is_not_null().mean().alias("placed"))
    return placed.join(top.select("team_id", "venue_id"), on="team_id", how="left", validate="1:1")


def carried_homes(league: str, season: int, schedules: Schedules, reach: int = 10) -> pl.DataFrame:
    """Home venues for the teams whose own season does not name them, from their nearest season that does.

    A team that :data:`FORMER_HOMES` lists for the season takes that home instead.

    Args:
        league: A key of :data:`LEAGUES`.
        season: The season to fill.
        schedules: Where the other seasons are read from.
        reach: How many seasons away to look.

    Returns:
        pl.DataFrame: ``team_id``, ``season``, ``venue_id``, as ``team_game_locations(home_venues=)`` takes them.
    """
    games = schedules.get(league, season)
    found: dict[int, int] = {}
    if games is not None:
        named = set(_host_homes(games).filter(pl.col("placed") >= MIN_PLACED)["team_id"])
        need = (set(games["home_id"]) | set(games["away_id"])) - named - {None}
        # a team that never hosts keeps the building ESPN lists for it, if any
        hosts = set(games.filter(~pl.col("neutral_site").fill_null(False))["home_id"])
        listed = set(games.drop_nulls("home_venue_id")["home_id"]) | set(games.drop_nulls("away_venue_id")["away_id"])
        need -= listed - hosts
        former = pl.read_csv(FORMER_HOMES).filter(
            pl.col("league") == league, pl.lit(season).is_between("first_season", "last_season")
        )
        found |= dict(former.select("team_id", "venue_id").iter_rows())
        need -= set(found)
        for step in range(1, reach + 1):
            for other in (season + step, season - step):
                near = schedules.get(league, other) if need else None
                if near is None:
                    continue
                homes = _host_homes(near).filter(pl.col("placed") >= MIN_PLACED, pl.col("team_id").is_in(list(need)))
                found |= dict(homes.select("team_id", "venue_id").iter_rows())
                need -= set(homes["team_id"])
    return pl.DataFrame(
        {"team_id": list(found), "season": [season] * len(found), "venue_id": list(found.values())},
        schema={"team_id": pl.Int64, "season": pl.Int64, "venue_id": pl.Int64},
    )


def own_venues(league: str) -> pl.DataFrame:
    """The venues of a league in :data:`OWN_VENUES` by its own ids, in the columns ``team_game_locations`` reads."""
    return pl.read_csv(OWN_VENUES[league], schema_overrides={"venue_id": pl.Int64, "elevation_m": pl.Float64})


def build(league: str, season: int, schedules: Schedules, venues: pl.DataFrame) -> pl.DataFrame | None:
    """One season's file; None when its schedule is not published.

    Raises:
        ValueError: If the venue table lacks the sites of more than :data:`MAX_UNKNOWN` of the games.
    """
    games = schedules.get(league, season)
    if games is None:
        return None
    out = team_game_locations(games, venues, home_venues=carried_homes(league, season, schedules))
    assert isinstance(out, pl.DataFrame)
    unknown = out.filter(~pl.col("venue_id").is_in(venues["venue_id"].implode()))["venue_id"]
    known = out["dist_from_home_km"].is_not_null().mean()
    print(f"{league} {season}: {out.height // 2:,} games, {known:.1%} of rows placed", flush=True)
    if len(unknown):
        print(f"  not in the venue table: {sorted(unknown.unique())}", flush=True)
    if len(unknown) > MAX_UNKNOWN * out.height:
        raise ValueError(
            f"{league} {season}: the venue table lacks {len(unknown) / out.height:.1%} of the games' sites"
        )
    return out


def current_season(league: str, today: dt.date) -> int:
    """The season being played, or the last one played: it turns over in the league's first month."""
    lg = LEAGUES[league]
    first = int(lg.months.split()[0])
    return today.year + (1 if lg.ending_year and today.month >= first else 0) - (
        1 if not lg.ending_year and today.month < first else 0
    )  # fmt: skip


def changed(files: list[Path], published: list[dict[str, Any]]) -> list[Path]:
    """The files whose bytes differ from the release's asset of the same name (``digest`` is ``sha256:<hex>``)."""
    digests = {a["name"]: a.get("digest") for a in published}
    return [f for f in files if digests.get(f.name) != f"sha256:{hashlib.sha256(f.read_bytes()).hexdigest()}"]


def upload(
    files: list[Path],
    tag: str = TAG,
    notes: str = NOTES,
    pkg_function: str | None = "sportsdataverse.venues.load_game_locations()",
) -> None:
    """Publish the files that changed; the release is created when it does not exist."""
    try:
        release = json.loads(_invoke_gh(["api", f"repos/{REPO}/releases/tags/{tag}"]))
    except _GhCliError as exc:
        if "HTTP 404" not in str(exc):
            raise
        _invoke_gh(["release", "create", tag, "-R", REPO, "--title", tag, "--notes", notes])
        new = files
    else:
        pages = json.loads(
            _invoke_gh(["api", "--paginate", "--slurp", f"repos/{REPO}/releases/{release['id']}/assets"])
        )
        new = changed(files, [asset for page in pages for asset in page])
    print(f"{len(new)} of {len(files)} files changed")
    if new:
        sportsdataverse_upload(new, tag, pkg_function=pkg_function)


def main(argv: list[str] | None = None) -> int:
    """Build the asked-for files, and upload the ones that changed with ``--upload``."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--league", nargs="+", choices=list(LEAGUES), default=list(LEAGUES))
    when = ap.add_mutually_exclusive_group(required=True)
    when.add_argument("--season", nargs="+", type=int)
    when.add_argument("--current", action="store_true", help="only the season being played")
    when.add_argument("--all", action="store_true", help="every season from the league's first")
    ap.add_argument("--upload", action="store_true", help=f"upload the files that changed to the {TAG} release")
    args = ap.parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    today, schedules, files = dt.date.today(), Schedules(), []
    failed = 0
    espn_venues = load_espn_venues()
    assert isinstance(espn_venues, pl.DataFrame)
    for league in args.league:
        now = current_season(league, today)
        seasons = args.season or ([now] if args.current else range(FIRST_SEASONS[league], now + 1))
        for season in seasons:
            try:
                df = build(league, season, schedules, own_venues(league) if league in OWN_VENUES else espn_venues)
            except (
                SportsDataverseError,
                LookupError,
                ValueError,
            ) as exc:  # the other files still go out; the job ends red
                print(f"::error::{league} {season}: {exc!r}", flush=True)
                failed += 1
                continue
            if df is None:
                print(f"{league} {season}: no schedule published", flush=True)
                continue
            files.append(args.out / f"{league}_game_locations_{season}.parquet")
            df.write_parquet(files[-1])
    if args.upload:
        upload(files)
    return int(failed > 0)


if __name__ == "__main__":
    sys.exit(main())
