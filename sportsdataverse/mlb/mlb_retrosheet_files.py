"""Retrosheet's reference files: people, parks, teams, rosters, schedules, game logs, transactions and event files.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties may
contact Retrosheet at "www.retrosheet.org".
"""

from __future__ import annotations

import csv
import re
import zipfile
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mlb import mlb_retrosheet_runtime as _rs
from sportsdataverse.mlb.mlb_retrosheet import Seasons, _output, _warn_missing

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = [
    "load_mlb_retrosheet_ballparks",
    "load_mlb_retrosheet_coaches",
    "load_mlb_retrosheet_discrepancies",
    "load_mlb_retrosheet_ejections",
    "load_mlb_retrosheet_events",
    "load_mlb_retrosheet_franchises",
    "load_mlb_retrosheet_game_logs",
    "load_mlb_retrosheet_managers",
    "load_mlb_retrosheet_people",
    "load_mlb_retrosheet_relatives",
    "load_mlb_retrosheet_rosters",
    "load_mlb_retrosheet_schedules",
    "load_mlb_retrosheet_teams",
    "load_mlb_retrosheet_transactions",
    "load_mlb_retrosheet_umpires",
    "load_mlb_retrosheet_wpbl",
]

_US_DATE = "%m/%d/%Y"
_FIRST_LAST = _rs.Table(dates=("first_g", "last_g"))
_FILES: dict[str, _rs.Table] = {
    # Birth and death dates are left as text: a day or month that is not known is 00.
    "people": _rs.Table(
        dates=_rs._cols("debut_p last_p debut_c last_c debut_m last_m debut_u last_u"), floats=("height", "weight")
    ),
    "coaches": _rs.Table(ints=("year",), dates=("first_g", "last_g")),
    "managers": _FIRST_LAST,
    "umpires": _FIRST_LAST,
    "relatives": _rs.Table(),
    "ballparks": _rs.Table(dates=("start", "end"), date_format=_US_DATE),
    "teams": _rs.Table(ints=("first", "last")),
    "franchises": _rs.Table(dates=("start", "end"), date_format=_US_DATE),
    "ejections": _rs.Table(ints=("dh", "inning"), dates=("date",), date_format=_US_DATE, unknown=-1),
    "transactions": _rs.Table(ints=_rs._cols("time transaction_id draft_round pick_number"), padded=("type",)),
    "discrepancies": _rs.Table(ints=("year",)),
    "schedule": _rs.Table(ints=_rs._cols("number visitor_game home_game"), dates=("date",), lower=("day_night",)),
}
_TRANSACTION_COLUMNS = _rs._cols(
    "primary_date time approximate secondary_date secondary_approximate transaction_id player type from_team "
    "from_league to_team to_league draft_type draft_round pick_number info"
)
_SCHEDULE_COLUMNS = _rs._cols(
    "date number day visitor visitor_league visitor_game home home_league home_game day_night location postponed makeup"
)
_FRANCHISE_COLUMNS = _rs._cols(
    "franchise team league division location nickname alternate_nickname start end city state"
)
_ROSTER_COLUMNS = _rs._cols("id last first bats throws team position")

_LOG_OFFENSE = _rs._cols("ab h 2b 3b hr rbi sh sf hbp bb ibb k sb cs gidp ci lob")
_LOG_PITCHING = _rs._cols("pitchers_used individual_er team_er wp bk")
_LOG_FIELDING = _rs._cols("po a e pb dp tp")


def _log_columns() -> tuple[list[str], list[str]]:
    """The 161 fields of a game log in file order, and those that are whole numbers."""
    sides = ("visitor", "home")
    totals = [[f"{side}_{c}" for c in (*_LOG_OFFENSE, *_LOG_PITCHING, *_LOG_FIELDING)] for side in sides]
    starters = [[f"{side}_{i}_{c}" for i in range(1, 10) for c in ("id", "name", "position")] for side in sides]
    people = ["umpire_hp", "umpire_1b", "umpire_2b", "umpire_3b", "umpire_lf", "umpire_rf"]
    people += ["visitor_manager", "home_manager", "winning_pitcher", "losing_pitcher", "saving_pitcher"]
    people += ["game_winning_rbi", "visitor_starting_pitcher", "home_starting_pitcher"]
    names = _rs._cols(
        "date number day visitor visitor_league visitor_game home home_league home_game visitor_score home_score "
        "length_outs day_night completion forfeit protest park_id attendance duration visitor_line_score home_line_score"
    )
    columns = [*names, *totals[0], *totals[1]]
    columns += [f"{who}_{c}" for who in people for c in ("id", "name")]
    columns += [*starters[0], *starters[1], "additional_info", "acquisition_info"]
    ints = _rs._cols("visitor_game home_game visitor_score home_score length_outs attendance duration")
    return columns, [*ints, *totals[0], *totals[1], *(c for c in starters[0] + starters[1] if c.endswith("position"))]


_LOG_COLUMNS, _LOG_INTS = _log_columns()
_LOGS = _rs.Table(ints=tuple(_LOG_INTS), dates=("date",), lower=("day_night",), unknown=-1)
#: The game logs that are one file for every season.
_SPECIAL_LOGS = {
    "all_star": "GLAS",
    "wild_card": "GLWC",
    "division_series": "GLDV",
    "lcs": "GLLC",
    "world_series": "GLWS",
    "chronicle_telegraph_cup": "GLCT",
}

#: Where each kind of event file is, and which of the archive's members it is.
_EVENT_FILES = {
    "regular": ("events/{season}eve.zip", r"(?P<season>\d{4}).*\.E[VD]."),
    "box": ("events/{season}box.zip", r"(?P<season>\d{4}).*\.EB."),
    "all_star": ("events/{season}as.zip", r"(?P<season>\d{4}).*\.EV."),
    "postseason": ("events/{season}post.zip", r"(?P<season>\d{4}).*\.EV."),
    "postseason_box": ("events/allebe.zip", r"(?P<season>\d{4})\.EBE"),
    "negro_leagues": ("events/allevr.zip", r"(?P<season>\d{4})\.EVR"),
    "negro_leagues_box": ("events/allebr.zip", r"(?P<season>\d{4})\.EBR"),
}

#: The Women's Pro Baseball League archive: its season tables, then its reference files.
_WPBL_ARCHIVE = "WPBL/WPBLdata.zip"
_WPBL_FILES = {
    "ballparks": ("ballparks.csv", _FILES["ballparks"]),
    # These players' dates are typed year, day, month, unlike every other file's, so they stay text.
    "people": ("biofile0.csv", _rs.Table(floats=("height",))),
    "coaches": ("coaches.csv", _rs.Table(ints=("year",), dates=("start", "end"), date_format=_US_DATE)),
    "ejections": ("ejections.csv", _FILES["ejections"]),
    "teams": ("teams.csv", _FILES["teams"]),
}


def _whole(table: str, path: str, member: str, fn: str, names: tuple[str, ...] | None = None) -> pl.DataFrame:
    data = _rs._required(_rs._archive(path), member, path)
    return _rs._typed(data, _FILES[table], fn, list(names) if names else None)


def _years(archive: zipfile.ZipFile, pattern: str, path: str) -> dict[int, list[str]]:
    """The archive's members whose name matches, by the season in the name. None at all is a moved file, not a gap."""
    found: dict[int, list[str]] = {}
    for name in sorted(i.filename for i in archive.infolist()):
        m = re.fullmatch(pattern, name.rsplit("/", 1)[-1], re.IGNORECASE)
        if m:
            found.setdefault(int(m["season"]), []).append(name)
    if not found:
        raise NoDataError(f"{_rs.RETROSHEET}/{path} no longer holds the files expected in it")
    return found


def _rows(data: bytes) -> Iterator[list[str]]:
    """The fields of each line that has any. A line is read by itself, so a stray quote cannot swallow the next one."""
    for raw_line in _rs._text(data).split("\n"):
        line = raw_line.rstrip("\r")
        row = next(csv.reader([line]), []) if '"' in line else line.split(",")
        if any(row):
            yield row


def load_mlb_retrosheet_people(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's biographical file: every player, manager, coach and umpire.

    Names, birth and death, burial, first and last games in each role, bats, throws, height and weight.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per person; ``id`` is ``key_retro`` in ``load_mlb_chadwick_register``.

        | col_name | type | description |
        |:---|:---|:---|
        | id | Utf8 | Retrosheet person id (key_retro in the Chadwick register). |
        | lastname | Utf8 | Family name of the person. |
        | usename | Utf8 | First name or nickname the person went by. |
        | fullname | Utf8 | Full name, middle names included. |
        | birthdate | Utf8 | Birth date as YYYYMMDD text; 00 for a month or day not known. |
        | birthcity | Utf8 | City where the person was born. |
        | birthstate | Utf8 | State or province of birth. |
        | birthcountry | Utf8 | Country of birth. |
        | deathdate | Utf8 | Death date as YYYYMMDD text; 00 for a month or day not known. |
        | deathcity | Utf8 | City where the person died. |
        | deathstate | Utf8 | State or province of death. |
        | deathcountry | Utf8 | Country of death. |
        | cemetery | Utf8 | Cemetery, or what was done with the remains. |
        | cem_city | Utf8 | City of the cemetery. |
        | cem_state | Utf8 | State or province of the cemetery. |
        | cem_ctry | Utf8 | Country of the cemetery. |
        | cem_note | Utf8 | Note on the burial. |
        | birthname | Utf8 | Name at birth, where it was different. |
        | altname | Utf8 | Other name used, with the dates it was used. |
        | debut_p | Date | Date of the first major-league game as a player. |
        | last_p | Date | Date of the last major-league game as a player. |
        | debut_c | Date | Date of the first major-league game as a coach. |
        | last_c | Date | Date of the last major-league game as a coach. |
        | debut_m | Date | Date of the first major-league game as a manager. |
        | last_m | Date | Date of the last major-league game as a manager. |
        | debut_u | Date | Date of the first major-league game as an umpire. |
        | last_u | Date | Date of the last major-league game as an umpire. |
        | bats | Utf8 | Bats: L, R or B for both. |
        | throws | Utf8 | Throws: L, R or B for both. |
        | height | Float64 | Height in inches. |
        | weight | Float64 | Weight in pounds. |
        | hof | Utf8 | HOF for a member of the Hall of Fame, else null. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_people
            people = load_mlb_retrosheet_people()

        Hall of Famers::

            import polars as pl
            people.filter(pl.col("hof") == "HOF").select("id", "fullname", "debut_p", "last_p")

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/biofile.htm
    """
    frame = _whole("people", "downloads/biodata.zip", "biofile0.csv", "load_mlb_retrosheet_people")
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_coaches(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's coaches by team and season.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per coach, team, season, role and stint.

        | col_name | type | description |
        |:---|:---|:---|
        | id | Utf8 | Retrosheet person id (key_retro in the Chadwick register). |
        | year | Int64 | Season coached. |
        | team | Utf8 | Retrosheet team code (three characters). |
        | role | Utf8 | Job on the staff: Pitching, Hitting, 1B, 3B, Bench or Bullpen; null where not known. |
        | first_g | Date | Date of the coach's first game in the role. |
        | last_g | Date | Date of the coach's last game in the role. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_coaches
            coaches = load_mlb_retrosheet_coaches()

        One club's staff::

            import polars as pl
            coaches.filter((pl.col("team") == "ATL") & (pl.col("year") == 1995))

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    """
    frame = _whole("coaches", "downloads/biodata.zip", "coaches0.csv", "load_mlb_retrosheet_coaches")
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_managers(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's managers, with their first and last games.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per manager of 1895 on, with dates from the box scores;
        ``debut_m`` and ``last_m`` in ``load_mlb_retrosheet_people`` cover a whole career.

        | col_name | type | description |
        |:---|:---|:---|
        | id | Utf8 | Retrosheet person id (key_retro in the Chadwick register). |
        | lastname | Utf8 | Manager's last name. |
        | firstname | Utf8 | Manager's first name. |
        | first_g | Date | Date of the first game managed. |
        | last_g | Date | Date of the last game managed. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_managers
            managers = load_mlb_retrosheet_managers()

        A manager's games::

            import polars as pl
            from sportsdataverse.mlb import load_mlb_retrosheet_team_stats
            teams = load_mlb_retrosheet_team_stats(1995).filter(pl.col("stattype") == "value")
            teams.join(managers, left_on="mgr", right_on="id").group_by("lastname").agg(pl.col("win").sum())

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvmanagers.html
    """
    frame = _whole("managers", "downloads/biodata.zip", "managers0.csv", "load_mlb_retrosheet_managers")
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_umpires(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's umpires, with their first and last games.

    A game's own crew is in ``load_mlb_retrosheet_games``, and changes during it in the umpire columns of
    ``load_mlb_retrosheet_plays``.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per umpire of 1895 on. Those who worked only from 1871 to 1894 are in
        ``load_mlb_retrosheet_people`` alone.

        | col_name | type | description |
        |:---|:---|:---|
        | id | Utf8 | Retrosheet person id (key_retro in the Chadwick register). |
        | lastname | Utf8 | Umpire's last name. |
        | firstname | Utf8 | Umpire's first name. |
        | first_g | Date | Date of the first game umpired. |
        | last_g | Date | Date of the last game umpired. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_umpires
            umpires = load_mlb_retrosheet_umpires()

        Games behind the plate::

            from sportsdataverse.mlb import load_mlb_retrosheet_games
            games = load_mlb_retrosheet_games(2023)
            games.join(umpires, left_on="umphome", right_on="id").group_by("lastname", "firstname").len()

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvumpires.html
    """
    frame = _whole("umpires", "downloads/biodata.zip", "umpires0.csv", "load_mlb_retrosheet_umpires")
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_relatives(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's family ties between people in the biographical file.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per tie: ``id1`` is the ``relation`` of ``id2``.

        | col_name | type | description |
        |:---|:---|:---|
        | id1 | Utf8 | Retrosheet id of the person who is the relation. |
        | relation | Utf8 | What id1 is to id2: Brother, Father, Grandfather, Uncle and so on. |
        | id2 | Utf8 | Retrosheet id of the person id1 is related to. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_relatives
            relatives = load_mlb_retrosheet_relatives()

        Brothers::

            import polars as pl
            relatives.filter(pl.col("relation") == "Brother")

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    """
    frame = _whole("relatives", "downloads/biodata.zip", "relatives.csv", "load_mlb_retrosheet_relatives")
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_ballparks(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's ballparks.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per park; ``parkid`` is ``site`` in the game tables.

        | col_name | type | description |
        |:---|:---|:---|
        | parkid | Utf8 | Retrosheet ballpark id (site in the game tables). |
        | name | Utf8 | Name of the ballpark. |
        | aka | Utf8 | Other names the ballpark has had. |
        | city | Utf8 | City of the ballpark. |
        | state | Utf8 | State, province or country code of the ballpark. |
        | start | Date | Date of the park's first major-league game; null for most Negro League parks. |
        | end | Date | Date of the park's last major-league game; null while in use and for most Negro League parks. |
        | league | Utf8 | League the park was used by. |
        | notes | Utf8 | Notes on the park and its use. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_ballparks
            ballparks = load_mlb_retrosheet_ballparks()

        Parks still in use::

            import polars as pl
            ballparks.filter(pl.col("start").is_not_null() & pl.col("end").is_null())

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/game.htm
    """
    frame = _whole("ballparks", "ballparks.zip", "ballparks.csv", "load_mlb_retrosheet_ballparks")
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_teams(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's team codes, with each team's league, city, nickname, first season and last.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per team code, as used in every Retrosheet table.

        | col_name | type | description |
        |:---|:---|:---|
        | team | Utf8 | Retrosheet team code (three characters). |
        | league | Utf8 | League code (AL, NL, NN1, NAL and so on), several joined by semicolons; null for independent and all-star teams. |
        | city | Utf8 | City, or the first part of the name. |
        | nickname | Utf8 | Nickname the team used. |
        | first | Int64 | First season of the team code. |
        | last | Int64 | Last season of the team code. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_teams
            teams = load_mlb_retrosheet_teams()

        Clubs of the first Negro National League, some of which joined other leagues::

            import polars as pl
            teams.filter(pl.col("league").str.contains("NN1"))

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/game.htm
    """
    frame = _whole("teams", "teams.zip", "teams.csv", "load_mlb_retrosheet_teams")
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_franchises(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's list of franchises: every name and team code the 30 clubs of today have played under.

    A team code changes when a club moves (the Braves are BSN, MLN and ATL). ``franchise`` is the club's code today,
    so it joins their seasons. Clubs that no longer exist are not in it, Negro League clubs included.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per franchise and span of dates with the same code, league, division and name.

        | col_name | type | description |
        |:---|:---|:---|
        | franchise | Utf8 | Team code the club has today. |
        | team | Utf8 | Team code in Retrosheet's tables for games of that span. |
        | league | Utf8 | League the club played in (NA, NL, AA, AL). |
        | division | Utf8 | Division (E, C or W); null before 1969. |
        | location | Utf8 | City or area in the club's name. |
        | nickname | Utf8 | Nickname of the club. |
        | alternate_nickname | Utf8 | Another nickname in use at the time. |
        | start | Date | First game under that name. |
        | end | Date | Last game under that name; null for the current one. |
        | city | Utf8 | City of the home ballpark. |
        | state | Utf8 | State or province of the home ballpark. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404).
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection), or a web page came back.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_franchises
            franchises = load_mlb_retrosheet_franchises()

        Every code the Braves have had::

            import polars as pl
            franchises.filter(pl.col("franchise") == "ATL")["team"].unique()

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/CurrentNames.csv
    """
    fn = "load_mlb_retrosheet_franchises"
    data = _rs._fetch(f"{_rs.RETROSHEET}/CurrentNames.csv")
    return _output(_rs._typed(data, _FILES["franchises"], fn, list(_FRANCHISE_COLUMNS)), return_as_pandas)


def load_mlb_retrosheet_ejections(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's ejections since 1889.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per person ejected from a game.

        | col_name | type | description |
        |:---|:---|:---|
        | gameid | Utf8 | Retrosheet game id (gid in the game tables). |
        | date | Date | Date of the game. |
        | dh | Int64 | 1 or 2 for a game of a doubleheader, else null. |
        | ejectee | Utf8 | Retrosheet id of the person ejected. |
        | ejecteename | Utf8 | Name of the person ejected. |
        | team | Utf8 | Retrosheet code of the ejected person's team. |
        | job | Utf8 | P player, M manager, C coach, T trainer or N for anyone else. |
        | umpire | Utf8 | Retrosheet id of the umpire. |
        | umpirename | Utf8 | Name of the umpire. |
        | inning | Int64 | Inning of the ejection; null where not known. |
        | reason | Utf8 | Reason for the ejection. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_ejections
            ejections = load_mlb_retrosheet_ejections()

        By umpire::

            ejections.group_by("umpirename").len().sort("len", descending=True).head()

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/eject.htm
    """
    frame = _whole("ejections", "ejections.zip", "ejections.csv", "load_mlb_retrosheet_ejections")
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_transactions(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's transactions: trades, signings, drafts, releases and the rest, from the 1870s to February 2022.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per player and step. Rows sharing a ``transaction_id`` are one deal. The dates are text
        (``YYYYMMDD``) because a day or month that is not known is ``00``.

        | col_name | type | description |
        |:---|:---|:---|
        | primary_date | Utf8 | Date as YYYYMMDD text; 00 for a day not known, 0000 for a month and day not known, some time before the season began. |
        | time | Int64 | Null before the day's games, 1 between two teams' games that day, 2 after them; in the off season it may order a player's moves. |
        | approximate | Utf8 | @ where the date is a guess, else null. |
        | secondary_date | Utf8 | Signing date of an amateur draft pick, as YYYYMMDD text. |
        | secondary_approximate | Utf8 | @ where the secondary date is a guess, else null. |
        | transaction_id | Int64 | Number shared by every row of one transaction. |
        | player | Utf8 | Retrosheet id, or the name of a player who never reached the major leagues; null where nobody is named. |
        | type | Utf8 | Kind of move: T trade, P purchase, F free agent signing, R release, W waivers, Da amateur draft, D rule 5 draft; Retrosheet's readme lists all. |
        | from_team | Utf8 | Team left: a Retrosheet code or a minor-league club's name. |
        | from_league | Utf8 | League left: a major-league code, or a minor league's name in parentheses. |
        | to_team | Utf8 | Team joined: a Retrosheet code or a minor-league club's name. |
        | to_league | Utf8 | League joined: a major-league code, or a minor league's name in parentheses. |
        | draft_type | Utf8 | Amateur draft phase: S secondary, A secondary active, L American Legion, D Dominican; null for the regular draft. |
        | draft_round | Int64 | Round of the amateur draft. |
        | pick_number | Int64 | Pick within the draft. |
        | info | Utf8 | Cash, conditions and other notes, as Retrosheet writes them. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_transactions
            transactions = load_mlb_retrosheet_transactions()

        Amateur draft picks::

            import polars as pl
            transactions.filter(pl.col("type") == "Da")

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/transactions/index.html
    """
    frame = _whole(
        "transactions", "transactions/tranDB.zip", "tran.txt", "load_mlb_retrosheet_transactions", _TRANSACTION_COLUMNS
    )
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_discrepancies(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's list of where its totals and the official ones disagree, 1895 to 1988.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per statistic of a player's game or season that Retrosheet and the league's official
        sheets count differently.

        | col_name | type | description |
        |:---|:---|:---|
        | id | Utf8 | Retrosheet's number for the discrepancy (1895N0001). |
        | player | Utf8 | Retrosheet id of the player. |
        | year | Int64 | Season of the discrepancy. |
        | team | Utf8 | Retrosheet team code (three characters). |
        | type | Utf8 | O offense, P pitching or D defense. |
        | pos | Utf8 | Fielding position, for defense. |
        | cat | Utf8 | Statistic in question (AB, H, RBI, ER, IP and so on). |
        | game | Utf8 | Date and number of the game in question; null for a season total. |
        | retro | Utf8 | Retrosheet's figure, as text (an innings figure ends .1 or .2). |
        | official | Utf8 | The official figure, as text. |
        | cross | Utf8 | Id of the discrepancy this one is tied to. |
        | code | Utf8 | Retrosheet's code for the kind of discrepancy (SWAP, DUP, OPP, PAA, ADD); several are joined by semicolons. |
        | x | Utf8 | Further mark or note on the discrepancy. |
        | notes | Utf8 | Explanation of the difference. |
        | accepted | Utf8 | Y where Retrosheet's figure has been accepted; a few rows have a note here instead. |

    Raises:
        NoDataError: Retrosheet no longer has the file where it was (404), or its archive does not hold the table.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        The whole file::

            from sportsdataverse.mlb import load_mlb_retrosheet_discrepancies
            discrepancies = load_mlb_retrosheet_discrepancies()

        Home runs in dispute::

            import polars as pl
            discrepancies.filter((pl.col("cat") == "HR") & (pl.col("type") == "O"))

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    """
    frame = _whole("discrepancies", "downloads/discreps.zip", "discreps.csv", "load_mlb_retrosheet_discrepancies")
    return _output(frame, return_as_pandas)


def _seasons_wanted(seasons: Seasons | None, held: dict[int, list[str]], fn: str) -> list[int]:
    if seasons is None:
        return sorted(held)
    wanted = _rs._season_list(seasons)
    _warn_missing(fn, [s for s in wanted if s not in held])
    return [s for s in wanted if s in held]


def load_mlb_retrosheet_rosters(
    seasons: Seasons | None = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's rosters: every player on every team, by season, from 1871.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        seasons (int | Iterable[int] | None): Season or seasons. None (default) for all (about 140,000 rows).
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per player on a roster. An All-Star roster (``roster`` ``ALS`` or ``NLS``) lists players
        again: leave those two rosters out to count each team's players once.

        | col_name | type | description |
        |:---|:---|:---|
        | season | Int64 | Season of the roster. |
        | roster | Utf8 | Team whose roster it is: a Retrosheet team code, or ALS and NLS for the All-Star teams. |
        | id | Utf8 | Retrosheet person id (key_retro in the Chadwick register). |
        | last | Utf8 | Player's last name. |
        | first | Utf8 | Player's first name. |
        | bats | Utf8 | Bats: L, R, B for both, or ? where not known. |
        | throws | Utf8 | Throws: L, R, B for both, or ? where not known. |
        | team | Utf8 | Retrosheet code of the player's team. |
        | position | Utf8 | Main position: P, C, 1B, 2B, 3B, SS, CF, OF, DH, PH, PR, or X, B or null where not known. |

    Raises:
        ValueError: a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: Retrosheet no longer has the file where it was (404).
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_rosters
            rosters = load_mlb_retrosheet_rosters(2023)

        One club::

            import polars as pl
            rosters.filter(pl.col("roster") == "ATL")

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/game.htm
    """
    fn = "load_mlb_retrosheet_rosters"
    archive = _rs._archive("rosters.zip")
    held = _years(archive, r"\w{3}(?P<season>\d{4})\.ROS", "rosters.zip")
    rows = []
    for season in _seasons_wanted(seasons, held, fn):
        for name in held[season]:
            roster = name.rsplit("/", 1)[-1][:3]
            rows += [(season, roster, *(v or None for v in row)) for row in _rows(_rs._bytes(archive, name))]
    if not rows:
        return _output(_rt._empty_from_schema("autodoc/mlb/load_mlb_retrosheet_rosters"), return_as_pandas)
    text = dict.fromkeys(("roster", *_ROSTER_COLUMNS), pl.String)
    return _output(pl.DataFrame(rows, schema={"season": pl.Int64, **text}, orient="row"), return_as_pandas)


def _schedule(data: bytes, season: int, fn: str) -> pl.DataFrame:
    """One season's schedule under one set of names: a few files have no header row, and a few have a location."""
    data = data.lstrip()
    first = next(_rows(data[: data.find(b"\n")]))
    names = [c for c in _SCHEDULE_COLUMNS if c != "location" or len(first) == len(_SCHEDULE_COLUMNS)]
    if first[0].lower() == "date":
        data = data[data.find(b"\n") + 1 :]
    frame = _rs._typed(data, _FILES["schedule"], fn, names)
    if "location" not in frame.columns:
        frame = frame.with_columns(pl.lit(None, pl.String).alias("location"))
    # 2024 on spell the weekday out, and 2024 has five games marked 0 for day or night.
    frame = frame.with_columns(
        pl.col("day").str.slice(0, 3),
        pl.when(pl.col("day_night") != "0").then(pl.col("day_night")).alias("day_night"),
    )
    return frame.select(pl.lit(season, pl.Int64).alias("season"), *_SCHEDULE_COLUMNS)


def load_mlb_retrosheet_schedules(
    seasons: Seasons | None = None, original_2020: bool = False, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load the regular season as it was scheduled before it began, from 1877, with postponements and makeup dates.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        seasons (int | Iterable[int] | None): Season or seasons. None (default) for all (about 236,000 rows).
        original_2020 (bool): 2020 only: the 162-game schedule drawn up before the pandemic, in place of the 60-game
            one that was played.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per scheduled game. These are plans, not results: a game that was moved keeps its first
        date and gives the reason in ``postponed`` and the new date in ``makeup``.

        | col_name | type | description |
        |:---|:---|:---|
        | season | Int64 | Season of the schedule. |
        | date | Date | Date the game was scheduled for. |
        | number | Int64 | 0 for the day's only game between the teams; 1 or 2 for a game of a doubleheader. |
        | day | Utf8 | Day of the week (Sun, Mon and so on). |
        | visitor | Utf8 | Retrosheet code of the visiting team. |
        | visitor_league | Utf8 | League of the visiting team. |
        | visitor_game | Int64 | Number of the game in the visiting team's schedule. |
        | home | Utf8 | Retrosheet code of the home team. |
        | home_league | Utf8 | League of the home team. |
        | home_game | Int64 | Number of the game in the home team's schedule. |
        | day_night | Utf8 | d for a day game, n for night, a for afternoon, e for evening (after 5 PM). |
        | location | Utf8 | Retrosheet ballpark id, in the few seasons whose file gives it. |
        | postponed | Utf8 | Why the game was moved or canceled, or where it was moved to; null where played as scheduled. |
        | makeup | Utf8 | Date or dates it was made up, as text; null where it was not moved. |

    Raises:
        ValueError: a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: Retrosheet no longer has the file (404), or it no longer holds the original 2020 schedule.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_schedules
            schedule = load_mlb_retrosheet_schedules(2023)

        Games that were postponed::

            import polars as pl
            schedule.filter(pl.col("postponed").is_not_null())

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org/schedule/index.html
    """
    fn = "load_mlb_retrosheet_schedules"
    path = "schedule/schedule.zip"
    archive = _rs._archive(path)
    held = _years(archive, r"(?P<season>\d{4})schedule\.csv", path)
    if original_2020:
        held |= _years(archive, r"(?P<season>2020)sched-orig\.csv", path)
    frames = [_schedule(_rs._bytes(archive, held[s][0]), s, fn) for s in _seasons_wanted(seasons, held, fn)]
    if not frames:
        return _output(_rt._empty_from_schema("autodoc/mlb/load_mlb_retrosheet_schedules"), return_as_pandas)
    return _output(pl.concat(frames, how="vertical_relaxed"), return_as_pandas)


def _game_log(path: str, fn: str) -> pl.DataFrame:
    url = f"{_rs.CHADWICK_RETROSHEET}/{path}"
    data = _rs._fetch(url)
    if data.partition(b"\n")[0].count(b",") < len(_LOG_COLUMNS) - 1:
        raise AssetFetchError(f"{url} answered with something other than a game log")
    return _rs._typed(data, _LOGS, fn, _LOG_COLUMNS)


def _season_log(season: int, fn: str) -> pl.DataFrame:
    try:
        log = _game_log(f"seasons/{season}/GL{season}.TXT", fn)
    except NoDataError:
        # 2024's name is in lower case.
        log = _game_log(f"seasons/{season}/gl{season}.txt", fn)
    if log.is_empty() or log["date"].dt.year().unique().to_list() != [season]:
        raise AssetFetchError(f"{fn}: invalid game log dates for season {season}")
    return log


def _available_season_log(season: int, fn: str) -> pl.DataFrame | None:
    """Only a missing file in both casings is a skippable gap."""
    try:
        return _season_log(season, fn)
    except NoDataError:
        return None


def load_mlb_retrosheet_game_logs(
    seasons: Seasons | None = None, kind: str = "regular", return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's game logs: 161 fields per major-league game since 1871, with both starting lineups.

    The logs are the only Retrosheet table with the results of games from 1876 to 1894. They are read from the Chadwick
    Baseball Bureau's copy of Retrosheet's files. A season's log holds its regular season; ``kind`` has the rest.
    For regular logs a 404 on both filename variants warns once per batch with the missing seasons.
    Other transfer failures and mismatched log years raise instead of returning incomplete results.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        seasons (int | Iterable[int] | None): Season or seasons, 1871 on. Required for ``kind="regular"``, where each
            season is a download of its own; for the other kinds None (default) is every season.
        kind (str): ``regular`` (default), ``all_star``, ``wild_card``, ``division_series``, ``lcs``,
            ``world_series`` or ``chronicle_telegraph_cup`` (1900).
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per game. A statistic nobody recorded is null.

        ``load_field_descriptions(function="load_mlb_retrosheet_game_logs")`` describes every column.

        | col_name | type | description |
        |:---|:---|:---|
        | date, number, day, day_night | Date, Utf8 | Date, game of the day, weekday, and d or n. |
        | visitor, visitor_league, visitor_game, home, home_league, home_game | Utf8, Int64 | Each team, its league and its game number that season. |
        | visitor_score, home_score, visitor_line_score, home_line_score | Int64, Utf8 | Runs, in all and by inning. |
        | length_outs, completion, forfeit, protest | Int64, Utf8 | Length in outs; notes on suspended, forfeited and protested games. |
        | park_id, attendance, duration | Utf8, Int64 | Ballpark id, attendance and minutes played. |
        | visitor_ab to visitor_tp | Int64 | The visitors' batting, pitching and fielding totals. |
        | home_ab to home_tp | Int64 | The same totals for the home team. |
        | umpire_hp_id to umpire_rf_name | Utf8 | The umpires. |
        | visitor_manager_id, visitor_manager_name, home_manager_id, home_manager_name | Utf8 | The managers. |
        | winning_pitcher_id to saving_pitcher_name | Utf8 | Pitchers of record. |
        | game_winning_rbi_id, game_winning_rbi_name | Utf8 | Who drove in the winning run. |
        | visitor_starting_pitcher_id, visitor_starting_pitcher_name, home_starting_pitcher_id, home_starting_pitcher_name | Utf8 | The starting pitchers. |
        | visitor_1_id to visitor_9_position | Utf8, Int64 | The visitors' starting lineup. |
        | home_1_id to home_9_position | Utf8, Int64 | The home team's starting lineup. |
        | additional_info, acquisition_info | Utf8 | Retrosheet's notes, and how complete the record is. |

    Raises:
        ValueError: an unknown ``kind``, no season for ``regular``, a season that is not a whole year, or HTTP 400 /
            422.
        NoDataError: the one file of a ``kind`` other than ``regular`` is no longer where it was (404).
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection), or a web page came back.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_game_logs
            logs = load_mlb_retrosheet_game_logs(1884)

        Every World Series game::

            series = load_mlb_retrosheet_game_logs(kind="world_series")
            series.group_by(series["date"].dt.year()).len()

    See Also:
        * `Retrosheet`_ -- the source
        * `Chadwick Baseball Bureau`_ -- the copy these files are read from

    .. _Retrosheet: https://www.retrosheet.org
    .. _Chadwick Baseball Bureau: https://github.com/chadwickbureau/retrosheet
    """
    fn = "load_mlb_retrosheet_game_logs"
    if kind != "regular" and kind not in _SPECIAL_LOGS:
        raise ValueError(f"kind must be one of {['regular', *_SPECIAL_LOGS]}, not {kind!r}")
    if kind != "regular":
        frame = _game_log(f"gamelog/{_SPECIAL_LOGS[kind]}.TXT", fn)
        if seasons is not None:
            wanted = _rs._season_list(seasons)
            frame = frame.filter(pl.col("date").dt.year().is_in(wanted))
            _warn_missing(fn, sorted(set(wanted) - set(frame["date"].dt.year())))
        return _output(frame, return_as_pandas)
    if seasons is None:
        raise ValueError("seasons is required for kind='regular': each season is a download of its own")
    frames, missing = [], []
    for season in _rs._season_list(seasons):
        log = _available_season_log(season, fn)
        if log is None:
            missing.append(season)
        else:
            frames.append(log)
    _warn_missing(fn, missing)
    if not frames:
        return _output(_rt._empty_from_schema("autodoc/mlb/load_mlb_retrosheet_game_logs"), return_as_pandas)
    return _output(pl.concat(frames, how="vertical_relaxed"), return_as_pandas)


def _records(data: bytes) -> Iterator[tuple[str | None, int, str, list[str]]]:
    """Each line of an event or box score file: its game, its place in the game, its type and its fields."""
    gid, sequence = None, 0
    for row in _rows(data):
        if row[0] == "id":
            if len(row) < 2 or not row[1].strip():
                raise AssetFetchError("Retrosheet event file has a game boundary without an identifier")
            gid, sequence = row[1], 0
        sequence += 1
        yield gid, sequence, row[0], row[1:]


_EVENT_SCHEMA: dict[str, Any] = {
    "season": pl.Int64,
    "file": pl.String,
    "gid": pl.String,
    "sequence": pl.Int64,
    "record_type": pl.String,
    "fields": pl.List(pl.String),
}


def _event_frame(archive: zipfile.ZipFile, pattern: str, season: int, path: str) -> pl.DataFrame:
    # A season's own archive, like one that holds every season, has files of some season or it is not what it was.
    held = _years(archive, pattern, path)
    rows = []
    for name in held.get(season, []):
        file = name.rsplit("/", 1)[-1]
        rows += [(season, file, *record) for record in _records(_rs._bytes(archive, name))]
    return pl.DataFrame(rows, schema=_EVENT_SCHEMA, orient="row")


def load_mlb_retrosheet_events(
    seasons: Seasons, kind: str = "regular", return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's event files and box score files as they are written, one row per record.

    These are the files everything else Retrosheet publishes is made from, for work the parsed tables do not cover:
    comments, substitutions in the order they were made, batter and pitcher handedness adjustments, box score notes.
    For the plays themselves, ``load_mlb_retrosheet_plays`` has them already parsed.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        seasons (int | Iterable[int]): Season or seasons. A recent regular season is about 400,000 records.
        kind (str): ``regular`` (default, 1907 on, plays deduced from newspaper accounts included), ``box`` (every
            game as a box score, 1871 to 1875 and 1895 on), ``all_star`` (1933 on), ``postseason`` (1900, 1903 and
            1905 on), ``postseason_box``, ``negro_leagues`` or ``negro_leagues_box``.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per record, in file order.

        | col_name | type | description |
        |:---|:---|:---|
        | season | Int64 | Season of the file. |
        | file | Utf8 | Name of the file the record is in (2023BOS.EVA): team, league, EV for events, ED for deduced events, EB for box scores. |
        | gid | Utf8 | Retrosheet game id the record belongs to. |
        | sequence | Int64 | Place of the record in its game, from 1. |
        | record_type | Utf8 | First field of the record: id, version, info, start, sub, play, data, com, badj, padj, ladj, radj, presadj, line, stat or event. |
        | fields | List(Utf8) | The record's other fields in order, as text. |

    Raises:
        ValueError: an unknown ``kind``, no season, a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: the one archive of ``postseason_box`` or the Negro leagues is no longer where it was (404), or an
            archive no longer holds its files.
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_events
            records = load_mlb_retrosheet_events(1925)

        Every scorer's comment::

            import polars as pl
            comments = records.filter(pl.col("record_type") == "com")
            comments.select("gid", pl.col("fields").list.first().alias("comment"))

    See Also:
        * `Event files`_ -- what each record type holds and how to read a play

    .. _Event files: https://www.retrosheet.org/eventfile.htm
    """
    fn = "load_mlb_retrosheet_events"
    if kind not in _EVENT_FILES:
        raise ValueError(f"kind must be one of {list(_EVENT_FILES)}, not {kind!r}")
    path, pattern = _EVENT_FILES[kind]
    frames, missing = [], []
    for season in _rs._season_list(seasons):
        try:
            archive = _rs._archive(path.format(season=season))
        except NoDataError:
            if "{season}" not in path:  # One archive holds every season, so its absence says nothing about this one.
                raise
            missing.append(season)
            continue
        frame = _event_frame(archive, pattern, season, path.format(season=season))
        frames.append(frame)
        if frame.is_empty():
            missing.append(season)
    _warn_missing(fn, missing)
    if not frames:
        return _output(_rt._empty_from_schema("autodoc/mlb/load_mlb_retrosheet_events"), return_as_pandas)
    return _output(pl.concat(frames), return_as_pandas)


def load_mlb_retrosheet_wpbl(return_as_pandas: bool = False) -> dict[str, pl.DataFrame | pd.DataFrame]:
    """Load Retrosheet's Women's Pro Baseball League data, every table at once: the 2026 season, playoffs included.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        return_as_pandas (bool): If True, returns pandas dataframes, else polars (default).

    Returns:
        dict[str, pl.DataFrame]: ``games``, ``players``, ``team_stats``, ``batting``, ``pitching``, ``fielding`` and
        ``plays``, as in ``load_mlb_retrosheet_games``, ``load_mlb_retrosheet_plays`` and the rest, but: the box
        scores give the result as ``wl`` and have no ``vishome`` or ``pbp``, ``players`` has no ``season``, and
        ``season`` elsewhere is the text ``WPBL``. Then ``schedule``, ``ballparks``, ``ejections``, ``teams``,
        ``people`` and ``coaches`` (these two with columns of their own) and ``events`` (the event and box score files,
        as in ``load_mlb_retrosheet_events``). The dates in ``people`` are text, because this file writes them year,
        day, month (``20260208`` is 2 August 2026).

    Raises:
        NoDataError: the archive is gone, or no longer holds one of the tables.
        AssetFetchError: the file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        Batting lines::

            from sportsdataverse.mlb import load_mlb_retrosheet_wpbl
            wpbl = load_mlb_retrosheet_wpbl()
            import polars as pl
            wpbl["batting"].group_by("id").agg(pl.col("b_h").sum(), pl.col("b_ab").sum())

        With names::

            wpbl["batting"].join(wpbl["people"].select("id", "fullname"), on="id", how="left")

    See Also:
        * `Retrosheet`_ -- the source

    .. _Retrosheet: https://www.retrosheet.org
    """
    fn = "load_mlb_retrosheet_wpbl"
    archive = _rs._archive(_WPBL_ARCHIVE)
    tables = {}
    for name, member in _rs.MEMBERS.items():
        table = _rs._keep_text(_rs.TABLES[name], "season")
        tables[name] = _rs._typed(_rs._required(archive, f"WPBL{member}", _WPBL_ARCHIVE), table, f"{fn}: {name}")
    held = _years(archive, r"(?P<season>\d{4})schedule\.csv", _WPBL_ARCHIVE)
    tables["schedule"] = pl.concat(
        _schedule(_rs._bytes(archive, held[s][0]), s, f"{fn}: schedule") for s in sorted(held)
    )
    for name, (member, table) in _WPBL_FILES.items():
        tables[name] = _rs._typed(_rs._required(archive, member, _WPBL_ARCHIVE), table, f"{fn}: {name}")
    tables["events"] = pl.concat(
        _event_frame(archive, r"(?P<season>\d{4}).*\.E[VB].", s, _WPBL_ARCHIVE) for s in sorted(held)
    )
    return {name: _output(frame, return_as_pandas) for name, frame in tables.items()}
