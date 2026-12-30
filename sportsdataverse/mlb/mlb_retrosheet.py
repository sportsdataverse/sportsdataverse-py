"""Retrosheet's season tables: games, plays, player and team box scores, and its special sets of games.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties may
contact Retrosheet at "www.retrosheet.org".
"""

from __future__ import annotations

import zipfile
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.config import SDVRELEASES
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mlb import mlb_retrosheet_runtime as _rs

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = [
    "RETROSHEET_NOTICE",
    "load_mlb_retrosheet_batting",
    "load_mlb_retrosheet_fielding",
    "load_mlb_retrosheet_games",
    "load_mlb_retrosheet_pitching",
    "load_mlb_retrosheet_players",
    "load_mlb_retrosheet_plays",
    "load_mlb_retrosheet_subset",
    "load_mlb_retrosheet_team_stats",
]

#: Retrosheet's data is free for any use, sold products included, as long as this notice is shown prominently.
RETROSHEET_NOTICE = (
    "The information used here was obtained free of charge from and is copyrighted by Retrosheet.  "
    'Interested parties may contact Retrosheet at "www.retrosheet.org".'
)

#: The National Association's seasons are in an archive of their own: every all-season file starts in 1895.
_NATIONAL_ASSOCIATION = "downloads/natlassn.zip"
_FIRST_ALL_SEASON = 1895

#: The seasons as parquet, a tenth of the size (``tools/build_retrosheet.py``). A season not there yet is read from
#: retrosheet.org.
RETROSHEET_RELEASE_URL = SDVRELEASES + "mlb_retrosheet/retrosheet_{table}_{season}.parquet"

#: The sets of games Retrosheet offers beside its seasons, by the name in the file's address.
_SUBSETS = (
    "3HR",
    "15K",
    "20innings",
    "20runs",
    "allstar",
    "cycles",
    "federal",
    "interracial",
    "natlassn",
    "negroleagues",
    "nohitters",
    "postseason",
    "tiebreakers",
    "tripleplays",
)

Seasons = int | Iterable[int]


def _output(frame: pl.DataFrame, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    if not return_as_pandas:
        return frame
    pandas: pd.DataFrame = _rt._as_pandas(frame)
    return pandas


def _warn_missing(fn: str, missing: list[int]) -> None:
    if missing:
        _rt.cli_warn(f"{fn}: no data for season(s) {missing} (skipped)")


def _all_seasons(table: str) -> str:
    return f"downloads/{_rs.MEMBERS[table].replace('.csv', '.zip')}"


def _read(path: str, member: str, table: str, fn: str) -> pl.DataFrame:
    return _rs._typed(_rs._required(_rs._archive(path), member, path), _rs.TABLES[table], fn)


def _rows_with_season(table: str, seasons: Seasons | None, fn: str) -> pl.DataFrame:
    """Rows of a table whose all-season file is small and names each row's season."""
    wanted = None if seasons is None else _rs._season_list(seasons)
    paths = []
    if wanted is None or any(s < _FIRST_ALL_SEASON for s in wanted):
        paths.append(_NATIONAL_ASSOCIATION)
    if wanted is None or not wanted or any(s >= _FIRST_ALL_SEASON for s in wanted):
        paths.append(_all_seasons(table))
    out = pl.concat([_read(p, _rs.MEMBERS[table], table, fn) for p in paths], how="diagonal_relaxed")
    if wanted is None:
        return out
    out = out.filter(pl.col("season").is_in(wanted))
    _warn_missing(fn, sorted(set(wanted) - set(out["season"].unique())))
    return out


def _from_release(table: str, season: int, fn: str) -> pl.DataFrame | None:
    """A season's rows from our release, or None where it does not have them (with a warning if the read failed)."""
    url = RETROSHEET_RELEASE_URL.format(table=table, season=season)
    try:
        frame = _rt._fetch_release_parquet(url)
        if "season" not in frame.columns or (not frame.is_empty() and frame["season"].unique().to_list() != [season]):
            raise AssetFetchError(f"unexpected season metadata for {table} {season}")
        return frame.drop("season")
    except NoDataError:
        return None
    except AssetFetchError as error:
        _rt.cli_warn(f"{fn}: {error}; reading {season} from retrosheet.org instead")
        return None


def _rows_by_season(
    table: str, seasons: Seasons, fn: str, path: str, empty: Callable[[], pl.DataFrame]
) -> pl.DataFrame:
    """Rows of a table, one season at a time, from our release or else Retrosheet's archive of the season.

    A season neither has is skipped."""
    frames, missing = [], []
    for season in _rs._season_list(seasons):
        released = _from_release(table, season, fn)
        if released is not None:
            frames.append(released)
            continue
        try:
            archive = _rs._archive(path.format(season=season))
        except NoDataError:
            missing.append(season)
            continue
        member = f"{season}{_rs.MEMBERS[table]}"
        frames.append(_rs._typed(_rs._required(archive, member, path.format(season=season)), _rs.TABLES[table], fn))
    _warn_missing(fn, missing)
    return pl.concat(frames, how="diagonal_relaxed") if frames else empty()


def _once(plays: pl.DataFrame) -> pl.DataFrame:
    """Each play once: NYA190810020 and ANA201904040 are in Retrosheet's files twice. The later copy is kept, because
    for the first of them it has the account (``pbp``) that the game table names."""
    return plays.unique(subset=["gid", "pn"], keep="last", maintain_order=True)


def _box(table: str, seasons: Seasons | None, fn: str, empty: Callable[[], pl.DataFrame]) -> pl.DataFrame:
    if seasons is not None:
        return _rows_by_season(table, seasons, fn, "downloads/{season}/{season}csvs.zip", empty)
    paths = (_NATIONAL_ASSOCIATION, _all_seasons(table))
    return pl.concat([_read(p, _rs.MEMBERS[table], table, fn) for p in paths], how="diagonal_relaxed")


def load_mlb_retrosheet_games(
    seasons: Seasons | None = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's game information: one row per major-league game, 1871 to 1875 and 1895 on.

    Teams, park, date, start time, attendance, weather, umpires, score, pitchers of record, and which kinds of account
    Retrosheet holds for the game. The regular season, postseason, All-Star games, Negro leagues and exhibitions between
    major-league teams are all here; ``gametype`` tells them apart. For 1876 to 1894 the results are in
    ``load_mlb_retrosheet_game_logs``.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org". Show that notice (``RETROSHEET_NOTICE``) with anything you publish
    from this data.

    Args:
        seasons (int | Iterable[int] | None): Season or seasons, 1871 to 1875 and 1895 on. None (default) for all.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per game; ``gid`` is unique and joins every other Retrosheet table. ``season`` differs
        from the year of ``date`` in a few winter games. A number Retrosheet does not have is null or 0.

        | col_name | type | description |
        |:---|:---|:---|
        | gid | Utf8 | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
        | visteam | Utf8 | Retrosheet code of the visiting team. |
        | hometeam | Utf8 | Retrosheet code of the home team. |
        | site | Utf8 | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
        | date | Date | Date of the game. |
        | number | Int64 | 0 for the day's only game; 1, 2 or 3 for a game of a doubleheader or tripleheader. |
        | starttime | Utf8 | Local start time as Retrosheet writes it (7:05PM); 0:00PM where not known. |
        | daynight | Utf8 | day or night, as the game is listed. |
        | innings | Int64 | Scheduled innings where not nine (seven in the 2020 doubleheaders); null means nine. |
        | tiebreaker | Int64 | Base a runner was placed on to start extra innings (2); null where none was. |
        | usedh | Boolean | True if the game used a designated hitter. |
        | htbf | Boolean | True if the home team batted first. |
        | timeofgame | Int64 | Length of the game in minutes; null or 0 where not known. |
        | attendance | Int64 | Paid attendance; null or 0 where not known. |
        | fieldcond | Utf8 | Condition of the field (dry, wet, soaked, damp, unknown). |
        | precip | Utf8 | Precipitation (none, drizzle, showers, rain, snow, unknown). |
        | sky | Utf8 | Sky (sunny, cloudy, overcast, night, dome, unknown). |
        | temp | Int64 | Temperature at game time in degrees Fahrenheit; 0 where not known. |
        | winddir | Utf8 | Wind direction (tolf, fromcf, ltor and so on, or unknown). |
        | windspeed | Int64 | Wind speed in miles per hour; null where not known. |
        | oscorer | Utf8 | Retrosheet id of the official scorer. |
        | forfeit | Utf8 | y where the game was forfeited (wteam has the winner), else null. |
        | suspend | Date | Date a suspended game was finished; null where the game was not suspended. |
        | umphome | Utf8 | Retrosheet id of the home plate umpire. |
        | ump1b | Utf8 | Retrosheet id of the first base umpire. |
        | ump2b | Utf8 | Retrosheet id of the second base umpire. |
        | ump3b | Utf8 | Retrosheet id of the third base umpire. |
        | umplf | Utf8 | Retrosheet id of the left field umpire. |
        | umprf | Utf8 | Retrosheet id of the right field umpire. |
        | wp | Utf8 | Retrosheet id of the winning pitcher. |
        | lp | Utf8 | Retrosheet id of the losing pitcher. |
        | save | Utf8 | Retrosheet id of the pitcher credited with the save. |
        | gametype | Utf8 | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
        | vruns | Int64 | Runs scored by the visiting team. |
        | hruns | Int64 | Runs scored by the home team. |
        | wteam | Utf8 | Retrosheet code of the winning team; null for a tie. |
        | lteam | Utf8 | Retrosheet code of the losing team; null for a tie. |
        | line | Utf8 | y where the line score is known, else null. |
        | batteries | Utf8 | Batteries known: p for the pitchers, both for pitchers and catchers, else null. |
        | lineups | Utf8 | y where the lineups are known, else null. |
        | box | Utf8 | y where Retrosheet has a box score of the game, else null. |
        | pbp | Utf8 | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |
        | season | Int64 | Season the game belongs to. |

    Raises:
        ValueError: a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: a file is no longer where it was (404), or its archive does not hold the table.
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_games
            games = load_mlb_retrosheet_games(2023)

        Regular season games since 1901, home team record::

            import polars as pl
            games = load_mlb_retrosheet_games(range(1901, 2027))
            regular = games.filter(pl.col("gametype") == "regular")
            regular.group_by("season").agg((pl.col("hruns") > pl.col("vruns")).mean().alias("home_win_pct"))

    See Also:
        * `Retrosheet`_ -- the source, with the description of every field
        * `baseballr`_ -- R sibling package (``retrosheet_data()``)

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    .. _baseballr: https://baseballr.sportsdataverse.org
    """
    return _output(_rows_with_season("games", seasons, "load_mlb_retrosheet_games"), return_as_pandas)


def load_mlb_retrosheet_players(
    seasons: Seasons | None = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's players by team and season: games at each position, bats, throws, first and last game.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        seasons (int | Iterable[int] | None): Season or seasons, 1871 to 1875 and 1895 on. None (default) for all.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per player, team and season (three players of 1933 and 1934 are listed twice). ``id`` is the Retrosheet player id, which is ``key_retro``
        in ``load_mlb_chadwick_register`` (that table gives the MLBAM, FanGraphs and Baseball-Reference ids).

        | col_name | type | description |
        |:---|:---|:---|
        | id | Utf8 | Retrosheet person id (key_retro in the Chadwick register). |
        | last | Utf8 | Player's last name. |
        | first | Utf8 | Player's first name. |
        | bat | Utf8 | Bats: L, R, B for both, or ? where not known. |
        | throw | Utf8 | Throws: L, R, B for both, or ? where not known. |
        | team | Utf8 | Retrosheet team code (three characters). |
        | g | Int64 | Games played for the team. |
        | g_p | Int64 | Games as a pitcher. |
        | g_sp | Int64 | Games as the starting pitcher. |
        | g_rp | Int64 | Games as a relief pitcher. |
        | g_c | Int64 | Games as a catcher. |
        | g_1b | Int64 | Games as a first baseman. |
        | g_2b | Int64 | Games as a second baseman. |
        | g_3b | Int64 | Games as a third baseman. |
        | g_ss | Int64 | Games as a shortstop. |
        | g_lf | Int64 | Games as a left fielder. |
        | g_cf | Int64 | Games as a center fielder. |
        | g_rf | Int64 | Games as a right fielder. |
        | g_of | Int64 | Games as an outfielder. |
        | g_dh | Int64 | Games as a designated hitter. |
        | g_ph | Int64 | Games as a pinch hitter. |
        | g_pr | Int64 | Games as a pinch runner. |
        | first_g | Date | First game for the team that season, of any kind; null where not known. |
        | last_g | Date | Last game for the team that season, of any kind; null where not known. |
        | season | Int64 | Season the row is for. |

    Raises:
        ValueError: a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: a file is no longer where it was (404), or its archive does not hold the table.
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_players
            players = load_mlb_retrosheet_players(2023)

        With MLB's own player ids::

            from sportsdataverse.mlb import load_mlb_chadwick_register
            ids = load_mlb_chadwick_register().select("key_retro", "key_mlbam")
            players.join(ids, left_on="id", right_on="key_retro", how="left")

    See Also:
        * `Retrosheet`_ -- the source, with the description of every field

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    """
    return _output(_rows_with_season("players", seasons, "load_mlb_retrosheet_players"), return_as_pandas)


def load_mlb_retrosheet_plays(seasons: Seasons, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's parsed play-by-play: one row per play, back to 1903 (and the 1900 postseason).

    Each play carries Retrosheet's own event string and everything read from it: the batter, pitcher and all nine
    fielders, the runners before and after, outs, runs, who fielded the ball, and the pitch sequence where known.

    Each season asked for is read from the ``mlb_retrosheet`` data release, whose README dates it, and from
    retrosheet.org where the release does not have the season.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org". Show that notice (``RETROSHEET_NOTICE``) with anything you publish
    from this data.

    Args:
        seasons (int | Iterable[int]): Season or seasons: 1900, 1903 and 1905 on. A recent season is about 200,000
            rows and 175 MB in memory, and all of them are 17 million rows, so load long spans a few seasons at a time.
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per play, in game order within ``gid``. Counting columns (``pa``, ``hr``, ``runs`` ...)
        are 0 or 1 (or a count) and add up to the box score. ``pbp`` is ``deduced`` where the plays were worked out
        from newspaper box scores and stories, and ``full`` where a full account survives. ``gid`` and ``pn`` are unique
        together: Retrosheet's files hold two games twice (NYA190810020, ANA201904040), returned once here.

        ``load_field_descriptions(function="load_mlb_retrosheet_plays")`` describes every column.

        | col_name | type | description |
        |:---|:---|:---|
        | gid, pn | Utf8, Int64 | Retrosheet game id, and the play's number in the game. |
        | event | Utf8 | The play as Retrosheet's event file writes it (S8/L78, K, 643/GDP). |
        | inning, top_bot, vis_home | Int64 | Inning, its half (0 top, 1 bottom), and the side at bat. |
        | site, batteam, pitteam | Utf8 | Ballpark id, team at bat and team in the field. |
        | score_v, score_h | Int64 | Score before the play. |
        | batter, pitcher, lp, bat_f | Utf8, Int64 | Who batted and pitched, the batter's lineup place and position. |
        | bathand, pithand | Utf8 | Side batted from and hand thrown with. |
        | balls, strikes, count, pitches, nump | Int64, Utf8 | The count, the pitch string and the number of pitches. |
        | pa, ab, single, double, triple, hr, sh, sf, hbp, walk, iw, k, xi, roe, fc, othout, noout, oth | Int64 | Which kind of plate appearance the play was. |
        | bip, bunt, ground, fly, line, gdp, othdp, tp, fle | Int64 | Ball in play and its kind, double and triple plays, foul errors. |
        | wp, pb, bk, oa, di, k_safe | Int64 | Wild pitch, passed ball, balk, other advance, indifference, safe on strikeout. |
        | sb2, sb3, sbh, cs2, cs3, csh, pko1, pko2, pko3 | Int64 | Stolen bases, times caught and pickoffs by base. |
        | e1 to e9 | Int64 | Errors on the play by position. |
        | outs_pre, outs_post | Int64 | Outs before and after the play. |
        | br1_pre, br2_pre, br3_pre, br1_post, br2_post, br3_post | Utf8 | Runner on each base before and after the play. |
        | pr1_pre, pr2_pre, pr3_pre, pr1_post, pr2_post, pr3_post | Utf8 | Pitcher charged with each runner before and after the play. |
        | lob_id1, lob_id2, lob_id3 | Utf8 | Runners left on base when the inning ended. |
        | run_b, run1, run2, run3 | Utf8 | Who scored: the batter and the runner from each base. |
        | prun_b, prun1, prun2, prun3 | Utf8 | Pitcher charged with each of those runs. |
        | ur_b, ur1, ur2, ur3, rbi_b, rbi1, rbi2, rbi3 | Int64 | 1 where the run was unearned, or batted in. |
        | runs, rbi, er, tur | Int64 | Runs, runs batted in, earned runs and team unearned runs on the play. |
        | sb2_id, sb3_id, sbh_id, cs2_id, cs3_id, csh_id | Utf8 | Who stole, or was caught stealing, each base. |
        | l1 to l9 | Utf8 | The batting order of the team at bat. |
        | lf1 to lf9 | Int64 | The fielding position of each player in that order. |
        | f2 to f9 | Utf8 | The fielder at each position. |
        | po0 to po9 | Int64 | Putouts on the play by position; 0 is a fielder not known. |
        | a1 to a9 | Int64 | Assists on the play by position. |
        | fseq, firstf | Utf8, Int64 | Fielders on the out in order, and the first to touch the ball. |
        | batout1, batout2, batout3, brout_b, brout1, brout2, brout3 | Int64 | Position of the fielder who began each out. |
        | loc, hittype, dpopp, pivot | Utf8, Int64 | Where and how the ball was hit; double play chance and pivot man. |
        | umphome, ump1b, ump2b, ump3b, umplf, umprf | Utf8 | The umpires at the time of the play. |
        | date, gametype, pbp | Date, Utf8 | Date, kind of game, and full or deduced account. |

    Raises:
        ValueError: no season, a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: a file is no longer where it was (404), or its archive does not hold the table.
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_plays
            plays = load_mlb_retrosheet_plays(2023)

        Home runs by batter::

            import polars as pl
            plays.group_by("batter").agg(pl.col("hr").sum()).sort("hr", descending=True).head()

    See Also:
        * `Retrosheet`_ -- the source, with the description of every field
        * `Event strings`_ -- how to read ``event``

    .. _Retrosheet: https://www.retrosheet.org/downloads/plays.html
    .. _Event strings: https://www.retrosheet.org/eventfile.htm
    """
    fn = "load_mlb_retrosheet_plays"
    frame = _rows_by_season(
        "plays",
        seasons,
        fn,
        "downloads/plays/{season}plays.zip",
        lambda: _rt._empty_from_schema("autodoc/mlb/load_mlb_retrosheet_plays"),
    )
    return _output(_once(frame), return_as_pandas)


def load_mlb_retrosheet_batting(
    seasons: Seasons | None = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's batting box scores: one row per player, game and lineup turn and account.

    Every batting line of every game with a box score, with the lineup spot, pinch-hit and pinch-run flags, the
    opponent and the result.

    Each season asked for is read from the ``mlb_retrosheet`` data release, whose README dates it, and from
    retrosheet.org where the release does not have the season.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        seasons (int | Iterable[int] | None): Season or seasons, 1871 to 1875 and 1895 on. None (default) for all of
            them (5.9 million rows).
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: Keep ``stattype == "value"`` for one row per player, game and lineup turn.
        The other rows are a second account of the same game: ``official`` where the league's daily sheet disagrees,
        ``lower`` and ``upper`` where only a range is known. A null count is unknown, not zero.

        | col_name | type | description |
        |:---|:---|:---|
        | gid | Utf8 | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
        | id | Utf8 | Retrosheet person id (key_retro in the Chadwick register). |
        | team | Utf8 | Retrosheet team code (three characters). |
        | b_lp | Int64 | Place in the batting order, 1 to 9; null where not known. |
        | b_seq | Int64 | Order of appearance at that place in the lineup; 1 is the starter. |
        | stattype | Utf8 | value for Retrosheet's own figures; official where the league's daily sheet differs; lower or upper for the bounds of an uncertain figure. |
        | b_pa | Int64 | Plate appearances. |
        | b_ab | Int64 | At bats by batters. |
        | b_r | Int64 | Runs scored by batters. |
        | b_h | Int64 | Hits by batters. |
        | b_d | Int64 | Doubles by batters. |
        | b_t | Int64 | Triples by batters. |
        | b_hr | Int64 | Home runs by batters. |
        | b_rbi | Int64 | Runs batted in. |
        | b_sh | Int64 | Sacrifice hits (bunts). |
        | b_sf | Int64 | Sacrifice flies by batters. |
        | b_hbp | Int64 | Times hit by a pitch. |
        | b_w | Int64 | Walks, intentional ones included. |
        | b_iw | Int64 | Intentional walks by batters. |
        | b_k | Int64 | Strikeouts by batters. |
        | b_sb | Int64 | Stolen bases by batters. |
        | b_cs | Int64 | Times caught stealing. |
        | b_gdp | Int64 | Times grounded into a double play. |
        | b_xi | Int64 | Times reached base on interference. |
        | b_roe | Int64 | Times reached base on an error, counted more widely than roe in the plays: some fielder's choices are in it. |
        | dh | Int64 | 1 if the player was the designated hitter, else null. |
        | ph | Int64 | 1 if the player pinch hit, else null. |
        | pr | Int64 | 1 if the player pinch ran, else null. |
        | date | Date | Date of the game. |
        | number | Int64 | 0 for the day's only game; 1, 2 or 3 for a game of a doubleheader or tripleheader. |
        | site | Utf8 | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
        | vishome | Utf8 | v for the visiting team, h for the home team. |
        | opp | Utf8 | Retrosheet code of the opposing team. |
        | win | Int64 | 1 if the team won, else 0. |
        | loss | Int64 | 1 if the team lost, else 0. |
        | tie | Int64 | 1 if the game was a tie, else 0. |
        | gametype | Utf8 | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
        | box | Utf8 | y where Retrosheet has a box score of the game, else null. |
        | pbp | Utf8 | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |

    Raises:
        ValueError: a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: a file is no longer where it was (404), or its archive does not hold the table.
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_batting
            batting = load_mlb_retrosheet_batting(2023)

        Season home runs::

            import polars as pl
            regular = batting.filter((pl.col("stattype") == "value") & (pl.col("gametype") == "regular"))
            regular.group_by("id").agg(pl.col("b_hr").sum()).sort("b_hr", descending=True).head()

    See Also:
        * `Retrosheet`_ -- the source, with the description of every field

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    """
    frame = _box(
        "batting",
        seasons,
        "load_mlb_retrosheet_batting",
        lambda: _rt._empty_from_schema("autodoc/mlb/load_mlb_retrosheet_batting"),
    )
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_pitching(
    seasons: Seasons | None = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's pitching box scores: one row per pitcher and game and account.

    Every pitching line of every game with a box score, with starts, finishes, decisions and saves. Innings are in
    outs (``p_ipouts``).

    Each season asked for is read from the ``mlb_retrosheet`` data release, whose README dates it, and from
    retrosheet.org where the release does not have the season.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        seasons (int | Iterable[int] | None): Season or seasons, 1871 to 1875 and 1895 on. None (default) for all of
            them (1.3 million rows).
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: Keep ``stattype == "value"`` for one row per pitcher and game.
        The other rows are a second account of the same game: ``official`` where the league's daily sheet disagrees,
        ``lower`` and ``upper`` where only a range is known. A null count is unknown, not zero.

        | col_name | type | description |
        |:---|:---|:---|
        | gid | Utf8 | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
        | id | Utf8 | Retrosheet person id (key_retro in the Chadwick register). |
        | team | Utf8 | Retrosheet team code (three characters). |
        | p_seq | Int64 | Order of appearance among the team's pitchers; 1 is the starter. |
        | stattype | Utf8 | value for Retrosheet's own figures; official where the league's daily sheet differs; lower or upper for the bounds of an uncertain figure. |
        | p_ipouts | Int64 | Outs recorded: innings pitched times three. |
        | p_noout | Int64 | Batters faced in an inning in which no out was recorded. |
        | p_bfp | Int64 | Batters faced by pitchers. |
        | p_h | Int64 | Hits allowed by pitchers. |
        | p_d | Int64 | Doubles allowed. |
        | p_t | Int64 | Triples allowed. |
        | p_hr | Int64 | Home runs allowed. |
        | p_r | Int64 | Runs allowed, earned or not. |
        | p_er | Int64 | Earned runs allowed. |
        | p_w | Int64 | Walks allowed, intentional ones included. |
        | p_iw | Int64 | Intentional walks allowed. |
        | p_k | Int64 | Strikeouts by pitchers. |
        | p_hbp | Int64 | Batters hit by a pitch. |
        | p_wp | Int64 | Wild pitches thrown. |
        | p_bk | Int64 | Balks committed. |
        | p_sh | Int64 | Sacrifice hits allowed. |
        | p_sf | Int64 | Sacrifice flies allowed. |
        | p_sb | Int64 | Stolen bases allowed. |
        | p_cs | Int64 | Runners caught stealing. |
        | p_pb | Int64 | Passed balls while pitching. |
        | wp | Int64 | 1 for the winning pitcher, else null. |
        | lp | Int64 | 1 for the losing pitcher, else null. |
        | save | Int64 | 1 for the pitcher credited with the save, else null. |
        | p_gs | Int64 | 1 if the pitcher started the game, else null. |
        | p_gf | Int64 | 1 if the pitcher finished the game in relief, else null. |
        | p_cg | Int64 | 1 if the pitcher threw a complete game, else null. |
        | date | Date | Date of the game. |
        | number | Int64 | 0 for the day's only game; 1, 2 or 3 for a game of a doubleheader or tripleheader. |
        | site | Utf8 | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
        | vishome | Utf8 | v for the visiting team, h for the home team. |
        | opp | Utf8 | Retrosheet code of the opposing team. |
        | win | Int64 | 1 if the team won, else 0. |
        | loss | Int64 | 1 if the team lost, else 0. |
        | tie | Int64 | 1 if the game was a tie, else 0. |
        | gametype | Utf8 | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
        | box | Utf8 | y where Retrosheet has a box score of the game, else null. |
        | pbp | Utf8 | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |

    Raises:
        ValueError: a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: a file is no longer where it was (404), or its archive does not hold the table.
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_pitching
            pitching = load_mlb_retrosheet_pitching(2023)

        Season strikeouts::

            import polars as pl
            regular = pitching.filter((pl.col("stattype") == "value") & (pl.col("gametype") == "regular"))
            regular.group_by("id").agg(pl.col("p_k").sum()).sort("p_k", descending=True).head()

    See Also:
        * `Retrosheet`_ -- the source, with the description of every field

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    """
    frame = _box(
        "pitching",
        seasons,
        "load_mlb_retrosheet_pitching",
        lambda: _rt._empty_from_schema("autodoc/mlb/load_mlb_retrosheet_pitching"),
    )
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_fielding(
    seasons: Seasons | None = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's fielding box scores: one row per player, game and position and account.

    Every fielding line of every game with a box score: outs played, putouts, assists, errors and double plays at each
    position (``d_pos``), and passed balls and steals against for catchers.

    Each season asked for is read from the ``mlb_retrosheet`` data release, whose README dates it, and from
    retrosheet.org where the release does not have the season.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        seasons (int | Iterable[int] | None): Season or seasons, 1871 to 1875 and 1895 on. None (default) for all of
            them (5.4 million rows).
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: Keep ``stattype == "value"`` for one row per player, game and position.
        The other rows are a second account of the same game: ``official`` where the league's daily sheet disagrees,
        ``lower`` and ``upper`` where only a range is known. A null count is unknown, not zero.

        | col_name | type | description |
        |:---|:---|:---|
        | gid | Utf8 | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
        | id | Utf8 | Retrosheet person id (key_retro in the Chadwick register). |
        | team | Utf8 | Retrosheet team code (three characters). |
        | d_seq | Int64 | Order of the player's positions in the game; 1 is the first one played. |
        | d_pos | Int64 | Position by scorer's number: 1 pitcher, 2 catcher, 3 to 6 infield (first, second, third, short), 7 to 9 outfield. |
        | stattype | Utf8 | value for Retrosheet's own figures; official where the league's daily sheet differs; lower or upper for the bounds of an uncertain figure. |
        | d_ifouts | Int64 | Outs the player was at the position for. |
        | d_po | Int64 | Putouts in the field. |
        | d_a | Int64 | Assists in the field. |
        | d_e | Int64 | Errors in the field. |
        | d_dp | Int64 | Double plays taken part in. |
        | d_tp | Int64 | Triple plays taken part in. |
        | d_pb | Int64 | Passed balls (catchers). |
        | d_wp | Int64 | Wild pitches while catching. |
        | d_sb | Int64 | Stolen bases allowed while catching. |
        | d_cs | Int64 | Runners caught stealing while catching. |
        | d_gs | Int64 | 1 if the player started the game at the position, else null. |
        | date | Date | Date of the game. |
        | number | Int64 | 0 for the day's only game; 1, 2 or 3 for a game of a doubleheader or tripleheader. |
        | site | Utf8 | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
        | vishome | Utf8 | v for the visiting team, h for the home team. |
        | opp | Utf8 | Retrosheet code of the opposing team. |
        | win | Int64 | 1 if the team won, else 0. |
        | loss | Int64 | 1 if the team lost, else 0. |
        | tie | Int64 | 1 if the game was a tie, else 0. |
        | gametype | Utf8 | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
        | box | Utf8 | y where Retrosheet has a box score of the game, else null. |
        | pbp | Utf8 | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |

    Raises:
        ValueError: a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: a file is no longer where it was (404), or its archive does not hold the table.
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_fielding
            fielding = load_mlb_retrosheet_fielding(2023)

        Outs played at shortstop::

            import polars as pl
            regular = fielding.filter((pl.col("stattype") == "value") & (pl.col("gametype") == "regular"))
            regular.filter(pl.col("d_pos") == 6).group_by("id").agg(pl.col("d_ifouts").sum())

    See Also:
        * `Retrosheet`_ -- the source, with the description of every field

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    """
    frame = _box(
        "fielding",
        seasons,
        "load_mlb_retrosheet_fielding",
        lambda: _rt._empty_from_schema("autodoc/mlb/load_mlb_retrosheet_fielding"),
    )
    return _output(frame, return_as_pandas)


def load_mlb_retrosheet_team_stats(
    seasons: Seasons | None = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load Retrosheet's team box scores: one row per team and game and account.

    Runs by inning, team batting, pitching and fielding totals, the manager, the starting lineup and the starting
    fielders.

    Each season asked for is read from the ``mlb_retrosheet`` data release, whose README dates it, and from
    retrosheet.org where the release does not have the season.

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        seasons (int | Iterable[int] | None): Season or seasons, 1871 to 1875 and 1895 on. None (default) for all of
            them (0.5 million rows).
        return_as_pandas (bool): If True, returns a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: Keep ``stattype == "value"`` for one row per team and game.
        The other rows are a second account of the same game: ``official`` where the league's daily sheet disagrees,
        ``lower`` and ``upper`` where only a range is known. A null count is unknown, not zero.
        An inning not played (the home ninth of a game already won) is null.

        ``load_field_descriptions(function="load_mlb_retrosheet_team_stats")`` describes every column.

        | col_name | type | description |
        |:---|:---|:---|
        | gid, team, stattype | Utf8 | Retrosheet game id, team code and which account the row is. |
        | inn1 to inn28 | Int64 | Runs in each inning; null where it was not played. |
        | lob, mgr | Int64, Utf8 | Runners left on base, and the manager's id. |
        | b_pa, b_ab, b_r, b_h, b_d, b_t, b_hr, b_rbi, b_sh, b_sf, b_hbp, b_w, b_iw, b_k, b_sb, b_cs, b_gdp, b_xi, b_roe | Int64 | Batting totals. |
        | p_ipouts, p_noout, p_bfp, p_h, p_d, p_t, p_hr, p_r, p_er, p_w, p_iw, p_k, p_hbp, p_wp, p_bk, p_sh, p_sf, p_sb, p_cs, p_pb | Int64 | Pitching totals; ``p_ipouts`` is outs recorded. |
        | d_po, d_a, d_e, d_dp, d_tp, d_pb, d_wp, d_sb, d_cs | Int64 | Fielding totals. |
        | start_l1 to start_l9 | Utf8 | The starting batting order. |
        | start_f1 to start_f10 | Utf8 | The starting fielders by position; 10 is the designated hitter. |
        | date, number, site, gametype | Date, Int64, Utf8 | Date, game of the day, ballpark id and kind of game. |
        | vishome, opp, win, loss, tie | Utf8, Int64 | Side (v or h), opponent and result. |
        | box, pbp | Utf8 | Whether Retrosheet has a box score and play-by-play of the game. |

    Raises:
        ValueError: a season that is not a whole year, or HTTP 400 / 422.
        NoDataError: a file is no longer where it was (404), or its archive does not hold the table.
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        One season::

            from sportsdataverse.mlb import load_mlb_retrosheet_team_stats
            teams = load_mlb_retrosheet_team_stats(2023)

        Runs scored by team::

            import polars as pl
            regular = teams.filter((pl.col("stattype") == "value") & (pl.col("gametype") == "regular"))
            regular.group_by("team").agg(pl.col("b_r").sum()).sort("b_r", descending=True)

    See Also:
        * `Retrosheet`_ -- the source, with the description of every field

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    """
    frame = _box(
        "team_stats",
        seasons,
        "load_mlb_retrosheet_team_stats",
        lambda: _rt._empty_from_schema("autodoc/mlb/load_mlb_retrosheet_team_stats"),
    )
    return _output(frame, return_as_pandas)


def _set_of_games(archive: zipfile.ZipFile, path: str, fn: str) -> dict[str, pl.DataFrame]:
    tables = {}
    for name, member in _rs.MEMBERS.items():
        data = _rs._member(archive, member)
        if data is not None:
            tables[name] = _rs._typed(data, _rs.TABLES[name], f"{fn}: {name}")
    if not tables:
        raise NoDataError(f"{_rs.RETROSHEET}/{path} holds none of the tables")
    if "plays" in tables:
        tables["plays"] = _once(tables["plays"])
    return tables


def load_mlb_retrosheet_subset(subset: str, return_as_pandas: bool = False) -> dict[str, pl.DataFrame | pd.DataFrame]:
    """Load one of Retrosheet's special sets of games, every table at once.

    The sets are the games of a kind Retrosheet has picked out of all its seasons:

    * ``postseason``, ``allstar``, ``tiebreakers``: games outside the regular season.
    * ``negroleagues``, ``federal``, ``natlassn``: the Negro leagues, the Federal League of 1914-15 and the National
      Association of 1871-75.
    * ``interracial``: games between teams of white and Black players.
    * ``nohitters``, ``cycles``, ``tripleplays``, ``3HR`` (three home runs by a player), ``15K`` (15 strikeouts by a
      pitcher), ``20innings``, ``20runs`` (by a team).

    The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
    may contact Retrosheet at "www.retrosheet.org".

    Args:
        subset (str): One of the names above, in any case.
        return_as_pandas (bool): If True, returns pandas dataframes, else polars (default).

    Returns:
        dict[str, pl.DataFrame]: ``games``, ``players``, ``team_stats``, ``batting``, ``pitching``, ``fielding`` and
        ``plays``, with the columns of ``load_mlb_retrosheet_games``, ``load_mlb_retrosheet_plays`` and the rest. A
        table the set does not have is left out (``natlassn`` has no ``plays``).

    Raises:
        ValueError: ``subset`` is not one of the names above.
        NoDataError: a file is no longer where it was (404), or its archive does not hold the table.
        AssetFetchError: a file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive.

    Example:
        Every postseason game::

            from sportsdataverse.mlb import load_mlb_retrosheet_subset
            postseason = load_mlb_retrosheet_subset("postseason")
            postseason["games"].group_by("gametype").len()

        Players who hit for the cycle::

            import polars as pl
            cycles = load_mlb_retrosheet_subset("cycles")["batting"]
            cycles.filter((pl.col("b_d") > 0) & (pl.col("b_t") > 0) & (pl.col("b_hr") > 0))

    See Also:
        * `Retrosheet`_ -- the source, with what is in each set

    .. _Retrosheet: https://www.retrosheet.org/downloads/csvdownloads.html
    """
    named = {s.lower(): s for s in _SUBSETS}
    if str(subset).lower() not in named:
        raise ValueError(f"subset must be one of {list(_SUBSETS)}, not {subset!r}")
    path = f"downloads/{named[subset.lower()]}.zip"
    tables = _set_of_games(_rs._archive(path), path, "load_mlb_retrosheet_subset")
    return {name: _output(frame, return_as_pandas) for name, frame in tables.items()}
