from __future__ import annotations

import datetime
from collections.abc import Sized as _Sized
from typing import Any as _Any

import pandas as _pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas, _download_json
from sportsdataverse._espn_schedule import _extract_home_away_college, _schedule_frame, _scoreboard_event
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import SeasonNotFoundError


def espn_wbb_schedule(
    dates: int | str | None = None,
    groups: int | str | None = 50,
    season_type: int | None = None,
    limit: int = 500,
    return_as_pandas: bool = False,
    **kwargs: object,
) -> pl.DataFrame | _pd.DataFrame:
    """espn_wbb_schedule - look up the women's college basketball schedule for a given season

    Args:
        dates (int): Used to define different seasons. 2001 is the earliest available season.
        groups (int): Used to define different divisions. 50 is Division I, 51 is Division II/Division III.
        season_type (int): 2 for regular season, 3 for post-season, 4 for off-season.
        limit (int): number of records to return, default: 500.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing schedule dates for the requested season. A day with no
            games returns a zero-row frame carrying the documented columns.

    Example:
        Single date (April 7, 2024 - 2024 NCAA W championship day)::

            from sportsdataverse.wbb import espn_wbb_schedule
            day = espn_wbb_schedule(dates=20240407)
            print(day.shape)

        Season-level pull (2024 season). ``dates=2024`` is not a season sweep: ESPN answers a
        year with its first scoreboard page (early January only), so read the released schedule::

            from sportsdataverse.wbb import load_wbb_schedule
            season = load_wbb_schedule([2024])
            print(season.shape)

        Filter to a specific team (UConn ``team_id=2509``)::

            import polars as pl
            uconn = season.filter(
                (pl.col("home_id") == 2509) | (pl.col("away_id") == 2509)
            )

        Pandas round-trip::

            day_pd = espn_wbb_schedule(dates=20240407, return_as_pandas=True)
            day_pd.head()

        See Also:
            * `wehoop`_ - R sister package
            * `cfbfastR`_ - companion R package for college football
            * `ESPN`_ - data origin

        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
        .. _ESPN: https://www.espn.com
    """
    url = "https://site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/scoreboard"
    params = {
        "dates": dates,
        "seasontype": season_type,
        "groups": groups if groups is not None else "50",
        "limit": limit,
    }
    events_txt = _download_json(download, url, params=params, **kwargs)
    return _schedule_frame(events_txt.get("events"), scoreboard_event_parsing, "wbb", return_as_pandas=return_as_pandas)


def scoreboard_event_parsing(event: dict[str, _Any]) -> dict[str, _Any]:
    """Flatten one ESPN scoreboard event for the schedule frame, in place.

    Args:
        event: One element of the scoreboard payload's ``events`` list.

    Returns:
        dict: The same event, modified: ``competitions[0]`` gains ``home`` / ``away`` team
            dicts (with ``score``, ``winner``, ``currentRank``, ``linescores``, ``records``),
            ``notes_type`` / ``notes_headline`` and ``broadcast_market`` / ``broadcast_name``,
            and loses ``competitors``, ``broadcasts``, ``notes``, ``odds``, ``leaders`` and the
            other nested blocks the schedule frame does not use.
    """
    parsed: dict[str, _Any] = _scoreboard_event(event, __extract_home_away)
    return parsed


__extract_home_away = _extract_home_away_college


def espn_wbb_calendar(
    season: int | None = None, ondays: bool | None = None, return_as_pandas: bool = False, **kwargs: object
) -> pl.DataFrame | _pd.DataFrame:
    """espn_wbb_calendar - look up the women's college basketball calendar for a given season

    Args:
        season (int): Used to define different seasons. 2001 is the earliest available season;
            ``None`` means the current season.
        ondays (boolean): Used to return dates for calendar ondays
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: Polars dataframe containing calendar dates for the requested season.

    Raises:
        SeasonNotFoundError: If `season` is less than 2001.

    Example:
        Calendar dates for a single season::

            from sportsdataverse.wbb import espn_wbb_calendar
            cal = espn_wbb_calendar(season=2024)
            cal.head()

        On-days only (dates with games on the schedule)::

            ondays = espn_wbb_calendar(season=2024, ondays=True)
            ondays.head()

        Pandas round-trip::

            cal_pd = espn_wbb_calendar(season=2024, return_as_pandas=True)
            cal_pd.head()

        See Also:
            * `wehoop`_ - R sister package
            * `cfbfastR`_ - companion R package for college football
            * `ESPN`_ - data origin

        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
        .. _ESPN: https://www.espn.com
    """
    season = most_recent_wbb_season() if season is None else int(season)  # B-L9: never `2024.0` in a URL
    if season < 2001:  # ESPN serves a WBB calendar from 2000-01 (2001); 2000 and earlier answer an empty one
        raise SeasonNotFoundError("season cannot be less than 2001")
    if ondays:
        full_schedule = __ondays_wbb_calendar(season, **kwargs)
    else:
        url = f"https://site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/scoreboard?groups=50&dates={season}"
        txt = _download_json(download, url, **kwargs).get("leagues")[0].get("calendar")
        datenum = list(map(lambda x: x[:10].replace("-", ""), txt))
        date = list(map(lambda x: x[:10], txt))
        year = list(map(lambda x: x[:4], txt))
        month = list(map(lambda x: x[5:7], txt))
        day = list(map(lambda x: x[8:10], txt))
        data = {
            "season": season,
            "datetime": txt,
            "date": date,
            "year": year,
            "month": month,
            "day": day,
            "dateURL": datenum,
        }
        full_schedule = pl.DataFrame(data)
        full_schedule = full_schedule.with_columns(
            url="https://site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/scoreboard?groups=50&dates="
            + pl.col("dateURL"),
        )
    return _as_pandas(full_schedule) if return_as_pandas else full_schedule


def __ondays_wbb_calendar(season: int | None, **kwargs: object) -> pl.DataFrame:
    url = f"https://sports.core.api.espn.com/v2/sports/basketball/leagues/womens-college-basketball/seasons/{season}/types/2/calendar/ondays?groups=50"
    txt = _download_json(download, url, **kwargs).get("eventDate").get("dates")
    result = pl.DataFrame(txt, schema=["dates"])
    result = result.with_columns(dateURL=pl.col("dates").str.slice(0, 10))
    result = result.with_columns(
        url="https://site.api.espn.com/apis/site/v2/sports/basketball/womens-college-basketball/scoreboard?groups=50&dates="
        + pl.col("dateURL"),
    )

    return result


def most_recent_wbb_season() -> int:
    """Return the most recent women's college basketball season year.

    The women's college basketball season spans late October through early
    April; for any month October-December the "current season" is the
    following calendar year (e.g. October 2025 returns ``2026``).

    Returns:
        int: The most recent / current season year.

    Example:
        Use as a default season argument::

            from sportsdataverse.wbb import most_recent_wbb_season, load_wbb_schedule
            season = most_recent_wbb_season()
            sched = load_wbb_schedule([season])

        See Also:
            * `wehoop`_ - R sister package
            * `cfbfastR`_ - companion R package for college football

        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    if datetime.datetime.now().month >= 10:
        return datetime.datetime.now().year + 1
    else:
        return datetime.datetime.now().year


# R: dplyr::across(any_of(...), as.integer) in espn_wbb_0{1,2,3}_*_creation.R.
_SCHED_INT32_COLS = (
    "id",
    "game_id",
    "type_id",
    "status_type_id",
    "home_id",
    "home_venue_id",
    "home_conference_id",
    "home_score",
    "away_id",
    "away_venue_id",
    "away_conference_id",
    "away_score",
    "season",
    "season_type",
    "groups_id",
    "tournament_id",
    "venue_id",
)

# Left numeric by R (not in the as.integer list) but Int64 in the raw parquet.
_SCHED_FLOAT64_COLS = (
    "attendance",
    "status_period",
    "format_regulation_periods",
    "home_current_rank",
    "away_current_rank",
)


def _np_repr(v: _Sized | None) -> str | None:
    import numpy as np

    if v is None:
        return None
    # Explicit 1-D object array (nested equal-length lists would
    # otherwise build 2-D). array2string's kwargs govern only the OUTER
    # array -- an ndarray nested inside a struct field is rendered by
    # its own repr(), which reads the process-global print options --
    # so pin them for the whole call, not just the outer one. These are
    # numpy's defaults, so this is a no-op on today's output; it stops a
    # numpy upgrade or a caller's set_printoptions from silently
    # rewriting the released strings.
    arr: np.ndarray = np.empty(len(v), dtype=object)
    arr[:] = v
    with np.printoptions(linewidth=75, threshold=1000, edgeitems=3):
        return np.array2string(arr, max_line_width=75, threshold=1000, edgeitems=3)


def _schedule_entries(df: pl.DataFrame, col: str) -> list[_Sized | None]:
    # List(Struct) MUST go through to_pandas(): it surfaces each entry
    # as a dict (keeping the field names) AND renders a list nested
    # inside a struct field as a numpy object array -- which is how the
    # scraper's writer wrote it ("devices": array([...], dtype=object)).
    # to_list() would emit plain Python lists there and miss the
    # released string.
    #
    # Everything else stays on to_list(), because to_pandas() UPCASTS a
    # numeric list with nulls ([1, None, 3] -> [1.0 nan 3.0]) and would
    # silently rewrite the repr of any numeric list column.
    dtype = df.schema[col]
    inner = getattr(dtype, "inner", None)
    if isinstance(inner, pl.Struct):
        return list(df.get_column(col).to_pandas())
    entries: list[_Sized | None] = df.get_column(col).to_list()
    return entries


def _schedule_columns(sched: pl.DataFrame) -> pl.DataFrame:
    """Match the scraper's R numeric types and serialized list columns."""
    df = sched.drop([c for c in ("__index_level_0__",) if c in sched.columns])
    # Float64 intermediate keeps R as.integer semantics ("59.0" -> 59, not null).
    df = df.with_columns(
        [pl.col(c).cast(pl.Float64, strict=False).cast(pl.Int32) for c in _SCHED_INT32_COLS if c in df.columns]
    )
    if "status_display_clock" in df.columns:
        df = df.with_columns(pl.col("status_display_clock").cast(pl.Utf8))
    # R read these as numeric from the scraper's rds (the raw parquet has
    # Int64); released dtype is Float64.
    df = df.with_columns([pl.col(c).cast(pl.Float64, strict=False) for c in _SCHED_FLOAT64_COLS if c in df.columns])
    # The raw scraper's rds writer stringifies nested list columns as numpy
    # object-array reprs (dict-per-line, Python None/float literals); the raw
    # PARQUET keeps them nested. Released dtype is String -- mirror the repr.
    list_cols = [c for c, dt in df.schema.items() if isinstance(dt, pl.List)]
    if list_cols:
        df = df.with_columns(
            [pl.Series(c, [_np_repr(v) for v in _schedule_entries(df, c)], dtype=pl.Utf8) for c in list_cols]
        )
    return df


def _schedule_dates(df: pl.DataFrame) -> pl.DataFrame:
    """Derive the New York calendar day from the scheduled UTC tip."""
    # R: ymd_hm(substr(date, 1, nchar - 1)) parsed UTC -> America/New_York;
    # game_date is the New York date of the kickoff instant.
    df = df.with_columns(
        pl.col("date")
        .str.replace(r"Z$", "")
        .str.strptime(pl.Datetime("us"), "%Y-%m-%dT%H:%M", strict=False)
        .dt.replace_time_zone("UTC")
        .dt.convert_time_zone("America/New_York")
        .alias("game_date_time")
    )
    return df.with_columns(pl.col("game_date_time").dt.date().alias("game_date"))


def helper_wbb_schedule(
    sched: pl.DataFrame,
    *,
    pbp_game_ids: list[int],
    team_box_game_ids: list[int],
    player_box_game_ids: list[int],
) -> pl.DataFrame:
    """Reshape the raw WBB season schedule into the released schedule frame.

    Faithful polars port of the schedule blocks in the wehoop-wbb-data
    creation scripts (``espn_wbb_01_pbp_creation.R`` adds casts +
    ``game_date_time``/``game_date`` + the ``PBP`` flag; ``02`` stamps
    ``team_box``; ``03`` stamps ``player_box`` and uploads). Column order and
    dtypes mirror the released ``wbb_schedule_{season}.parquet``.

    Args:
        sched: The raw ``wehoop-wbb-raw`` season schedule frame
            (``wbb/schedules/parquet/wbb_schedule_{season}.parquet``).
        pbp_game_ids: Game ids present in the compiled play_by_play dataset.
        team_box_game_ids: Game ids present in the compiled team_box dataset.
        player_box_game_ids: Game ids present in the compiled player_box dataset.

    Returns:
        pl.DataFrame: One row per game, deduped, sorted by ``date`` descending.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.wbb import helper_wbb_schedule
            raw = pl.read_parquet("wbb_schedule_2025.parquet")
            df = helper_wbb_schedule(
                raw, pbp_game_ids=[], team_box_game_ids=[], player_box_game_ids=[]
            )
            print(df.shape)

    See Also:
        * `wehoop`_ -- the R producer this ports; retained as the parity oracle.

    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    df = _schedule_dates(_schedule_columns(sched))
    # R: ifelse(game_id %in% ids, TRUE, FALSE) -- NA game_id folds to FALSE.
    df = df.with_columns(
        pl.col("game_id").is_in(pbp_game_ids).fill_null(False).alias("PBP"),
        pl.col("game_id").is_in(team_box_game_ids).fill_null(False).alias("team_box"),
        pl.col("game_id").is_in(player_box_game_ids).fill_null(False).alias("player_box"),
    )
    # R: distinct() then arrange(desc(date)) -- both stable, NA last.
    return df.unique(maintain_order=True, keep="first").sort(
        "date", descending=True, nulls_last=True, maintain_order=True
    )
