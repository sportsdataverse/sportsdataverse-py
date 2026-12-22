"""The official WNBA injury report (league PDFs on ``ak-static.cms.nba.com``).

The WNBA's twin of :mod:`sportsdataverse.nba.nba_official_injury`: the same PDF layout on the same
host, so the fetch and the word-position parser are that module's. Only the archive differs.

URL and slot spec (all times US Eastern), probed against the archive on 2026-12-22:

* ``https://ak-static.cms.nba.com/referee/wnba_injury/Injury-Report_{YYYY-MM-DD}_{HH_MMAM|PM}.pdf``.
* Every 15 minutes, day and night, from the first report, 2026-05-07 09:45 (the 2026 season opened the
  next day). No earlier season is there: July 11 and September 28, 2025 have no report at any slot.
* Days without games ahead can have none (the All-Star break and the September World Cup break).
* A missing slot answers **403** (S3 AccessDenied), as on the NBA's archive.
* The July 3-6, 2026 reports also list NBA Summer League games (all ``NOT YET SUBMITTED``). Their rows are
  dropped: ``ATL`` there is the Hawks, not the Dream.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import polars as pl

from sportsdataverse.errors import NoDataError
from sportsdataverse.nba.nba_official_injury import (
    _fetch_report,
    _out,
    _wanted_slots,
    nba_injury_report_url,
    parse_nba_injury_report,
)

if TYPE_CHECKING:  # pragma: no cover -- annotation-only import
    import pandas as pd

__all__ = [
    "parse_wnba_injury_report",
    "wnba_injury_report",
    "wnba_injury_report_slots",
    "wnba_injury_report_url",
]

_FIRST_REPORT = dt.datetime(2026, 5, 7, 9, 45)
# the 2018-19 NBA layout's columns: no WNBA report has them
_NBA_ONLY = ("category", "previous_status")
# named, rather than keeping known WNBA teams, so an expansion team is never dropped
_NBA_TEAMS = [
    "Atlanta Hawks", "Boston Celtics", "Brooklyn Nets", "Charlotte Hornets", "Chicago Bulls", "Cleveland Cavaliers",
    "Dallas Mavericks", "Denver Nuggets", "Detroit Pistons", "Golden State Warriors", "Houston Rockets",
    "Indiana Pacers", "LA Clippers", "Los Angeles Lakers", "Memphis Grizzlies", "Miami Heat", "Milwaukee Bucks",
    "Minnesota Timberwolves", "New Orleans Pelicans", "New York Knicks", "Oklahoma City Thunder", "Orlando Magic",
    "Philadelphia 76ers", "Phoenix Suns", "Portland Trail Blazers", "Sacramento Kings", "San Antonio Spurs",
    "Toronto Raptors", "Utah Jazz", "Washington Wizards",
]  # fmt: skip


def _wnba_rows(df: pl.DataFrame) -> pl.DataFrame:
    """The WNBA's rows and columns of a report the shared parser read."""
    return df.filter(pl.col("team").is_in(_NBA_TEAMS).not_().fill_null(True)).drop(_NBA_ONLY)


def wnba_injury_report_url(report_time: dt.datetime) -> str:
    """The archive URL of the WNBA report published at ``report_time`` (US Eastern).

    Args:
        report_time: The quarter-hour slot, naive and in US Eastern time.

    Returns:
        The PDF URL. Whether that slot exists is only known by fetching it.

    Example:
        Quick start::

            import datetime as dt
            from sportsdataverse.wnba import wnba_injury_report_url

            wnba_injury_report_url(dt.datetime(2026, 6, 24, 17, 0))
            # '.../wnba_injury/Injury-Report_2026-06-24_05_00PM.pdf'

        See Also:
            * :func:`wnba_injury_report_slots` -- the slots a date allows.
            * `wehoop`_ -- WNBA data in R.

        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    return nba_injury_report_url(report_time).replace("/referee/injury/", "/referee/wnba_injury/")


def wnba_injury_report_slots(date: dt.date) -> list[dt.datetime]:
    """Every slot the league's schedule allows on ``date``, earliest first.

    Args:
        date: The report date (US Eastern).

    Returns:
        Naive US Eastern datetimes, every 15 minutes. Empty before the archive's first report
        (2026-05-07 09:45). Not every slot is published (the off-season, the All-Star break), so a
        slot is a candidate.

    Example:
        Quick start::

            import datetime as dt
            from sportsdataverse.wnba import wnba_injury_report_slots

            len(wnba_injury_report_slots(dt.date(2026, 6, 24)))  # 96

        See Also:
            * :func:`wnba_injury_report_url` -- a slot's archive URL.
            * `wehoop`_ -- WNBA data in R.

        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    midnight = dt.datetime.combine(date, dt.time())
    quarters = (midnight + dt.timedelta(minutes=15 * i) for i in range(96))
    return [t for t in quarters if t >= _FIRST_REPORT]


def parse_wnba_injury_report(pdf: bytes | str | Path, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse one official WNBA injury report PDF into rows.

    Args:
        pdf: The PDF as bytes, or a path to it.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        One row per listed player, plus one row per team whose report was ``NOT YET SUBMITTED``
        (``player_name`` and ``current_status`` null, ``reason`` ``"NOT YET SUBMITTED"``). Columns:
        ``report_datetime`` (the PDF title's US Eastern time), ``game_date``, ``game_time`` (as printed,
        e.g. ``"07:30 (ET)"`` -- no AM/PM), ``matchup`` (``"MIN@WAS"``), ``away_team_abbr``,
        ``home_team_abbr``, ``team`` (full name), ``player_name`` (``"Last, First"``; no player id),
        ``current_status`` and ``reason``. NBA Summer League rows (July 3-6, 2026) are dropped. A report
        with no rows, an empty payload or a malformed PDF gives a zero-row frame with this schema (never
        raises).

    Raises:
        ImportError: ``pdfplumber`` is not installed.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.wnba import parse_wnba_injury_report

            df = parse_wnba_injury_report("Injury-Report_2026-06-24_05_00PM.pdf")
            df.filter(pl.col("current_status") == "Out").head()

        See Also:
            * :func:`wnba_injury_report` -- fetch a slot and parse it.
            * `Parser guide`_ -- this parser's bytes / path input contract.

        .. _Parser guide: https://py.sportsdataverse.org/docs/parsers/#parse_wnba_injury_report
    """
    df = cast("pl.DataFrame", parse_nba_injury_report(pdf))
    return _out(_wnba_rows(df), return_as_pandas)


def wnba_injury_report(
    date: dt.date | None = None,
    report_time: dt.datetime | None = None,
    *,
    return_as_pandas: bool = False,
    proxy: Any = None,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """Fetch and parse an official WNBA injury report (2026-05-07 onward).

    Args:
        date: Report date (US Eastern). Defaults to today. With no ``report_time``, the LATEST published
            slot of that date is used (probing backwards through :func:`wnba_injury_report_slots`, only
            slots up to now). A date with no report costs one request per slot, 96 for a whole day.
        report_time: An exact slot (naive US Eastern), e.g. ``dt.datetime(2026, 6, 24, 17, 0)``.
            Overrides ``date``.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.
        proxy: Proxy configuration in the ``requests`` ``proxies=`` shape.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The parsed report (see :func:`parse_wnba_injury_report`).

    Raises:
        NoDataError: The slot (or every slot of the date) is not published (S3's 403 ``AccessDenied``).
        AssetFetchError: Any other non-200 answer, an HTTP-200 body that is not a readable PDF, or a
            connection that fails after the retries.
        ImportError: ``pdfplumber`` is not installed.

    Example:
        Quick start::

            import datetime as dt
            from sportsdataverse.wnba import wnba_injury_report

            df = wnba_injury_report(report_time=dt.datetime(2026, 6, 24, 17, 0))
            print(df.shape)

        Latest report of a date::

            df = wnba_injury_report(dt.date(2026, 8, 28))

        Pandas output::

            df_pd = wnba_injury_report(dt.date(2026, 8, 28), return_as_pandas=True)

        See Also:
            * :func:`sportsdataverse.nba.nba_official_injury.nba_injury_report` -- the NBA's report.
            * :func:`sportsdataverse.espn_snapshots.espn_injuries_snapshot` -- ESPN, current only.
            * `Parser guide`_ -- ``parse_wnba_injury_report``, for a PDF you already have.

        .. _Parser guide: https://py.sportsdataverse.org/docs/parsers/#parse_wnba_injury_report
    """
    slots = _wanted_slots(date, report_time, wnba_injury_report_slots)
    df = _fetch_report(slots, wnba_injury_report_url, proxy=proxy, **kwargs)
    if df is None:
        raise NoDataError(f"no WNBA injury report published for {report_time or date or 'today'}")
    return _out(_wnba_rows(df), return_as_pandas)
