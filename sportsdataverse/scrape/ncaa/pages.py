"""Capture of stats.ncaa.org's team, coach, player, ranking, report and NET/RPI pages (everything outside a contest).

Each page is one gzipped HTML file whose place on disk follows from its site path, so the files are the
resume state. The paths come from pages already stored: a school's ``org_id`` and its season-stats page from its
schedule page, a season's reports and national lists from its rankings page, the team sheets from the NET/RPI
report, the coaches from the school's history, and the other stat categories from the season-stats page. Players
come from the stored rosters: a player has another id every season, and one page shows the whole career.
For a division with no stored schedules, :func:`division_page_paths` starts from the site's own team list instead.

Left out, checked on real pages 2026-12-22: ``ranking_summary`` and the trend charts repeat the national lists,
``team_game_highs`` has headings but no values, and ``conf_game_highs`` follows from the box scores.
"""

from __future__ import annotations

import argparse
import gzip
import logging
import os
import random
import re
import zlib
from collections.abc import Callable, Iterable, Iterator, Mapping
from functools import partial
from html import unescape
from pathlib import Path
from typing import Any

import polars as pl

from ._storage import page_lock, publish, staged_file
from .capture import (
    _FAILURES_IN_A_ROW,
    _MIN_BYTES,
    _ask_page,
    _env_int,
    _opened,
    _parse_shard,
    _vendor_fetcher,
)
from .seasons import ncaa_academic_year, ncaa_season_divisions

logger = logging.getLogger(__name__)

__all__ = [
    "capture_pages",
    "division_page_paths",
    "division_player_paths",
    "empty_pages",
    "page_file",
    "player_page_paths",
    "season_page_paths",
    "stored_page",
    "team_page_paths",
]

#: What a whole page of each kind holds, checked on real pages 2026-12-21; ``|`` separates markers that must all be
#: there, or with a ``!`` must not. A page must show what was asked for: the site answers a season
#: it does not have with the running one.
_MARKERS = tuple(
    (re.compile(path), marker)
    for path, marker in (
        (
            r"teams/(history|coaches_summary)/(\w+)/(\d+)",
            r'\1_data_table"|selected="selected" value="\2"|selected="selected" value="\3"',
        ),
        (
            r"rankings\?academic_year=(\d+)&division=(\d+)&sport_code=(\w+)",
            r'value="\1.0" selected|value="\2.0" selected|value="\3" selected|name="stat_seq" value=""',
        ),
        (
            r"rankings/national_ranking\?academic_year=(\d+)\.0&division=(\d+)\.0&ranking_period=(\d+)\.0"
            r"&sport_code=(\w+)&stat_seq=(\d+)\.0",
            r'value="\1.0" selected|value="\2.0" selected|value="\3.0" selected|value="\4" selected'
            r'|name="stat_seq" value="\5.0"|>Rank</th>',  # the table of an older streak list has no id
        ),
        # A coach of several sports has a tab for each, and the one shown is no link. A coach without this sport gets
        # the page of another, and that is the site's answer: its lists link to a few of those.
        (r"people/\d+\?sport_code=(\w+)", r'id="coach_history_data_table"|!?sport_code=\1"'),
        # Asked for a conference it does not know, the site lists the whole division.
        (
            r"team/inst_team_list\?academic_year=(\d+)&conf_id=(\d+)&division=(\d+)&sport_code=(\w+)",
            r'name="academic_year" value="\1"|name="conf_id" value="\2"|name="division" value="\3"'
            r'|name="sport_code" value="\4"',
        ),
        (
            r"team/inst_team_list\?academic_year=(\d+)&conf_id=-1&division=(\d+)&sport_code=(\w+)",
            r'name="academic_year" value="\1"|name="conf_id" value="-1"|name="division" value="\2"'
            r'|name="sport_code" value="\3"|href="/teams/',
        ),
        # The tab shown, not the schedule itself: older seasons have none.
        (r"teams/(\d+)", r'selected="selected" value="\1"|class="nav-link active" href="/teams/\1"'),
        (r"teams/(\d+)/roster", r'selected="selected" value="\1"|id="team_\1_rosters_form"'),
        (r"teams/(\d+)/season_to_date_stats", r'id="stat_grid"|selected="selected" value="\1"'),
        (
            r"teams/(\d+)/season_to_date_stats\?year_stat_category_id=(\d+)",
            r'id="stat_grid"|selected="selected" value="\1"|name="year_stat_category_id" value="\2"',
        ),
        # The list of the team's players has the one shown selected. The career table is what the page is for, and its
        # links keep the same career from being fetched again.
        (r"players/(\d+)", r'id="player_id"|selected="selected" value="\1"|id="career_totals_\1_player"'),
        (r"reports/\w+\?id=\d+", 'align="center" id="stat_grid">'),
        # Games' scoreboards, see .games: a date outside the season gets the nearest day inside it instead.
        (r"season_divisions/(\d+)/scoreboards", r'selected="selected" value="\1"|minDate: '),
        (
            r"season_divisions/(\d+)/scoreboards\?.*&game_date=(\d\d)%2F(\d\d)%2F(\d{4})&.*",
            r"""selected="selected" value="\1"|$("#game_date").val('\2/\3/\4')""",
        ),
        (r"selection_rankings/season_divisions/\d+/nitty_gritties", "Thru Games"),
        (r"selection_rankings/nitty_gritties/\d+", 'id="selection_rankings_nitty_gritty_data_table"'),
        (r"selection_rankings/nitty_gritties/\d+/teams/\d+/team_sheet", 'id="team_sheet_'),
    )
)
#: "No such page" and an HTTP 5xx are the site's answers, not the session's, but this many pages without one is an outage.
_OUTAGE = 10
#: Pages that lead to others. The site links to every one of them, so a 404 is not stored: it would hide the rest.
_INDEX_RE = re.compile(
    r"rankings\?.*|selection_rankings/season_divisions/.*|teams/(history|coaches_summary)/.*|teams/\d+/season_to_date_stats"
    r"|season_divisions/\d+/scoreboards.*|team/inst_team_list.*|teams/\d+(/roster)?"
)
#: The site's division numbers per sport (football: FBS and FCS).
_DIVISIONS = {"MBB": (1,), "WBB": (1,), "MBA": (1,), "MFB": (11, 12)}
_CONFERENCE_RE = re.compile(r"changeConference\((\d+)\)")
_ORG_RE = re.compile(r"/teams/history/(\w+)/(\d+)")
#: ``wlt_streaks`` (older seasons only) is left out: it never passed the site's challenge, two fresh sessions in a row
#: on 2026-12-21, and the schedules hold the streaks. The others pass on each new session, so one costs about 50 s.
_REPORT_RE = re.compile(r"/(reports/(?:attendance|toughest_schedule|non_conference|game_length)\?id=\d+)")
_NITTY_RE = re.compile(r"/(selection_rankings/nitty_gritties/\d+)[\"'][^>]*>\s*([^<]*)")
_SHEET_RE = re.compile(r"/(selection_rankings/nitty_gritties/\d+/teams/\d+/team_sheet)[\"']")
_LIST_RE = re.compile(r"/(rankings/national_ranking\?academic_year=[^\"']+&stat_seq=[\d.]+)[\"']")
_FINAL_RE = re.compile(r'<option value="([\d.]+)"[^>]*>[^<]*-Final Statistics')
_TEAM_RE = re.compile(r"/teams/(\d+)[\"']")
#: A team with no season statistics: the site sends its scoreboard of the day instead.
_STATS_PAGE = "/season_to_date_stats"
_NO_STATS_RE = re.compile(r"teams/\d+/season_to_date_stats")
_SCOREBOARD = " application contests/livestream_scoreboards "
_COACH_RE = re.compile(r"/people/(\d+)")
#: A roster page's players with a game: the first column is games played.
_PLAYED_RE = re.compile(r'<tr[^>]*>\s*<td[^>]*>\s*[1-9]\d*\s*</td>(?:(?!</tr>).)*?href="/(players/\d+)"', re.S)
#: A season of a player page's career table: the id the player had that year, at any school.
_CAREER_RE = re.compile(r'<a href="/(players/\d+)">\d{4}-\d\d</a>')
#: A schedule page's season list: the school's team id in each season it played.
_SEASON_RE = re.compile(r'<option (?:selected="selected" )?value="(\d+)">(\d{4})-\d\d<')
#: The categories a season-stats page links to; the one it shows itself is ``nav-link active``.
_CATEGORY_RE = re.compile(r'class="nav-link" href="/(teams/\d+/season_to_date_stats\?year_stat_category_id=\d+)"')


def _marker(path: str) -> str:
    for pattern, marker in _MARKERS:
        if match := pattern.fullmatch(path):
            return match.expand(marker)
    raise ValueError(f"no page kind for {path!r}")


def page_file(out: str | Path, path: str) -> Path:
    """Where the page at site path *path* is stored under *out*; the file need not exist."""
    from sportsdataverse.mbb.mbb_ncaa_fetch import cached_path

    return cached_path(path, cache_dir=Path(out) / "pages").with_suffix(".html.gz")


def in_season_dir(out: str | Path, year: int) -> Path:
    """Where a running season is stored: apart, as its pages are stored once and would hide the finished season's.

    ``year`` is the academic year, also for a fall sport. The sport's directory stays last: game bundles take their
    ``league`` from its name.
    """
    return Path(out) / "in_season" / str(year) / Path(out).resolve().name


def stored_page(out: str | Path, path: str) -> str | None:
    """The stored page at site path *path*: ``""`` if the site has none, ``None`` if it was not captured.

    A damaged file is deleted and counts as not captured, so the next run fetches the page again. Only pages that
    are read are checked: a capture reads its index pages and NET/RPI reports, not the pages those lead to.
    """
    file = page_file(out, path)
    try:
        return _read_page(file)
    except _DAMAGED:
        # The original handle may refer to an older generation. Only delete
        # if the current path is still bad while publication is excluded.
        with page_lock(file):
            try:
                return _read_page(file)
            except _DAMAGED as exc:
                file.unlink(missing_ok=True)
                logger.warning("%s is damaged, deleted: %s", file, exc)
                return None


_DAMAGED = (gzip.BadGzipFile, EOFError, ValueError, zlib.error)


def _read_page(file: Path) -> str | None:
    try:
        with gzip.open(file) as stream:
            # Check this handle, never a replacement at the same path.
            if os.fstat(stream.fileno()).st_size == 0:
                raise EOFError("zero bytes")
            return stream.read().decode("utf-8")
    except FileNotFoundError:
        return None


def _stored(file: Path) -> bool:
    try:
        return file.stat().st_size > 0
    except FileNotFoundError:
        return False


def season_page_paths(
    out: str | Path,
    sport: str,
    academic_years: Iterable[int],
    org_ids: Iterable[str],
    *,
    divisions: Iterable[int] | None = None,
) -> list[str]:
    """Every page of the set known so far; call it again after a capture to get what the new pages lead to.

    Args:
        out: The directory pages are stored under.
        sport: stats.ncaa.org sport code: ``"MBB"``, ``"WBB"``, ``"MBA"`` or ``"MFB"``.
        academic_years: Ending years of the academic years wanted (2026 = 2025-26). Finished seasons only: an
            index page is stored once, so one taken mid-season would hide the later reports. The history and
            coaches pages have no year and do include the running season; delete them to take them again.
        org_ids: The schools' ``org_id``, see :func:`_schedule_links`.
        divisions: The site's division numbers; ``None`` is Division I (football: FBS and FCS).

    Returns:
        Site paths: each school's history and coaches summary, each season's rankings page and the reports it
        links, and (basketball and baseball) every dated NET/RPI report plus the team sheets of the season's
        last official one.
    """
    years = sorted(set(academic_years), reverse=True)
    wanted = tuple(divisions or _DIVISIONS[sport])
    rankings = _rankings_pages(sport, years, wanted)
    paths = [*_school_pages(sport, org_ids), *rankings, *_linked(out, rankings, _REPORT_RE)]
    ids = [  # football has these reports in D-II and D-III only: FBS and FCS, 11 and 12, have no row here
        row["season_division_id"]
        for row in ncaa_season_divisions(sport).sort("academic_year", descending=True).iter_rows(named=True)
        if row["academic_year"] in years and row["division"] in wanted
    ]
    for season_division in ids:
        index = f"selection_rankings/season_divisions/{season_division}/nitty_gritties"
        reports = _NITTY_RE.findall(stored_page(out, index) or "")
        paths += [index, *(report for report, _ in reports)]
        official = [report for word in ("(Final)", "(Selections)") for report, day in reports if word in day]
        if official:
            paths += _SHEET_RE.findall(stored_page(out, official[0]) or "")
    return list(dict.fromkeys(paths))


def team_page_paths(
    out: str | Path,
    sport: str,
    academic_years: Iterable[int],
    org_ids: Iterable[str],
    stats_pages: dict[str, int],
    *,
    divisions: Iterable[int] | None = None,
) -> list[str]:
    """Every team, coach and national-list page known so far; call it again after a capture, as above.

    Args:
        out: The directory pages are stored under.
        sport: stats.ncaa.org sport code: ``"MBB"``, ``"WBB"``, ``"MBA"`` or ``"MFB"``.
        academic_years: Ending years of the finished academic years wanted. The site's national lists start in
            2002 (football: 2013); football's season statistics are blank before 2014 and left out.
        org_ids: The schools' ``org_id``, see :func:`_schedule_links`.
        stats_pages: Each team's season-stats page and its academic year, see :func:`_schedule_links`.
        divisions: The site's division numbers; ``None`` is Division I (football: FBS and FCS).

    Returns:
        Site paths: each school's history and coaches summary and every coach they name (a coach's page has no
        year and does include the running season), each season's rankings page and all its national lists (as of
        the final statistics if the season has them), and each team's season statistics in every category. Teams
        on a national list count too: a school may have left the division before the stored schedules begin.
    """
    years = set(academic_years)
    rankings = _rankings_pages(sport, sorted(years, reverse=True), tuple(divisions or _DIVISIONS[sport]))
    lists = [path for page in rankings for path in _list_pages(stored_page(out, page) or "")]
    teams = {path: year for path, year in stats_pages.items() if year in years}
    for path in lists:
        year = int(path.partition("academic_year=")[2][:4])
        teams |= {f"teams/{team}/season_to_date_stats": year for team in _linked(out, [path], _TEAM_RE)}
    stats = [path for path, year in teams.items() if sport != "MFB" or year >= 2014]
    orgs = [*org_ids, *_linked(out, stats, re.compile(rf"/teams/history/{sport}/(\d+)"))]
    schools = _school_pages(sport, dict.fromkeys(orgs))
    coaches = [f"people/{coach}?sport_code={sport}" for coach in _linked(out, schools, _COACH_RE)]
    return list(dict.fromkeys([*schools, *coaches, *rankings, *lists, *stats, *_linked(out, stats, _CATEGORY_RE)]))


def division_page_paths(out: str | Path, sport: str, academic_years: Iterable[int], division: int) -> list[str]:
    """Every page of one division's seasons known so far, from nothing but the sport; call it again after a capture.

    The site's own team list takes the place of stored schedules, so it works for any division. A team's own page
    holds its schedule, arena, coach and records; the list of each conference holds which teams were in it.

    Args:
        out: The directory pages are stored under.
        sport: stats.ncaa.org sport code, e.g. ``"MBB"``.
        academic_years: Ending years of the finished academic years wanted; the site's national lists start in 2002.
        division: The site's division number: 1, 2 or 3 (football: 11 is FBS, 12 is FCS).

    Returns:
        Site paths: the team list of the division and of each conference, each team's own page, roster and season
        statistics, and all pages of :func:`season_page_paths` and :func:`team_page_paths` for those schools.

    Example:
        Quick start::

            from sportsdataverse.scrape.ncaa.pages import division_page_paths
            division_page_paths("d23/mbb", "MBB", [2026], division=2)

    See Also:
        :func:`capture_pages`: Fetches and stores them.
    """
    years = sorted(set(academic_years), reverse=True)
    lists, seasons = _division_teams(out, sport, years, division)
    teams = [team for season in seasons.values() for team in season]
    orgs = list(dict.fromkeys(_linked(out, teams, re.compile(rf"/teams/history/{sport}/(\d+)"))))
    stats = {f"{team}{_STATS_PAGE}": year for year, season in seasons.items() for team in season}
    linked = team_page_paths(out, sport, years, orgs, stats, divisions=(division,))
    pages = [page for team in teams for page in (team, f"{team}/roster")]
    reports = season_page_paths(out, sport, years, orgs, divisions=(division,))
    return list(dict.fromkeys([*lists, *pages, *reports, *linked]))


def _division_teams(
    out: str | Path, sport: str, years: Iterable[int], division: int
) -> tuple[list[str], dict[int, list[str]]]:
    """The team lists of *years*, the division's and each conference's, and every team they or a national list name."""
    lists: list[str] = []
    seasons: dict[int, list[str]] = {}
    for year in years:
        query = f"team/inst_team_list?academic_year={year}&conf_id={{}}&division={division}&sport_code={sport}"
        whole = query.format(-1)
        conferences = dict.fromkeys(_linked(out, [whole], _CONFERENCE_RE))
        lists += [whole, *(query.format(conference) for conference in conferences)]
        ranked = [
            path
            for page in _rankings_pages(sport, [year], (division,))
            for path in _list_pages(stored_page(out, page) or "")
        ]
        seasons[year] = list(dict.fromkeys(f"teams/{team}" for team in _linked(out, [whole, *ranked], _TEAM_RE)))
    return lists, seasons


def division_player_paths(out: str | Path, sport: str, academic_years: Iterable[int], division: int) -> list[str]:
    """The career pages of a division's players to fetch next, from its stored roster pages; call it again after a capture.

    A team list or roster page that is not stored yet comes first: without it its players would be missed unnoticed.

    Args:
        out: The directory pages are stored under, the one :func:`division_page_paths` was captured to.
        sport: stats.ncaa.org sport code, e.g. ``"MBB"``.
        academic_years: Ending years of the finished academic years wanted.
        division: The site's division number, as in :func:`division_page_paths`.

    Returns:
        Site paths that are not stored yet: the missing lists and rosters, then the pages of
        :func:`player_page_paths` for every player with a game; none once all careers are.

    Example:
        Quick start::

            from sportsdataverse.scrape.ncaa.pages import division_player_paths
            division_player_paths("d23/mbb", "MBB", [2025, 2026], division=2)

    See Also:
        :func:`player_page_paths`: Which page stands for a career.
    """
    years = sorted(set(academic_years), reverse=True)
    lists, seasons = _division_teams(out, sport, years, division)
    missing = [path for path in lists if not _stored(page_file(out, path))]
    players: dict[str, int] = {}
    for year, teams in seasons.items():
        rosters = [f"{team}/roster" for team in teams]
        missing += [path for path in rosters if not _stored(page_file(out, path))]
        players |= dict.fromkeys(_linked(out, rosters, _PLAYED_RE), year)
    return [*missing, *player_page_paths(out, players)]


def player_page_paths(out: str | Path, players: Mapping[str, int]) -> list[str]:
    """The player pages to fetch next: one a career, the newest season first; call it again after a capture.

    A player has another id every season, and any of them shows the whole career. So a season's players are named
    only once the newer seasons are stored, without those whose career is on one of their pages. A few pages left of
    a season (under ten, or 1%) do not hold up the older ones: they may be pages the site never serves. The careers
    of those few can be fetched twice, by the id left over and by an older one.

    A page is stored as it was on the day of its capture. An active player's has the season then in progress as well,
    with the statistics up to that day.

    ponytail: reads every stored page of the seasons done so far on each call, about 1 ms each.

    Args:
        out: The directory pages are stored under.
        players: Each player page and its academic year, see :func:`_roster_players`.

    Returns:
        Site paths that are not stored yet; none once every career is.

    Raises:
        ValueError: A path is no player page's, e.g. from a damaged roster; nothing was read.

    Example:
        Quick start::

            from sportsdataverse.scrape.ncaa.pages import player_page_paths
            player_page_paths("mbb", {"players/9323683": 2026, "players/9040723": 2025})

    See Also:
        :func:`capture_pages`: Fetches and stores them.
    """
    seasons: dict[int, list[str]] = {}
    for path, year in players.items():
        _marker(path)  # an id with "../" in it would name a file outside *out*
        seasons.setdefault(year, []).append(path)
    left: list[str] = []
    known: set[str] = set()  # the ids of every career stored so far
    for year in sorted(seasons, reverse=True):
        missing = []
        for path in seasons[year]:
            if path in known:
                continue
            page = stored_page(out, path)
            if page is None:
                missing.append(path)
            else:  # one page at a time: a football season's are gigabytes together
                table = page.partition('id="career_totals_')[2].partition("</table>")[0]
                known.update(_CAREER_RE.findall(table))
        missing = [path for path in missing if path not in known]
        left += missing
        if len(missing) >= max(_OUTAGE, len(seasons[year]) // 100):
            break
    return [path for path in left if path not in known]  # an older season's page may have brought the career since


def _list_pages(rankings_html: str) -> list[str]:
    """The national lists a rankings page links to, as of the final statistics: some pages open on an earlier date."""
    paths = _LIST_RE.findall(unescape(rankings_html))
    final = _FINAL_RE.search(rankings_html)
    return [re.sub(r"(ranking_period=)[\d.]+", rf"\g<1>{final[1]}", path) for path in paths] if final else paths


def _school_pages(sport: str, org_ids: Iterable[str]) -> list[str]:
    return [f"teams/{kind}/{sport}/{org}" for org in org_ids for kind in ("history", "coaches_summary")]


def _rankings_pages(sport: str, years: Iterable[int], divisions: Iterable[int]) -> list[str]:
    return [
        f"rankings?academic_year={year}&division={division}&sport_code={sport}"
        for year in years
        for division in divisions
    ]


def _linked(out: str | Path, paths: Iterable[str], link: re.Pattern[str]) -> list[str]:
    """What *link* finds on the pages of *paths* that are stored."""
    return [found for path in paths for found in link.findall(unescape(stored_page(out, path) or ""))]


def _schedule_links(schedule_html: str | Path, sport: str) -> tuple[list[str], dict[str, int]]:
    """From the stored team schedule pages: every school's ``org_id``, and each team's season-stats page with its year.

    The teams come from the season list on each page, so a season whose own schedule page is not stored counts too.
    """
    orgs: set[str] = set()
    stats: dict[str, int] = {}
    for file in Path(schedule_html).rglob("*.html"):
        html = file.read_text("utf-8", "replace")
        if schools := {org for code, org in _ORG_RE.findall(html) if code == sport}:
            orgs |= schools
            stats |= {f"teams/{team}/season_to_date_stats": int(year) + 1 for team, year in _SEASON_RE.findall(html)}
    return sorted(orgs, key=int), stats


def _roster_players(rosters: str | Path, years: Iterable[int], teams: Iterable[str]) -> dict[str, int]:
    """Each player page and its academic year, from the stored rosters ``{year}.parquet`` of *teams* (their ids).

    Only players with a game that season: a career is reached through any season with one, and nobody has seen what
    the site shows for the others (a quarter of the football rosters).
    """
    players: dict[str, int] = {}
    for year in years:
        file = Path(rosters) / f"{year}.parquet"
        if not file.exists():  # skipping it would report the season as done
            raise SystemExit(f"no roster file {file}")
        roster = pl.read_parquet(file)
        games = pl.col("games_played" if "games_played" in roster.columns else "gp").cast(pl.Float64)
        ours = pl.col("team_id").cast(pl.Utf8).is_in(list(teams))
        ids = roster.filter(ours & (games > 0))["player_id"].cast(pl.Utf8).drop_nulls().unique(maintain_order=True)
        if ids.is_empty():
            raise SystemExit(f"no players of the sport's teams in {file}")
        players |= {f"players/{player}": year for player in ids}
    return players


def empty_pages(paths: Iterable[str], *, out: str | Path) -> Iterator[str]:
    """List stored negatives for a read-only audit. Empty does not imply a lost capture.

    Pass selected paths to capture_pages with retry_empty=True to recheck them.
    Damaged files are left untouched, as are genuine absences and valid pages.
    """
    for path in paths:
        if _usable_page(page_file(out, path)) == "":
            yield path


def _usable_page(file: Path) -> str | None:
    """Return None for missing or damaged entries without repairing them."""
    try:
        return _read_page(file)
    except _DAMAGED:
        return None


def _pending(file: Path, retry_empty: bool) -> bool:
    if not retry_empty:
        return not _stored(file)
    return not _usable_page(file)


def capture_pages(
    paths: Iterable[str],
    *,
    out: str | Path,
    fetcher_factory: Callable[[], Any],
    max_pages: int | None = None,
    retry_empty: bool = False,
) -> dict[str, int]:
    """Fetch and store every page of *paths* that is not on disk yet.

    A page the site says it does not have is stored empty, so a resume does not ask again, but not if the run
    halts before another page arrives. A cut-off page is not stored. Pages are fetched in random order, so two bad
    ones do not halt every run at the same place. Once only bad ones are left every run halts: a caller that
    restarts it must stop when a run stores nothing new. Each page is looked up on disk again just before its turn,
    so several processes can work through one list. A valid page supersedes a negative response. When a
    buffered negative loses to a concurrent capture it counts as skipped.

    Args:
        paths: Site paths, e.g. from :func:`season_page_paths` or :func:`team_page_paths`.
        out: The directory to store under.
        fetcher_factory: ``() -> fetcher`` (with ``fetch_html(path, force=...)``), called once, only if
            something is left to fetch; closed on exit.
        retry_empty: Also retry negative or damaged entries among the supplied paths.
        max_pages: Stop cleanly after storing this many pages; ``None`` is no limit.

    Returns:
        ``{"captured": n, "skipped": n, "unavailable": n, "failed": n}``.

    Raises:
        ValueError: A path is of no known page kind; nothing was fetched.
        SystemExit: Two pages in a row failed (the session is the problem), or ten in a row brought no page for
            any reason (the site is). Re-run after a cooldown.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher
            from sportsdataverse.scrape.ncaa.pages import capture_pages
            capture_pages(["teams/history/MBB/657"], out="mbb", fetcher_factory=NcaaFetcher.with_browser)

    See Also:
        :func:`~sportsdataverse.scrape.ncaa.capture.capture_contests`: The game pages.
    """
    markers = {path: _marker(path) for path in paths}
    todo = [path for path in markers if _pending(page_file(out, path), retry_empty)]
    counts = {"captured": 0, "skipped": len(markers) - len(todo), "unavailable": 0, "failed": 0}
    if not todo:
        return counts
    random.shuffle(todo)
    denied = without_page = 0  # both in a row
    missing: list[str] = []  # stored once a page shows that the site works: in an outage it may claim to have none
    with _opened(fetcher_factory) as fetcher:
        for path in todo:
            if max_pages is not None and counts["captured"] + counts["unavailable"] + len(missing) >= max_pages:
                break
            if not _pending(page_file(out, path), retry_empty):  # another process got it meanwhile
                counts["skipped"] += 1
                continue
            outcome, html = _ask_page(fetcher, path, partial(_is_answer, path=path, marker=markers[path]))
            if outcome == "page" and not _is_whole(html, markers[path]):
                outcome, html = "none", "the site sent its scoreboard"
                logger.info("no page at %s: %s", path, html)
            denied = denied + 1 if outcome == "failed" else 0
            without_page = 0 if outcome == "page" else without_page + 1
            if denied >= _FAILURES_IN_A_ROW or without_page >= _OUTAGE:
                reason = "BAN-SUSPECT" if denied >= _FAILURES_IN_A_ROW else "OUTAGE"
                raise SystemExit(f"{reason}: page capture halted at {path} after {counts}: {html}")
            if outcome in ("failed", "not_served", "not_yet") or (outcome == "no_page" and _INDEX_RE.fullmatch(path)):
                counts["failed"] += 1
                continue
            if outcome != "page":
                missing.append(path)
                continue
            stored = _store(page_file(out, path), html, retry_empty=retry_empty)
            counts["captured" if stored else "skipped"] += 1
            _store_missing(out, missing, counts)
            missing.clear()
    _store_missing(out, missing, counts)  # fewer than _OUTAGE, at the end of the list or at max_pages
    return counts


def _store_missing(out: str | Path, paths: Iterable[str], counts: dict[str, int]) -> None:
    """Only count confirmed absences once the outage check permits publication."""
    for path in paths:
        stored = _store(page_file(out, path), "")
        counts["unavailable" if stored else "skipped"] += 1


def _is_answer(html: str, path: str, marker: str) -> bool:
    return _is_whole(html, marker) or bool(_NO_STATS_RE.fullmatch(path) and _is_whole(html, _SCOREBOARD))


def _is_whole(html: str, marker: str) -> bool:
    found = all((part.removeprefix("!") in html) != part.startswith("!") for part in marker.split("|"))
    return found and len(html) > _MIN_BYTES // 2 and html.rstrip().endswith("</html>")


def _store(file: Path, html: str, *, retry_empty: bool = False) -> bool:
    """Publish a response. A late negative cannot invalidate a concurrent capture."""
    with staged_file(file) as tmp:
        tmp.write_bytes(gzip.compress(html.encode("utf-8"), mtime=0))
        with page_lock(file):
            if (retry_empty or not html) and _usable_page(file):
                return False
            publish(tmp, file)
    return True


def _stored_sources(
    parser: argparse.ArgumentParser, args: argparse.Namespace, years: Iterable[int]
) -> tuple[list[str], dict[str, int], dict[str, int]]:
    """The schools, season-stats pages and players the command line points to; nothing with --division, which needs none."""
    if args.division is not None:
        if args.set not in ("division", "players"):
            parser.error(f"--set {args.set} is Division I's; --division goes with --set division or players")
        return [], {}, {}
    if args.set == "division":
        parser.error("--set division needs --division")
    if args.set == "players" and not args.rosters:
        parser.error("--set players needs --rosters or --division")
    if not args.schedule_html:
        parser.error(f"--set {args.set} needs --schedule-html")
    orgs, stats = _schedule_links(args.schedule_html, args.sport)
    if not orgs:
        raise SystemExit(f"no {args.sport} schools found under {args.schedule_html}")
    teams = [path.split("/")[1] for path in stats]
    return orgs, stats, _roster_players(args.rosters, years, teams) if args.set == "players" else {}


def _main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Capture team, coach, player, ranking, report and NET/RPI pages.")
    parser.add_argument("--sport", choices=sorted(_DIVISIONS), required=True)
    parser.add_argument(
        "--set",
        choices=("reports", "teams", "players", "division"),
        default="reports",
        help="reports: history, coaches summary, reports, NET/RPI. teams: season stats, national lists, coaches. "
        "players: one page a career, for the players on --rosters (or of --division) with a game. "
        "division: everything but players for --division, from the site's own team list.",
    )
    parser.add_argument(
        "--division",
        type=int,
        choices=(1, 2, 3, 11, 12),
        help="With --set division or players: 1, 2 or 3 (football: 11 FBS, 12 FCS).",
    )
    parser.add_argument("--rosters", help="With --set players: directory of the stored rosters, {year}.parquet.")
    parser.add_argument("--out", required=True, help="Directory to store under, e.g. <repo>/mbb.")
    parser.add_argument("--schedule-html", help="Stored team schedule pages, to read team links from (other sets).")
    parser.add_argument("--years", required=True, help="Finished academic years by ending year, e.g. 2010-2026.")
    parser.add_argument("--vendor", required=True, help="Vendor name in <vendor-root>/canary_vendors.toml.")
    parser.add_argument("--vendor-root", required=True, help="Directory holding canary_vendors.toml.")
    parser.add_argument(
        "--shard", default="0/1", help="Process i of N as 'i/N': its first proxy. All work on one list."
    )
    parser.add_argument("--max-pages", type=int, default=_env_int("NCAA_MAX_PAGES", None))
    parser.add_argument(
        "--in-season",
        action="store_true",
        help="Allow the running season, alone. Its pages still change, so they are stored under "
        "<out>/in_season/<year>/<name of out>, once: delete them to fetch newer ones. No effect on finished seasons.",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    i, n = _parse_shard(args.shard)
    first, _, last = args.years.partition("-")
    years = range(int(first), int(last or first) + 1)
    if years[-1] >= ncaa_academic_year(args.sport):  # as in .games, so that both end a season on the same day
        if not args.in_season:
            parser.error(f"--years: {years[-1]} is not finished")
        if len(years) > 1:
            parser.error("--in-season takes one year")
        args.out = str(in_season_dir(args.out, years[-1]))
    orgs, stats, players = _stored_sources(parser, args, years)

    known: dict[str, Callable[[], list[str]]] = {
        "reports": lambda: season_page_paths(args.out, args.sport, years, orgs),
        "teams": lambda: team_page_paths(args.out, args.sport, years, orgs, stats),
        "players": lambda: (
            division_player_paths(args.out, args.sport, years, args.division)
            if args.division is not None
            else player_page_paths(args.out, players)
        ),
        "division": lambda: division_page_paths(args.out, args.sport, years, args.division),
    }

    def todo() -> list[str]:
        # Another process may store a page after it was read for links here and before it is looked up below. So nothing
        # is left only if a second look, at pages that were all stored by then, finds no more links.
        seen: list[str] | None = None
        while (paths := known[args.set]()) != seen:
            if left := [path for path in paths if not _stored(page_file(args.out, path))]:
                return left
            seen = paths
        return []

    left, pages = args.max_pages, todo()
    before: list[str] = []
    while pages != before and (left is None or left > 0):  # the pages of one round lead to the next round's
        counts = capture_pages(
            pages,
            out=args.out,
            fetcher_factory=lambda: _vendor_fetcher(args.vendor, args.vendor_root, shard_i=i, shard_n=n),
            max_pages=left,
        )
        print(" ".join(f"{k}={v}" for k, v in counts.items()), flush=True)
        left = None if left is None else left - counts["captured"] - counts["unavailable"]
        before, pages = pages, todo()
    print(f"sport={args.sport} orgs={len(orgs)} remaining={len(pages)}")


if __name__ == "__main__":
    _main()
