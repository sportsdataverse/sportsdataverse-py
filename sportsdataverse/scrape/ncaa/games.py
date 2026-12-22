"""Capture of every game page of a finished stats.ncaa.org season, for any of the site's sports.

Two steps, both resumed from the files on disk:

1. The season's scoreboards, one page per day, through :mod:`.pages`. Each states the season's first and last day,
   so no calendar is needed, and links every contest of its day; a canceled or postponed game has no link.
2. Each contest's box score and every other tab that page links to, as one bundle (:mod:`.bundle`). Which tabs a
   contest has depends on the sport and the year (umpires only when a crew was entered, ``drives`` in football), and
   the site says so itself: each tab links to all the others and never to itself. Checked 2026-12-22 on 112 real
   pages of baseball, softball, basketball, football, hockey and soccer.

A bundle on disk is a finished contest: every tab is in it, blank if the site says it has none. A contest with a tab
that failed is not written.
"""

from __future__ import annotations

import logging
import random
import re
from collections.abc import Callable, Iterable
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from typing import Any

from ._storage import page_lock
from .bundle import bundle_path, is_captured, read_bundle, write_bundle
from .capture import _FAILURES_IN_A_ROW, _MIN_BYTES, _ask_page, _opened, _page_urls, _parse_shard, _vendor_fetcher
from .pages import _OUTAGE, capture_pages, stored_page
from .scoreboard import _CONTEST_RE, _as_date, _scoreboard_path
from .seasons import ncaa_academic_year, ncaa_season_division_id

logger = logging.getLogger(__name__)

__all__ = ["capture_games", "game_tabs", "scoreboard_paths", "season_contest_ids"]

#: The range of a scoreboard's date picker: the season's first and last day.
_SEASON_RE = re.compile(r"minDate: '(\d\d/\d\d/\d{4})'.*?maxDate: '(\d\d/\d\d/\d{4})'", re.DOTALL)
#: Where a contest starts: the page its scoreboard links to, or the plays when the site has no box score.
_FIRST_TABS = ("box_score", "play_by_play")


def scoreboard_paths(out: str | Path, season_division_id: int) -> list[str]:
    """The season's scoreboard pages known so far; call it again once the first one is stored.

    Args:
        out: The directory pages are stored under.
        season_division_id: The site's id, see :func:`~sportsdataverse.scrape.ncaa.seasons.ncaa_season_division_id`.

    Returns:
        Site paths: the season's own scoreboard page and, once that is stored, one page per day of the season.

    Example:
        Quick start::

            from sportsdataverse.scrape.ncaa.games import scoreboard_paths
            scoreboard_paths("softball", 18503)  # softball, Division I, 2025
    """
    index = f"season_divisions/{season_division_id}/scoreboards"
    season = _SEASON_RE.search(stored_page(out, index) or "")
    if season is None:
        return [index]
    first, last = map(_as_date, season.groups())
    days = (first + timedelta(days=n) for n in range((last - first).days + 1))
    return [index, *(_scoreboard_path(season_division_id, day) for day in days)]


def season_contest_ids(out: str | Path, season_division_id: int) -> list[str]:
    """Every contest the season's stored scoreboards link to, sorted.

    Args:
        out: The directory pages are stored under.
        season_division_id: The site's id for the sport, season and division.

    Returns:
        Contest ids as strings. Short of some while a scoreboard is still missing.

    Example:
        Quick start::

            from sportsdataverse.scrape.ncaa.games import season_contest_ids
            len(season_contest_ids("softball", 18503))
    """
    pages = (stored_page(out, path) or "" for path in scoreboard_paths(out, season_division_id))
    return sorted({contest_id for page in pages for contest_id in _CONTEST_RE.findall(page)})


def game_tabs(html: str, contest_id: str) -> list[str]:
    """The other tabs a contest page links to, in the site's order.

    Args:
        html: Any tab of the contest.
        contest_id: The contest.

    Returns:
        Tab names as in the site's paths, e.g. ``["team_stats", "individual_stats", "play_by_play", "officials"]``.

    Example:
        Quick start::

            from sportsdataverse.scrape.ncaa.games import game_tabs
            game_tabs('<a href="/contests/6528024/team_stats">Team Stats</a>', "6528024")
    """
    return list(dict.fromkeys(re.findall(rf"/contests/{contest_id}/(\w+)[\"']", html)))


def _is_tab(html: str, contest_id: str, tab: str) -> bool:
    """A whole page of this contest, showing *tab*: the one tab it does not link to."""
    tabs = game_tabs(html, contest_id)
    return bool(tabs) and tab not in tabs and len(html) > _MIN_BYTES // 2 and html.rstrip().endswith("</html>")


def _ask(fetcher: Any, contest_id: str, tab: str) -> tuple[str, str]:
    """:func:`.capture._ask_page` for one tab of a contest."""
    return _ask_page(fetcher, f"contests/{contest_id}/{tab}", partial(_is_tab, contest_id=contest_id, tab=tab))


def _fetch_game(fetcher: Any, contest_id: str) -> tuple[str, dict[str, str]]:
    """Every tab of one contest: ``(outcome, pages)``, the outcome as in :func:`.capture._ask_page`.

    ``"page"`` comes with all of them, and ``"no_page"`` with an empty one for each tab the site said it does not
    have. After any other outcome the contest is incomplete and must not be stored.
    """
    pages: dict[str, str] = {}
    for first in _FIRST_TABS:
        outcome, html = _ask(fetcher, contest_id, first)
        if outcome not in ("page", "no_page", "not_yet"):
            return outcome, pages
        pages[first] = html if outcome == "page" else ""
        if outcome == "page":
            break
    else:
        return "no_page", pages
    # Twice: a tab the site links to and then says is not available may only be out for a moment.
    for tab in game_tabs(html, contest_id) * 2:
        if pages.get(tab):
            continue
        outcome, page = _ask(fetcher, contest_id, tab)
        if outcome not in ("page", "not_yet"):  # a 404 for a tab the site links to is not believed
            return "failed" if outcome == "no_page" else outcome, pages
        pages[tab] = page if outcome == "page" else ""
    return "page", pages


def capture_games(
    contest_ids: Iterable[str],
    season: int,
    *,
    out: str | Path,
    fetcher_factory: Callable[[], Any],
    max_games: int | None = None,
) -> dict[str, int]:
    """Fetch and store every contest that has no bundle yet, each with all the tabs the site has for it.

    Bundles go to ``{out}/raw/{season}/{contest_id}.json.gz``. For finished seasons only: a page the site says it does
    not have is stored as ``""`` and never asked for again. A contest without any page is stored that way too, but
    only once another contest's page arrives after it, if need be one asked for again to find out: in an outage the
    site may claim to have none. Contests are taken in random order and looked up on disk again just before their
    turn, so several processes can share one list.

    A contest the site never serves whole stays open, and once only such are left every run stores nothing: a caller
    that restarts it must stop when a run stores nothing new.

    Args:
        contest_ids: Contest ids, e.g. from :func:`season_contest_ids`.
        season: The season, stamped on each bundle and naming its folder.
        out: The sport's directory in the raw repo, e.g. ``ncaa-softball-raw/softball``.
        fetcher_factory: ``() -> fetcher`` (with ``fetch_html(path, force=...)``), called once, only if something is
            left to fetch; closed on exit.
        max_games: Stop cleanly after storing this many contests; ``None`` is no limit.

    Returns:
        ``{"captured": n, "skipped": n, "unavailable": n, "failed": n}``; ``unavailable`` contests have no page.

    Raises:
        SystemExit: Two contests in a row failed (the session is the problem), or ten in a row brought no page for any
            reason and the site did not serve a stored contest again either (the site is). Re-run after a cooldown
            to resume.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher
            from sportsdataverse.scrape.ncaa.games import capture_games
            capture_games(["6528024"], 2026, out="softball", fetcher_factory=NcaaFetcher.with_browser)

    See Also:
        :func:`~sportsdataverse.scrape.ncaa.bundle.read_bundle`: Reads a stored contest back.
    """
    root, league, label = Path(out).resolve().parent, Path(out).resolve().name, str(season)
    ids = list(dict.fromkeys(contest_ids))
    todo = [contest_id for contest_id in ids if not is_captured(root, league, label, contest_id)]
    counts = {"captured": 0, "skipped": len(ids) - len(todo), "unavailable": 0, "failed": 0}
    if not todo:
        return counts

    random.shuffle(todo)
    denied = without_page = 0  # both in a row
    fetched: dict[str, dict[str, str]] = {}  # a contest without a page waits here until the site is shown to work
    with _opened(fetcher_factory) as fetcher:
        for contest_id in todo:
            if max_games is not None and counts["captured"] + counts["unavailable"] + len(fetched) >= max_games:
                break
            if is_captured(root, league, label, contest_id):
                counts["skipped"] += 1
                continue
            outcome, pages = _fetch_game(fetcher, contest_id)
            if outcome in ("page", "no_page"):
                fetched[contest_id] = pages
            else:
                counts["failed"] += 1
            denied = denied + 1 if outcome == "failed" else 0
            without_page = 0 if outcome == "page" else without_page + 1
            if reason := _halt_reason(denied, without_page, partial(_serves_games, fetcher, root, league, label, ids)):
                raise SystemExit(f"{reason}: game capture halted at contest_id={contest_id} after {counts}")
            if without_page % _OUTAGE == 0:  # a page arrived, now or when the site was asked for a stored contest
                _store_games(root, league, label, fetched, counts)
        if fetched and _serves_games(fetcher, root, league, label, ids):
            _store_games(root, league, label, fetched, counts)
    return counts


def _halt_reason(denied: int, without_page: int, site_works: Callable[[], bool]) -> str | None:
    """Why a run must stop after this many contests in a row, if it must."""
    if denied >= _FAILURES_IN_A_ROW:
        return "BAN-SUSPECT"
    return "OUTAGE" if without_page and without_page % _OUTAGE == 0 and not site_works() else None


def _serves_games(fetcher: Any, root: Path, league: str, season: str, contest_ids: list[str]) -> bool:
    """Whether the site serves game pages now: it is asked again for one that is stored. ``False`` if none is."""
    for contest_id in random.sample(contest_ids, len(contest_ids)):
        if is_captured(root, league, season, contest_id):
            pages = read_bundle(bundle_path(root, league, season, contest_id))["pages"]
            if tab := next((tab for tab, html in pages.items() if html), None):
                return _ask(fetcher, contest_id, tab)[0] == "page"
    return False


def _store_games(root: Path, league: str, season: str, fetched: dict[str, dict[str, str]], counts: dict) -> None:
    """Store and count every contest of *fetched*, and empty it."""
    for contest_id, pages in fetched.items():
        kind = "captured" if any(pages.values()) else "unavailable"
        counts[kind if _store_game(root, league, season, contest_id, pages) else "skipped"] += 1
    fetched.clear()


def _store_game(root: Path, league: str, season: str, contest_id: str, pages: dict[str, str]) -> bool:
    """Write the bundle, unless another process stored the contest meanwhile; pages replace a blank one."""
    path = bundle_path(root, league, season, contest_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    with page_lock(path):  # one per season folder: a write takes milliseconds
        if path.exists() and not (any(pages.values()) and not any(read_bundle(path)["pages"].values())):
            return False
        now = datetime.now(timezone.utc).isoformat()
        write_bundle(root, league, season, contest_id, pages, _page_urls(contest_id, tuple(pages)), now)
    return True


def _main(argv: list[str] | None = None) -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Capture every game page of one finished stats.ncaa.org season.")
    parser.add_argument("--sport", required=True, help="Sport name, alias or code, e.g. softball or WSB.")
    parser.add_argument("--season", type=int, required=True, help="Ending year; the starting year for a fall sport.")
    parser.add_argument("--division", default=None, help="1, 2, 3, FBS or FCS. Default: the sport's top division.")
    parser.add_argument("--out", required=True, help="Directory to store under, e.g. <repo>/softball.")
    parser.add_argument("--vendor", required=True, help="Vendor name in <vendor-root>/canary_vendors.toml.")
    parser.add_argument("--vendor-root", required=True, help="Directory holding canary_vendors.toml.")
    parser.add_argument(
        "--shard", default="0/1", help="Process i of N as 'i/N': its first proxy. All work on one list."
    )
    parser.add_argument("--max-games", type=int, default=None, help="Stop cleanly after this many games.")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    i, n = _parse_shard(args.shard)
    if ncaa_academic_year(args.sport, args.season) >= ncaa_academic_year(args.sport):
        parser.error(f"--season: {args.season} is not finished")
    season_id = ncaa_season_division_id(args.sport, args.season, args.division, allow_fetch=False)

    def factory() -> Any:
        return _vendor_fetcher(args.vendor, args.vendor_root, shard_i=i, shard_n=n)

    for _ in range(2):  # the season's own page, then the days it names
        try:
            capture_pages(scoreboard_paths(args.out, season_id), out=args.out, fetcher_factory=factory)
        except SystemExit as halt:  # two days that never load must not keep the other days' games from being fetched
            logger.warning("%s", halt)
    ids = season_contest_ids(args.out, season_id)
    try:
        counts = capture_games(ids, args.season, out=args.out, fetcher_factory=factory, max_games=args.max_games)
        print(" ".join(f"{k}={v}" for k, v in counts.items()), flush=True)
    finally:  # also when the run halts: what is left is on disk
        boards = scoreboard_paths(args.out, season_id)
        boards_left = 1 if len(boards) == 1 else sum(stored_page(args.out, path) is None for path in boards)
        root = Path(args.out).resolve()
        left = sum(not is_captured(root.parent, root.name, str(args.season), contest_id) for contest_id in ids)
        print(
            f"season={args.season} games={len(ids)} boards_left={boards_left} remaining={left + boards_left}",
            flush=True,
        )


if __name__ == "__main__":
    _main()
