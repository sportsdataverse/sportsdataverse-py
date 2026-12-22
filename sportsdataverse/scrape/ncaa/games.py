"""Capture of every game page of a finished stats.ncaa.org season, for any of the site's sports.

Two steps, both resumed from the files on disk:

1. The season's scoreboards, one page per day, through :mod:`.pages`. Each states the season's first and last day,
   so no calendar is needed, and links every contest of its day; a canceled game has no link.
2. Each contest's box score and every other tab that page links to, as one bundle (:mod:`.bundle`). Which tabs a
   contest has depends on the sport and the year (umpires only when a crew was entered, ``drives`` in football), and
   the site says so itself: each tab links to all the others and never to itself. Checked 2026-12-22 on 112 real
   pages of baseball, softball, basketball, football, hockey and soccer.

A bundle on disk is a finished contest: one with a tab missing is not written.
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

from .bundle import is_captured, write_bundle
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
    """
    return list(dict.fromkeys(re.findall(rf"/contests/{contest_id}/(\w+)[\"']", html)))


def _is_tab(html: str, contest_id: str, tab: str) -> bool:
    """A whole page of this contest, showing *tab*: the one tab it does not link to."""
    tabs = game_tabs(html, contest_id)
    return bool(tabs) and tab not in tabs and len(html) > _MIN_BYTES // 2 and html.rstrip().endswith("</html>")


def _fetch_game(fetcher: Any, contest_id: str) -> tuple[str, dict[str, str]]:
    """Every tab of one contest: ``(outcome, pages)``, the outcome as in :func:`.capture._ask_page`.

    ``"page"`` comes with all of them, and ``"no_page"`` with an empty one for each tab the site said it does not
    have. After any other outcome the contest is incomplete and must not be stored.
    """

    def ask(tab: str) -> tuple[str, str]:
        return _ask_page(fetcher, f"contests/{contest_id}/{tab}", partial(_is_tab, contest_id=contest_id, tab=tab))

    pages: dict[str, str] = {}
    for first in _FIRST_TABS:
        outcome, html = ask(first)
        if outcome not in ("page", "no_page", "not_yet"):
            return outcome, pages
        pages[first] = html if outcome == "page" else ""
        if outcome == "page":
            break
    else:
        return "no_page", pages
    for tab in game_tabs(html, contest_id):
        if tab in pages:
            continue
        outcome, page = ask(tab)
        if outcome not in ("page", "not_yet"):  # a 404 for a tab the site links to is not believed
            return "failed" if outcome == "no_page" else outcome, pages
        pages[tab] = page if outcome == "page" else ""  # "not_yet": the site's words, "Team stats not available"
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
    only once another contest's pages arrive, since in an outage the site may claim to have none. Contests are taken
    in random order and looked up on disk again just before their turn, so several processes can share one list.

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
            reason (the site is). Re-run after a cooldown to resume.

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

    def store(games: dict[str, dict[str, str]], kind: str) -> None:
        stored = sum(_store_game(root, league, label, contest_id, pages) for contest_id, pages in games.items())
        counts[kind] += stored
        counts["skipped"] += len(games) - stored

    random.shuffle(todo)
    denied = without_page = 0  # both in a row
    missing: dict[str, dict[str, str]] = {}
    with _opened(fetcher_factory) as fetcher:
        for contest_id in todo:
            if max_games is not None and counts["captured"] + counts["unavailable"] + len(missing) >= max_games:
                break
            if is_captured(root, league, label, contest_id):
                counts["skipped"] += 1
                continue
            outcome, pages = _fetch_game(fetcher, contest_id)
            denied = denied + 1 if outcome == "failed" else 0
            without_page = 0 if outcome == "page" else without_page + 1
            if reason := _halt_reason(denied, without_page):
                raise SystemExit(f"{reason}: game capture halted at contest_id={contest_id} after {counts}")
            if outcome == "page":
                store({contest_id: pages}, "captured")
                store(missing, "unavailable")
                missing.clear()
            elif outcome == "no_page":
                missing[contest_id] = pages
            else:
                counts["failed"] += 1
    store(missing, "unavailable")  # fewer than _OUTAGE, at the end of the list or at max_games
    return counts


def _store_game(root: Path, league: str, season: str, contest_id: str, pages: dict[str, str]) -> bool:
    """Write the bundle, unless another process got the contest meanwhile."""
    if is_captured(root, league, season, contest_id):
        return False
    now = datetime.now(timezone.utc).isoformat()
    write_bundle(root, league, season, contest_id, pages, _page_urls(contest_id, tuple(pages)), now)
    return True


def _halt_reason(denied: int, without_page: int) -> str | None:
    """Why a run must stop after this many contests in a row, if it must."""
    if denied >= _FAILURES_IN_A_ROW:
        return "BAN-SUSPECT"
    return "OUTAGE" if without_page >= _OUTAGE else None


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
        capture_pages(scoreboard_paths(args.out, season_id), out=args.out, fetcher_factory=factory)
    boards = scoreboard_paths(args.out, season_id)
    boards_left = 1 if len(boards) == 1 else sum(stored_page(args.out, path) is None for path in boards)
    ids = season_contest_ids(args.out, season_id)
    counts = capture_games(ids, args.season, out=args.out, fetcher_factory=factory, max_games=args.max_games)
    print(" ".join(f"{k}={v}" for k, v in counts.items()), flush=True)
    root = Path(args.out).resolve()
    left = sum(not is_captured(root.parent, root.name, str(args.season), contest_id) for contest_id in ids)
    print(f"season={args.season} games={len(ids)} boards_left={boards_left} remaining={left + boards_left}")


if __name__ == "__main__":
    _main()
