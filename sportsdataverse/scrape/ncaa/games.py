"""Capture of every game page of a stats.ncaa.org season, for any of the site's sports.

Two steps, both resumed from the files on disk:

1. The season's scoreboards, one page per day, through :mod:`.pages`. Each states the season's first and last day,
   so no calendar is needed, and links the contests of its day. A game
   without a link cannot be captured: canceled and postponed ones, and in older seasons a few that were played
   (18 of 230 on 2012-04-14 in softball).
2. Each contest's box score and every other tab that page links to, as one bundle (:mod:`.bundle`). Which tabs a
   contest has depends on the sport and the year (umpires only when a crew was entered, ``drives`` in football), and
   the site says so itself: each tab links to all the others and never to itself. Checked 2026-12-22 on 112 real
   pages of baseball, softball, basketball, football, hockey and soccer.

A bundle on disk is a finished contest: every tab is in it, blank if the site says it has none. A contest with a tab
that failed is not written.

A scoreboard and a game are stored for good, so a running season (``--in-season``) is captured up to two weeks ago
only, when nearly every score and crew is in, and apart (:func:`.pages.in_season_dir`): the capture of the finished
season starts from nothing and gets what was late. Run it again on a later day for the days since.
"""

from __future__ import annotations

import logging
import random
import re
import zlib
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from ._storage import page_lock
from .bundle import RAW_TREE, bundle_path, read_bundle, write_bundle
from .capture import (
    _FAILURES_IN_A_ROW,
    _MIN_BYTES,
    _OFFICIALS_REFRESH_DAYS,
    _ask_page,
    _opened,
    _page_urls,
    _parse_shard,
    _vendor_fetcher,
)
from .pages import _OUTAGE, _store, capture_pages, in_season_dir, page_file, stored_page
from .scoreboard import _CONTEST_RE, _as_date, _scoreboard_path
from .seasons import ncaa_academic_year, ncaa_season_division_id

logger = logging.getLogger(__name__)

__all__ = ["capture_games", "game_tabs", "scoreboard_paths", "season_contest_ids"]

#: The range of a scoreboard's date picker: the season's first and last day.
_SEASON_RE = re.compile(r"minDate: '(\d\d/\d\d/\d{4})'.*?maxDate: '(\d\d/\d\d/\d{4})'", re.DOTALL)
#: Where a contest starts: the page its scoreboard links to, or the plays when the site has no box score.
_FIRST_TABS = ("box_score", "play_by_play")


def scoreboard_paths(out: str | Path, season_division_id: int, through: date | None = None) -> list[str]:
    """The season's scoreboard pages known so far; call it again once the first one is stored.

    Args:
        out: The directory pages are stored under.
        season_division_id: The site's id, see :func:`~sportsdataverse.scrape.ncaa.seasons.ncaa_season_division_id`.
        through: The last day wanted of a running season; ``None`` is the whole season.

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
    last = min(last, through or last)
    days = (first + timedelta(days=n) for n in range((last - first).days + 1))
    return [index, *(_scoreboard_path(season_division_id, day) for day in days)]


def season_contest_ids(out: str | Path, season_division_id: int, through: date | None = None) -> list[str]:
    """Every contest the season's stored scoreboards link to, sorted.

    Args:
        out: The directory pages are stored under.
        season_division_id: The site's id for the sport, season and division.
        through: The last day wanted of a running season; ``None`` is the whole season.

    Returns:
        Contest ids as strings. Short of some while a scoreboard is still missing.

    Example:
        Quick start::

            from sportsdataverse.scrape.ncaa.games import season_contest_ids
            len(season_contest_ids("softball", 18503))
    """
    boards = scoreboard_paths(out, season_division_id, through)
    if through is not None:  # the season's own page shows a day of its own choice, which may be a later one
        boards = boards[1:]
    pages = (stored_page(out, path) or "" for path in boards)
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


def _fetch_game(fetcher: Any, contest_id: str, known: dict[str, str] | None = None) -> tuple[str, dict[str, str]]:
    """Every tab of one contest: ``(outcome, pages)``, the outcome as in :func:`.capture._ask_page`.

    ``"page"`` comes with all of them, and ``"no_page"`` with an empty one for each tab the site said it does not
    have. After any other outcome the contest is incomplete and must not be stored. Pages in *known* are kept, and
    only the blank ones are asked for.
    """
    pages = dict(known or {})
    html = next(filter(None, pages.values()), "")
    for first in _FIRST_TABS:
        if html:
            break
        outcome, page = _ask(fetcher, contest_id, first)
        if outcome not in ("page", "no_page", "not_yet"):
            return outcome, pages
        pages[first] = html = page if outcome == "page" else ""
    if not html:
        return "no_page", pages
    for tab in game_tabs(html, contest_id):
        if pages.get(tab):
            continue
        outcome, page = _ask(fetcher, contest_id, tab)
        if outcome not in ("page", "not_yet"):  # a 404 for a tab the site links to is not believed
            return "not_served" if outcome == "no_page" else outcome, pages
        pages[tab] = page if outcome == "page" else ""
    return "page", pages


@dataclass(frozen=True)
class _SeasonBundles:
    """Keep the caller's sport directory and season together for reads, locks and writes."""

    out: Path
    season: str

    def file(self, contest_id: str) -> Path:
        # Validate before using the ID as either a URL segment or a filename.
        if not (contest_id.isascii() and contest_id.isdecimal()):
            raise ValueError(f"Invalid NCAA contest ID {contest_id!r}")
        return bundle_path(self.out.parent, self.out.name, self.season, contest_id)


def capture_games(
    contest_ids: Iterable[str],
    season: int,
    *,
    out: str | Path,
    fetcher_factory: Callable[[], Any],
    max_games: int | None = None,
) -> dict[str, int]:
    """Fetch and store every contest that has no bundle yet, each with all the tabs the site has for it.

    Bundles go to ``{out}/raw/{season}/{contest_id}.json.gz``. A page the site says it does
    not have is stored as ``""`` and never asked for again, so a contest with one waits until the site is shown to
    work and is then asked for it once more: in an outage the site may claim to have none. Contests are taken in
    random order and looked up on disk again just before their turn, so several processes can share one list.

    A contest the site never serves whole stays open, and once only such are left every run stores nothing: a caller
    that restarts it must stop when a run stores nothing new.

    Args:
        contest_ids: Contest ids, e.g. from :func:`season_contest_ids`.
        season: The season, stamped on each bundle and naming its folder.
        out: The sport's directory in the raw repo, e.g. ``ncaa-softball-raw/softball``. Not one that
            :func:`.capture.capture_contests` writes to: its bundles hold fewer tabs and would count as finished.
        fetcher_factory: ``() -> fetcher`` (with ``fetch_html(path, force=...)``), called once, only if something is
            left to fetch; closed on exit.
        max_games: Stop cleanly after storing this many contests; ``None`` is no limit.

    Returns:
        ``{"captured": n, "skipped": n, "unavailable": n, "failed": n}``; ``unavailable`` contests have no page.

    Raises:
        SystemExit: Two contests in a row failed (the session is the problem), or the site does not serve a page
            again that it has served before (the site is). Re-run after a cooldown to resume.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher
            from sportsdataverse.scrape.ncaa.games import capture_games
            capture_games(["6528024"], 2026, out="softball", fetcher_factory=NcaaFetcher.with_browser)

    See Also:
        :func:`~sportsdataverse.scrape.ncaa.bundle.read_bundle`: Reads a stored contest back.
    """
    bundles = _SeasonBundles(Path(out).resolve(), str(season))
    ids = list(dict.fromkeys(contest_ids))
    todo = [contest_id for contest_id in ids if not bundles.file(contest_id).exists()]
    counts = {"captured": 0, "skipped": len(ids) - len(todo), "unavailable": 0, "failed": 0}
    if not todo:
        return counts
    random.shuffle(todo)
    denied = unserved = 0  # both in a row
    waiting: dict[str, dict[str, str]] = {}  # contests with a blank
    with _opened(fetcher_factory) as fetcher:
        for contest_id in todo:
            if max_games is not None and counts["captured"] + counts["unavailable"] + len(waiting) >= max_games:
                break
            if bundles.file(contest_id).exists():
                counts["skipped"] += 1
                continue
            outcome, pages = _fetch_game(fetcher, contest_id)
            _sort_in(bundles, contest_id, outcome, pages, waiting, counts)
            denied = denied + 1 if outcome == "failed" else 0
            unserved = 0 if outcome == "page" else unserved + (outcome == "not_served")
            if denied >= _FAILURES_IN_A_ROW:
                raise SystemExit(f"BAN-SUSPECT: game capture halted at contest_id={contest_id} after {counts}")
            if len(waiting) >= _OUTAGE or unserved >= _OUTAGE:
                _settle(fetcher, bundles, waiting, counts)
                unserved = 0
        if waiting:
            _settle(fetcher, bundles, waiting, counts)
    return counts


def _sort_in(
    bundles: _SeasonBundles, contest_id: str, outcome: str, pages: dict, waiting: dict, counts: dict[str, int]
) -> None:
    """Store a contest whose pages are all there, let one with a blank wait, count one that failed."""
    if outcome not in ("page", "no_page"):
        counts["failed"] += 1
    elif all(pages.values()):
        _store_game(bundles, contest_id, pages, counts)
    else:
        waiting[contest_id] = pages


def _settle(fetcher: Any, bundles: _SeasonBundles, waiting: dict, counts: dict[str, int]) -> None:
    """Ask again for the blanks of the *waiting* contests, store what comes, and empty *waiting*.

    In an outage the site may claim to have nothing. So it must first serve each tab in question for a contest that
    is stored with it, of any season; only a blank that is still one after that is believed. A tab no stored contest
    has is believed on the second answer, except where the contest has no page at all: start a new directory with a
    few whole contests.

    Raises:
        SystemExit: The site does not serve such a tab now, and nothing of *waiting* is stored; or it refused two of
            the contests in a row.
    """
    blank = {tab for pages in waiting.values() for tab, page in pages.items() if not page}
    folder = bundles.out / RAW_TREE / bundles.season
    served = {tab: _serves(fetcher, folder, tab) for tab in sorted(blank or _FIRST_TABS)}
    some_pages = bool(waiting) and all(any(pages.values()) for pages in waiting.values())
    if False in served.values() or not (some_pages or any(served.get(tab) for tab in _FIRST_TABS)):
        raise SystemExit(f"OUTAGE: game capture halted after {counts}, tabs served: {served}")
    denied = 0
    for contest_id, pages in waiting.items():
        outcome, again = _fetch_game(fetcher, contest_id, pages)
        denied = denied + 1 if outcome == "failed" else 0
        blank_twice = all(page or tab in pages for tab, page in again.items())
        if outcome in ("page", "no_page") and blank_twice:
            _store_game(bundles, contest_id, again, counts)
        else:
            counts["failed"] += 1
        if denied >= _FAILURES_IN_A_ROW:
            raise SystemExit(f"BAN-SUSPECT: game capture halted at contest_id={contest_id} after {counts}")
    waiting.clear()


def _serves(fetcher: Any, folder: Path, tab: str) -> bool | None:
    """Whether the site serves *tab* now, asked for a contest stored with it; ``None`` if none is.

    ponytail: looks at every contest of this season, about 80 s if none has the tab, but at 50 of each other season.
    """
    for season in sorted(folder.parent.iterdir(), key=lambda other: other != folder) if folder.parent.exists() else ():
        files = list(season.glob("*.json.gz"))
        for file in random.sample(files, len(files) if season == folder else min(50, len(files))):
            if (_stored_pages(file) or {}).get(tab):
                return _ask(fetcher, file.name.partition(".")[0], tab)[0] == "page"
    return None


def _stored_pages(file: Path) -> dict[str, str] | None:
    """The pages of a bundle; ``None`` if there is none or it is damaged."""
    try:
        bundle = read_bundle(file)
        pages = bundle.get("pages") if isinstance(bundle, dict) else None
        if not isinstance(pages, dict) or not all(isinstance(html, str) for html in pages.values()):
            raise ValueError("expected a mapping of tab names to HTML text")
        return pages
    except FileNotFoundError:
        return None
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        logger.warning("%s is damaged, delete it to fetch the contest again: %s", file, exc)
        return None


def _store_game(bundles: _SeasonBundles, contest_id: str, pages: dict[str, str], counts: dict[str, int]) -> None:
    """Write and count the bundle, unless another process stored one with as many pages meanwhile."""
    file = bundles.file(contest_id)
    file.parent.mkdir(parents=True, exist_ok=True)
    with page_lock(file):  # one per season: a write takes milliseconds
        theirs = _stored_pages(file)
        if theirs is not None and sum(map(bool, theirs.values())) >= sum(map(bool, pages.values())):
            counts["skipped"] += 1
            return
        now, urls = datetime.now(timezone.utc).isoformat(), _page_urls(contest_id, tuple(pages))
        write_bundle(bundles.out.parent, bundles.out.name, bundles.season, contest_id, pages, urls, now)
    counts["captured" if any(pages.values()) else "unavailable"] += 1
    if blank := [tab for tab, page in pages.items() if not page]:
        logger.info("contest %s stored without %s", contest_id, ", ".join(blank))


def _main(argv: list[str] | None = None) -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Capture every game page of one stats.ncaa.org season.")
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
    parser.add_argument(
        "--in-season",
        action="store_true",
        help=f"Allow the running season: its games up to {_OFFICIALS_REFRESH_DAYS} days ago, stored under "
        "<out>/in_season/<academic year>/<name of out>. No effect on a finished season.",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    i, n = _parse_shard(args.shard)
    through = None
    today = date.today()  # one reading: a run that crosses midnight must not call its own fresh page old
    if ncaa_academic_year(args.sport, args.season) >= ncaa_academic_year(args.sport):
        if not args.in_season:
            parser.error(f"--season: {args.season} is not finished")
        through = today - timedelta(days=_OFFICIALS_REFRESH_DAYS)
        args.out = str(in_season_dir(args.out, ncaa_academic_year(args.sport, args.season)))  # as .pages has it
    season_id = ncaa_season_division_id(args.sport, args.season, args.division, allow_fetch=False)

    def factory() -> Any:
        return _vendor_fetcher(args.vendor, args.vendor_root, shard_i=i, shard_n=n)

    if through is not None:
        _renew_first_scoreboard(args.out, season_id, factory, today)
    for _ in range(2):  # the season's own page, then the days it names
        _capture_scoreboards(scoreboard_paths(args.out, season_id, through), args.out, factory)
    ids = season_contest_ids(args.out, season_id, through)
    try:
        counts = capture_games(ids, args.season, out=args.out, fetcher_factory=factory, max_games=args.max_games)
        print(" ".join(f"{k}={v}" for k, v in counts.items()), flush=True)
    finally:  # also when the run halts: what is left is on disk
        boards = scoreboard_paths(args.out, season_id, through)
        boards_left = sum(stored_page(args.out, path) is None for path in boards)
        if len(boards) == 1 and through is None:  # no range on it; a running season may just not have begun
            boards_left = 1
        if through and _from_earlier_day(page_file(args.out, boards[0]), today):  # it could not be renewed
            known = scoreboard_paths(args.out, season_id)  # only when it lists days that end before the day wanted
            if len(known) > 1 and known == scoreboard_paths(args.out, season_id, through - timedelta(days=1)):
                boards_left += 1
        ids = season_contest_ids(args.out, season_id, through)  # after the count: another process may have stored a day
        bundles = _SeasonBundles(Path(args.out).resolve(), str(args.season))
        left = boards_left + sum(not bundles.file(contest_id).exists() for contest_id in ids)
        until = f"through={through} " if through else ""
        print(f"season={args.season} games={len(ids)} boards_left={boards_left} {until}remaining={left}", flush=True)


def _from_earlier_day(file: Path, on: date) -> bool:
    try:
        return date.fromtimestamp(file.stat().st_mtime) < on
    except FileNotFoundError:
        return False


def _renew_first_scoreboard(out: str, season_division_id: int, fetcher_factory: Callable[[], Any], on: date) -> None:
    """Fetch the season's own page again if it is from an earlier day: its last day moves when the postseason is added.

    The stored one stays in place until a new one is here, as no day and no game is known without it.
    """
    page = scoreboard_paths(out, season_division_id)[0]
    file = page_file(out, page)
    if not _from_earlier_day(file, on):
        return
    with TemporaryDirectory() as new:
        _capture_scoreboards([page], new, fetcher_factory)
        html = stored_page(new, page)
    if html and _SEASON_RE.search(html):
        _store(file, html)


def _capture_scoreboards(paths: list[str], out: str, fetcher_factory: Callable[[], Any]) -> None:
    """Two days that never load halt a page capture; that must not keep the other days' games back."""
    try:
        capture_pages(paths, out=out, fetcher_factory=fetcher_factory)
    except SystemExit as halt:
        logger.warning("%s", halt)


if __name__ == "__main__":
    _main()
