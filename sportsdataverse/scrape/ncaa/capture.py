"""Per-contest game-page capture loop (3-page bundle write).

For each contest_id not already captured (:func:`ncaa_bundle.is_captured`),
fetches the play-by-play / box-score / individual-stats pages through one
shared browser-transport :class:`NcaaFetcher` session, validates each page
cleared the Akamai challenge (large enough + enough ``<tr>`` rows), and
writes the 3-page bundle via :func:`ncaa_bundle.write_bundle`.

Single-threaded by design: Playwright's sync API is not thread-safe, so one
browser session drives contests serially. Throughput scales by running
separate launcher PROCESSES over disjoint shards -- see :func:`shard`.
"""

from __future__ import annotations

import logging
import os
import random
import re
import zlib
from contextlib import contextmanager, suppress
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from collections.abc import Callable, Iterator

from sportsdataverse.errors import AssetFetchError, NoDataError, NotAvailableYetError

from .bundle import (
    _store_bundle,
    bundle_path,
    is_captured,
    read_bundle_with_tabs,
    stored_tab,
    tab_has_rows,
    tab_tree,
    write_bundle,
)

logger = logging.getLogger(__name__)

PAGE_KEYS = ("play_by_play", "box_score", "individual_stats")
#: Captured beside the three core pages but not required for a bundle (bundles written before
#: 2026-11 lack them): ``team_stats`` (team totals by period, plus the linescore) and
#: ``officials`` (the crew, which stats.ncaa.org posts days after the game, so
#: :func:`refresh_officials` re-fetches it).
OPTIONAL_PAGE_KEYS = ("team_stats", "officials")
_OFFICIALS_REFRESH_DAYS = 14
# The officials refresh skips a contest whose fetch fails, so one bad page (deleted MBB contest 6634732
# swept the 50-proxy pool every night, 2026-12-02..04) cannot fail the pass or block the contests after
# it. A second failure in a row is the session, not the page, and halts it with BAN-SUSPECT -- one
# failure more lenient than capture_contests, which stops on the first.
_FAILURES_IN_A_ROW = 2
_MIN_BYTES = 20000
# ponytail: 30, not the round-number 50 -- the committed real-capture
# fixtures show box_score is a small fixed-structure team-stats table
# (~41 <tr> on every one of the 8 games, independent of score), while
# pbp/individual_stats run into the hundreds. 30 stays well clear of a
# genuine shell (0 rows) with margin below the observed real floor.
_MIN_ROWS = 30
_TR_RE = re.compile(r"<tr[\s>]", re.IGNORECASE)

# A sustained "challenge not cleared" run means the browser session has been
# SOFT-banned: every further request yields nothing AND digs the ban deeper.
# The 2026-07-13 backfill proved it -- 1262 consecutive failures across a full
# hour (zero bundles written) before stats.ncaa.org escalated to a hard 403.
# Stop at the first sign instead; the caller cools down and resumes.
DEFAULT_MAX_CONSECUTIVE_FAILURES = 25

FetchPagesFn = Callable[[Any, str], dict[str, str]]

__all__ = [
    "DEFAULT_MAX_CONSECUTIVE_FAILURES",
    "OPTIONAL_PAGE_KEYS",
    "capture_contests",
    "capture_tabs",
    "refresh_officials",
    "shard",
]


def _is_clean(html: str) -> bool:
    """A page cleared the challenge iff it's large and table-populated."""
    return len(html) > _MIN_BYTES and len(_TR_RE.findall(html)) > _MIN_ROWS


# What the tab's own table looks like. The linescore in the page header is on every tab, so rows alone
# prove nothing; both markers were on all 5,107 bundled 2027 contests, blank crews included.
_TAB_TABLE_RE = {
    "team_stats": re.compile(r"""id=["']rankings_table["']"""),
    "officials": re.compile(r"<th[^>]*>\s*Official\s*</th>"),
}


def _is_tab_page(html: str, tab: str) -> bool:
    """An optional tab is a whole contest page: the site chrome (~20 KB), the tab's own table, the end tag.

    Looser than :func:`_is_clean` on rows: an officials page holds a dozen (13 on both fixtures).
    """
    return (
        len(html) > _MIN_BYTES // 2
        and _TAB_TABLE_RE[tab].search(html) is not None
        and html.rstrip().endswith("</html>")
    )


def _pages_clean(pages: dict[str, str]) -> bool:
    return all(_is_clean(pages.get(key, "")) for key in PAGE_KEYS) and all(
        _is_tab_page(pages[key], key) for key in OPTIONAL_PAGE_KEYS if key in pages
    )


def _fetch_optional(fetcher: Any, contest_id: str, key: str) -> str | None:
    """One optional tab, or ``None`` when the site has none.

    ``team_stats`` not posted yet raises :class:`NotAvailableYetError` through, so the contest waits
    like a core page: once bundled it is never fetched again. ``officials`` is written without the
    page instead, since its crew posts days later and :func:`refresh_officials` asks again.
    """
    try:
        html = fetcher.fetch_html(f"contests/{contest_id}/{key}", force=True)
        if not isinstance(html, str):
            raise AssetFetchError(f"contest {contest_id}: expected HTML text for {key}")
        return html
    except NoDataError as exc:
        if key == "team_stats" and isinstance(exc, NotAvailableYetError):
            raise
        logger.info("contest_id=%s has no %s page; bundle written without it", contest_id, key)
        return None


def _default_fetch_pages_fn() -> FetchPagesFn:
    def fetch(fetcher: Any, contest_id: str) -> dict[str, str]:
        pages = {
            "play_by_play": fetcher.fetch_game_pbp(contest_id, force=True),
            "box_score": fetcher.fetch_game_box(contest_id, force=True),
            "individual_stats": fetcher.fetch_game_individual_stats(contest_id, force=True),
        }
        tabs = {key: _fetch_optional(fetcher, contest_id, key) for key in OPTIONAL_PAGE_KEYS}
        return {**pages, **{key: html for key, html in tabs.items() if html is not None}}

    return fetch


def _page_urls(contest_id: str, keys: tuple[str, ...] = PAGE_KEYS) -> dict[str, str]:
    base = f"https://stats.ncaa.org/contests/{contest_id}"
    return {key: f"{base}/{key}" for key in keys}


def shard(contest_ids: list[str], i: int, n: int) -> list[str]:
    """Split a sorted contest_id list into disjoint shard *i* of *n*.

    Launcher parallelism model: start N separate processes, each running
    one :class:`NcaaFetcher` session over ``shard(ids, i, n)`` for its
    ``i``. Never share a browser across threads.
    """
    return [c for k, c in enumerate(sorted(contest_ids)) if k % n == i]


def _fetch_contest_pages(
    fetch_fn: FetchPagesFn, fetcher: Any, contest_id: str, counts: dict[str, int]
) -> dict[str, str] | None:
    """Keep missing contests separate from consecutive challenge failures."""
    from sportsdataverse.mbb.mbb_ncaa_fetch import _PageServerError

    try:
        return fetch_fn(fetcher, contest_id)
    except NotAvailableYetError as exc:
        # Scheduled but not played (or not posted): an answer, so the session is healthy.
        # Not written, so the next run asks again.
        logger.info("contest_id=%s not ready -- %s", contest_id, exc)
        counts["not_ready"] += 1
        return None
    except (NoDataError, _PageServerError) as exc:
        # A real 404, or a page the origin 500s on every proxy: the session got an answer,
        # so this is neither a ban nor a soft-ban step.
        logger.warning("contest_id=%s not served by stats.ncaa.org -- bundle not written: %s", contest_id, exc)
        counts["failed"] += 1
        return None
    except AssetFetchError as exc:
        logger.error(
            "BAN-SUSPECT: hard-stopping capture at contest_id=%s: %s",
            contest_id,
            exc,
        )
        raise SystemExit(f"BAN-SUSPECT: capture halted at contest_id={contest_id}: {exc}") from exc


def _check_failure_limit(consecutive_failures: int, max_consecutive_failures: int, contest_id: str) -> None:
    if max_consecutive_failures and consecutive_failures >= max_consecutive_failures:
        msg = (
            f"SOFT-BAN: capture halted after {consecutive_failures} consecutive "
            f"challenge failures (last contest_id={contest_id}); the browser session "
            f"is no longer clearing bm-verify. Cool down, then re-run to resume."
        )
        logger.error("%s", msg)
        raise SystemExit(msg)


def _pending_contests(
    contest_ids: list[str], root: str | Path, league: str, season: str, counts: dict[str, int]
) -> Iterator[str]:
    """Check as we go so duplicate IDs and earlier chunks share the same resume marker."""
    for contest_id in contest_ids:
        if is_captured(root, league, season, contest_id):
            counts["skipped"] += 1
        else:
            yield contest_id


def _publish_contest(root: str | Path, league: str, season: str, contest_id: str, pages: dict[str, str]) -> bool:
    """Keep optional pages and their URLs in sync. Never replace another worker's bundle."""
    keys = tuple(k for k in PAGE_KEYS + OPTIONAL_PAGE_KEYS if k in pages)
    return _store_bundle(
        bundle_path(root, league, season, contest_id),
        league,
        season,
        contest_id,
        pages={key: pages[key] for key in keys},
        urls=_page_urls(contest_id, keys),
        captured_at=datetime.now(timezone.utc).isoformat(),
        replace=False,
    )


def capture_contests(
    contest_ids: list[str],
    season: int,
    *,
    league: str,
    root: str | Path,
    fetch_pages_fn: FetchPagesFn | None = None,
    fetcher: Any = None,
    max_contests: int | None = None,
    max_consecutive_failures: int = DEFAULT_MAX_CONSECUTIVE_FAILURES,
) -> dict[str, int]:
    """Capture the 3-page bundle for each contest_id not already captured.

    Args:
        contest_ids: Contest ids to capture (kept as str throughout).
        season: Ending-year season int, stamped on the bundle as ``str(season)``.
        league: League slug (``"mbb"`` / ``"wbb"``).
        root: Root directory of the raw data tree (passed to
            :func:`ncaa_bundle.write_bundle` / :func:`ncaa_bundle.is_captured`).
        fetch_pages_fn: ``(fetcher, contest_id) -> {"play_by_play":html,
            "box_score":html, "individual_stats":html}``. Defaults to one
            shared :class:`NcaaFetcher.with_browser` session calling
            ``fetch_game_pbp/box/individual_stats(id, force=True)``. Inject
            a fake for offline tests -- the *fetcher* arg is unused by the
            default path's caller in that case and may be ``None``.
        fetcher: Pre-built fetcher session (e.g. from :func:`_vendor_fetcher`,
            the canary-vendor transports -- Decodo sticky residential +
            patchright). ``None`` (default) builds the sdv-py
            ``NcaaFetcher.with_browser()`` env-configured session. Ownership
            transfers: this function closes the fetcher it used on exit.
        max_contests: Stop CLEANLY after this many NEW bundles are written
            (chunked backfill -- the browser session degrades past roughly
            2000 bundles / ~2h, so capture a chunk, cool down, resume).
            ``None`` (default) = unlimited.
        max_consecutive_failures: Hard-stop after this many consecutive
            challenge-not-cleared contests (soft-ban guard, see
            :data:`DEFAULT_MAX_CONSECUTIVE_FAILURES`). The counter resets on
            every successful capture, so isolated bad games never trip it.
            ``0`` disables the guard.

    Returns:
        Counts of captured, skipped, failed and not_ready contests. A bundle
        published by another worker during the fetch counts as skipped.

    Raises:
        SystemExit: A fetch raised ``AssetFetchError`` (NcaaFetcher's
            ban-suspect / exhausted-pool / challenge / Terms failure; a 404's
            ``NoDataError`` counts the contest as failed and moves on), OR
            *max_consecutive_failures* consecutive challenges failed to clear
            (soft-ban) -- either way the whole run stops immediately rather
            than continuing to the next contest. Both are resumable: re-run
            after a cooldown and already-captured contests are skipped.
    """
    season_str = str(season)
    counts = {"captured": 0, "skipped": 0, "failed": 0, "not_ready": 0}
    consecutive_failures = 0

    fetch_fn = fetch_pages_fn if fetch_pages_fn is not None else _default_fetch_pages_fn()

    def open_fetcher() -> Any:
        if fetcher is not None or fetch_pages_fn is not None:
            return fetcher
        from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

        return NcaaFetcher.with_browser()

    with _opened(open_fetcher) as session:
        for contest_id in _pending_contests(contest_ids, root, league, season_str, counts):
            pages = _fetch_contest_pages(fetch_fn, session, contest_id, counts)
            if pages is None:
                continue

            if not _pages_clean(pages):
                logger.warning(
                    "challenge not cleared for contest_id=%s -- bundle not written",
                    contest_id,
                )
                counts["failed"] += 1
                consecutive_failures += 1
                _check_failure_limit(consecutive_failures, max_consecutive_failures, contest_id)
                continue

            consecutive_failures = 0  # even a competing writer's win follows a clean response
            if not _publish_contest(root, league, season_str, contest_id, pages):
                counts["skipped"] += 1
                continue
            counts["captured"] += 1
            if max_contests is not None and counts["captured"] >= max_contests:
                logger.info(
                    "chunk complete: %d new bundles captured (--max-contests) -- stopping cleanly; re-run to continue",
                    counts["captured"],
                )
                break

    return counts


def _officials_missing(pages: dict[str, Any]) -> bool:
    return not tab_has_rows("officials", pages.get("officials"))


@contextmanager
def _opened(fetcher_factory: Callable[[], Any]) -> Iterator[Any]:
    """The factory's fetcher, closed on the way out if it can be."""
    fetcher = fetcher_factory()
    try:
        yield fetcher
    finally:
        closer = getattr(fetcher, "__exit__", None)
        if callable(closer):
            closer(None, None, None)


def _ask_page(fetcher: Any, path: str, is_whole: Callable[[str], bool]) -> tuple[str, str]:
    """Fetch one page that may not exist: ``(outcome, text)``.

    ``"page"`` comes with the page. ``"no_page"`` (the site has none), ``"not_yet"`` and ``"not_served"`` (an
    HTTP 5xx on every proxy) are the site's answers, so the session is fine. ``"failed"`` may be the session.
    """
    from sportsdataverse.mbb.mbb_ncaa_fetch import _PageServerError

    try:
        html = fetcher.fetch_html(path, force=True)
    except NoDataError as exc:
        logger.info("no page at %s: %s", path, exc)
        return ("not_yet" if isinstance(exc, NotAvailableYetError) else "no_page"), str(exc)
    except _PageServerError as exc:
        logger.warning("%s not served by stats.ncaa.org -- skipped: %s", path, exc)
        return "not_served", str(exc)
    except (AssetFetchError, ValueError) as exc:  # ValueError: an HTTP 400/422 the fetcher will not retry
        logger.warning("%s fetch failed: %s", path, exc)
        return "failed", str(exc)
    _drop_cached(fetcher, path)  # also when it is rejected below, or a later cached read would return it
    if not is_whole(html):  # a cut-off crew page can name one official of three, for good
        logger.warning("%s: not a whole page (%d bytes)", path, len(html))
        return "failed", f"not a whole page ({len(html)} bytes)"
    return "page", html


def _ask_tab(fetcher: Any, cid: str, tab: str) -> tuple[str, str]:
    """:func:`_ask_page` for one optional tab of a contest."""
    return _ask_page(fetcher, f"contests/{cid}/{tab}", lambda html: _is_tab_page(html, tab))


def _blank_crew(path: Path) -> bool | None:
    """The bundle at *path* names no official, backfilled or not; ``None`` if it cannot be read."""
    try:
        return _officials_missing(read_bundle_with_tabs(path, ("officials",))["pages"])
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        logger.warning("%s is unreadable -- officials refresh skipped it: %s", path.name, exc)
        return None


def refresh_officials(
    season: int,
    *,
    league: str,
    root: str | Path,
    fetcher_factory: Callable[[], Any],
    days: int = _OFFICIALS_REFRESH_DAYS,
    now: datetime | None = None,
) -> dict[str, int]:
    """Re-fetch the officials tab of recent bundles that were captured before the crew was posted.

    stats.ncaa.org fills in a game's officials days after it is played; a bundle captured the
    night after holds three blank slots. This pass re-fetches that one tab for bundles written
    in the last *days* days whose stored officials page names nobody, and rewrites the bundle
    when the new page names someone. Older bundles are not opened (file mtime is checked first),
    and no fetcher is built when nothing qualifies, so a quiet night costs nothing.

    Args:
        season: Ending-year season of the bundles.
        league: ``"mbb"`` / ``"wbb"``.
        root: Root of the raw data tree.
        fetcher_factory: ``() -> fetcher`` (with ``fetch_html(path, force=...)``), called once,
            only if a bundle needs a refresh; closed on exit like :func:`capture_contests`.
        days: Only bundles written within this many days are considered.
        now: Clock for tests.

    Returns:
        ``{"checked": n, "refreshed": n, "still_blank": n, "failed": n}``. A contest whose fetch
        failed is skipped and counted in ``failed``.

    Raises:
        AssetFetchError: Two contests in a row failed to fetch, so the session, not one page, is
            the problem (BAN-SUSPECT, like :func:`capture_contests`, which stops on the first).
    """
    from .bundle import read_bundle

    season_dir = Path(root) / league / "raw" / str(season)
    cutoff = (now or datetime.now(timezone.utc)).timestamp() - days * 86400
    recent = [p for p in sorted(season_dir.glob("*.json.gz")) if p.stat().st_mtime >= cutoff]
    # the paths, not the bundles: one decoded bundle in memory at a time
    # a backfilled crew counts: after a fresh clone every bundle is "recent", and rewriting them is the cost
    # the raw_tabs/ files exist to avoid
    blank = {p: _blank_crew(p) for p in recent}
    counts = {"checked": len(recent), "refreshed": 0, "still_blank": 0, "failed": list(blank.values()).count(None)}
    candidates = [p for p, is_blank in blank.items() if is_blank]
    if not candidates:
        return counts
    random.shuffle(candidates)  # two bad pages side by side would halt every night's pass at the same place
    in_a_row = 0  # consecutive transport failures: one is that page's, two is the session's
    with _opened(fetcher_factory) as fetcher:
        for path in candidates:
            bundle = read_bundle(path)
            cid = str(bundle["contest_id"])
            outcome, text = _ask_tab(fetcher, cid, "officials")
            in_a_row = in_a_row + 1 if outcome == "failed" else 0
            if in_a_row >= _FAILURES_IN_A_ROW:
                logger.error("BAN-SUSPECT: officials refresh halted at contest_id=%s: %s", cid, text)
                raise AssetFetchError(text)
            if outcome in ("failed", "not_served"):
                counts["failed"] += 1
                continue
            pages = dict(bundle.get("pages") or {}, officials=text if outcome == "page" else "")
            if _officials_missing(pages):
                counts["still_blank"] += 1
                continue
            urls = dict(bundle.get("urls") or {}, officials=f"https://stats.ncaa.org/contests/{cid}/officials")
            write_bundle(root, league, str(season), cid, pages=pages, urls=urls, captured_at=bundle["captured_at"])
            counts["refreshed"] += 1
    return counts


def _drop_cached(fetcher: Any, path: str) -> None:
    """Delete the fetcher's own cache copy of *path* (and its contest folder): a good page has a durable copy."""
    from sportsdataverse.mbb.mbb_ncaa_fetch import cached_path

    config = getattr(fetcher, "config", None)
    if config is not None:
        cached = cached_path(path, cache_dir=config.cache_dir)
        cached.unlink(missing_ok=True)
        if path.startswith("contests/"):  # other folders are shared with processes that may be writing there
            with suppress(OSError):  # another tab of the contest is cached there
                cached.parent.rmdir()


def _in_progress(season: int) -> bool:
    from sportsdataverse.mbb.mbb_schedule import most_recent_mbb_season

    return season >= most_recent_mbb_season()


def _needs_tab(root: str | Path, league: str, season: str, contest_id: str, tab: str) -> bool:
    """Neither a backfilled file nor the bundle itself holds *tab* yet."""
    if stored_tab(bundle_path(root, league, season, contest_id, tree=tab_tree(tab)), tab) is not None:
        return False
    if not is_captured(root, league, season, contest_id):
        return True
    try:
        pages = read_bundle_with_tabs(bundle_path(root, league, season, contest_id), ())["pages"]
    except (OSError, EOFError, ValueError, zlib.error) as exc:  # its tab is still worth having, and so is the shard's
        logger.warning("contest_id=%s bundle unreadable (%s); fetching %s anyway", contest_id, exc, tab)
        return True
    return not tab_has_rows(tab, pages.get(tab))


def capture_tabs(
    contest_ids: list[str],
    season: int,
    tab: str,
    *,
    league: str,
    root: str | Path,
    fetcher_factory: Callable[[], Any],
    max_contests: int | None = None,
) -> dict[str, int]:
    """Backfill one optional tab for contests whose bundle was written without it.

    Each page is stored in its own file under ``{league}/raw_tabs/{tab}/{season}/`` (see
    :mod:`.bundle`), so an interrupted run resumes by skipping the files on disk; a bundle that
    already holds rows for the tab is skipped too. A tab the site says it does not have is stored as
    an empty page, so a resume does not ask again. In the season still being played, "not available" and
    a page with no rows (a crew not posted yet) are counted but not stored, so the next run asks again.
    Contests are fetched in random order, so two bad ones do not sit next to each other on every run and
    halt it at the same place.

    Contests parsed before the backfill keep their old records until the parse stage runs with ``--force``.

    Args:
        contest_ids: Contest ids to fetch (kept as str throughout).
        season: Ending-year season of the contests.
        tab: One of :data:`OPTIONAL_PAGE_KEYS`.
        league: ``"mbb"`` / ``"wbb"``.
        root: Root of the raw data tree.
        fetcher_factory: ``() -> fetcher`` (with ``fetch_html(path, force=...)``), called once, only
            if something is left to fetch; closed on exit like :func:`capture_contests`.
        max_contests: Stop cleanly after storing this many pages; ``None`` is no limit.

    Returns:
        ``{"captured": n, "skipped": n, "unavailable": n, "failed": n}``.

    Raises:
        ValueError: *tab* is not an optional tab.
        SystemExit: Two contests in a row failed to fetch, or came back as something other than that
            tab's page: the session is the problem, not one page. Re-run after a cooldown to resume.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher
            from sportsdataverse.scrape.ncaa.capture import capture_tabs
            capture_tabs(["385627"], 2015, "officials", league="wbb", root=".",
                         fetcher_factory=NcaaFetcher.with_browser)

    See Also:
        :func:`refresh_officials`: The nightly pass over recent bundles.
        :func:`~sportsdataverse.scrape.ncaa.bundle.read_bundle_with_tabs`: Reads the stored tabs back.
    """
    if tab not in OPTIONAL_PAGE_KEYS:
        raise ValueError(f"unknown tab {tab!r}; expected one of {OPTIONAL_PAGE_KEYS}")
    todo = [c for c in dict.fromkeys(contest_ids) if _needs_tab(root, league, str(season), c, tab)]
    counts = {"captured": 0, "skipped": len(contest_ids) - len(todo), "unavailable": 0, "failed": 0}
    if not todo:
        return counts
    random.shuffle(todo)
    in_a_row = 0
    with _opened(fetcher_factory) as fetcher:
        for cid in todo:
            if max_contests is not None and counts["captured"] + counts["unavailable"] >= max_contests:
                break
            outcome, text = _ask_tab(fetcher, cid, tab)
            in_a_row = in_a_row + 1 if outcome == "failed" else 0
            if in_a_row >= _FAILURES_IN_A_ROW:
                raise SystemExit(f"BAN-SUSPECT: {tab} backfill halted at contest_id={cid}: {text}")
            if outcome in ("failed", "not_served"):
                counts["failed"] += 1
                continue
            html = text if outcome == "page" else ""
            if _in_progress(season) and outcome != "no_page" and not tab_has_rows(tab, html):
                counts["unavailable"] += 1  # not posted yet: left for the next run
                continue
            now = datetime.now(timezone.utc).isoformat()
            write_bundle(root, league, str(season), cid, {tab: html}, _page_urls(cid, (tab,)), now, tree=tab_tree(tab))
            counts["captured" if html else "unavailable"] += 1
    return counts


def _vendor_fetcher(
    vendor_name: str,
    root: str | Path,
    *,
    shard_i: int = 0,
    shard_n: int = 1,
) -> Any:
    """Build an ``NcaaFetcher`` from a ``canary_vendors.toml`` entry.

    Reuses :func:`ncaa_canary.build_fetcher`, so any canary-proven transport
    (``proxy_patchright`` = Decodo US sticky residential + patchright is the
    2026-07-16 PASS) drives production capture with zero new transport code.

    A proxy URL that carries a session id (Decodo: ``-session-<id>`` in the username; Evomi: ``_session-<id>`` in
    the password) gets a new id, so a new exit IP, at every browser launch. One without it is tied to its port's
    IP, which a restart does not change.
    """
    from sportsdataverse.mbb.mbb_ncaa_fetch import _SESSION_ID_RE

    from .canary import _toml_loads, _vendor_ready, build_fetcher

    cfg_path = Path(root) / "canary_vendors.toml"
    if not cfg_path.exists():
        raise SystemExit(f"--vendor requires {cfg_path} (copy from canary_vendors.toml.example)")
    doc = _toml_loads(cfg_path.read_text(encoding="utf-8"))
    vendors = {v.get("name"): dict(v) for v in doc.get("vendor", [])}
    if vendor_name not in vendors:
        raise SystemExit(f"vendor {vendor_name!r} not in {cfg_path} (have: {sorted(vendors)})")
    vendor = vendors[vendor_name]
    reason = _vendor_ready(vendor)
    if reason is not None:
        raise SystemExit(f"vendor {vendor_name!r} not ready: {reason}")

    if vendor.get("proxies"):
        if shard_n > 1:
            # Parallel workers each start the rotation at a different offset so
            # they ride DISJOINT sticky ports (all starting at index 0 would
            # pile every worker onto one IP -- the burst pattern that bans).
            k = (shard_i * len(vendor["proxies"])) // shard_n
            vendor["proxies"] = vendor["proxies"][k:] + vendor["proxies"][:k]
        logger.info(
            "vendor %s: %d prox(y/ies), %s",
            vendor_name,
            len(vendor["proxies"]),
            "new exit IP per browser launch"
            if _SESSION_ID_RE.search(vendor["proxies"][0])
            else "exit IP fixed per port",
        )

    cache_dir = Path(root) / ".ncaa_fetch_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    return build_fetcher(vendor, cache_dir)


def _env_int(name: str, default: int | None) -> int | None:
    """Env override for an int knob; an unparseable value falls back to *default*."""
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning("ignoring invalid %s=%r (want an int)", name, raw)
        return default


def _parse_shard(spec: str) -> tuple[int, int]:
    """``"i/N"`` -> ``(i, N)``. Defaults to ``0/1`` (no sharding)."""
    i_str, _, n_str = spec.partition("/")
    i, n = int(i_str), int(n_str or "1")
    if n < 1 or not (0 <= i < n):
        raise ValueError(f"invalid --shard {spec!r}; expected 'i/N' with 0<=i<N")
    return i, n


def _contest_id_list(values: list[object]) -> list[str]:
    """Preserve order and duplicates without stringifying null or malformed schedule ids."""
    ids: list[str] = []
    for value in values:
        if not isinstance(value, str):
            raise ValueError(f"expected a text NCAA contest id, got {value!r}")
        ids.append(value)
    return ids


def _select_pending(master_path: str | Path, season: int) -> list[str]:
    """Contest ids not yet captured for *season* (dtype-matched Utf8 season key).

    Split out of :func:`_main` so the season filter is unit-testable. The
    master holds EVERY backfilled season's rows, so filtering on ``captured``
    alone returns other seasons' ids too -- and because
    :func:`ncaa_bundle.is_captured` looks under ``raw/{THIS run's season}/``,
    a foreign id always reads as un-captured and gets re-fetched into the
    wrong partition. Contest ids sort ascending by season, so the damage only
    starts once a worker exhausts its own season's slice mid-chunk -- which is
    why this stayed invisible through the 2025 and 2026 backfills.
    """
    import polars as pl

    master = pl.read_parquet(master_path)
    return _contest_id_list(
        master.filter((pl.col("captured") == False) & (pl.col("season") == str(season)))  # noqa: E712
        .get_column("contest_id")
        .to_list()
    )


def _main(default_league: str, default_root: str) -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Capture the 3-page bundle for a season's not-yet-captured contests.")
    parser.add_argument("--league", default=default_league, help="League slug: 'mbb' or 'wbb'.")
    parser.add_argument("--season", type=int, required=True, help="Ending year of the season, e.g. 2026.")
    parser.add_argument("--root", default=default_root, help="Root of the raw data tree (default: repo root).")
    parser.add_argument("--shard", default="0/1", help="This process's shard as 'i/N' (default: 0/1, no sharding).")
    parser.add_argument(
        "--vendor",
        default=os.environ.get("NCAA_VENDOR") or None,
        help=(
            "canary_vendors.toml vendor name to use as the capture transport "
            "(e.g. 'decodo_patchright'). Default: env NCAA_VENDOR, else the "
            "sdv-py env-configured NcaaFetcher (ProxyBonanza)."
        ),
    )
    parser.add_argument(
        "--max-contests",
        type=int,
        default=_env_int("NCAA_MAX_CONTESTS", None),
        help=(
            "Stop cleanly after N NEW bundles -- chunked backfill (env NCAA_MAX_CONTESTS). "
            "The browser session degrades past roughly 2000 bundles / ~2h, so capture a "
            "chunk, cool down, then re-run. Default: unlimited."
        ),
    )
    parser.add_argument(
        "--max-consecutive-failures",
        type=int,
        default=_env_int("NCAA_MAX_CONSECUTIVE_FAILURES", DEFAULT_MAX_CONSECUTIVE_FAILURES),
        help=(
            "Hard-stop after N consecutive challenge-not-cleared contests -- the soft-ban "
            "guard (env NCAA_MAX_CONSECUTIVE_FAILURES; 0 disables). "
            f"Default: {DEFAULT_MAX_CONSECUTIVE_FAILURES}."
        ),
    )
    parser.add_argument(
        "--refresh-officials-days",
        type=int,
        default=_env_int("NCAA_REFRESH_OFFICIALS_DAYS", _OFFICIALS_REFRESH_DAYS),
        help=(
            "After capturing, re-fetch the officials tab of bundles written in the last N days whose "
            "crew was not posted yet (env NCAA_REFRESH_OFFICIALS_DAYS; 0 disables; shard 0 only). "
            f"Default: {_OFFICIALS_REFRESH_DAYS}."
        ),
    )
    parser.add_argument(
        "--tab",
        choices=OPTIONAL_PAGE_KEYS,
        default=None,
        help=(
            "Backfill mode: fetch only this optional tab, for every contest of --season already bundled, "
            "into {league}/raw_tabs/. New contests are not captured. Resumable and shardable; honors "
            "--max-contests, and halts on two failures in a row whatever --max-consecutive-failures says. "
            "Contests already parsed need the parse stage's --force to pick the tab up."
        ),
    )
    args = parser.parse_args()
    i, n = _parse_shard(args.shard)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.tab:
        _capture_tab_cli(args, i, n)
        return

    master_path = Path(args.root) / args.league / "schedule_master.parquet"
    pending = _select_pending(master_path, args.season)
    my_ids = shard(pending, i, n)
    # The master's `captured` flag is never refreshed, so `pending` also holds contests whose
    # bundle is already on disk. Report the real backlog; keep the shard split on the unfiltered
    # list, since workers start seconds apart and a list filtered at different moments would
    # shift every later contest onto another shard.
    on_disk = {c for c in pending if is_captured(args.root, args.league, str(args.season), c)}
    print(
        f"pending={len(pending) - len(on_disk)} (master uncaptured={len(pending)}) "
        f"shard={i}/{n} assigned={len(my_ids)} to_fetch={sum(c not in on_disk for c in my_ids)}"
    )
    if args.vendor:
        print(f"transport: canary vendor {args.vendor!r}")

    counts = capture_contests(
        my_ids,
        args.season,
        league=args.league,
        root=args.root,
        fetcher=_vendor_fetcher(args.vendor, args.root, shard_i=i, shard_n=n) if args.vendor else None,
        max_contests=args.max_contests,
        max_consecutive_failures=args.max_consecutive_failures,
    )
    print(
        f"captured={counts['captured']} skipped={counts['skipped']} failed={counts['failed']} "
        f"not_ready={counts['not_ready']}"
    )
    if args.refresh_officials_days > 0 and i == 0:  # one shard does it: the pass is cheap and must not race
        _refresh_officials_cli(args)


def _capture_tab_cli(args: Any, i: int, n: int) -> None:
    """The capture CLI's ``--tab`` backfill: one tab, one season, one shard of the bundled contests."""

    def _factory() -> Any:
        if args.vendor:
            return _vendor_fetcher(args.vendor, args.root, shard_i=i, shard_n=n)
        from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

        return NcaaFetcher.with_browser()

    season_dir = Path(args.root) / args.league / "raw" / str(args.season)
    bundled = [p.name[: -len(".json.gz")] for p in season_dir.glob("*.json.gz")]
    if not bundled:
        raise SystemExit(f"no bundles under {season_dir} -- nothing to backfill (check --root and --season)")
    mine = shard(bundled, i, n)
    print(f"tab={args.tab} season={args.season} bundled={len(bundled)} shard={i}/{n} assigned={len(mine)}")
    counts = capture_tabs(
        mine,
        args.season,
        args.tab,
        league=args.league,
        root=args.root,
        fetcher_factory=_factory,
        max_contests=args.max_contests,
    )
    remaining = sum(_needs_tab(args.root, args.league, str(args.season), c, args.tab) for c in mine)
    print(" ".join(f"{k}={v}" for k, v in {**counts, "remaining": remaining}.items()))


def _refresh_officials_cli(args: Any) -> None:
    """The capture CLI's officials pass, on the same transport the capture used."""

    def _factory() -> Any:
        if args.vendor:
            return _vendor_fetcher(args.vendor, args.root)
        from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

        return NcaaFetcher.with_browser()

    refreshed = refresh_officials(
        args.season, league=args.league, root=args.root, fetcher_factory=_factory, days=args.refresh_officials_days
    )
    print(
        f"officials: checked={refreshed['checked']} refreshed={refreshed['refreshed']} "
        f"still_blank={refreshed['still_blank']} failed={refreshed['failed']}"
    )
