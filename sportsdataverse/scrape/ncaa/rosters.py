"""Season team-roster capture: crosswalk team ids -> roster pages -> JSON.

Fetches ``teams/{team_id}/roster`` for every team in the season's crosswalk
through the same canary-vendor transport as capture/discovery, parses it with
sdv-py's ``parse_ncaa_bb_team_roster`` (which extracts the stats.ncaa.org
``player_id`` from each row's ``/players/{id}`` link), and writes, per team:

- ``{root}/{league}/rosters/html/{season}/{team_id}.html`` -- the raw page,
  persisted from the fetch this stage was already making (zero extra HTTP).
- ``{root}/{league}/rosters/json/{season}/{team_id}.json`` -- the tidy frame,
  carrying ``player_id`` AND ``clean_name`` (properly-cased display name) AND
  ``player`` (the ALL-CAPS ``FIRST.LAST`` play-by-play join key), plus
  ``team_id`` + ``team``.
- ``{root}/{league}/team_rosters/{season}/{team_id}.json`` -- the original
  payload shape, still written for existing consumers.

The compiled ``rosters/parquet/{season}.parquet`` is NOT written here (a
``--shard`` worker sees only its slice, and one shared output file would race)
-- ``scripts/run_datasets.sh`` compiles it in one non-sharded pass.

Disk-is-checkpoint: an existing team file is skipped, so Ctrl-C + re-run
resumes. Tolerant sweep (same rationale as discovery): per-team retries, skip
after retries, abort only on a consecutive-failure run (real-ban signature).

A roster page keeps changing after it is captured: games played, the players
listed, and the coach card's record. ``refresh_before`` (CLI
``--refresh-before``) fetches again every team whose saved copy is older than a
date, which is how a finished season's pages are brought up to date.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import time
from contextlib import suppress
from functools import partial
from pathlib import Path
from typing import Any
from collections.abc import Callable

import polars as pl

# The roster parser is league-agnostic (sdv-py's mbb schedule module reuses this
# exact function); only the (team, season) -> id crosswalk is league-specific,
# and ncaa_datasets owns that two-entry mapping plus the tree writers.
from ._storage import atomic_output
from .datasets import TEAM_ID_CROSSWALKS as _TEAM_ID_CROSSWALKS
from .datasets import persist_roster, read_html
from sportsdataverse.errors import AssetFetchError, NoDataError, NotAvailableYetError
from sportsdataverse.mbb.mbb_coach_seasons import parse_ncaa_team_coach
from sportsdataverse.mbb.mbb_ncaa_schedule import parse_ncaa_bb_team_roster

logger = logging.getLogger(__name__)

_TEAM_TRIES = 3
_MAX_CONSECUTIVE_TEAM_FAILURES = 5

__all__ = ["capture_rosters"]


def _default_fetch_fn(
    root: str | Path, shard_i: int = 0, shard_n: int = 1, *, force: bool = False
) -> Callable[[str], str]:
    """The canary-vendor (``NCAA_VENDOR``) or default fetcher; ``force`` skips its page cache."""
    vendor = os.environ.get("NCAA_VENDOR")
    if vendor:
        from .capture import _vendor_fetcher

        repo_root = Path(root)
        fetcher = _vendor_fetcher(vendor, repo_root, shard_i=shard_i, shard_n=shard_n)
        return partial(fetcher.fetch_html, force=True) if force else fetcher.fetch_html
    from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

    fetch_html = NcaaFetcher.with_browser().fetch_html
    return partial(fetch_html, force=True) if force else fetch_html


def _fetch_roster(fn: Callable[[str], str], team_id: int) -> tuple[str | None, bool]:
    """``(page, missing)``: the roster page, or None after ``_TEAM_TRIES`` failed fetches.

    ``missing`` is True for an unposted page or a 404, which is not retried and -- as in the capture stage --
    is not a step toward the ban-suspect abort: the host answered.
    """
    path = f"teams/{team_id}/roster"
    try:
        for _ in range(_TEAM_TRIES):
            with suppress(AssetFetchError):
                html = fn(path)
                if html.strip():
                    return html, False
    except NotAvailableYetError:
        logger.info("team_id=%s roster not posted yet -- skipped", team_id)
        return None, True
    except NoDataError:
        logger.warning("team_id=%s has no roster page (HTTP 404) -- skipped", team_id)
        return None, True
    return None, False


def _captured_on(payload: dict[str, Any]) -> dt.date | None:
    """The day a saved ``team_rosters`` payload was captured; None when it does not say."""
    try:
        return dt.date.fromisoformat(str(payload["captured_at"])[:10])
    except (KeyError, ValueError):
        return None


def _lost_by_refresh(payload: dict[str, Any], old_html: str | None, new_html: str, team_id: int) -> str | None:
    """What the saved capture has and the newly fetched page lacks; None when nothing is lost."""
    if payload.get("players") and parse_ncaa_bb_team_roster(new_html, team_id).height == 0:
        return "roster table"
    if old_html is not None and parse_ncaa_team_coach(old_html) and not parse_ncaa_team_coach(new_html):
        return "coach card"
    return None


def _season_teams(season: int, league: str) -> list[tuple[int, str | None]]:
    """``(team id, team name)`` for every crosswalk team of *season*."""
    season_str = f"{season - 1}-{str(season)[-2:]}"
    crosswalk = _TEAM_ID_CROSSWALKS[league]()
    rows = crosswalk.filter(pl.col("season") == season_str)
    if rows.height == 0:
        raise ValueError(f"no crosswalk teams for season={season} ({season_str})")
    return list(zip(rows.get_column("id").to_list(), rows.get_column("team").to_list(), strict=True))


def _write_team_payload(
    dest: Path, html: str, team_id: int, team_name: str | None, *, season: int, league: str
) -> None:
    """Write the ``team_rosters`` payload parsed from *html*, stamped with the capture time."""
    df = parse_ncaa_bb_team_roster(html, int(team_id))
    payload = {
        "team_id": int(team_id),
        "team": team_name,
        "season": season,
        "league": league,
        "captured_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
        "players": df.to_dicts(),
    }
    with atomic_output(dest) as tmp:
        tmp.write_text(json.dumps(payload), encoding="utf-8")
    logger.info(
        "team_id=%s (%s): %d players%s",
        team_id,
        team_name or "?",
        df.height,
        "" if df.height else " (EMPTY roster table)",
    )


def _roster_matches(payload: object, league: str, season: int, team_id: int) -> bool:
    """Older payloads may omit identity fields or use text IDs. Reject explicit conflicts."""
    if not isinstance(payload, dict) or not isinstance(payload.get("players"), list):
        return False
    expected = {"league": league, "season": season, "team_id": team_id}
    return all(str(payload.get(k, v)) == str(v) for k, v in expected.items())


def _saved_roster(
    dest: Path, refresh_before: dt.date | None, league: str, season: int, team_id: int
) -> tuple[dict[str, Any], bool]:
    """A partial write from an older sweep cannot stand in for a completed roster."""
    if not dest.exists():
        return {}, False
    try:
        payload = json.loads(dest.read_text(encoding="utf-8"))
    except ValueError:
        logger.warning("Unreadable roster for team_id=%s, retrying", dest.stem)
        return {}, False
    if not _roster_matches(payload, league, season, team_id):
        logger.warning("Invalid roster for team_id=%s, retrying", dest.stem)
        return {}, False
    if refresh_before is None:
        return payload, True
    captured_on = _captured_on(payload)
    return payload, captured_on is not None and captured_on >= refresh_before


def capture_rosters(
    season: int,
    *,
    league: str,
    root: Path | None = None,
    limit_teams: int | None = None,
    fetch_fn: Callable[[str], str] | None = None,
    team_ids: list[int] | None = None,
    shard: tuple[int, int] = (0, 1),
    refresh_before: dt.date | None = None,
) -> tuple[int, int, int]:
    """Capture every team roster for *season*. Returns (written, skipped_existing, failed).

    With *refresh_before*, a team whose saved copy was captured before that day is fetched
    again (past the fetcher's page cache) and its files are replaced; one captured on or
    after it is skipped, so a stopped refresh resumes under the same date. A new page
    without the roster table or the coach card the saved page has replaces nothing: the
    saved files stay and the team counts as failed.
    """
    if root is None:
        raise ValueError(
            "root is required: the engine cannot infer a -raw repo's location. "
            "Pass root=... (the repo shim's `Path(__file__).resolve().parents[1]`)."
        )
    root = Path(root)
    out_dir = root / league / "team_rosters" / str(season)

    pairs = _season_teams(season, league) if team_ids is None else [(t, None) for t in team_ids]
    i, n = shard
    pairs = pairs[:limit_teams][i::n]  # disjoint slice per worker

    refresh = refresh_before is not None
    fn = fetch_fn if fetch_fn is not None else _default_fetch_fn(root, shard_i=i, shard_n=n, force=refresh)
    out_dir.mkdir(parents=True, exist_ok=True)

    written = skipped_existing = 0
    consecutive = 0
    failed: list[int] = []
    for team_id, team_name in pairs:
        dest = out_dir / f"{team_id}.json"
        payload, current = _saved_roster(dest, refresh_before, league, season, team_id)
        if current:
            # Captured already. Seasons captured BEFORE the rosters tree existed
            # have no html to re-parse; ncaa_datasets.rebuild_missing seeds their
            # json + parquet from this payload instead -- still no re-fetch.
            skipped_existing += 1
            continue
        # A committed roster page is re-parsed offline rather than re-fetched:
        # that is how an interrupted run resumes without spending a request, and
        # how a parser fix reaches every captured season for free.
        # A refresh is the exception: the committed page is the one being replaced.
        saved = read_html(root, league, "rosters", season, team_id)
        html, missing = (None if refresh else saved), False
        if html is None:
            html, missing = _fetch_roster(fn, team_id)
        if missing:
            failed.append(team_id)
            continue
        if html is None:
            consecutive += 1
            failed.append(team_id)
            logger.warning(
                "team_id=%s roster fetch failed after %d tries (%d consecutive)",
                team_id,
                _TEAM_TRIES,
                consecutive,
            )
            if consecutive >= _MAX_CONSECUTIVE_TEAM_FAILURES:
                raise RuntimeError(
                    f"roster capture aborted: {consecutive} consecutive team failures "
                    f"(ban-suspect); {written} rosters written before abort"
                )
            continue
        consecutive = 0
        lost = _lost_by_refresh(payload, saved, html, int(team_id)) if refresh else None
        if lost is not None:
            failed.append(team_id)
            logger.warning("team_id=%s: the new page has no %s -- kept the saved one", team_id, lost)
            continue
        # rosters/{html,json,parquet}/ -- the tidy tree, ids + readable names.
        persist_roster(html, team_id, season, league=league, root=root, overwrite=refresh)
        _write_team_payload(dest, html, team_id, team_name, season=season, league=league)
        written += 1
    if failed:
        logger.warning("finished with %d/%d teams failed: %s", len(failed), len(pairs), failed[:10])
    return written, skipped_existing, len(failed)


def _main(default_league: str, default_root: str) -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Capture a season's team rosters.")
    parser.add_argument("--season", type=int, required=True, help="Ending year, e.g. 2025.")
    parser.add_argument("--league", default=default_league, help="League slug: 'mbb' or 'wbb'.")
    parser.add_argument(
        "--root",
        default=default_root,
        help="Root of the raw data tree (default: repo root). Point a live smoke at a scratch dir to keep it out of the committed tree.",
    )
    parser.add_argument("--limit-teams", type=int, default=None)
    parser.add_argument("--shard", default="0/1", help="This process's shard as 'i/N'.")
    parser.add_argument(
        "--refresh-before",
        type=dt.date.fromisoformat,
        default=None,
        metavar="YYYY-MM-DD",
        help="Fetch again every team whose saved roster was captured before this day (default: keep saved rosters).",
    )
    args = parser.parse_args()
    i, n = (int(x) for x in args.shard.split("/"))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    w, s, f = capture_rosters(
        args.season,
        league=args.league,
        root=Path(args.root),
        limit_teams=args.limit_teams,
        shard=(i, n),
        refresh_before=args.refresh_before,
    )
    print(f"rosters season={args.season} shard={args.shard}: written={w} skipped_existing={s} failed={f}")
