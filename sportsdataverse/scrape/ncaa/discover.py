"""Season -> contest_id discovery (team-ids -> schedules -> dedup).

Reuses the bigballR port already vendored in sdv-py: the ``(team, season) ->
id`` crosswalk (:func:`ncaa_mbb_team_ids` / :func:`ncaa_mbb_team_ids`), the
team-schedule-page parser (:func:`parse_ncaa_bb_team_schedule`), and the
browser-transport fetcher (:class:`NcaaFetcher`) for the live path. Each game
appears on two teams' schedules, so the core job here is: fetch every team
page for a season, extract ``contests/{id}/`` links, and dedup across teams.

Discovery runs single-threaded (one browser, one team page at a time) --
Playwright's sync API is not thread-safe. Parallelism for the heavier
capture stage is achieved by running separate launcher PROCESSES over
disjoint shards, never internal threads sharing one browser.
"""

from __future__ import annotations

import json
import logging
import os
from contextlib import suppress
from datetime import date
from pathlib import Path
from typing import Any
from collections.abc import Callable, Iterable

import polars as pl

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.mbb.mbb_ncaa_schedule import parse_ncaa_bb_team_schedule

from ._storage import atomic_output
from .capture import _contest_id_list, _env_int  # a leaf too (bundle only)

# The schedules dataset tree is a pure side effect of the sweep below: this
# module already fetches every team's page, so persisting it costs zero extra
# HTTP. ncaa_datasets is a leaf (it never imports this module) -- no cycle.
from .datasets import TEAM_ID_CROSSWALKS as _TEAM_ID_CROSSWALKS
from .datasets import persist_schedule, read_html

logger = logging.getLogger(__name__)

FetchFn = Callable[[int], str]

_MASTER_COLUMNS: list[str] = ["contest_id", "season", "captured"]

#: Fetch attempts per team page before skipping it (bm-verify flake tolerance).
_TEAM_TRIES = 3
#: Consecutive fully-failed teams that reads as a ban -> abort the sweep.
_MAX_CONSECUTIVE_TEAM_FAILURES = 5

__all__ = ["discover_dates", "discover_season"]


def _season_str(season: int) -> str:
    """Ending-year int -> crosswalk ``"YYYY-YY"`` (2026 -> "2025-26")."""
    return f"{season - 1}-{str(season)[-2:]}"


def _default_fetch_fn(root: str | Path | None, shard_i: int = 0, shard_n: int = 1) -> FetchFn:
    """Live fetch: one shared browser-transport session, ``teams/{id}``.

    ``NCAA_VENDOR`` (e.g. ``decodo_patchright``) routes discovery through a
    ``canary_vendors.toml`` transport — the same seam capture uses. Team pages
    sit behind the same Akamai bm-verify as game pages, and the ProxyBonanza
    datacenter pool stopped clearing it (2026-08-01: a 2025 discovery burned
    35 minutes in re-solve loops with zero yield), while Decodo US-residential
    cleared the same canary 10/10.
    """
    vendor = os.environ.get("NCAA_VENDOR")
    if vendor:
        from .capture import _vendor_fetcher

        if root is None:
            raise ValueError(
                "root is required when NCAA_VENDOR is set: the vendor transport writes "
                "session state under the -raw repo, and the engine cannot infer that "
                "repo's location. Pass root=... (the shim's REPO_ROOT)."
            )
        repo_root = Path(root)
        fetcher = _vendor_fetcher(vendor, repo_root, shard_i=shard_i, shard_n=shard_n)
        return lambda team_id: fetcher.fetch_html(f"teams/{team_id}")
    from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

    fetcher = NcaaFetcher.with_browser()
    return lambda team_id: fetcher.fetch_html(f"teams/{team_id}")


def _contest_ids_from_html(html: str, team_id: int, league: str, season: int, root: str | Path | None) -> list[str]:
    """Contest ids for one team page, persisting the schedules tree en route.

    With a *root* the page is written to ``{lg}/schedules/{html,json,parquet}/``
    and the ids come off the enriched frame -- ONE parse either way, so the
    dataset tree costs no extra parse and no extra fetch.
    """
    if root is None:
        ids = parse_ncaa_bb_team_schedule(html, int(team_id), league=league).get_column("game_id")
    else:
        ids = persist_schedule(html, team_id, season, league=league, root=root).get_column("contest_id")
    return _contest_id_list(ids.drop_nulls().to_list())


def _team_contest_ids(team_id: int, fetch_fn: FetchFn, league: str, season: int, root: str | Path | None) -> list[str]:
    try:
        html = fetch_fn(team_id)
        if not html.strip():
            raise AssetFetchError(f"empty team schedule page for team_id={team_id}")
    except AssetFetchError:
        # NcaaFetcher raises AssetFetchError on a ban-suspect / exhausted-proxy
        # response ("BAN-SUSPECT:<marker>" is folded into the message). The
        # sweep in discover_season decides retry/skip/abort -- one flaky
        # bm-verify solve must not read as a ban.
        logger.warning("schedule fetch failed for team_id=%s", team_id)
        raise
    return _contest_ids_from_html(html, team_id, league, season, root)


def _sweep_team(
    team_id: int, fetch_fn: FetchFn, league: str, season: int, root: str | Path | None
) -> tuple[list[str] | None, bool]:
    """``(contest_ids, missing)``: None after ``_TEAM_TRIES`` failed fetches.

    ``missing`` is True for a 404, which is not retried and -- as in the capture stage --
    is not a step toward the ban-suspect abort: the host answered.
    """
    try:
        for _ in range(_TEAM_TRIES):
            with suppress(AssetFetchError):
                return _team_contest_ids(team_id, fetch_fn, league, season, root), False
    except NoDataError:
        logger.warning("team_id=%s has no team page (HTTP 404) -- skipped", team_id)
        return None, True
    return None, False


def _team_slice(
    season: int, league: str, team_ids: list[int] | None, limit_teams: int | None, shard: tuple[int, int]
) -> list[int]:
    """Apply limits before sharding so workers never disagree on the season population."""
    if team_ids is not None:
        ids = list(team_ids)
    else:
        try:
            crosswalk_fn = _TEAM_ID_CROSSWALKS[league]
        except KeyError:
            raise ValueError(f"unrecognized league={league!r}; expected one of {sorted(_TEAM_ID_CROSSWALKS)}") from None
        season_str = _season_str(season)
        crosswalk = crosswalk_fn()
        ids = crosswalk.filter(pl.col("season") == season_str).get_column("id").to_list()
        if not ids:
            raise ValueError(
                f"No teams found in {league!r} crosswalk for season={season!r} "
                f"(tried season_str={season_str!r}); "
                "the NCAA team-ids season format may have drifted."
            )
    if limit_teams is not None:
        ids = ids[:limit_teams]
    shard_i, shard_n = shard
    if shard_n > 1:
        # Disjoint team slice per worker. Each shard writes its own per-team
        # checkpoints; a final shard-less pass reads ALL of them (every team
        # then hits the checkpoint branch, so it fetches nothing) and writes
        # schedule_master -- which is why shard runs pass write_master=False.
        ids = ids[shard_i::shard_n]

    return ids


def _checkpoint_ids(path: Path, league: str, season: int, team_id: int) -> list[str] | None:
    """Accept historical ID lists. New checkpoints also bind the IDs to their source."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, FileNotFoundError):
        return None
    if isinstance(data, dict):
        if type(data.get("season")) is not int or type(data.get("team_id")) is not int:
            return None
        if (data.get("league"), data.get("season"), data.get("team_id")) != (league, season, team_id):
            return None
        data = data.get("contest_ids")
    if not isinstance(data, list):
        return None
    if not all(isinstance(v, str) and v.isascii() and v.isdecimal() for v in data):
        return None
    return data


def _discovery_checkpoints(
    root: str | Path | None, league: str, season: int, ids: list[int]
) -> tuple[Path | None, dict[int, list[str]]]:
    """Resume only the requested teams, using their exact filenames within this season."""
    if root is None:
        return None, {}
    scratch = Path(root) / league / ".discover" / str(season)
    checkpointed: dict[int, list[str]] = {}
    if scratch.is_dir():
        for team_id in dict.fromkeys(ids):
            path = scratch / f"{team_id}.json"
            if path.is_file():
                contests = _checkpoint_ids(path, league, season, team_id)
                if contests is None:
                    logger.warning("Invalid discovery checkpoint for team_id=%s, retrying", team_id)
                else:
                    checkpointed[team_id] = contests
    if checkpointed:
        logger.info("resuming discovery: %d/%d team pages already checkpointed", len(checkpointed), len(ids))
    return scratch, checkpointed


def _save_contests(scratch: Path | None, team_id: int, contests: list[str], league: str, season: int) -> None:
    if scratch is not None:
        data = {"league": league, "season": season, "team_id": team_id, "contest_ids": contests}
        with atomic_output(scratch / f"{team_id}.json") as tmp:
            tmp.write_text(json.dumps(data), encoding="utf-8")


def _saved_contests(
    team_id: int,
    league: str,
    season: int,
    root: str | Path | None,
    scratch: Path | None,
    checkpointed: dict[int, list[str]],
) -> list[str] | None:
    """Reparse committed HTML first, falling back to IDs from pre-archive sweeps."""
    cached = read_html(root, league, "schedules", season, team_id) if root is not None else None
    if cached is None:
        return checkpointed.get(team_id)
    contests = _contest_ids_from_html(cached, team_id, league, season, root)
    _save_contests(scratch, team_id, contests, league, season)
    return contests


def _sweep_contests(ids: list[int], fn: FetchFn, league: str, season: int, root: str | Path | None) -> set[str]:
    """Deduplicate contests across teams. Cached pages and 404s leave the failure streak unchanged."""
    scratch, checkpointed = _discovery_checkpoints(root, league, season, ids)
    contest_ids: set[str] = set()
    consecutive = 0
    skipped: list[int] = []
    for team_id in ids:
        saved = _saved_contests(team_id, league, season, root, scratch, checkpointed)
        if saved is not None:
            contest_ids.update(saved)
            continue
        got, missing = _sweep_team(team_id, fn, league, season, root)
        if missing:
            skipped.append(team_id)
            continue
        if got is None:
            consecutive += 1
            skipped.append(team_id)
            logger.warning(
                "team_id=%s skipped after %d tries (%d consecutive team failures)",
                team_id,
                _TEAM_TRIES,
                consecutive,
            )
            if consecutive >= _MAX_CONSECUTIVE_TEAM_FAILURES:
                raise RuntimeError(
                    f"discovery aborted: {consecutive} consecutive teams failed "
                    f"(ban-suspect); {len(contest_ids)} contest_ids gathered before abort"
                )
            continue
        consecutive = 0
        contest_ids.update(got)
        _save_contests(scratch, team_id, got, league, season)
    if skipped:
        logger.warning(
            "discovery finished with %d/%d teams skipped: %s%s",
            len(skipped),
            len(ids),
            skipped[:10],
            "..." if len(skipped) > 10 else "",
        )

    return contest_ids


def discover_season(
    season: int,
    *,
    league: str,
    limit_teams: int | None = None,
    fetch_fn: FetchFn | None = None,
    team_ids: list[int] | None = None,
    root: str | Path | None = None,
    shard: tuple[int, int] = (0, 1),
    write_master: bool = True,
) -> pl.DataFrame:
    """Discover every ``contest_id`` played in *season* by sweeping team pages.

    Args:
        season: Ending year of the season, e.g. ``2026`` for 2025-26 (matches
            the launcher's ``--season``). Converted to the crosswalk's
            ``"YYYY-YY"`` format to filter the bundled ``(team, season) ->
            id`` crosswalk (live path); stamped as-is on the returned frame's
            ``season`` column.
        league: ``"mbb"`` or ``"wbb"`` -- selects both the ``(team, season)
            -> id`` crosswalk (both are bundled in sdv-py) and the schedule
            parser's league mode.
        limit_teams: Cap the number of teams swept (a small live smoke, e.g.
            one conference).
        fetch_fn: ``team_id -> html``. Defaults to a live fetch through one
            shared :class:`NcaaFetcher.with_browser` session (the team page
            can be Akamai-challenged like game pages). Inject a fake for
            offline tests.
        team_ids: Explicit team id list that bypasses the crosswalk filter
            entirely -- lets offline tests drive discovery without the
            crosswalk having the fixture's team id for the given season.
        root: If given, also write/merge ``{root}/{league}/schedule_master.
            parquet`` (columns ``contest_id``, ``season``, ``captured``), and
            checkpoint each swept team page to ``{root}/{league}/.discover/
            {season}/{team_id}.json`` so an aborted sweep RESUMES instead of
            restarting. New checkpoints record league, season and team ID.
            Legacy ID lists have no embedded identity, so their exact path
            is the only available source of team and season information.
            Invalid checkpoints are retried unless saved HTML can be parsed.

            It ALSO persists the schedules dataset tree from the very same
            fetch -- ``{root}/{league}/schedules/html/{season}/{team_id}.html``
            plus the parsed ``.../json/{season}/{team_id}.json`` (see
            :mod:`ncaa_datasets`). That costs zero extra HTTP: the page was
            already being fetched and its HTML discarded. A team whose HTML is
            already committed is re-parsed offline, so a re-run neither
            re-fetches it nor loses its dataset row. The compiled
            ``schedules/parquet/{season}.parquet`` is NOT written here (a shard
            sees only its slice, and one shared output file would race) -- run
            ``scripts/run_datasets.sh`` for that.
        shard: ``(i, N)`` -- with ``N > 1`` this process sweeps only the
            ``ids[i::N]`` slice, so ``N`` launcher PROCESSES cover disjoint
            teams (see :func:`_default_fetch_fn` for the per-worker proxy
            rotation that keeps their sticky sessions disjoint too).
        write_master: Set ``False`` on a sharded run -- a shard sees only its
            slice, so only the final shard-less merge pass should write
            ``schedule_master.parquet``.

    Returns:
        One row per unique ``contest_id`` (deduped across teams, sorted):
        ``contest_id`` (Utf8), ``season`` (Utf8).

    Raises:
        ValueError: *league* isn't ``"mbb"`` or ``"wbb"``, or the crosswalk
            filter for *season* matched zero teams on the live path
            (``team_ids`` not given) -- the latter almost certainly a
            season-format drift, raised loudly instead of silently returning
            an empty, complete-looking contest list.
        RuntimeError: ``_MAX_CONSECUTIVE_TEAM_FAILURES`` teams in a row failed
            every retry -- the real-ban signature. Whatever was swept before
            the abort is already checkpointed to disk, so the re-run resumes.
    """
    ids = _team_slice(season, league, team_ids, limit_teams, shard)
    fn = fetch_fn if fetch_fn is not None else _default_fetch_fn(root, shard_i=shard[0], shard_n=shard[1])
    contest_ids = _sweep_contests(ids, fn, league, season, root)
    result = pl.DataFrame({"contest_id": sorted(contest_ids)}, schema={"contest_id": pl.Utf8}).with_columns(
        pl.lit(str(season)).alias("season")
    )

    if root is not None and write_master:
        _write_master(result, root, league)

    return result


def _path_fetch(root: str | Path) -> tuple[Callable[[str], str], Callable[[], None]]:
    """``(path -> html, close)`` on the same transport discovery uses (``NCAA_VENDOR`` or the browser)."""
    vendor = os.environ.get("NCAA_VENDOR")
    if vendor:
        from .capture import _vendor_fetcher

        fetcher: Any = _vendor_fetcher(vendor, Path(root))
    else:
        from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher

        fetcher = NcaaFetcher.with_browser()

    def _close() -> None:
        closer = getattr(fetcher, "__exit__", None)
        if callable(closer):
            closer(None, None, None)

    return (lambda path: fetcher.fetch_html(path, force=True)), _close


def discover_dates(
    dates: Iterable[date | str] | None = None,
    *,
    league: str,
    root: str | Path,
    lookback_days: int = 3,
    fetch_html: Callable[[str], str] | None = None,
) -> pl.DataFrame:
    """Discover contests from the per-date scoreboard and merge them into ``schedule_master``.

    The nightly path: one scoreboard page per date (default yesterday and today, plus
    *lookback_days* earlier days for results posted late) instead of every team's schedule
    page. Each contest is filed under the season its date falls in (NCAA's academic year turns
    over on July 1). Existing rows, ``captured=True`` ones included, are kept.

    Args:
        dates: Dates to read (``date`` or ``"YYYY-MM-DD"``); ``None`` -> yesterday and today.
        league: ``"mbb"`` or ``"wbb"``.
        root: Raw data tree holding ``{league}/schedule_master.parquet``.
        lookback_days: Extra days before the earliest date.
        fetch_html: ``path -> html``; default the ``NCAA_VENDOR`` transport (or the browser).

    Returns:
        The discovered rows: ``contest_id`` (Utf8), ``season`` (Utf8, ending year).
    """
    from .scoreboard import ncaa_scoreboard_contests

    close: Callable[[], None] | None = None
    if fetch_html is None:
        fetch_html, close = _path_fetch(root)
    try:
        found = ncaa_scoreboard_contests(league, dates, lookback_days=lookback_days, fetch_html=fetch_html)
    finally:
        if close is not None:
            close()
    assert isinstance(found, pl.DataFrame)
    result = found.select(
        pl.col("contest_id"),
        pl.when(pl.col("game_date").dt.month() >= 7)
        .then(pl.col("game_date").dt.year() + 1)
        .otherwise(pl.col("game_date").dt.year())
        .cast(pl.Utf8)
        .alias("season"),
    ).unique("contest_id", keep="first", maintain_order=True)
    _write_master(result, root, league)
    return result


def _write_master(result: pl.DataFrame, root: str | Path, league: str) -> Path:
    """Merge *result* into ``{root}/{league}/schedule_master.parquet``.

    Add-column-if-absent guard for ``captured`` (schema predates the column
    on an older master file), then union new contest_ids in without
    dropping any existing ``captured=True`` row.
    """
    path = Path(root) / league / "schedule_master.parquet"
    new_rows = result.with_columns(pl.lit(False).alias("captured")).select(_MASTER_COLUMNS)

    if path.exists():
        existing = pl.read_parquet(path)
        if "captured" not in existing.columns:
            existing = existing.with_columns(pl.lit(False).alias("captured"))
        combined = (
            pl.concat([existing.select(_MASTER_COLUMNS), new_rows], how="diagonal_relaxed")
            .sort("captured", descending=True)
            .unique(subset="contest_id", keep="first")
        )
    else:
        combined = new_rows

    combined = combined.select(_MASTER_COLUMNS).sort("contest_id")
    path.parent.mkdir(parents=True, exist_ok=True)
    combined.write_parquet(path)
    return path


def _main(default_league: str, default_root: str) -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Discover a season's contest_ids and write schedule_master.parquet.")
    parser.add_argument(
        "--season",
        type=int,
        default=None,
        help="Ending year of the season, e.g. 2026. Required except with --scoreboard, which files each "
        "contest under the season its date falls in.",
    )
    parser.add_argument(
        "--root",
        default=default_root,
        help="Root of the raw data tree (default: repo root).",
    )
    parser.add_argument("--league", default=default_league, help="League slug: 'mbb' or 'wbb' (default: mbb).")
    parser.add_argument(
        "--limit-teams",
        type=int,
        default=None,
        help="Cap the number of teams swept -- a small live smoke. Pair with --root <scratch> to keep a smoke out of the committed tree.",
    )
    parser.add_argument(
        "--shard",
        default="0/1",
        help="This process's shard as 'i/N'. A sharded run sweeps only its "
        "team slice and does NOT write schedule_master -- run a final "
        "shard-less pass (all teams checkpointed, so it fetches nothing) "
        "to merge every shard's checkpoints into the master.",
    )
    parser.add_argument(
        "--scoreboard",
        action="store_true",
        help="Nightly mode: read the per-date scoreboard (yesterday and today, or --dates) instead of "
        "sweeping every team page, and merge its contests into schedule_master.",
    )
    parser.add_argument("--dates", nargs="*", default=None, help="With --scoreboard: dates (YYYY-MM-DD) to read.")
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=_env_int("NCAA_SCOREBOARD_LOOKBACK_DAYS", 3),
        help="With --scoreboard: also read this many days before the earliest date "
        "(env NCAA_SCOREBOARD_LOOKBACK_DAYS; default 3).",
    )
    args = parser.parse_args()
    i, n = (int(x) for x in args.shard.split("/"))
    if args.scoreboard and n > 1:  # one scoreboard pass rewrites the master; shards would race on it
        parser.error("--scoreboard reads a few pages and writes schedule_master: run it unsharded")
    if not args.scoreboard and args.season is None:
        parser.error("--season is required (except with --scoreboard)")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.scoreboard:
        found = discover_dates(args.dates, league=args.league, root=args.root, lookback_days=args.lookback_days)
        by_season = dict(found.group_by("season").len().sort("season").iter_rows())
        print(f"discovered {found.height} contest_ids from the scoreboard (by season: {by_season})")
        return
    result = discover_season(
        args.season,
        league=args.league,
        root=args.root,
        shard=(i, n),
        limit_teams=args.limit_teams,
        write_master=(n == 1),
    )
    print(
        f"discovered {result.height} contest_ids for season={args.season} "
        f"shard={args.shard}{'' if n == 1 else ' (master NOT written -- merge pass pending)'}"
    )
