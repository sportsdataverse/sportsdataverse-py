"""Season-level (non per-game) captures for the raw store.

``scrape_raw_json.py`` fills the per-game half of the store through sdv-py's
read-through cache, which keys on ``game_id``. Season-level endpoints are keyed on
*(season, parameters)* instead and cannot use that store, so they land here under

    {endpoint}/{season}/{variant}.json     (parameterized)
    {endpoint}/{season}.json               (no variants)

Either name may be committed as ``.json.gz`` instead: it counts as captured, it is
read, and a refresh writes back to it.

Which endpoints, and which parameter matrix each one gets, comes from
:mod:`endpoints` -- derived from the endpoints' own signatures rather than a
hand-maintained list, so a new upstream endpoint is captured without an edit here.

Writes are atomic (tmp + rename) and idempotent: an existing payload is skipped, so a
sweep is resumable after Ctrl-C. The one exception is a payload that says it answers
another season (:func:`.endpoints.answers_other_season`): it counts as missing, and an
answer like that is never written.

Rate discipline: every fetch shares the ProxyBonanza rotation and the single
stats.{nba,wnba}.com budget with the per-game sweep. These are fetched
**sequentially** -- a few hundred calls per season against thousands of games --
so there is nothing to gain from parallelizing them.
"""

from __future__ import annotations

import gzip
import json
import os
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ... import raw_source
from .endpoints import answers_other_season, discover, season_variants, slug
from .periods import STORE_YEAR_OFFSET
from .staff_log import STAFF_LOG_ENDPOINT, update_staff_log

__all__ = [
    "capture_season",
    "game_ids_from_gamelog",
    "payload_path",
    "plan_season",
    "slug",
    "write_payload",
]


def payload_path(root: str | Path, endpoint: str, season: int, variant: str | None = None) -> Path:
    """Where a season-level capture lives. ``variant=None`` means unparameterized."""
    base = Path(root) / endpoint
    return base / str(season) / f"{variant}.json" if variant else base / f"{season}.json"


def is_contentless(payload: Any) -> bool:
    """True when ``payload`` carries nothing and must not be persisted.

    The stats hosts never answer with an empty body: an endpoint with no rows
    still returns the full envelope with ``rowSet: []``. A bare ``{}`` therefore
    means the getter could not parse a response -- a failed fetch, not "no data".

    That distinction is load-bearing because resume asks whether the file is
    there, not whether it holds anything. One empty write is permanent: every later
    sweep counts the file present, never refetches, and reports the season
    complete, so a backfill no-ops. 3,347 files in hoopR-nba-stats-raw and
    3,872 in wehoop-wnba-stats-raw reached that state before this guard.

    Deliberately narrow -- ``{"resultSets": []}`` and a v3 payload whose entity
    list is empty are REAL answers and are persisted.
    """
    return payload is None or not isinstance(payload, (dict, list)) or len(payload) == 0


def write_payload(path: Path, payload: Any) -> bool:
    """Persist ``payload`` atomically. Returns False (writing nothing) if it is
    contentless.

    Atomic so a killed sweep never leaves half a file; guarded so a failed fetch
    never becomes a permanent gap. A capture already stored as ``.json.gz`` is
    rewritten there: a plain file beside it would never be read.
    """
    if is_contentless(payload):
        return False
    path = raw_source.stored_path(path) or path
    data = json.dumps(payload).encode("utf-8")
    if path.suffix == ".gz":
        data = gzip.compress(data, mtime=0)  # no timestamp: the same payload is the same bytes
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.partial")
    try:
        tmp.write_bytes(data)
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return True


def _result_tables(payload: Any) -> list[dict]:
    """Every ``{name, headers, rowSet}`` table in a stats-host payload.

    The envelope is not uniform, and iterating ``payload["resultSets"]`` blindly
    is wrong for two of its shapes:

    * ``resultSets`` as a LIST of tables -- the common case.
    * ``resultSets`` as a single DICT (the shot-locations family). Iterating
      that yields its KEYS, so the caller ends up calling ``.get()`` on a
      string and raises AttributeError.
    * ``resultSet`` SINGULAR, holding one table as a dict (leagueleaders,
      *estimatedmetrics) -- invisible to anything looking only at the plural.

    Returns an empty list for the v3 ``{<entity>, meta}`` payloads, which carry
    no result tables at all.
    """
    if not isinstance(payload, dict):
        return []
    tables: list[dict] = []
    for key in ("resultSets", "resultSet"):
        value = payload.get(key)
        if isinstance(value, dict):
            tables.append(value)
        elif isinstance(value, list):
            tables.extend(t for t in value if isinstance(t, dict))
    return tables


def _ids_from(payload: Any, column: str) -> list[str]:
    """Distinct values of ``column`` across every result table in ``payload``."""
    out: set[str] = set()
    for rs in _result_tables(payload):
        # The grouped family's headers are column-GROUP dicts, not name
        # strings; str() on a dict cannot match a column name, so those tables
        # are skipped rather than mis-indexed.
        headers = [str(h).upper() for h in rs.get("headers") or []]
        if column not in headers:
            continue
        idx = headers.index(column)
        for row in rs.get("rowSet") or []:
            if isinstance(row, list) and idx < len(row) and row[idx] is not None:
                out.add(str(row[idx]))
    return sorted(out)


def game_ids_from_gamelog(payload: Any) -> list[str]:
    """Zero-padded game ids from a raw ``leaguegamelog`` payload.

    Lets the per-game sweep enumerate from the persisted capture instead of making
    its own call for the same thing.
    """
    return sorted({g.zfill(10) for g in _ids_from(payload, "GAME_ID")})


def plan_season(
    season: int, module: Any, prefix: str, league_id: str
) -> Iterator[tuple[str, str | None, dict[str, Any]]]:
    """Yield ``(endpoint, variant, kwargs)`` for every season-level capture.

    ``commonteamroster`` is absent: it is team-keyed, so :func:`capture_season`
    schedules it separately once team ids are known.
    """
    _game, season_endpoints = discover(module, prefix)
    for endpoint in season_endpoints:
        fn = getattr(module, f"{prefix}_{endpoint}")
        for variant, kwargs in season_variants(fn, season, league_id):
            yield endpoint, variant, kwargs


#: A refresh that answers with no rows where the capture on disk has some is asked
#: again this many times, this far apart, before the old capture is kept.
_EMPTY_REFRESH_RETRIES = 2
_EMPTY_REFRESH_PAUSE_S = 2.0

#: Endpoints whose files on disk are not checked for the season they answer.
#: hoopR-nba-stats-raw's move to END years on 2026-09-30 left ``commonteamroster``
#: 1996 to 2025 under START years, so all 892 of those files name the year after the one
#: a resume asks for. The stats-data rosters build reads that layout: refetching the files
#: one by one would mix two layouts in one folder.
_STORED_SEASON_UNCHECKED = frozenset({"commonteamroster"})


def _has_capture(path: Path, endpoint: str, kwargs: dict[str, Any]) -> bool:
    """True when ``path`` (or ``path.gz``) holds an answer to ``kwargs``: a file for another season is none."""
    if raw_source.stored_path(path) is None:
        return False
    return endpoint in _STORED_SEASON_UNCHECKED or not answers_other_season(_read_payload(path), kwargs)


def _fetch_season(fetch: Any, endpoint: str, kwargs: dict[str, Any]) -> Any:
    """``fetch``, raising when the answer says it is for another season."""
    payload = fetch(endpoint, kwargs)
    if answers_other_season(payload, kwargs):
        raise ValueError("the answer is for another season, not persisted")
    return payload


def _read_payload(path: Path) -> Any:
    """The persisted payload at ``path`` (or ``path.gz``), or None when it is missing or unreadable."""
    stored = raw_source.stored_path(path)
    if stored is None:
        return None
    try:
        return json.loads(raw_source.decompress(stored.read_bytes()).decode("utf-8"))
    except (OSError, ValueError):  # ValueError covers JSONDecodeError and UnicodeDecodeError
        return None


def _row_count(payload: Any) -> int:
    """Rows in ``payload``: result-table rows for a v2 envelope, or for a v3
    ``{<entity>, meta}`` payload the list entries under its entity.

    v2 is recognized by the ``resultSets``/``resultSet`` KEY, not by having
    tables, so a v2 answer with ``resultSets: []`` counts 0 instead of falling
    through to the v3 walk. Only compared against zero, so the v3 count need not
    be exact -- it only has to be 0 exactly when every entity list is empty.
    """
    if isinstance(payload, dict) and ("resultSets" in payload or "resultSet" in payload):
        return sum(len(t.get("rowSet") or []) for t in _result_tables(payload))

    def _items(node: Any) -> int:
        """List entries anywhere under ``node``, skipping ``meta``."""
        if isinstance(node, list):
            return len(node) + sum(_items(v) for v in node)
        if isinstance(node, dict):
            return sum(_items(v) for k, v in node.items() if k != "meta")
        return 0

    return _items(payload)


def _log_staff(path: Path, before: Any, after: Any, date: str) -> None:
    """Bring the staff log at ``path`` up to date with the roster ``after``.

    ``before`` is the roster capture that ``after`` replaced: a log that starts today
    starts from it, so a coach gone since that capture is still recorded. The file is
    rewritten only when the staff changed.
    """
    log = _read_payload(path)
    if log is None and raw_source.stored_path(path) is not None:
        raise ValueError(f"{path} is unreadable, left as it is")
    new = update_staff_log(log if log is not None else update_staff_log(None, before, date), after, date)
    if new is not None and new is not log:
        write_payload(path, new)


def _is_team_source(endpoint: str, kwargs: dict[str, Any]) -> bool:
    """The one team-stats capture whose rows enumerate the league's teams.

    Matched on kwargs, not on the variant slug: the slug is composed from the
    axis order in ``endpoints._SWEEPS``, so reordering those axes would silently
    stop this from ever matching and no team rosters would be captured.
    """
    if endpoint != "leaguedashteamstats":
        return False
    return all(
        any(k.startswith(p) and v == want for k, v in kwargs.items())
        for p, want in (
            ("season_type", "Regular Season"),
            ("measure_type", "Base"),
            ("per_mode", "Totals"),
        )
    )


@dataclass
class _SeasonCapture:
    """One season's fetch policy and counters, shared by aggregate and roster requests."""

    season: int
    fetch: Callable[[str, dict[str, Any]], Any]
    log: Callable[[str], None]
    refresh: bool
    written: int = 0
    skipped: int = 0
    failed: int = 0

    def _retry_empty(self, endpoint: str, kwargs: dict[str, Any], label: str) -> Any:
        # A throttled or mid-rebuild answer must not replace real rows. ({} is a
        # failed fetch, not an answer -- write_payload refuses it below.) Ask again
        # before settling for the old capture: on 2026-10-04 one empty
        # leaguegamelog answer left a WNBA daily run indexing no new playoff game
        # and exiting 0, and the same call returned rows minutes later.
        for attempt in range(1, _EMPTY_REFRESH_RETRIES + 1):
            time.sleep(_EMPTY_REFRESH_PAUSE_S)
            try:
                again = _fetch_season(self.fetch, endpoint, kwargs)
            except Exception:  # noqa: BLE001 - a failed retry is one more empty answer
                continue
            if not is_contentless(again) and _row_count(again) > 0:
                self.log(f"season {self.season} {label}: refresh returned no rows, retry {attempt} returned some")
                return again
        self.log(f"season {self.season} {label}: refresh returned no rows, kept previous capture")
        return None

    def save(self, path: Path, endpoint: str, kwargs: dict[str, Any], label: str) -> Any:
        """Fetch and persist one payload. Returns it when written, else None."""
        existed = _has_capture(path, endpoint, kwargs)
        if existed and not self.refresh:
            self.skipped += 1
            return None
        try:
            payload = _fetch_season(self.fetch, endpoint, kwargs)
        except Exception as exc:  # noqa: BLE001 - one endpoint gap must not kill the season
            self.log(f"season {self.season} {label}: {exc}")
            self.failed += 1
            return None
        empty = existed and not is_contentless(payload) and _row_count(payload) == 0
        compare_games = existed and endpoint == "leaguegamelog" and not is_contentless(payload)
        previous = _read_payload(path) if empty or compare_games else None
        if empty and _row_count(previous) > 0:
            payload = self._retry_empty(endpoint, kwargs, label)
            if payload is None:
                self.skipped += 1
                return None
        if previous and compare_games:
            missing = set(game_ids_from_gamelog(previous)).difference(game_ids_from_gamelog(payload))
            if missing:
                # The raw archive must contain one actual response. Never
                # splice rows from different snapshots into a made-up one.
                sample = ", ".join(sorted(missing)[:10])
                self.log(
                    f"season {self.season} {label}: missing {len(missing)} games ({sample}), kept previous capture"
                )
                self.skipped += 1
                return None
        if not write_payload(path, payload):
            # Counted as a failure, not a write: leaving no file is what lets the
            # next sweep retry it.
            self.log(f"season {self.season} {label}: empty payload, not persisted")
            self.failed += 1
            return None
        self.written += 1
        return payload

    def rosters(self, root: str | Path, store_year: int, league_id: str, team_source: Any) -> None:
        today = datetime.now(timezone.utc).date().isoformat()
        for team_id in _ids_from(team_source, "TEAM_ID"):
            path = payload_path(root, "commonteamroster", store_year, team_id)
            before = _read_payload(path) if self.refresh else None
            roster = self.save(
                path,
                "commonteamroster",
                {"season": str(self.season), "team_id": team_id, "league_id": league_id},
                f"commonteamroster[{team_id}]",
            )
            if self.refresh and roster is not None:
                try:
                    _log_staff(payload_path(root, STAFF_LOG_ENDPOINT, store_year, team_id), before, roster, today)
                except Exception as exc:  # noqa: BLE001 - the log is an extra: never lose the sweep over it
                    self.log(f"season {self.season} {STAFF_LOG_ENDPOINT}[{team_id}]: {exc}")


def capture_season(
    season: int,
    root: str | Path,
    fetch: Callable[[str, dict[str, Any]], Any],
    module: Any,
    prefix: str,
    league_id: str,
    log: Callable[[str], None] = lambda _m: None,
    skip_endpoints: frozenset[str] | set[str] = frozenset(),
    refresh: bool = False,
) -> tuple[int, int, int]:
    """Fetch every season-level payload for ``season``. Returns (written, skipped, failed).

    ``season`` is the year the API is asked for -- NBA reads it as the START year
    (2025 -> "2025-26"). Payloads are FILED under the store year, the season's END
    year: ``season + STORE_YEAR_OFFSET[league_id]`` (NBA +1, WNBA 0), the same key
    the per-game half uses, so ``leaguegamelog/2026/`` holds 2025-26 beside
    ``playbyplayv3/2026/``.

    ``fetch(endpoint, kwargs)`` performs one call and returns the raw payload; the
    caller supplies it so proxy rotation and transport stay in the scraper and this
    module stays offline-testable.

    ``skip_endpoints`` names season-level endpoints to omit entirely -- parked
    endpoints, and anything below its season floor.

    An answer that says it is for another season is never written, and a file on disk
    that says so counts as missing: without ``refresh`` it is asked for again, with
    ``refresh`` its rows do not protect it from an empty answer. Until 2026-12 the sweep
    sent some endpoints no season, and 496 such files were skipped as present ever since.

    ``refresh`` re-fetches payloads that already exist. Resume reuses plain or compressed
    captures unless the stored season contradicts the request (legacy rosters are exempt),
    which is right for a finished season and wrong for the current one: its
    ``leaguegamelog`` (the game index the per-game passes read), the leaguedash
    aggregates and the rosters all change daily, and without ``refresh`` they freeze
    on first write -- a daily run then indexes the same games forever and still
    exits 0. A refresh that fails, or that still answers with no rows where the
    previous capture had some after ``_EMPTY_REFRESH_RETRIES`` more attempts, keeps
    the previous capture. A nonempty game log that drops previously captured game IDs
    is also skipped and reports the missing count and up to ten example IDs.

    A refreshed ``commonteamroster`` names today's staff only, so ``refresh`` also keeps
    ``coachingstafflog/{store year}/{team}.json``: every coach the season's captures have
    listed, and when he came and went (:mod:`.staff_log`). It costs no request and is not
    in the counts returned.
    """
    run = _SeasonCapture(season, fetch, log, refresh)
    team_source: Any = None
    # ``season`` is what the API is asked for (NBA: the START year, "2025-26" for
    # 2025); the store keys the END year, so the directory is shifted per league.
    store_year = season + STORE_YEAR_OFFSET.get(league_id, 0)
    for endpoint, variant, kwargs in plan_season(season, module, prefix, league_id):
        if endpoint in skip_endpoints:  # parked, or below its season floor
            continue
        path = payload_path(root, endpoint, store_year, variant)
        fresh = run.save(path, endpoint, kwargs, f"{endpoint}[{variant}]")
        if _is_team_source(endpoint, kwargs):
            # Never downgrade to None: a later matching variant that failed with
            # nothing on disk must not discard a team source already in hand.
            team_source = fresh if fresh is not None else (_read_payload(path) or team_source)

    # commonteamroster is per (season, team); team ids come from the team-stats
    # capture above rather than a second index call.
    if hasattr(module, f"{prefix}_commonteamroster"):
        run.rosters(root, store_year, league_id, team_source)

    return run.written, run.skipped, run.failed
