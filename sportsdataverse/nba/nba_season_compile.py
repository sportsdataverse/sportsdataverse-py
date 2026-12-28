"""Resumable, cached, throttled full-season possession compiler.

Mirrors ``nfl/nfl_build.py``: per-game parquet cache keyed by
``(game_id, lineup_source, PIPELINE_VERSION)`` is the resume mechanism; a killed run skips
already-compiled games. Best-effort — a failing/empty game is logged and skipped.
"""

from __future__ import annotations

import logging
import os
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .nba_possessions import RawStoreDir

import pandas as pd
import polars as pl

_LOG = logging.getLogger(__name__)

#: Bump when the possession pipeline changes in a way that invalidates cached parquet.
#: v4: legacy pbp dialects report a literal "0" score on non-scoring rows, which
#: the forward-fill accepted and so reset the running score. Possession points
#: are a score difference, so every cached pre-2018 game holds corrupted points
#: (up to +/-140 per possession) and must be recompiled rather than reused.
#: v5: rotation payloads whose stints do not sum to five players' game time (or
#: carry negative / inverted clocks) are now rejected and fall back to quarter_box
#: / pbp lineups, so cached NBA games compiled from such a payload are stale. The
#: same key also names the WNBA per-game caches that import ``_game_cache_key``
#: (wehoop-wnba-stats-data's impact builder), whose rotation lineups were also
#: timed on 720 s quarters instead of the WNBA's 600 s. Other WNBA producers keep
#: their own caches and must rebuild those themselves.
#: v6: a score by the defense inside the other team's possession (a technical FT, say) is
#: credited to the scorer's next possession (sportsdataverse-py #1131); it was dropped, so
#: cached games' possession points miss their final score.
#: v7: a rebound that follows no miss no longer opens a possession for the team that just had
#: the ball, and a putback's rebound logged after it stays in its possession (sportsdataverse-py
#: #1134), so cached games' possession offenses and boundaries are stale.
#: v8: the padded-2001 games (#1550) and the event-order fixes changed possessions without a bump,
#: so a v7 cache can hold the pre-fix possessions; the 1997-2025 rebuild compiles fresh (2026-12-11).
PIPELINE_VERSION: int = 8

#: stats ``LeagueID`` values the compile accepts: NBA, WNBA, G League.
_LEAGUE_IDS = ("00", "10", "20")


def _season_label(season: int, league_id: str) -> str:
    """stats-API season string for an END year: the plain year for the WNBA, ``"2023-24"`` otherwise."""
    from .nba_schedule import year_to_season

    return str(season) if league_id == "10" else year_to_season(season - 1)


def _default_cache_dir() -> Path:
    root = os.environ.get("SDV_PY_NBA_CACHE_DIR") or str(Path.home() / ".sdv_py_nba_cache")
    return Path(root) / "possessions"


def _game_cache_key(game_id: str, lineup_source: str = "auto") -> str:
    # lineup_source is in the name: a "rotation" compile must not be served a "pbp" one's lineups.
    return f"{game_id}__{lineup_source}__v{PIPELINE_VERSION}.parquet"


def _index_select(frame: pl.DataFrame) -> pl.DataFrame:
    """``(game_id, game_date)`` index from a parsed leaguegamelog frame.

    One row per game id (the team-level log has two rows per game; first kept);
    ``game_date`` parsed from the first 10 chars, tolerating bare-date and
    ISO-datetime string forms. Empty typed frame when the columns are absent.
    """
    if frame.is_empty() or "game_id" not in frame.columns or "game_date" not in frame.columns:
        return pl.DataFrame(schema={"game_id": pl.Utf8, "game_date": pl.Date})
    return frame.select(
        pl.col("game_id").cast(pl.Utf8),
        pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date("%Y-%m-%d"),
    ).unique(subset=["game_id"], keep="first", maintain_order=True)


def _season_index_from_store(
    season: int, season_type: str, raw_store_dir: RawStoreDir, league_id: str = "00"
) -> pl.DataFrame | None:
    """``(game_id, game_date)`` index from a COMMITTED leaguegamelog in the raw
    store (local dir or ``http(s)://`` base), or ``None`` when the store is unset,
    the capture is absent, or it holds no game of *league_id*.

    The store path carries no league, so a store of another league's log (the
    NBA store read for a G League compile) is told apart by the game ids' league
    prefix (``"00"`` / ``"10"`` / ``"20"``) rather than compiled under the wrong tag.

    Lets discovery run clone-free / offline (CI) off the same committed tree the
    per-game compile reads — closing the one stats.nba.com call the compile would
    otherwise always make. Season-level captures live at
    ``leaguegamelog/{season}/{variant}.json`` (variant = season-type slug), the
    layout the ``-raw`` scraper writes; the raw resultSets payload is parsed the
    same way the live wrapper parses it.
    """
    from .nba_possessions import nba_raw_store_season_frame

    parsed = nba_raw_store_season_frame(
        "leaguegamelog",
        # ``season`` is the END year (2024 = 2023-24) everywhere in this module,
        # and since 2026-09-30 so is every store directory, season-level included
        # (dir 2024 holds 2023-24, same as playbyplayv3/2024/). Until then this
        # read ``season - 1``; a stale offset here compiles a season from the
        # neighboring season's game list and nothing errors.
        season,
        season_type.lower().replace(" ", "-"),
        raw_store_dir=raw_store_dir,
    )
    if parsed is None or "game_id" not in parsed.columns:
        return None
    idx = _index_select(parsed).filter(pl.col("game_id").str.zfill(10).str.starts_with(league_id))
    return idx if not idx.is_empty() else None


def _season_game_index(
    season: int,
    season_type: str,
    *,
    proxy_url: str | None = None,
    raw_store_dir: RawStoreDir = None,
    league_id: str = "00",
    raw_store_readonly: bool | None = None,
) -> pl.DataFrame:
    """``(game_id, game_date)`` index for a season from leaguegamelog (monkeypatchable).

    A committed leaguegamelog in ``raw_store_dir`` (local dir or URL) is used when
    present — making discovery clone-free/offline in CI — else the live
    stats.nba.com wrapper is called.

    Args:
        season: Season END year (e.g. 2024 for 2023-24).
        season_type: NBA season type string (e.g. ``"Regular Season"``).
        proxy_url: Optional proxy URL forwarded to the live transport. Discovery
            is a stats.nba.com call like any other — on a datacenter host an
            unproxied call returns no rows, silently compiling the season to zero
            games (irrelevant once ``raw_store_dir`` serves it offline).
        raw_store_dir: Raw JSON store root (dir or ``http(s)://`` base) or
            per-endpoint mapping; ``None`` -> env vars. When it yields a committed
            leaguegamelog the live call is skipped entirely.
        league_id: stats ``LeagueID``: ``"00"`` NBA, ``"10"`` WNBA (read from
            stats.wnba.com, season as the plain year), ``"20"`` G League.
        raw_store_readonly: Read-only means offline: with no committed
            leaguegamelog for this league in the store, raise instead of calling
            the live API. ``None`` defers to ``SDV_PY_NBA_RAW_JSON_READONLY``.

    Returns:
        Polars DataFrame with ``game_id: Utf8`` and ``game_date: Date``.

    Raises:
        RawStoreMissError: Read-only and the store holds no leaguegamelog for
            this season, season type and league.
    """
    from_store = _season_index_from_store(season, season_type, raw_store_dir, league_id)
    if from_store is not None:
        return from_store
    from .nba_possessions import _env_flag

    readonly = _env_flag("SDV_PY_NBA_RAW_JSON_READONLY") if raw_store_readonly is None else raw_store_readonly
    if readonly:
        from sportsdataverse.errors import RawStoreMissError

        raise RawStoreMissError(
            f"raw store read-only: no leaguegamelog for season {season} {season_type!r}, league {league_id!r}. "
            "Capture it in the -raw repo, or drop read-only to allow a live discovery call."
        )

    if league_id == "10":
        from sportsdataverse.wnba.wnba_stats import wnba_stats_leaguegamelog as leaguegamelog
    else:
        from .nba_stats import nba_stats_leaguegamelog as leaguegamelog

    log = leaguegamelog(
        season=_season_label(season, league_id),
        season_type_all_star=season_type,
        league_id=league_id,
        proxy_url=proxy_url,
    )
    return _index_select(log)


def _fetch_possessions(
    game_id: str,
    league_id: str,
    *,
    lineup_source: str = "auto",
    proxy_url: str | None = None,
    raw_store_dir: RawStoreDir = None,
    raw_store_readonly: bool | None = None,
) -> pl.DataFrame:
    """Fetch one game's possession+lineup frame (monkeypatchable).

    Args:
        game_id: ESPN/NBA game identifier string.
        league_id: NBA league id (``"00"`` for NBA, ``"20"`` for G-League).
        lineup_source: Which on-court lineup producer to use — ``"auto"``
            (default; tries rotation then falls back to pbp), ``"rotation"``
            (gamerotation endpoint only), or ``"pbp"`` (pbp-derived, no
            gamerotation fetch).
        proxy_url: Optional proxy URL forwarded to every underlying
            ``stats.nba.com`` call for this game.
        raw_store_dir: Explicit raw JSON store root or per-endpoint mapping
            (``None`` -> env vars), forwarded to
            :func:`~sportsdataverse.nba.nba_possessions.nba_possessions`.
        raw_store_readonly: Explicit store read-only flag (``None`` -> env var).

    Returns:
        Possession stint matrix as a polars DataFrame.
    """
    from .nba_possessions import nba_possessions

    return nba_possessions(
        game_id,
        league_id,
        lineup_source=lineup_source,
        proxy_url=proxy_url,
        raw_store_dir=raw_store_dir,
        raw_store_readonly=raw_store_readonly,
    )


class _UnexpectedGame(ValueError):
    """A cache or fetched payload is empty or belongs to another game."""


def _validate_game(frame: pl.DataFrame, gid: str) -> None:
    if "game_id" not in frame or frame["game_id"].unique().to_list() != [gid]:
        raise _UnexpectedGame(f"expected possessions for game {gid} only")


def _cache_game(frame: pl.DataFrame, gid: str, destination: Path) -> None:
    """Never truncate the last valid game if a refresh is interrupted."""
    _validate_game(frame, gid)
    with tempfile.NamedTemporaryFile(dir=destination.parent, suffix=".tmp", delete=False) as stream:
        pending = Path(stream.name)
    try:
        frame.write_parquet(pending)
        pending.replace(destination)
    finally:
        pending.unlink(missing_ok=True)


def _compile_games(
    game_ids: list[str],
    cdir: Path,
    *,
    resume: bool,
    lineup_source: str,
    delay_s: float,
    fetch: Callable[[str], pl.DataFrame],
) -> list[pl.DataFrame]:
    """Resume in discovery order. Only a successful fetch incurs the throttle delay."""
    frames: list[pl.DataFrame] = []
    total = len(game_ids)

    for i, gid in enumerate(game_ids, 1):
        cache_path = cdir / _game_cache_key(gid, lineup_source)

        # --- cache hit ---
        if resume and cache_path.exists():
            try:
                cached = pl.read_parquet(cache_path)
                _validate_game(cached, gid)
                frames.append(cached)
                continue
            except Exception as exc:  # corrupt cache -> fall through to re-fetch
                _LOG.warning("re-fetch %s: bad cache (%s)", gid, exc)

        # --- live fetch (throttle only on successful fetches, not failures) ---
        try:
            poss = fetch(gid)
        except Exception as exc:
            _LOG.warning("skip game %s (%d/%d): fetch failed: %s", gid, i, total, exc)
            continue
        if delay_s:
            time.sleep(delay_s)

        if poss.is_empty():
            _LOG.info("skip game %s (%d/%d): no possessions", gid, i, total)
            continue

        try:
            _cache_game(poss, gid, cache_path)
        except _UnexpectedGame as exc:
            _LOG.warning("skip game %s (%d/%d): invalid possessions: %s", gid, i, total, exc)
            continue
        frames.append(poss)
        _LOG.info("compiled %s (%d/%d)", gid, i, total)

    return frames


def _assemble_season(frames: list[pl.DataFrame], index: pl.DataFrame, season: int) -> pl.DataFrame:
    """Tag compiled possessions and fail if any game lacks a date."""
    if frames:
        out = pl.concat(frames, how="diagonal_relaxed").join(index, on="game_id", how="left", maintain_order="left")
        n_missing = int(out["game_date"].null_count())
        if n_missing:
            raise ValueError(f"game_date join failed for {n_missing} possessions — season game index incomplete")
        out = out.with_columns(pl.lit(season).alias("season"))
    else:
        out = pl.DataFrame(schema={"game_id": pl.Utf8, "game_date": pl.Date, "season": pl.Int64})

    return out


def compile_nba_season(
    season: int,
    season_type: str = "Regular Season",
    *,
    resume: bool = True,
    cache_dir: str | None = None,
    delay_s: float = 0.6,
    lineup_source: str = "auto",
    proxy_provider: Callable[[], str | None] | None = None,
    raw_store_dir: RawStoreDir = None,
    raw_store_readonly: bool | None = None,
    league_id: str = "00",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Compile a full season's possession stint matrix (cached + resumable + throttled).

    Discovers game ids, dedupes, then per game loads the cached parquet if present
    (``resume``), else fetches via :func:`_fetch_possessions`, caches it, and sleeps
    ``delay_s`` (throttle; only on live fetches). A game that errors or returns no
    possessions is logged and skipped (best-effort — a per-game failure never
    raises; see ``Raises`` for the game_date integrity error). The assembled
    frame is tagged with a ``season`` column.

    Args:
        season: Season END year (e.g. 2024 for 2023-24).
        season_type: ``"Regular Season"`` (default) or ``"Playoffs"``.
        resume: Reuse per-game cached parquet when present.
        cache_dir: Cache root; defaults to ``SDV_PY_NBA_CACHE_DIR`` or
            ``~/.sdv_py_nba_cache/possessions``.
        delay_s: Seconds to sleep after each live fetch (rate-limit throttle).
        lineup_source: Which on-court lineup producer to use — ``"auto"``
            (default; tries rotation then falls back to pbp), ``"rotation"``
            (gamerotation endpoint only), or ``"pbp"`` (pbp-derived, no
            gamerotation fetch — useful when the gamerotation endpoint is
            throttled or unavailable).
        proxy_provider: Optional zero-arg callable returning a proxy URL (or
            ``None``). **Called once for game discovery, then once per game**
            (``N + 1`` calls for an ``N``-game season), so a rotating pool
            spreads a season's fetches across many exit IPs rather than
            hammering ``stats.nba.com`` from one address. ``stats.nba.com``
            rejects or hangs on datacenter/cloud IPs, so an unattended host
            (CI, a droplet) MUST supply one — a proxied request is judged on
            the proxy's exit IP, which is what makes such a host viable at all.
            Note discovery is proxied too: an unproxied index call returns no
            rows there, compiling the season to zero games without an error.
            Any ``() -> str | None`` works; a round-robin pool's ``.next``
            matches the signature directly::

                compile_nba_season(2024, proxy_provider=round_robin.next)

        raw_store_dir: Explicit raw JSON store root forwarded to every
            per-game fetch — a single path, or a per-endpoint mapping
            (``"*"`` default key) so payload families can live in
            independent trees. ``None`` -> env vars (per-endpoint
            ``SDV_PY_NBA_RAW_JSON_DIR_{ENDPOINT}``, then the generic
            ``SDV_PY_NBA_RAW_JSON_DIR``); ``""`` force-disables. Same
            spirit as ``cache_dir``'s arg-over-env precedence.
        raw_store_readonly: If ``True``, per-game fetches are fully offline —
            the store is the only source, and a game with no capture raises
            :class:`~sportsdataverse.errors.RawStoreMissError`, which this
            loop's per-game handler logs and skips (so an uncaptured game is
            visibly skipped instead of silently completed from the live API).
            Discovery is offline too: with no committed leaguegamelog for the
            season and league, the compile raises ``RawStoreMissError``.
            ``None`` defers to ``SDV_PY_NBA_RAW_JSON_READONLY``.
        league_id: stats ``LeagueID`` sent to game discovery and every per-game
            fetch: ``"00"`` NBA (default), ``"10"`` WNBA (``season`` is then the
            calendar year; discovery reads stats.wnba.com), ``"20"`` G League.
        return_as_pandas: Return pandas instead of polars.

    Returns:
        The season possession frame (+ ``season`` and ``game_date`` cols). Empty
        typed frame if no games.

    Raises:
        ValueError: If ``league_id`` is not one of ``"00"``, ``"10"``, ``"20"``.
        RawStoreMissError: Read-only (``raw_store_readonly`` or the env var) and
            the store holds no leaguegamelog for this season and league.
        ValueError: If any compiled possession's ``game_id`` is missing (or has a
            null) ``game_date`` in the season index — surfaced as an explicit
            error rather than silently emitting null dates.

    Example:
        Compile the 2023-24 regular season (requires live stats.nba.com access)::

            from sportsdataverse.nba.nba_season_compile import compile_nba_season

            poss = compile_nba_season(2024)
            print(poss.shape)          # (n_possessions, n_cols)
            print(poss["season"][0])   # 2024

        Resume a partially completed run and return as pandas::

            poss_pd = compile_nba_season(2024, resume=True, return_as_pandas=True)
            print(type(poss_pd))       # <class 'pandas.core.frame.DataFrame'>

        Compile Playoffs with a custom cache directory::

            poss = compile_nba_season(
                2024,
                season_type="Playoffs",
                cache_dir="/tmp/nba_cache",
            )

        Compile a G League season from the same pipeline::

            gl = compile_nba_season(2024, league_id="20")
    """
    if league_id not in _LEAGUE_IDS:
        raise ValueError(f"league_id must be one of {_LEAGUE_IDS}, got {league_id!r}")
    cdir = Path(cache_dir) if cache_dir else _default_cache_dir()
    cdir.mkdir(parents=True, exist_ok=True)

    # Discovery is proxied too: unproxied it returns no rows on a datacenter host,
    # which compiles the whole season to zero games and still exits clean.
    index = _season_game_index(
        season,
        season_type,
        proxy_url=proxy_provider() if proxy_provider is not None else None,
        raw_store_dir=raw_store_dir,
        league_id=league_id,
        raw_store_readonly=raw_store_readonly,
    )

    def fetch(gid: str) -> pl.DataFrame:
        # Rotate the proxy only on cache misses, once for each game fetched.
        return _fetch_possessions(
            gid,
            league_id,
            lineup_source=lineup_source,
            proxy_url=proxy_provider() if proxy_provider is not None else None,
            raw_store_dir=raw_store_dir,
            raw_store_readonly=raw_store_readonly,
        )

    frames = _compile_games(
        list(dict.fromkeys(index["game_id"].to_list())),
        cdir,
        resume=resume,
        lineup_source=lineup_source,
        delay_s=delay_s,
        fetch=fetch,
    )
    out = _assemble_season(frames, index, season)
    return out.to_pandas() if return_as_pandas else out
