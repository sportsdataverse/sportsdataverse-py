"""Thin network adapters for the basketball crosswalks.

Every function here fetches one provider and projects it onto the small,
uniform mini-schema the pure assemblers in the ``*_crosswalk`` modules expect.
Keeping the adapters separate from the join logic is what lets the parity
tests exercise the assemblers completely offline.

The R sources call each provider through its own package's accessor
(``wehoop::espn_wbb_teams()`` etc.), whose column names differ from sdv-py's.
These adapters own that rename so the assemblers can stay a literal port.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Optional, Sequence

import polars as pl

from sportsdataverse._common_crosswalk_basketball import str_id, to_eastern
from sportsdataverse._fox_layout import fox_get
from sportsdataverse.errors import NoDataError, SportsDataverseError

logger = logging.getLogger(__name__)

__all__ = [
    "CrosswalkSourceError",
    "FetchTally",
    "require_source",
    "espn_conference_map",
    "sdv_conference_map",
    "espn_team_directory",
    "fox_season_teams",
    "drop_unconfirmed_fox_sections",
    "next_season_movers",
    "torvik_teams",
    "espn_scoreboard_games",
    "espn_rosters",
    "fox_rosters",
    "stats_rosters",
    "bart_super_sked",
    "stats_schedule_games",
]


class CrosswalkSourceError(SportsDataverseError):
    """Raised when a whole-source crosswalk fetch produced nothing usable.

    A crosswalk join against a source that returned nothing degrades every row
    to ``unmatched`` — a well-formed, entirely wrong output. These adapters
    therefore distinguish *provably empty* (the provider answered, and the
    answer had no games) from *unproduced* (the fetch failed, or the payload
    could not be rendered): the first returns a typed empty frame, the second
    raises this.

    Whole-source fetches raise, and so does :func:`stats_rosters`: its runtime
    answers a refused request with ``{}`` rather than an exception, and a host
    that cannot reach stats.nba.com fails every team identically, which left
    every ``nba_*`` / ``wnba_*`` player column null with no error.

    The ESPN/Fox per-item loops (one scoreboard call per date, one roster call
    per team, one group call per conference) keep skipping an *isolated*
    failure, matching the R producers' ``tryCatch``-to-``NULL``, but tally
    them through :class:`FetchTally`: a provider that failed every item it was
    asked for and answered none raises this after the loop instead of shipping
    that provider's columns all null. Pass ``strict=True`` to make any non-404
    failure raise immediately.

    Example:
        Fail loudly instead of publishing an all-null crosswalk::

            from sportsdataverse._crosswalk_basketball_sources import (
                CrosswalkSourceError,
                stats_schedule_games,
            )

            try:
                games = stats_schedule_games("wnba", 2026)
            except CrosswalkSourceError as exc:
                print(f"refusing to build a crosswalk: {exc}")
    """


# The 55 positional fields of barttorvik's {year}_super_sked.json, per Torvik's
# documentation (https://adamcwisports.blogspot.com/p/data.html). Transcribed
# verbatim from hoopR::torvik_game_schedule / wehoop::bart_wbb_game_schedule.
SUPER_SKED_FIELDS = [
    "muid", "date", "conmatch", "matchup", "prediction", "ttq", "conf", "venue",
    "team1", "t1oe", "t1de", "t1py", "t1wp", "t1propt",
    "team2", "t2oe", "t2de", "t2py", "t2wp", "t2propt",
    "tpro", "t1qual", "t2qual", "gp", "result", "tempo", "possessions", "t1pts",
    "t2pts", "winner", "loser", "t1adjt", "t2adjt", "t1adjo", "t1adjd", "t2adjo",
    "t2adjd", "gamevalue", "mismatch", "blowout", "t1elite", "t2elite", "ord_date",
    "t1ppp", "t2ppp", "gameppp", "t1rk", "t2rk", "t1gs", "t2gs", "gamestats",
    "overtimes", "t1fun", "t2fun", "results",
]  # fmt: skip

_TORVIK_HOST = {
    "mbb": "https://barttorvik.com",
    "wbb": "https://barttorvik.com/ncaaw",
}


def require_source(label: str, fetch: Callable[[], Any]) -> pl.DataFrame:
    """Run a whole-source provider fetch, raising instead of swallowing failure.

    The guard the crosswalk builders use in place of ``except Exception: x =
    None``. A provider that *cannot be produced* -- the module is missing, the
    import fails, the request errors, the payload will not render -- is a build
    failure, because every downstream row then joins to nothing and the
    crosswalk ships well-formed and entirely null. A provider that *answered
    with no rows* is legitimate and passes straight through as a typed empty
    frame.

    Args:
        label: Human-readable name of the fetch, quoted into the error message
            so the failure names what was missing (e.g.
            ``"fox_nba_teams()"``).
        fetch: Zero-argument callable performing the fetch. Put the provider's
            ``import`` inside it so a missing module raises here too.

    Returns:
        The ``pl.DataFrame`` the callable produced, zero rows included.

    Raises:
        CrosswalkSourceError: The callable raised, or returned something other
            than a ``pl.DataFrame``. An inner :class:`CrosswalkSourceError`
            (from an adapter that already reported precisely) propagates
            unwrapped.

    Example:
        Fail loudly when a provider module is missing::

            from sportsdataverse._crosswalk_basketball_sources import (
                CrosswalkSourceError,
                require_source,
            )

            def _fox():
                from sportsdataverse.nba.nba_fox_ext import fox_nba_teams

                return fox_nba_teams()

            try:
                fox = require_source("fox_nba_teams()", _fox)
            except CrosswalkSourceError as exc:
                print(f"refusing to build a crosswalk: {exc}")

        See Also:
            * `hoopR`_ -- R sister package whose crosswalks these port

        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    try:
        out = fetch()
    except CrosswalkSourceError:
        raise
    except Exception as exc:
        raise CrosswalkSourceError(f"{label} could not be produced: {type(exc).__name__}: {exc}") from exc
    if not isinstance(out, pl.DataFrame):
        raise CrosswalkSourceError(f"{label} returned {type(out).__name__}, expected a polars DataFrame")
    return out


_STATS_RETRY_HINT = "set SDV_PY_NBA_STATS_RETRIES / SDV_PY_NBA_STATS_BACKOFF to retry; default is 0 retries"


def _stats_result_set(label: str, fetch: Callable[[], Any], name: str) -> pl.DataFrame:
    """One named result set from a RAW NBA/WNBA Stats payload, raising unless it was produced.

    ``parse_nba_stats_result_sets`` alone cannot tell a real empty answer from
    a failed one: the Stats runtime raises for a refused request (non-2xx, rate
    limit, blank body) but returns a bare ``{}`` envelope as-is, and the parser
    drops rows whose field count does not match the headers. Both of the latter
    render as zero rows. So the envelope is read first -- only a present ``name``
    set is an answer, and only an empty ``rowSet`` is an empty one.

    Args:
        label: The call, with its league / team / season, quoted into errors.
        fetch: Zero-argument callable returning the raw payload
            (``return_parsed=False``). Put the provider import inside it.
        name: Result-set name, e.g. ``"CommonTeamRoster"``.

    Returns:
        The parsed result set; zero rows only when its ``rowSet`` was empty.

    Raises:
        CrosswalkSourceError: The fetch raised; the payload had no ``name``
            result set; or it had rows that did not all parse. The runtime
            retries a throttle only when ``SDV_PY_NBA_STATS_RETRIES`` is set
            (default ``0``, backoff ``SDV_PY_NBA_STATS_BACKOFF``), so without it
            one transient refusal raises here.
    """
    from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_result_sets

    try:
        payload = fetch()
    except Exception as exc:
        raise CrosswalkSourceError(f"{label} failed: {type(exc).__name__}: {exc} ({_STATS_RETRY_HINT})") from exc
    sets = payload.get("resultSets") if isinstance(payload, dict) else None
    named = [rs for rs in sets if isinstance(rs, dict) and rs.get("name") == name] if isinstance(sets, list) else []
    if not named:
        raise CrosswalkSourceError(
            f"{label} returned no {name} result set (non-200, rate limit, or blank body; {_STATS_RETRY_HINT}); "
            f"got {type(payload).__name__} with keys {sorted(payload)[:10] if isinstance(payload, dict) else '-'}"
        )
    rows = named[0].get("rowSet") or []
    frame = parse_nba_stats_result_sets(payload, result_set=name)
    height = frame.height if isinstance(frame, pl.DataFrame) else 0
    # Strict equality, not only "rows present but zero parsed": a partly ragged
    # rowSet would otherwise drop some players silently.
    if not isinstance(frame, pl.DataFrame) or height != len(rows):
        raise CrosswalkSourceError(f"{label}: {name} carried {len(rows)} rows but {height} parsed (malformed rowSet)")
    return frame


class FetchTally:
    """Per-item fetch outcomes for one provider endpoint across a loop.

    The ESPN/Fox adapters fetch one item at a time (a team's roster, a date's
    scoreboard, a conference group). Skipping a single failed item matches the
    R producers, but one unreachable or rate-limited host fails *every* item
    identically, and a loop that skips each one returns well-formed with the
    whole provider null. The tally tells the two apart: isolated failures are
    skipped and logged once the loop ends; a provider with at least one failure
    and no answer at all raises.

    A :class:`~sportsdataverse.errors.NoDataError` (the host answered 404) is
    an *answered* item -- it yields ``None`` and never counts as a failure.

    Args:
        endpoint: Provider call the tally covers, quoted into the error and
            the warning (e.g. ``"espn_nba_team_roster"``).
        strict: Raise :class:`CrosswalkSourceError` on the first non-404
            failure instead of tallying it.

    Example:
        Skip isolated failures, refuse an all-failed provider::

            from sportsdataverse._crosswalk_basketball_sources import FetchTally

            tally = FetchTally("espn_nba_team_roster")
            for team_id in team_ids:
                raw = tally.fetch(f"team_id={team_id}", lambda: fetch_roster(team_id))
                if raw is None:
                    continue
                ...
            tally.finish()  # raises when every team failed, warns when some did
    """

    def __init__(self, endpoint: str, *, strict: bool = False) -> None:
        self.endpoint = endpoint
        self.strict = strict
        self.answered = 0
        self.failed: List[tuple[str, Exception]] = []
        # The CFB crosswalk fetches weeks on a thread pool through one tally.
        self._lock = threading.Lock()

    def fetch(self, item: str, call: Callable[[], Any]) -> Any:
        """Run one item's fetch: its result, or ``None`` when it 404'd or failed.

        Args:
            item: Label for the item (e.g. ``"team_id=1"``), quoted into messages.
            call: Zero-argument callable performing the fetch.

        Returns:
            Whatever ``call`` returned, or ``None`` for a 404 / tallied failure.

        Raises:
            CrosswalkSourceError: ``strict`` and the fetch failed with anything
                but a 404. An inner :class:`CrosswalkSourceError` propagates
                unwrapped either way.
        """
        try:
            out = call()
        except NoDataError:
            with self._lock:
                self.answered += 1
            return None
        except CrosswalkSourceError:
            raise
        except Exception as exc:
            if self.strict:
                raise CrosswalkSourceError(f"{self.endpoint}({item}) failed: {type(exc).__name__}: {exc}") from exc
            with self._lock:
                self.failed.append((item, exc))
            return None
        with self._lock:
            self.answered += 1
        return out

    def finish(self) -> None:
        """Close the loop: raise if every item failed, warn if some did.

        Raises:
            CrosswalkSourceError: At least one item failed and none was
                answered -- the systemic-failure signature of an unreachable
                or rate-limited host. Names the endpoint, the count and the
                first failure.
        """
        if not self.failed:
            return
        item, first = self.failed[0]
        if self.answered == 0:
            raise CrosswalkSourceError(
                f"{self.endpoint}: all {len(self.failed)} per-item fetches failed, none answered; "
                f"first: ({item}) {type(first).__name__}: {first}"
            ) from first
        logger.warning(
            "%s: skipped %d of %d items after fetch failures [%s]; first: (%s) %s: %s",
            self.endpoint,
            len(self.failed),
            self.answered + len(self.failed),
            ", ".join(label for label, _ in self.failed),
            item,
            type(first).__name__,
            first,
        )


def _pick(df: pl.DataFrame, *candidates: str) -> pl.Expr:
    """First present column among ``candidates``, else a null ``Utf8`` literal."""
    for name in candidates:
        if name in df.columns:
            return pl.col(name)
    return pl.lit(None, dtype=pl.Utf8)


def _current_season(league: str) -> int:
    """The league's live season -- the only one ESPN's ``/teams/{id}/roster`` serves."""
    if league == "mbb":
        from sportsdataverse.mbb.mbb_schedule import most_recent_mbb_season as current
    elif league == "wbb":
        from sportsdataverse.wbb.wbb_schedule import most_recent_wbb_season as current
    elif league == "nba":
        from sportsdataverse.nba.nba_schedule import most_recent_nba_season as current
    elif league == "wnba":
        from sportsdataverse.wnba.wnba_schedule import most_recent_wnba_season as current
    else:
        raise ValueError(f"unknown league {league!r}")
    return int(current())


def _box_loader(league: str) -> Callable[..., Any]:
    if league == "mbb":
        from sportsdataverse.mbb.mbb_loaders import load_mbb_player_boxscore as loader
    elif league == "wbb":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_player_boxscore as loader
    elif league == "nba":
        from sportsdataverse.nba.nba_loaders import load_nba_player_boxscore as loader
    elif league == "wnba":
        from sportsdataverse.wnba.wnba_loaders import load_wnba_player_boxscore as loader
    else:
        raise ValueError(f"unknown league {league!r}")
    return loader


# (league, season) -> that season's box-score rosters; one release read per season,
# not one per team in the player builders' team loop.
_SEASON_ROSTERS_CACHE: Dict[tuple, pl.DataFrame] = {}
_SEASON_ROSTERS_LOCK = threading.Lock()


def season_box_rosters(league: str, season: int) -> pl.DataFrame:
    """Every (team, athlete) in *season*'s published ESPN player box scores.

    ESPN's ``/teams/{id}/roster`` ignores ``?season=``, so a past season's player
    crosswalk built from it carries whatever roster ESPN serves today -- the next
    season's, once rosters roll over. The box scores (DNP rows included) are the
    season's own rosters. Name, jersey and position come from the athlete's last
    game for that team.

    Args:
        league: ``"mbb"``, ``"wbb"``, ``"nba"`` or ``"wnba"``.
        season: Season year.

    Returns:
        ``pl.DataFrame`` in :func:`espn_rosters`'s schema, without
        ``team_abbreviation`` (the caller stamps it); ``espn_birth_date`` is null.

    Raises:
        CrosswalkSourceError: No player box scores are published for *season*.
    """
    key = (league, int(season))
    with _SEASON_ROSTERS_LOCK:
        if key in _SEASON_ROSTERS_CACHE:
            return _SEASON_ROSTERS_CACHE[key]
    box = _box_loader(league)(int(season))
    if box is None or box.height == 0:
        raise CrosswalkSourceError(
            f"load_{league}_player_boxscore({season}) returned no rows; a past season's "
            "player crosswalk cannot fall back to ESPN's current roster"
        )
    last = (
        box.filter(pl.col("athlete_id").is_not_null() & pl.col("team_id").is_not_null())
        .sort("game_date", "game_id", nulls_last=False)
        .group_by("team_id", "athlete_id", maintain_order=True)
        .last()
    )
    out = last.select(
        pl.col("team_id").cast(pl.Int32).alias("espn_team_id"),
        str_id(last, "athlete_id").alias("espn_athlete_id"),
        pl.col("athlete_display_name").cast(pl.Utf8).alias("espn_full_name"),
        str_id(last, "athlete_jersey").alias("espn_jersey"),
        _pick(last, "athlete_position_abbreviation").cast(pl.Utf8).alias("espn_position"),
        pl.lit(None, dtype=pl.Utf8).alias("espn_birth_date"),
    )
    with _SEASON_ROSTERS_LOCK:
        _SEASON_ROSTERS_CACHE[key] = out
    return out


def _espn_accessors(league: str) -> Dict[str, Callable[..., Any]]:
    if league == "wbb":
        from sportsdataverse.wbb.wbb_espn_ext import espn_wbb_scoreboard
        from sportsdataverse.wbb.wbb_team_roster import espn_wbb_team_roster
        from sportsdataverse.wbb.wbb_teams import espn_wbb_teams

        return {"teams": espn_wbb_teams, "scoreboard": espn_wbb_scoreboard, "roster": espn_wbb_team_roster}
    if league == "mbb":
        from sportsdataverse.mbb.mbb_espn_ext import espn_mbb_scoreboard
        from sportsdataverse.mbb.mbb_teams import espn_mbb_teams

        from sportsdataverse.wbb.wbb_team_roster import _espn_basketball_team_roster  # noqa: F401

        def _roster(team_id: int, season: Optional[int] = None, **kw: Any) -> pl.DataFrame:
            from sportsdataverse.mbb.mbb_espn_ext import espn_mbb_team_roster

            return espn_mbb_team_roster(team_id=team_id, **kw)

        return {"teams": espn_mbb_teams, "scoreboard": espn_mbb_scoreboard, "roster": _roster}
    if league == "nba":
        from sportsdataverse.nba.nba_espn_ext import espn_nba_scoreboard
        from sportsdataverse.nba.nba_teams import espn_nba_teams

        def _roster(team_id: int, season: Optional[int] = None, **kw: Any) -> pl.DataFrame:
            from sportsdataverse.nba.nba_espn_ext import espn_nba_team_roster

            return espn_nba_team_roster(team_id=team_id, **kw)

        return {"teams": espn_nba_teams, "scoreboard": espn_nba_scoreboard, "roster": _roster}
    if league == "wnba":
        from sportsdataverse.wnba.wnba_espn_ext import espn_wnba_scoreboard
        from sportsdataverse.wnba.wnba_team_roster import espn_wnba_team_roster
        from sportsdataverse.wnba.wnba_teams import espn_wnba_teams

        return {"teams": espn_wnba_teams, "scoreboard": espn_wnba_scoreboard, "roster": espn_wnba_team_roster}
    raise ValueError(f"unknown league {league!r}")


# ESPN's "NCAA Division I" parent group; its children are the conferences.
_NCAA_ROOT_GROUP = 50
# Trailing numeric id of a Core v2 ``.../groups/{id}`` or ``.../teams/{id}`` $ref.
_REF_ID = re.compile(r"/(?:groups|teams)/(\d+)")


def _ncaa_group_accessors(league: str) -> Optional[Dict[str, Callable[..., Any]]]:
    """The three Core v2 group wrappers for an NCAA league, else ``None``."""
    if league == "wbb":
        from sportsdataverse.wbb.wbb_espn_ext import (
            espn_wbb_season_group,
            espn_wbb_season_group_children,
            espn_wbb_season_group_teams,
        )

        return {
            "group": espn_wbb_season_group,
            "children": espn_wbb_season_group_children,
            "teams": espn_wbb_season_group_teams,
        }
    if league == "mbb":
        from sportsdataverse.mbb.mbb_espn_ext import (
            espn_mbb_season_group,
            espn_mbb_season_group_children,
            espn_mbb_season_group_teams,
        )

        return {
            "group": espn_mbb_season_group,
            "children": espn_mbb_season_group_children,
            "teams": espn_mbb_season_group_teams,
        }
    return None


def _ref_ids(frame: Any) -> List[int]:
    """Numeric ids parsed out of a Core v2 ``{items: [{$ref}]}`` parsed frame."""
    if not isinstance(frame, pl.DataFrame) or frame.height == 0 or "$ref" not in frame.columns:
        return []
    return [int(m.group(1)) for ref in frame["$ref"].drop_nulls() if (m := _REF_ID.search(str(ref)))]


def espn_conference_map(league: str, season: int, *, strict: bool = False, **kwargs: Any) -> pl.DataFrame:
    """ESPN team -> conference name for one NCAA season, via the Core v2 group tree.

    Not used by the crosswalks any more: ESPN names every group by its CURRENT
    name, so the walk stamps today's label on past seasons (the 2025 WAC reads
    "United Athletic Conference"). The crosswalks read :func:`sdv_conference_map`.

    The Site v2 ``teams`` directory carries no conference, so the R producers
    (``wehoop::espn_wbb_teams()`` / ``hoopR::espn_mbb_teams()``) reconstruct it
    by walking ESPN's season group tree: the children of group
    ``50`` ("NCAA Division I") are the conferences, and each conference group
    lists its member teams. This is the same walk, through sdv-py's existing
    ``espn_{lg}_season_group*`` wrappers.

    One conference that fails to fetch is skipped (and logged), matching the R
    producers' per-item tolerance, but a walk on which *every* conference
    failed raises (see :class:`FetchTally`), as does a walk that yields no
    team at all: a silently empty map would ship an all-null
    ``espn_conference`` column.

    Args:
        league: ``"mbb"`` or ``"wbb"``. Any other league has no NCAA group
            tree and yields a typed empty frame.
        season: Season year (4-digit, e.g. ``2026``).
        strict: Raise on the first conference whose fetch fails (a 404 is
            still skipped) instead of tolerating isolated failures.
        **kwargs: Forwarded to the group wrappers.

    Returns:
        ``pl.DataFrame`` with ``team_id`` (``Utf8``, the crosswalk join dtype)
        and ``conference_name`` (``Utf8``), one row per team.

    Raises:
        CrosswalkSourceError: Every conference group fetch failed and none
            answered (or, with ``strict``, any one did), or ``league`` is an
            NCAA league but the walk produced no team-to-conference rows at
            all.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import espn_conference_map
            df = espn_conference_map("wbb", 2026)
            print(df.height, df["conference_name"].n_unique())

        Look one team up::

            df.filter(pl.col("team_id") == "2579")

        See Also:
            * `wehoop`_ -- R sister package whose ``espn_wbb_teams()`` walk this ports
            * `hoopR`_ -- the men's-side equivalent

        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    empty = pl.DataFrame(schema={"team_id": pl.Utf8, "conference_name": pl.Utf8})
    accessors = _ncaa_group_accessors(league)
    if accessors is None:
        return empty

    group_ids = _ref_ids(
        require_source(
            f"espn_{league}_season_group_children({season}, 2, {_NCAA_ROOT_GROUP})",
            lambda: accessors["children"](season, 2, _NCAA_ROOT_GROUP, limit=1000, return_parsed=True, **kwargs),
        )
    )

    team_ids: List[str] = []
    names: List[str] = []
    tally = FetchTally(f"espn_{league}_season_group", strict=strict)
    for group_id in group_ids:

        def _pair(gid: int = group_id) -> tuple[Any, Any]:
            # One item = the group AND its members: a host that answers the
            # group call but refuses every teams call must still read as
            # "every item failed", not as half answered.
            return (
                accessors["group"](season, 2, gid, return_parsed=True, **kwargs),
                accessors["teams"](season, 2, gid, limit=500, return_parsed=True, **kwargs),
            )

        fetched = tally.fetch(f"group_id={group_id}", _pair)
        if fetched is None:
            continue
        group, members = fetched
        if not isinstance(group, pl.DataFrame) or group.height == 0 or "name" not in group.columns:
            continue
        name = group["name"][0]
        if name is None:
            continue
        for team_id in _ref_ids(members):
            team_ids.append(str(team_id))
            names.append(str(name))
    tally.finish()

    if not team_ids:
        raise CrosswalkSourceError(
            f"espn_conference_map({league!r}, {season}) walked {len(group_ids)} conference groups and resolved no teams"
        )
    # Pinned, not inferred: ``team_id`` is a join key, so every return path of
    # this function hands back the same Utf8 dtype the empty frame declares.
    return pl.DataFrame(
        {"team_id": team_ids, "conference_name": names},
        schema={"team_id": pl.Utf8, "conference_name": pl.Utf8},
    ).unique(subset=["team_id"], keep="first", maintain_order=True)


def sdv_conference_map(league: str, season: int) -> pl.DataFrame:
    """ESPN team id -> conference name AS OF one season, from the SDV reference release.

    Reads ``{league}_team_group_seasons_{season}.parquet`` (which conference each
    team was in that season) and ``{league}_group_seasons.parquet`` (each
    conference's name that season) from the ``{league}_groups`` tag of
    sportsdataverse-data. Only rows whose ``team_id_source`` is ``"espn"`` are
    used, so ``team_id`` is an ESPN team id.

    Args:
        league: ``"mbb"`` or ``"wbb"``.
        season: Season, ENDING year (2025 = 2024-25).

    Returns:
        ``pl.DataFrame`` with ``team_id`` and ``conference_name`` (both ``Utf8``),
        one row per team that was in Division I that season. A team in no
        conference (an independent) carries a null ``conference_name``.

    Raises:
        CrosswalkSourceError: Either asset is missing or could not be read, or
            no team resolved to a named conference.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import sdv_conference_map
            df = sdv_conference_map("mbb", 2025)
            print(df["conference_name"].value_counts())
    """
    from sportsdataverse._codegen_runtime import _fetch_release_parquet
    from sportsdataverse.config import SDVRELEASES

    base = f"{SDVRELEASES}{league}_groups/{league}_"
    members = require_source(
        f"{league}_team_group_seasons_{season}",
        lambda: _fetch_release_parquet(f"{base}team_group_seasons_{season}.parquet"),
    )
    groups = require_source(f"{league}_group_seasons", lambda: _fetch_release_parquet(f"{base}group_seasons.parquet"))
    members = members.filter(pl.col("team_id_source") == "espn").select(
        pl.col("team_id").cast(pl.Utf8), pl.col("conference_id").cast(pl.Utf8)
    )
    names = groups.filter(pl.col("season") == season).select(
        pl.col("group_id").cast(pl.Utf8).alias("conference_id"), pl.col("name").cast(pl.Utf8).alias("conference_name")
    )
    assert members.schema["conference_id"] == names.schema["conference_id"] == pl.Utf8
    out = members.join(names, on="conference_id", how="left").select("team_id", "conference_name")
    if out["conference_name"].drop_nulls().len() == 0:
        raise CrosswalkSourceError(f"{league}_groups: no team resolved to a named conference for season {season}")
    return out.unique(subset=["team_id"], keep="first", maintain_order=True)


def _current_directory(league: str, **kwargs: Any) -> pl.DataFrame:
    """ESPN's current team list, renamed to the R accessor's column names."""
    raw = _espn_accessors(league)["teams"](**kwargs)
    if not isinstance(raw, pl.DataFrame):
        raw = pl.from_pandas(raw)
    out = raw.select(
        _pick(raw, "team_id", "id").alias("team_id"),
        _pick(raw, "team_abbreviation", "abbreviation").alias("abbreviation"),
        _pick(raw, "team_display_name", "display_name").alias("display_name"),
        _pick(raw, "team_short_display_name", "short_display_name", "short_name").alias("short_name"),
        _pick(raw, "team_location", "location").alias("team"),
        _pick(raw, "team_name", "mascot", "name").alias("mascot"),
    )
    for candidate in ("team_conference_name", "conference_name", "group_name"):
        if candidate in raw.columns:
            return out.with_columns(raw[candidate].cast(pl.Utf8).alias("conference_name"))
    return out


# A team that is in no Division I group or reference list still counts as a
# member when its own side carries a Division I conference id in this many games.
_MIN_CONFERENCE_GAMES = 10
_NAME_COLUMNS = ["abbreviation", "display_name", "short_name", "team", "mascot"]
# Schedule column suffix per directory column; each side is ``{home,away}_{suffix}``.
_SCHEDULE_FIELDS = {
    "team_id": "id",
    "conference_id": "conference_id",
    "abbreviation": "abbreviation",
    "display_name": "display_name",
    "short_name": "short_display_name",
    "team": "location",
    "mascot": "name",
}


def _core_index_ids(label: str, fetch: Callable[[Dict[str, Any]], Any], kind: str) -> List[str]:
    """Every ``{kind}/{id}`` id of a paged Core v2 ``{items: [{$ref}]}`` index.

    ``fetch`` takes the extra query params (``{}`` on page 1, ``{"page": n}``
    after). Raises :class:`CrosswalkSourceError` on a failed fetch, a short
    multi-page read, or an item whose ``$ref`` carries no numeric id.
    """
    pattern = re.compile(rf"/{kind}/(\d+)")
    items: List[Any] = []
    page = 1
    while True:
        try:
            raw = fetch({} if page == 1 else {"page": page})
        except Exception as exc:  # noqa: BLE001 - re-raised as the crosswalk's source error
            raise CrosswalkSourceError(f"{label} could not be produced: {type(exc).__name__}: {exc}") from exc
        if not isinstance(raw, dict):
            raise CrosswalkSourceError(f"{label} returned {type(raw).__name__}, expected a JSON object")
        page_items = raw.get("items") or []
        items.extend(page_items)
        pages = int(raw.get("pageCount") or 1)
        if page >= pages or not page_items:
            break
        page += 1
    # Check `count` only across pages: the offline fixtures are single pages
    # whose `items` are trimmed while `count` is kept.
    if pages > 1 and len(items) < int(raw.get("count") or 0):
        raise CrosswalkSourceError(f"{label}: read {len(items)} of {raw.get('count')} items across {pages} pages")
    ids: List[str] = []
    for item in items:
        match = pattern.search(str(item.get("$ref") or "")) if isinstance(item, dict) else None
        if match is None:
            raise CrosswalkSourceError(f"{label}: an item carries no numeric {kind} id: {item!r}")
        ids.append(match.group(1))
    return ids


def _schedule_loader(league: str) -> Callable[..., Any]:
    if league == "mbb":
        from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule as loader
    elif league == "wbb":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_schedule as loader
    else:
        raise ValueError(f"no NCAA schedule for league {league!r}")
    return loader


def _season_team_profile(league: str) -> Callable[..., Any]:
    if league == "mbb":
        from sportsdataverse.mbb.mbb_espn_ext import espn_mbb_season_team as profile
    elif league == "wbb":
        from sportsdataverse.wbb.wbb_espn_ext import espn_wbb_season_team as profile
    else:
        raise ValueError(f"no NCAA season team profile for league {league!r}")
    return profile


def _ncaa_season_directory(league: str, season: int, **kwargs: Any) -> pl.DataFrame:
    """Division I membership AS OF *season*, with current names where ESPN has them."""
    accessors = _ncaa_group_accessors(league)
    assert accessors is not None
    root = _NCAA_ROOT_GROUP

    def _index(key: str) -> Callable[[Dict[str, Any]], Any]:
        accessor = accessors[key]
        return lambda params: accessor(season, 2, root, limit=1000, return_parsed=False, params=params, **kwargs)

    core = _core_index_ids(f"espn_{league}_season_group_teams({season}, 2, {root})", _index("teams"), "teams")
    conferences = _core_index_ids(
        f"espn_{league}_season_group_children({season}, 2, {root})", _index("children"), "groups"
    )
    if not core or not conferences:
        raise CrosswalkSourceError(f"ESPN {league} {season}: incomplete Division I team or conference index")

    schedule = require_source(f"load_{league}_schedule({season})", lambda: _schedule_loader(league)(season))
    if schedule.height == 0:
        raise CrosswalkSourceError(
            f"ESPN {league} {season}: empty schedule (load_{league}_schedule(): not published yet -- a new "
            "season's file appears in October -- or the download failed)"
        )
    sides = []
    for prefix in ("home", "away"):
        fields = {name: f"{prefix}_{suffix}" for name, suffix in _SCHEDULE_FIELDS.items()}
        missing = [c for c in ["game_id", *fields.values()] if c not in schedule.columns]
        if missing:
            raise CrosswalkSourceError(f"ESPN {league} {season}: schedule missing team or game columns {missing}")
        # Each side carries its OWN conference: the opponent's never counts.
        sides.append(
            schedule.select(
                *(
                    (
                        str_id(schedule, src) if name in ("team_id", "conference_id") else pl.col(src).cast(pl.Utf8)
                    ).alias(name)
                    for name, src in fields.items()
                ),
                str_id(schedule, "game_id").alias("game_id"),
            )
        )
    teams = pl.concat(sides).filter(pl.col("team_id").is_not_null())
    active = (
        teams.filter(pl.col("conference_id").is_in(conferences) & pl.col("game_id").is_not_null())
        .unique(subset=["team_id", "game_id"])
        .group_by("team_id")
        .len()
        .filter(pl.col("len") >= _MIN_CONFERENCE_GAMES)["team_id"]
        .to_list()
    )

    conf = sdv_conference_map(league, season)
    assert conf.schema["team_id"] == teams.schema["team_id"] == pl.Utf8
    # The SDV conference reference also lists members that neither ESPN's group
    # nor the schedule labels carry (Dayton 2024 and Texas A&M-Corpus Christi
    # 2010 have only null conference ids on the WBB schedule).
    listed = list(dict.fromkeys([*core, *conf["team_id"].drop_nulls().to_list()]))
    ids = list(dict.fromkeys([*listed, *active]))

    out = (
        teams.filter(pl.col("team_id").is_in(ids))
        .unique(subset=["team_id"], keep="first", maintain_order=True)
        .select("team_id", *_NAME_COLUMNS)
    )
    # A listed team with no game in that season's schedule (Utah State
    # 2002-03): fetch only those teams' season profiles.
    seen = set(out["team_id"].to_list())
    rows = []
    for team_id in (t for t in listed if t not in seen):
        profile = require_source(
            f"espn_{league}_season_team({season}, {team_id})",
            lambda: _season_team_profile(league)(season, int(team_id), **kwargs),  # called at once
        )
        if profile.height == 0 or "id" not in profile.columns or str(profile["id"][0]) != team_id:
            raise CrosswalkSourceError(f"ESPN {league} {season}: missing season profile for team {team_id}")
        first = profile.row(0, named=True)
        rows.append(
            {
                "team_id": team_id,
                "abbreviation": first.get("abbreviation"),
                "display_name": first.get("display_name"),
                "short_name": first.get("short_display_name"),
                "team": first.get("location"),
                "mascot": first.get("name"),
            }
        )
    if rows:
        out = pl.concat([out, pl.DataFrame(rows, schema=out.schema)])

    # Torvik's alias table and Fox's names follow ESPN's CURRENT names (IU
    # Indy, East Texas A&M), so a team ESPN still lists takes today's non-null
    # names; a departed program keeps the season's.
    now = _current_directory(league, **kwargs)
    now = now.select(str_id(now, "team_id"), *(pl.col(c).cast(pl.Utf8).alias(f"{c}__now") for c in _NAME_COLUMNS))
    ids_now = now["team_id"].to_list()
    if not ids_now or not all(isinstance(t, str) and t.isdigit() for t in ids_now):
        raise CrosswalkSourceError(f"ESPN {league}: empty or malformed current Division I team list")
    assert out.schema["team_id"] == now.schema["team_id"] == pl.Utf8
    out = (
        out.join(now.unique(subset=["team_id"], keep="first"), on="team_id", how="left", maintain_order="left")
        .with_columns(pl.coalesce(f"{c}__now", c).alias(c) for c in _NAME_COLUMNS)
        .select("team_id", *_NAME_COLUMNS)
    )
    return out.join(conf, on="team_id", how="left", maintain_order="left")


def espn_team_directory(league: str, season: Optional[int] = None, **kwargs: Any) -> pl.DataFrame:
    """ESPN team directory projected onto the R accessor's column names.

    sdv-py's ``espn_{lg}_teams()`` returns ``team_*``-prefixed columns from
    ``pd.json_normalize``; the R crosswalks expect ``team_id`` /
    ``abbreviation`` / ``display_name`` / ``short_name`` / ``team`` /
    ``mascot``. This renames one to the other.

    For the NCAA leagues (``"mbb"`` / ``"wbb"``) with a ``season`` given, the
    rows are that season's Division I members, the union of:

    * ESPN's Core v2 group ``50`` ("NCAA Division I") teams for the season;
    * the season's SDV conference reference (:func:`sdv_conference_map`);
    * any team whose own side of at least ten distinct games in that season's
      published schedule (``load_{lg}_schedule()``) carries the id of one of
      the season's group-``50`` conferences. The opponent's conference does
      not count.

    Names are ESPN's current ones for a team it still lists (non-null fields
    only), else the season schedule's, else the team's Core v2 season profile.
    ``conference_name`` comes from :func:`sdv_conference_map`: the conference
    each team belonged to IN that season, under that season's name.

    Without a ``season``, and for ``"nba"`` / ``"wnba"``, the rows are ESPN's
    current team list, and ``conference_name`` is present only when the
    upstream frame carries one.

    Args:
        league: ``"mbb"``, ``"wbb"``, ``"nba"`` or ``"wnba"``.
        season: Season year (ENDING year). Selects the NCAA season's members;
            unused for ``"nba"`` / ``"wnba"``.
        **kwargs: Forwarded to the ESPN accessors.

    Returns:
        ``pl.DataFrame``, one row per team, with ``team_id`` (``Utf8`` for the
        NCAA season directory), the five name columns, and for the NCAA leagues
        with a ``season`` a ``conference_name`` (null for an independent).

    Raises:
        CrosswalkSourceError: For an NCAA season: an ESPN group index, the
            schedule, the conference reference or the current team list could
            not be read, came back empty or incomplete, or a listed team's
            season profile is missing. The newest season raises until its
            schedule file is published (October).

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import espn_team_directory
            print(espn_team_directory("wnba").columns)

        One NCAA season's Division I members::

            df = espn_team_directory("wbb", season=2026)
            print(df.height, df["conference_name"].drop_nulls().len())
    """
    if season is not None and _ncaa_group_accessors(league) is not None:
        return _ncaa_season_directory(league, int(season), **kwargs)
    return _current_directory(league, **kwargs)


# First season (ENDING year) each source answers for, probed 2026-09-27. Before it:
# Fox ``league/standings?season=`` returns ``{}`` (cbk) or silently the CURRENT
# season (wcbk); Torvik's ``{year}_team_results.csv`` 404s. A season before a
# floor leaves that source's columns null -- never another season's data.
FOX_FIRST_SEASON = {"mbb": 2018, "wbb": 2019}
TORVIK_FIRST_SEASON = {"mbb": 2008, "wbb": 2021}
_FOX_SPORT = {"mbb": "cbk", "wbb": "wcbk"}
_FOX_TEAMS_SCHEMA = {"fox_team_id": pl.Utf8, "fox_team_name": pl.Utf8, "fox_section": pl.Utf8}


def fox_season_teams(league: str, season: int, **kwargs: Any) -> pl.DataFrame:
    """Fox team directory AS OF one season: one ``league/standings`` call per conference.

    Lists the conferences from ``{sport}/league/conferences`` and asks each for
    ``league/standings?groupId=&season=`` (Fox keys seasons by START year, so
    ``season - 1``). ``fox_section`` is the conference the team played in that
    season. Only standings labelled with the requested season count: Fox answers
    a season it does not have with the current one.

    Args:
        league: ``"mbb"`` or ``"wbb"``.
        season: Season, ENDING year (2025 = 2024-25).
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        ``pl.DataFrame`` with ``fox_team_id`` / ``fox_team_name`` /
        ``fox_section`` (all ``Utf8``). Zero rows for a season before
        :data:`FOX_FIRST_SEASON`, which Fox cannot answer.

    Raises:
        AssetFetchError: A Fox call failed (see :func:`sportsdataverse._fox_layout.fox_get`).
        CrosswalkSourceError: No conference returned standings for the season.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import fox_season_teams
            df = fox_season_teams("mbb", 2024)
            print(df.group_by("fox_section").len())
    """
    from sportsdataverse._fox_layout import parse_nav_items, parse_teams

    if season < FOX_FIRST_SEASON[league]:
        return pl.DataFrame(schema=_FOX_TEAMS_SCHEMA)
    sport = _FOX_SPORT[league]
    label = f"{season - 1}-{season % 100:02d}"
    groups = [
        r["fox_id"]
        for r in parse_nav_items(fox_get(f"{sport}/league/conferences", **kwargs))
        if r["fox_id"] and "/groups/" in (r["content_uri"] or "")
    ]
    rows: List[Dict[str, Any]] = []
    seen: set = set()
    for gid in groups:
        try:
            raw = fox_get(f"{sport}/league/standings", {"groupId": gid, "season": season - 1}, **kwargs)
        except NoDataError:
            continue
        sections = [
            sec
            for sec in raw.get("standingsSections") or []
            if ((sec.get("metadata") or {}).get("parameters") or {}).get("season") == label
        ]
        for row in parse_teams({"standingsSections": sections}):
            if row["fox_team_id"] not in seen:
                seen.add(row["fox_team_id"])
                rows.append(row)
    if not rows:
        raise CrosswalkSourceError(f"Fox {sport}: no {label} standings in any of {len(groups)} conferences")
    return pl.DataFrame(rows, schema=_FOX_TEAMS_SCHEMA)


def next_season_movers(league: str, season: int) -> List[str]:
    """ESPN team ids whose conference in ``season + 1`` is not their ``season`` one.

    Reads ``{league}_team_group_seasons`` for both seasons from the
    ``{league}_groups`` release. A team that leaves Division I after *season*
    counts as a mover. When the release has no ``season + 1`` yet, nobody has
    moved.

    Args:
        league: ``"mbb"`` or ``"wbb"``.
        season: Season, ENDING year.

    Returns:
        ESPN team ids (``str``).

    Raises:
        CrosswalkSourceError: Either season's asset could not be read, or
            *season* is missing while ``season + 1`` exists.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import next_season_movers
            print(next_season_movers("mbb", 2026))
    """
    from sportsdataverse._codegen_runtime import _fetch_release_parquet, _read_release_parquet
    from sportsdataverse.config import SDVRELEASES

    base = f"{SDVRELEASES}{league}_groups/{league}_team_group_seasons_"

    def espn_ids(raw: pl.DataFrame) -> pl.DataFrame:
        return raw.filter(pl.col("team_id_source") == "espn").select(
            pl.col("team_id").cast(pl.Utf8), pl.col("conference_id").cast(pl.Utf8)
        )

    def next_or_empty() -> pl.DataFrame:
        raw = _read_release_parquet(f"{base}{season + 1}.parquet")
        return pl.DataFrame() if raw is None else raw

    later = require_source(f"{league}_team_group_seasons_{season + 1}", next_or_empty)
    if later.height == 0:
        return []
    now = require_source(
        f"{league}_team_group_seasons_{season}", lambda: _fetch_release_parquet(f"{base}{season}.parquet")
    )
    now, later = espn_ids(now), espn_ids(later)
    assert now.schema["team_id"] == later.schema["team_id"] == pl.Utf8
    both = now.join(later, on="team_id", how="left", suffix="_next")
    return both.filter(pl.col("conference_id").eq_missing(pl.col("conference_id_next")) == False)["team_id"].to_list()


def drop_unconfirmed_fox_sections(xwalk: pl.DataFrame, movers: Sequence[str] = ()) -> pl.DataFrame:
    """Null ``fox_section`` where Fox files a team under a conference it was not in.

    Fox's past-season standings usually pair that season's records with the
    NEXT season's membership: the 2022-23 Big 12 table carries BYU,
    Cincinnati, Houston and UCF (who joined in 2023-24), and the 2025-26
    Pac-12 table is the entire 2026-27 Pac-12, none of whom played in it that
    season. (Its 2017-18 tables still show 2017-18 membership.) So:

    * each Fox conference is identified by the ``espn_conference`` most of its
      teams had that season, counting only teams whose conference does not
      change the next season (*movers*, see :func:`next_season_movers`), so a
      table made of next-season arrivals cannot vote itself in;
    * a team whose ``espn_conference`` disagrees with that identity is nulled,
      which drops every arrival and keeps a mover Fox still lists correctly;
    * a Fox conference with fewer than two agreeing non-movers cannot be
      confirmed (Fox's 2021-22 Independents table holds only Chicago State,
      then in the WAC), so it is nulled too.

    The ``fox_team_id`` is kept: the id is right, only the conference is not.

    Args:
        xwalk: An assembled team crosswalk (``espn_team_id``, ``fox_section``
            and ``espn_conference``, the latter already season-correct).
        movers: ESPN team ids whose conference changes the next season.

    Returns:
        ``xwalk`` with unconfirmed ``fox_section`` values set to null.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import drop_unconfirmed_fox_sections
            out = drop_unconfirmed_fox_sections(xwalk, next_season_movers("mbb", 2026))
    """
    # a vote needs a known conference: two unknowns would otherwise "agree" on a null identity
    stayed = (
        pl.col("fox_section").is_not_null()
        & pl.col("espn_conference").is_not_null()
        & (pl.col("espn_team_id").cast(pl.Utf8).is_in(list(movers)) == False)
    )
    modal = (
        xwalk.filter(stayed)
        .group_by("fox_section")
        .agg(pl.col("espn_conference").mode().sort(nulls_last=True).first().alias("_fox_conf"))
    )
    agree = pl.col("fox_section").is_not_null() & pl.col("espn_conference").eq_missing(pl.col("_fox_conf"))
    return (
        xwalk.join(modal, on="fox_section", how="left", maintain_order="left")
        .with_columns(
            pl.when(agree & ((agree & stayed).sum().over("fox_section") >= 2))
            .then(pl.col("fox_section"))
            .otherwise(pl.lit(None, dtype=pl.Utf8))
            .alias("fox_section")
        )
        .drop("_fox_conf")
    )


def torvik_teams(league: str, season: int, **kwargs: Any) -> pl.DataFrame:
    """Torvik ``team`` / ``conf`` for one season, refusing a response with no teams.

    barttorvik.com answers a blocked request with an HTML page or an empty body
    rather than an error the wrappers raise on, and either used to reach the
    crosswalk as a zero-row frame -- a well-formed file with ``bart_*`` all
    null. A season Torvik covers must now yield team rows or raise.

    Args:
        league: ``"mbb"`` or ``"wbb"``.
        season: Season, ENDING year.
        **kwargs: Forwarded to ``torvik_ratings`` / ``bart_wbb_ratings``.

    Returns:
        ``pl.DataFrame`` with ``team`` / ``conf`` (``Utf8``). Zero rows for a
        season before :data:`TORVIK_FIRST_SEASON`, which Torvik does not cover.

    Raises:
        CrosswalkSourceError: A covered season produced no team rows.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import torvik_teams
            print(torvik_teams("mbb", 2025).head())
    """
    if season < TORVIK_FIRST_SEASON[league]:
        return pl.DataFrame(schema={"team": pl.Utf8, "conf": pl.Utf8})
    if league == "mbb":
        from sportsdataverse.mbb.torvik import torvik_ratings as ratings
    else:
        from sportsdataverse.wbb.bart_wbb import bart_wbb_ratings as ratings
    raw = ratings(year=season, **kwargs)
    if not {"team", "conf"} <= set(raw.columns) or raw["team"].drop_nulls().len() == 0:
        raise CrosswalkSourceError(
            f"Torvik {league} {season}: no team rows ({raw.height} rows, columns {raw.columns[:5]}); "
            "a blocked or empty response must not ship as null bart_* columns"
        )
    return raw.select(pl.col("team").cast(pl.Utf8), pl.col("conf").cast(pl.Utf8))


def espn_scoreboard_games(league: str, dates: Sequence[date], *, strict: bool = False, **kwargs: Any) -> pl.DataFrame:
    """One ESPN scoreboard call per ET date, unioned to a game-level frame.

    A date whose fetch fails is skipped (and logged) unless every date failed,
    which raises (see :class:`FetchTally`). A date ESPN answers with no data
    is simply a date with no games.

    Args:
        league: ``"mbb"``, ``"wbb"``, ``"nba"`` or ``"wnba"``.
        dates: ET calendar dates to fetch.
        strict: Raise on the first date whose fetch fails (a 404 is still
            skipped) instead of tolerating isolated failures.
        **kwargs: Forwarded to the scoreboard wrapper. For ``"mbb"`` / ``"wbb"``
            ``groups`` defaults to ESPN's Division I root group (50) so the full
            slate is returned; pass ``groups=`` explicitly to override.

    Returns:
        ``pl.DataFrame`` with ``espn_game_id``, ``game_date`` (ET),
        ``home_espn_team_id``, ``away_espn_team_id``; a typed empty frame when
        no date had games.

    Raises:
        CrosswalkSourceError: Every date's scoreboard fetch failed and none
            answered (or, with ``strict``, any one did).

    Example:
        Quick start::

            import datetime as dt
            from sportsdataverse._crosswalk_basketball_sources import espn_scoreboard_games
            df = espn_scoreboard_games("wnba", [dt.date(2025, 6, 1)])
    """
    scoreboard = _espn_accessors(league)["scoreboard"]
    # ESPN's college scoreboard defaults to a small featured/ranked subset, not the
    # day's full Division I slate (2026-01-15: 10 events bare vs 82 with groups=50).
    # The R producers always send groups=50, which is why the ESPN side of the
    # college crosswalks collapsed without it. Pro leagues have no group axis.
    if _ncaa_group_accessors(league) is not None:
        kwargs.setdefault("groups", _NCAA_ROOT_GROUP)
    frames: List[pl.DataFrame] = []
    tally = FetchTally(f"espn_{league}_scoreboard", strict=strict)
    for day in dates:
        stamp = int(day.strftime("%Y%m%d"))

        def _day(dates: int = stamp) -> Any:
            return scoreboard(dates=dates, return_parsed=True, **kwargs)

        sb = tally.fetch(f"dates={stamp}", _day)
        if sb is None or not isinstance(sb, pl.DataFrame) or sb.height == 0:
            continue
        stamps = sb.select(_pick(sb, "date", "game_date_time", "game_date")).to_series().to_list()
        frames.append(
            sb.select(
                str_id(sb, "game_id").alias("espn_game_id"),
                _pick(sb, "home_team_id", "home_id").cast(pl.Int32, strict=False).alias("home_espn_team_id"),
                _pick(sb, "away_team_id", "away_id").cast(pl.Int32, strict=False).alias("away_espn_team_id"),
            ).with_columns(pl.Series("game_date", [to_eastern(v) for v in stamps], dtype=pl.Date))
        )
    tally.finish()
    if not frames:
        return pl.DataFrame(
            schema={
                "espn_game_id": pl.Utf8,
                "home_espn_team_id": pl.Int32,
                "away_espn_team_id": pl.Int32,
                "game_date": pl.Date,
            }
        )
    return pl.concat(frames, how="diagonal_relaxed")


def espn_rosters(
    league: str,
    espn_team_id: Any,
    abbreviation: Optional[str],
    season: Optional[int] = None,
    *,
    tally: Optional[FetchTally] = None,
    strict: bool = False,
    **kwargs: Any,
) -> pl.DataFrame:
    """One ESPN team roster projected onto the assembler's ESPN mini-schema.

    The player builders call this once per team and share one
    :class:`FetchTally` across the loop, so a team whose fetch fails is skipped
    (and logged) while a provider that failed every team raises after the
    loop. Without a shared ``tally`` the call is a loop of one: a fetch failure
    raises, a 404 returns the typed empty frame.

    Args:
        league: ``"mbb"``, ``"wbb"``, ``"nba"`` or ``"wnba"``.
        espn_team_id: ESPN team id.
        abbreviation: Team abbreviation stamped onto every row.
        season: Season year. A season before the league's live one is read from
            :func:`season_box_rosters` (ESPN's roster endpoint ignores ``?season=``
            and would return today's roster under the past season's label).
        tally: Shared per-item tally for the caller's team loop; the caller
            owns :meth:`FetchTally.finish`. ``None`` tallies this call alone.
        strict: Raise on a failed fetch (a 404 still returns empty). Ignored
            when ``tally`` is given -- the tally's own ``strict`` applies. With
            no ``tally`` this call is its own one-item loop, so a failed fetch
            raises at :meth:`FetchTally.finish` whatever ``strict`` is set to.
        **kwargs: Forwarded to the roster accessor.

    Returns:
        ``pl.DataFrame`` with ``espn_team_id``, ``team_abbreviation``,
        ``espn_athlete_id``, ``espn_full_name``, ``espn_jersey``,
        ``espn_position``, ``espn_birth_date``; empty when ESPN answered with
        no roster, or when the fetch failed and a shared ``tally`` absorbed it.

    Raises:
        CrosswalkSourceError: The fetch failed with no shared ``tally`` (or a
            ``strict`` one), or the roster had rows but no resolvable athlete
            id, which would silently break every join keyed on it.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import espn_rosters
            df = espn_rosters("wnba", 3, "DAL", 2026)
    """
    empty = pl.DataFrame(
        schema={
            "espn_team_id": pl.Int32,
            "team_abbreviation": pl.Utf8,
            "espn_athlete_id": pl.Utf8,
            "espn_full_name": pl.Utf8,
            "espn_jersey": pl.Utf8,
            "espn_position": pl.Utf8,
            "espn_birth_date": pl.Utf8,
        }
    )
    if season is not None and int(season) < _current_season(league):
        # The live roster endpoint ignores ?season=; a past season reads its own box scores.
        past = season_box_rosters(league, int(season)).filter(pl.col("espn_team_id") == int(espn_team_id))
        return past.with_columns(pl.lit(abbreviation, dtype=pl.Utf8).alias("team_abbreviation")).select(empty.columns)
    roster = _espn_accessors(league)["roster"]
    own = tally is None
    if tally is None:
        tally = FetchTally(f"espn_{league}_team_roster", strict=strict)
    raw = tally.fetch(f"team_id={espn_team_id}", lambda: roster(team_id=espn_team_id, season=season, **kwargs))
    if own:
        tally.finish()
    if raw is None or not isinstance(raw, pl.DataFrame) or raw.height == 0:
        return empty
    # The wbb/wnba roster module names the athlete key `athlete_id`; the generic
    # ESPN wrappers behind mbb/nba name it `id`. Looking for only one of the two
    # yielded an all-null join key -- a full roster whose every row then failed to
    # rejoin its own match, which is why every NBA player row came back with a
    # null match_method instead of exact_name/unmatched.
    athlete_key = next((c for c in ("athlete_id", "id") if c in raw.columns), "athlete_id")
    out = raw.select(
        pl.lit(int(espn_team_id), dtype=pl.Int32).alias("espn_team_id"),
        pl.lit(abbreviation, dtype=pl.Utf8).alias("team_abbreviation"),
        str_id(raw, athlete_key).alias("espn_athlete_id"),
        _pick(raw, "full_name", "display_name").cast(pl.Utf8).alias("espn_full_name"),
        str_id(raw, "jersey").alias("espn_jersey"),
        _pick(raw, "position_abbreviation", "position_abbrev").cast(pl.Utf8).alias("espn_position"),
        _pick(raw, "birth_date", "date_of_birth").cast(pl.Utf8).alias("espn_birth_date"),
    )
    if out["espn_athlete_id"].null_count() == out.height:
        # A populated roster with no athlete id is a renamed upstream column, not
        # a roster of anonymous players. Fail here rather than downstream, where
        # it only shows up as a silently unjoinable crosswalk.
        raise CrosswalkSourceError(
            f"espn_{league}_team_roster(team_id={espn_team_id}) returned {out.height} rows "
            f"with no resolvable athlete id (columns: {sorted(raw.columns)[:15]}...)"
        )
    return out


def fox_rosters(
    league: str,
    espn_team_id: Any,
    fox_team_id: Optional[str],
    *,
    tally: Optional[FetchTally] = None,
    strict: bool = False,
    **kwargs: Any,
) -> pl.DataFrame:
    """One Fox team roster projected onto the assembler's Fox mini-schema.

    Per-item failure handling is :func:`espn_rosters`'s: share a
    :class:`FetchTally` across the team loop to skip isolated failures and
    raise when every team failed; a lone call raises on a failed fetch.

    Args:
        league: ``"mbb"``, ``"wbb"``, ``"nba"`` or ``"wnba"``.
        espn_team_id: ESPN team id, stamped on as the match block.
        fox_team_id: Fox Bifrost team id; ``None`` returns an empty frame
            without fetching (and without touching ``tally``).
        tally: Shared per-item tally for the caller's team loop; the caller
            owns :meth:`FetchTally.finish`. ``None`` tallies this call alone.
        strict: Raise on a failed fetch (a 404 still returns empty). Ignored
            when ``tally`` is given -- the tally's own ``strict`` applies. With
            no ``tally`` this call is its own one-item loop, so a failed fetch
            raises at :meth:`FetchTally.finish` whatever ``strict`` is set to.
        **kwargs: Forwarded to the Fox roster wrapper.

    Returns:
        ``pl.DataFrame`` with ``espn_team_id``, ``fox_athlete_id``,
        ``fox_player``, ``fox_jersey``, ``fox_position_group``; empty when Fox
        answered with no roster, or when the fetch failed and a shared
        ``tally`` absorbed it.

    Raises:
        CrosswalkSourceError: The fetch failed with no shared ``tally`` (or a
            ``strict`` one).

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import fox_rosters
            df = fox_rosters("wbb", 41, "11")
    """
    empty = pl.DataFrame(
        schema={
            "espn_team_id": pl.Int32,
            "fox_athlete_id": pl.Utf8,
            "fox_player": pl.Utf8,
            "fox_jersey": pl.Utf8,
            "fox_position_group": pl.Utf8,
        }
    )
    if fox_team_id is None:
        return empty
    getters = {
        "wbb": "sportsdataverse.wbb.wbb_fox_ext:fox_wbb_team_roster",
        "mbb": "sportsdataverse.mbb.mbb_fox_ext:fox_mbb_team_roster",
        "nba": "sportsdataverse.nba.nba_fox_ext:fox_nba_team_roster",
        "wnba": "sportsdataverse.wnba.wnba_fox_ext:fox_wnba_team_roster",
    }
    module_path, func_name = getters[league].split(":")
    module = __import__(module_path, fromlist=[func_name])
    own = tally is None
    if tally is None:
        tally = FetchTally(func_name, strict=strict)
    raw = tally.fetch(f"fox_team_id={fox_team_id}", lambda: getattr(module, func_name)(fox_team_id, **kwargs))
    if own:
        tally.finish()
    if raw is None or not isinstance(raw, pl.DataFrame) or raw.height == 0:
        return empty
    return raw.select(
        pl.lit(int(espn_team_id), dtype=pl.Int32).alias("espn_team_id"),
        str_id(raw, "athlete_id").alias("fox_athlete_id"),
        _pick(raw, "player", "name").cast(pl.Utf8).alias("fox_player"),
        # parse_roster names jersey from the table header, which varies.
        str_id(raw, "jersey" if "jersey" in raw.columns else ("#" if "#" in raw.columns else "x")).alias("fox_jersey"),
        _pick(raw, "position_group").cast(pl.Utf8).alias("fox_position_group"),
    )


def stats_rosters(
    league: str, espn_team_id: Any, stats_team_id: Optional[str], season: str, **kwargs: Any
) -> pl.DataFrame:
    """One NBA/WNBA Stats API ``commonteamroster`` projected for the assembler.

    Args:
        league: ``"nba"`` or ``"wnba"``.
        espn_team_id: ESPN team id, stamped on as the match block.
        stats_team_id: Stats API team id; ``None`` returns an empty frame.
        season: Stats API season string (e.g. ``"2025-26"``).
        **kwargs: Forwarded to the wrapper.

    Returns:
        ``pl.DataFrame`` with ``espn_team_id`` and the ``{league}_player_*``
        columns the assembler consumes. A typed empty frame **only** when
        ``stats_team_id`` is ``None`` or the endpoint answered with a
        ``CommonTeamRoster`` result set that has no players.

    Raises:
        CrosswalkSourceError: The fetch raised (timeout, missing
            ``curl_cffi``); the response carried no ``CommonTeamRoster``
            result set -- which is how the Stats runtime reports a 403, a rate
            limit or a blank body, since it answers those with ``{}`` rather
            than raising; or the set had rows that did not parse.

    Note:
        The runtime retries a refused or timed-out request only when
        ``SDV_PY_NBA_STATS_RETRIES`` is set (default ``0``; backoff seconds
        ``SDV_PY_NBA_STATS_BACKOFF``). Without it, one transient throttle on
        any team aborts the whole player crosswalk -- set it for full-league
        builds. ``stats.{nba,wnba}.com`` hangs on datacenter IPs, so this
        raises there instead of returning an empty roster.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import stats_rosters
            df = stats_rosters("wnba", 5, "1611661319", "2025")
    """
    prefix = league
    empty = pl.DataFrame(
        schema={
            "espn_team_id": pl.Int32,
            f"{prefix}_player_id": pl.Utf8,
            f"{prefix}_player_name": pl.Utf8,
            f"{prefix}_jersey_num": pl.Utf8,
            f"{prefix}_position": pl.Utf8,
            f"{prefix}_birth_date": pl.Utf8,
        }
    )
    if stats_team_id is None:
        return empty
    if league == "nba":
        from sportsdataverse.nba.nba_stats import nba_stats_commonteamroster as fetch
    else:
        from sportsdataverse.wnba.wnba_stats import wnba_stats_commonteamroster as fetch
    raw = _stats_result_set(
        f"{league}_stats_commonteamroster(team_id={stats_team_id!r}, season={season!r})",
        lambda: fetch(team_id=stats_team_id, season=season, return_parsed=False, **kwargs),
        "CommonTeamRoster",
    )
    if raw.height == 0:
        return empty
    return raw.select(
        pl.lit(int(espn_team_id), dtype=pl.Int32).alias("espn_team_id"),
        str_id(raw, "player_id").alias(f"{prefix}_player_id"),
        _pick(raw, "player", "player_name").cast(pl.Utf8).alias(f"{prefix}_player_name"),
        str_id(raw, "num").alias(f"{prefix}_jersey_num"),
        _pick(raw, "position").cast(pl.Utf8).alias(f"{prefix}_position"),
        _pick(raw, "birth_date").cast(pl.Utf8).alias(f"{prefix}_birth_date"),
    )


def parse_super_sked(payload: Any, year: Optional[int] = None) -> pl.DataFrame:
    """Parse Torvik's positional ``{year}_super_sked.json`` into a tidy frame.

    The file is a JSON array of arrays: 55 positional fields per game, with no
    header. Nested sub-arrays are collapsed to ``";"``-joined strings, matching
    the R readers. ``date`` (``%m/%d/%y``) is parsed into ``game_date``.

    Args:
        payload: Raw JSON text (or an already-decoded list) from Torvik.
        year: Season year, stamped onto the ``year`` column. ``None`` infers
            each game's season end-year from its date (July onward belongs to
            the next year), which is how the public ``torvik_game_schedule``
            -- whose request carries no year to the parser -- fills it.

    Returns:
        ``pl.DataFrame`` with :data:`SUPER_SKED_FIELDS` plus ``game_date`` and
        ``year``; zero rows on empty/malformed input.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import parse_super_sked
            df = parse_super_sked("[]", 2026)
            print(df.height)
    """
    schema = {name: pl.Utf8 for name in SUPER_SKED_FIELDS}
    schema["game_date"] = pl.Date
    schema["year"] = pl.Int32
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except Exception:
            return pl.DataFrame(schema=schema)
    if not isinstance(payload, list) or not payload:
        return pl.DataFrame(schema=schema)

    def flat(value: Any) -> Optional[str]:
        if value is None:
            return None
        if isinstance(value, list):
            return ";".join("" if v is None else str(v) for v in value) or None
        return str(value)

    rows: List[Dict[str, Optional[str]]] = []
    for game in payload:
        if not isinstance(game, list) or len(game) != len(SUPER_SKED_FIELDS):
            continue
        rows.append({name: flat(v) for name, v in zip(SUPER_SKED_FIELDS, game)})
    if not rows:
        return pl.DataFrame(schema=schema)

    def parse_date(value: Optional[str]) -> Optional[date]:
        if not value:
            return None
        try:
            return datetime.strptime(value, "%m/%d/%y").date()
        except ValueError:
            return None

    df = pl.DataFrame(rows, schema={name: pl.Utf8 for name in SUPER_SKED_FIELDS})
    dates = [parse_date(v) for v in df["date"].to_list()]
    # year=None: the season end-year of each game (July onward is next season)
    years = [year if year is not None else (None if d is None else d.year + (d.month >= 7)) for d in dates]
    return df.with_columns(
        pl.Series("game_date", dates, dtype=pl.Date),
        pl.Series("year", years, dtype=pl.Int32),
    )


def bart_super_sked(league: str, year: int, **kwargs: Any) -> pl.DataFrame:
    """Fetch + parse Torvik's season "super schedule" for a league.

    Args:
        league: ``"mbb"`` (barttorvik.com) or ``"wbb"`` (``/ncaaw`` mirror).
        year: Season year.
        **kwargs: Forwarded to the Torvik HTTP getter.

    Returns:
        ``pl.DataFrame`` from :func:`parse_super_sked`, with unparseable dates
        dropped (as the R readers do). Empty only when Torvik served an empty
        schedule.

    Raises:
        CrosswalkSourceError: The fetch raised, or the payload could not be
            parsed into any game row. Same contract as
            :func:`stats_schedule_games`: an unavailable source must not pass
            for an empty one.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import bart_super_sked
            games = bart_super_sked("wbb", 2026)
            print(games.select("muid", "team1", "team2", "game_date").head())
    """
    from sportsdataverse.mbb.torvik_runtime import _get

    url = f"{_TORVIK_HOST[league]}/{year}_super_sked.json"
    try:
        payload = _get(url, **kwargs)
    except Exception as exc:
        raise CrosswalkSourceError(f"{url} failed: {type(exc).__name__}: {exc}") from exc
    parsed = parse_super_sked(payload, year)
    if parsed.height == 0 and payload not in (None, "", "[]", []):
        raise CrosswalkSourceError(
            f"{url} returned a payload that parsed to zero games ({type(payload).__name__}, {len(payload)} items/chars)"
        )
    return parsed.filter(pl.col("game_date").is_not_null())


def stats_schedule_games(league: str, season: int, *, teams: bool = False, **kwargs: Any) -> pl.DataFrame:
    """NBA/WNBA Stats league schedule, projected for the schedule assembler.

    Args:
        league: ``"nba"`` or ``"wnba"``.
        season: Season year (hoopR/wehoop convention).
        teams: When ``True`` return the distinct team directory derived from
            the schedule's home/away fields (the wehoop WNBA recipe) instead
            of the game rows.
        **kwargs: Forwarded to the wrapper.

    Returns:
        ``pl.DataFrame`` of games (or teams when ``teams=True``). A typed empty
        frame **only** when the endpoint answered with a valid but game-less
        schedule — an unavailable source raises instead of degrading every
        downstream join to ``unmatched``.

    Raises:
        CrosswalkSourceError: The fetch raised, or returned a payload the
            ``scheduleleaguev2`` parser could not render into a frame.

    Note:
        ``stats.{nba,wnba}.com`` hangs on datacenter IPs. Prefer passing a
        pre-fetched frame into the crosswalk builders when running in CI.

    Example:
        Quick start::

            from sportsdataverse._crosswalk_basketball_sources import stats_schedule_games
            games = stats_schedule_games("wnba", 2026)
    """
    p = league
    game_schema = {
        "game_date": pl.Date,
        "season_type": pl.Utf8,
        f"{p}_game_id": pl.Utf8,
        f"{p}_game_code": pl.Utf8,
        f"{p}_home_team_id": pl.Utf8,
        f"{p}_away_team_id": pl.Utf8,
    }
    team_schema = {
        f"{p}_team_id": pl.Utf8,
        f"{p}_team_tricode": pl.Utf8,
        f"{p}_team_name": pl.Utf8,
        f"{p}_team_city": pl.Utf8,
        f"{p}_team_slug": pl.Utf8,
    }
    from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_result_sets

    if league == "nba":
        from sportsdataverse.nba.nba_stats import nba_stats_scheduleleaguev2 as fetch

        stats_season = f"{season - 1}-{str(season)[-2:]}"
    else:
        from sportsdataverse.wnba.wnba_stats import wnba_stats_scheduleleaguev2 as fetch

        stats_season = str(season)
    endpoint = f"{league}_stats_scheduleleaguev2(season={stats_season!r})"
    try:
        # return_parsed=False so the envelope itself is inspectable: only a
        # payload that really carries `leagueSchedule.gameDates` can be called
        # empty. Anything else is unproduced, and must not pass for empty.
        payload = fetch(season=stats_season, return_parsed=False, **kwargs)
    except Exception as exc:
        raise CrosswalkSourceError(f"{endpoint} failed: {type(exc).__name__}: {exc}") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("leagueSchedule"), dict):
        raise CrosswalkSourceError(
            f"{endpoint} returned no leagueSchedule envelope "
            f"(got {type(payload).__name__} with keys {sorted(payload)[:10] if isinstance(payload, dict) else '-'})"
        )
    game_dates = payload["leagueSchedule"].get("gameDates")
    if not isinstance(game_dates, list):
        raise CrosswalkSourceError(
            f"{endpoint}: leagueSchedule.gameDates is {type(game_dates).__name__}, expected a list"
        )
    raw = parse_nba_stats_result_sets(payload)
    if not isinstance(raw, pl.DataFrame):  # pragma: no cover - single result set by construction
        raise CrosswalkSourceError(f"{endpoint}: parser returned {type(raw).__name__}, expected a DataFrame")
    if raw.height == 0:
        # gameDates was present and genuinely carried no games (e.g. a season
        # published before its schedule drops) — provably empty, not a failure.
        return pl.DataFrame(schema=team_schema if teams else game_schema)

    if teams:
        sides = []
        for side in ("home", "away"):
            sides.append(
                raw.select(
                    str_id(raw, f"{side}_team_id").alias(f"{p}_team_id"),
                    _pick(raw, f"{side}_team_tricode").cast(pl.Utf8).alias(f"{p}_team_tricode"),
                    _pick(raw, f"{side}_team_name").cast(pl.Utf8).alias(f"{p}_team_name"),
                    _pick(raw, f"{side}_team_city").cast(pl.Utf8).alias(f"{p}_team_city"),
                    _pick(raw, f"{side}_team_slug").cast(pl.Utf8).alias(f"{p}_team_slug"),
                )
            )
        return pl.concat(sides, how="diagonal_relaxed").unique(keep="first", maintain_order=True)

    stamps = raw.select(_pick(raw, "game_date_time_utc", "game_date_est", "game_date")).to_series().to_list()
    return raw.select(
        _pick(raw, "season_type_description", "week_name", "season_type").cast(pl.Utf8).alias("season_type"),
        str_id(raw, "game_id").alias(f"{p}_game_id"),
        str_id(raw, "game_code").alias(f"{p}_game_code"),
        str_id(raw, "home_team_id").alias(f"{p}_home_team_id"),
        str_id(raw, "away_team_id").alias(f"{p}_away_team_id"),
    ).with_columns(pl.Series("game_date", [to_eastern(v) for v in stamps], dtype=pl.Date))
