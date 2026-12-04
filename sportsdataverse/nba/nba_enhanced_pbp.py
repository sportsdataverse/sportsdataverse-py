"""Enhanced stats.nba.com v3 play-by-play."""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any, Union

import pandas as pd
import polars as pl

from sportsdataverse.dl_utils import underscore
from sportsdataverse.nba import nba_pbp_constants as C


# ---------------------------------------------------------------------------
# Network fetchers (injectable for offline tests)
# ---------------------------------------------------------------------------


def _fetch_pbp(game_id: str, league_id: str = "00") -> dict:
    """Fetch raw play-by-play v3 payload from stats.nba.com.

    Args:
        game_id: Ten-character NBA game identifier (e.g. ``"0022200001"``).
        league_id: League identifier (``"00"`` = NBA, ``"20"`` = G-League).
            Note: ``nba_stats_playbyplayv3`` does not expose ``league_id``
            directly; the parameter is accepted for API symmetry.

    Returns:
        Raw ``dict`` from ``nba_stats_playbyplayv3``.
    """
    from sportsdataverse.nba.nba_stats import nba_stats_playbyplayv3

    return nba_stats_playbyplayv3(game_id=game_id, return_parsed=False)


#: A free throw of a trip: ``subType`` "Free Throw 1 of 2", "Free Throw Flagrant 2 of 2", "Free Throw Clear
#: Path 1 of 2", and the rare "Free Throw Technical 1 of 2" (a single "Free Throw Technical" has no
#: "N of M" and is never a trip).
_FT_TRIP_RE = re.compile(r"Free Throw (?:[A-Za-z][A-Za-z ]*? )?(\d+) of (\d+)")


def _ft_trips(tick: "list[dict[str, Any]]") -> "list[list[dict[str, Any]]]":
    """One tick's free-throw trips: each shooter's "N of M" attempts (M >= 2) in ``action_number``
    order, split where the attempt number does not rise or the trip size changes."""
    by_shooter: "defaultdict[Any, list[tuple[int, int, dict[str, Any]]]]" = defaultdict(list)
    for r in tick:
        m = _FT_TRIP_RE.fullmatch(r["sub_type"] or "")
        if m and int(m[2]) >= 2:
            by_shooter[r["person_id"]].append((int(m[1]), int(m[2]), r))
    trips: "list[list[dict[str, Any]]]" = []
    for fts in by_shooter.values():
        fts.sort(key=lambda t: t[2]["action_number"])
        prev: "tuple[int, int] | None" = None
        for n, of, r in fts:
            if prev is None or of != prev[1] or n <= prev[0]:
                trips.append([])  # the attempt count starts again: a new trip
            trips[-1].append(r)
            prev = (n, of)
    return trips


def _sub_before_last_ft(df: pl.DataFrame) -> "dict[int, int]":
    """Named repair ``sub_before_last_ft``: ``{payload_position: anchor action_id}`` for each moved sub.

    The scorer may type a substitution between the free throws of one trip (legal: a sub enters
    before the last free throw), so its ``action_number`` sits between the trip's first and last
    FT, while its ``action_id`` places it after the trip. ``gamerotation`` puts the new player on
    the floor for the last FT (0022100001, 1st 5:13). Inside one (period, clock) tick, such a sub
    moves to just before the trip's last FT; a sub the ``action_id`` order already puts there stays.
    A shooter's free throws in one tick split into trips where the attempt number starts again,
    and a sub two trips could claim goes before the earlier one. A payload without ``subType``
    has no trips to repair.
    """
    cols = ["payload_position", "period", "clock", "event_type", "sub_type", "action_number", "_order_id", "person_id"]
    if any(c not in df.columns for c in cols):
        return {}
    ticks: "defaultdict[tuple[Any, Any], list[dict[str, Any]]]" = defaultdict(list)
    for r in df.select(cols).to_dicts():
        ticks[(r["period"], r["clock"])].append(r)
    moves: "dict[int, int]" = {}
    for tick in ticks.values():
        for trip in _ft_trips(tick):
            first, last = trip[0], trip[-1]
            for r in tick:
                if (
                    r["event_type"] == "substitution"
                    and first["action_number"] < r["action_number"] < last["action_number"]
                    and r["_order_id"] > last["_order_id"]
                ):
                    pos = r["payload_position"]
                    moves[pos] = min(moves.get(pos, last["_order_id"]), last["_order_id"])
    return moves


def _putback_reb_before_make(df: pl.DataFrame) -> dict[int, int]:
    """Named repair ``putback_reb_before_make``: ``{payload_position: anchor action_id}`` for each moved rebound.

    On a putback the scorer types the offensive rebound before the basket, but ``action_id`` can
    place the rebound after it (WNBA 1042000304, 2nd 3:45: McCoughtry's putback layup is
    ``actionId`` 147 / ``actionNumber`` 205, her rebound 148 / 204). A rebound moves to just before
    the shot when its nearest earlier shot by ``action_id`` (a field goal attempt, or a free throw
    that is not a technical) is the same player's made shot in the same (period, clock) tick, and
    its ``action_number`` is lower than that shot's. Where both orders agree it changes nothing. A
    2026-12-03 scan of every season in the hoopR / wehoop v3 raw stores found 4 such rows (WNBA 2020
    x3, NBA 2016 x1).
    """
    cols = ["payload_position", "period", "clock", "event_type", "action_number", "_order_id", "person_id"]
    if any(c not in df.columns for c in cols):
        return {}
    text = [pl.col(c).cast(pl.Utf8).fill_null("") for c in ("sub_type", "description") if c in df.columns]
    technical = pl.concat_str(text).str.contains("(?i)technical") if text else pl.lit(False)
    rows = (
        df.select(*cols, technical.alias("_technical"))
        .sort("_order_id", "action_number", "payload_position")
        .to_dicts()
    )
    moves: dict[int, int] = {}
    shot: dict[str, Any] | None = None
    for r in rows:
        if (
            r["event_type"] == "rebound"
            and shot is not None
            and shot["event_type"] == "made_shot"
            and None not in (r["person_id"], r["clock"], r["action_number"], shot["action_number"])
            and (shot["person_id"], shot["period"], shot["clock"]) == (r["person_id"], r["period"], r["clock"])
            and r["action_number"] < shot["action_number"]
        ):
            moves[r["payload_position"]] = shot["_order_id"]
        if r["event_type"] in ("made_shot", "missed_shot") or (r["event_type"] == "free_throw" and not r["_technical"]):
            shot = r
    return moves


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def nba_enhanced_pbp(
    game_id: str,
    league_id: str = "00",
    *,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, pd.DataFrame]:
    """Fetch and parse enhanced v3 play-by-play for a single game.

    Combines a live network call to ``nba_stats_playbyplayv3`` with
    :func:`enhanced_pbp_from_payload` to return a fully normalized
    play-by-play DataFrame.

    Args:
        game_id: Ten-character NBA game identifier (e.g. ``"0022200001"``).
        league_id: League identifier (default ``"00"`` for NBA).  In Phase 1,
            ``playbyplayv3`` and ``boxscoretraditionalv3`` have no ``league_id``
            parameter, so a non-``"00"`` value does not change the pbp or
            boxscore output.  Only ``nba_gamerotation`` (used by
            :func:`~sportsdataverse.nba.nba_lineups.nba_on_court`) forwards
            ``league_id``.  Full WNBA/G-League support is a later phase.
        return_as_pandas: If ``True``, return a :class:`pandas.DataFrame`
            instead of :class:`polars.DataFrame`.

    Returns:
        Polars (or pandas) DataFrame with schema ``ENHANCED_PBP_SCHEMA``.
        Empty or malformed payloads return a zero-row frame (never raises).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_enhanced_pbp import nba_enhanced_pbp
            df = nba_enhanced_pbp("0022200001")
            print(df.shape, df.schema["game_id"])

        Pandas output::

            df_pd = nba_enhanced_pbp("0022200001", return_as_pandas=True)
            print(type(df_pd))

        See Also:
            * `nba_pbp_constants`_ -- schemas and helper functions
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _nba_pbp_constants: sportsdataverse.nba.nba_pbp_constants
        .. _nba_api: https://github.com/swar/nba_api
    """
    payload = _fetch_pbp(game_id, league_id)
    df = enhanced_pbp_from_payload(payload, league_id=league_id)
    if return_as_pandas:
        return df.to_pandas()
    return df


def enhanced_pbp_from_payload(payload: dict[str, Any], *, league_id: str = "00") -> pl.DataFrame:
    """Ingest, normalize, classify, and order v3 play-by-play actions.

    Flattens ``payload["game"]["actions"]``, snake-cases columns via
    ``underscore()``, parses ``seconds_remaining`` from ISO 8601 clock,
    casts ID columns to their canonical dtypes, derives ``event_type``
    string slugs via ``ACTION_TYPE_EVENT``, adds boolean ``is_*`` event
    flag columns, and assigns a deterministic ``order_index`` via the event-order
    policy: ``period asc → seconds_remaining desc → action_id asc``, plus two named
    repairs, each named in the moved row's ``order_repair``: ``sub_before_last_ft`` (a
    substitution typed between a trip's free throws sorts just before its last one) and
    ``putback_reb_before_make`` (a player's rebound typed before their own putback, which
    ``action_id`` places after it, sorts just before the made shot).

    Args:
        payload: Raw ``playbyplayv3`` dict from stats.nba.com.
        league_id: League identifier (default ``"00"`` for NBA). Currently unused;
            reserved for G-League (``"20"``) and Summer League (``"15"``) support.

    Returns:
        Polars DataFrame with schema ``ENHANCED_PBP_SCHEMA``. Empty actions array
        returns a zero-row frame with the documented schema (never raises).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            import json
            with open("playbyplayv3.json") as f:
                payload = json.load(f)
            df = enhanced_pbp_from_payload(payload)
            print(df.shape, df.schema["game_id"])

        Filter by clock time::

            row = df.filter(pl.col("clock") == "PT08M24.00S").head(1)
            print(row["seconds_remaining"][0])  # ~504.0 seconds

        See Also:
            * `nba_pbp_constants`_ -- schemas and helper functions
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _nba_pbp_constants: sportsdataverse.nba.nba_pbp_constants
        .. _nba_api: https://github.com/swar/nba_api
    """
    actions = (((payload or {}).get("game") or {}).get("actions")) or []
    if not actions:
        return pl.DataFrame(schema=C.ENHANCED_PBP_SCHEMA)

    game_id = (payload.get("game") or {}).get("gameId") or payload.get("gameId")
    df = pl.DataFrame(actions, infer_schema_length=None).with_row_index("payload_position")

    # Snake-case columns; payload_position = raw actions[] order (sort tiebreak)
    df = df.rename({c: underscore(c) for c in df.columns})

    # Cast IDs and parse clock; add game_id
    df = df.with_columns(
        pl.lit(str(game_id)).alias("game_id"),
        pl.col("action_number").cast(pl.Int64),
        pl.col("period").cast(pl.Int64),
        pl.col("person_id").cast(pl.Int64),
        pl.col("team_id").cast(pl.Int64),
        C.iso_clock_to_seconds(pl.col("clock")).alias("seconds_remaining"),
    )

    # --- Task 3: event classification, flags, and total order ---

    # 1. event_type string slug via ACTION_TYPE_EVENT mapping
    df = df.with_columns(
        pl.col("action_type").cast(pl.Utf8).replace_strict(C.ACTION_TYPE_EVENT, default="other").alias("event_type"),
    )

    # 2. Boolean event-flag columns
    et = pl.col("event_type")
    df = df.with_columns(
        (et == "made_shot").alias("is_made_shot"),
        (et == "missed_shot").alias("is_missed_shot"),
        (et == "free_throw").alias("is_free_throw"),
        (et == "rebound").alias("is_rebound"),
        (et == "turnover").alias("is_turnover"),
        (et == "foul").alias("is_foul"),
        (et == "substitution").alias("is_substitution"),
        (et == "jump_ball").alias("is_jump_ball"),
        (et == "timeout").alias("is_timeout"),
        (et == "period").alias("is_period"),
    )

    return _event_order(df)


def _event_order(df: pl.DataFrame) -> pl.DataFrame:
    """Sort one game's actions into the event order and add ``order_index`` and ``order_repair``.

    Event-order policy (O-A, 2026-12-03): period asc → seconds_remaining desc → action_id asc (the
    provider's placement; action_number is the typing order), plus the named repairs
    ``sub_before_last_ft`` and ``putback_reb_before_make``, flagged in ``order_repair``. A payload
    without action_id orders on action_number. An event-type priority tiebreak was empirically
    DISPROVEN (worse pbpstats agreement): never add one. Expects ``payload_position`` (a unique row
    key, the last tiebreak) and drops it. ``sportsdataverse.basketball.espn_v3_placement`` also orders
    one game's published v3 release rows with it, since a release's ``order_index`` can predate a repair.
    """
    has_id = "action_id" in df.columns and df["action_id"].null_count() == 0
    df = df.with_columns((pl.col("action_id") if has_id else pl.col("action_number")).cast(pl.Int64).alias("_order_id"))
    sub_moves = _sub_before_last_ft(df)
    reb_moves = _putback_reb_before_make(df)  # rebounds, never subs: the two never move the same row
    moves = {**sub_moves, **reb_moves}
    repairs = dict.fromkeys(sub_moves, "sub_before_last_ft") | dict.fromkeys(reb_moves, "putback_reb_before_make")
    moved = pl.col("payload_position").is_in(list(moves))
    return (
        df.with_columns(
            pl.col("payload_position")
            .replace_strict(moves, default=pl.col("_order_id"), return_dtype=pl.Int64)
            .alias("_anchor"),
            # A moved row sorts just before its anchor (the last FT, or the made shot). Its
            # action_number is always below the anchor's too, so _tie only states that rule; it
            # never changes the order on its own.
            pl.when(moved).then(0).otherwise(1).alias("_tie"),
            pl.col("payload_position")
            .replace_strict(repairs, default=pl.lit(None, pl.Utf8), return_dtype=pl.Utf8)
            .alias("order_repair"),
        )
        .sort(
            ["period", "seconds_remaining", "_anchor", "_tie", "action_number", "payload_position"],
            descending=[False, True, False, False, False, False],
        )
        .with_row_index("order_index")
        .with_columns(pl.col("order_index").cast(pl.Int64))
        .drop("payload_position", "_order_id", "_anchor", "_tie")
    )
