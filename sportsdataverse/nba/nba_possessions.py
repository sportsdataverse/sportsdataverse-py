"""NBA possession construction from enhanced play-by-play.

Consumes the enhanced PBP frame produced by
:func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload` and
emits one row per possession with offense/defense attribution and points.

Points are reconciled against the boxscore oracle (total possession points
per offense team == boxscore team points) for all three canonical fixture
games (0022100001, 0022200001, 0022300001).
"""

from __future__ import annotations

import json
import logging
import os
import re
from pathlib import Path
from typing import Callable, Dict, Mapping, Optional, Union

import pandas as pd
import polars as pl

from sportsdataverse import raw_source
from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.errors import RawStoreMissError
from sportsdataverse.nba.nba_possession_rules import (
    SHOT_KEYS,
    _pick_home_away,
    build_event_context,
    credit_defense_scoring,
    is_made_ft_row,
    is_possession_ending_event,
    is_real_rebound,
    is_rebound_logged_after_its_putback,
    is_technical_ft_row,
    rebound_can_set_offense,
    resolve_event_team,
)

logger = logging.getLogger(__name__)

# Columns added by attach_possession_lineups (the RAPM stint design matrix).
LINEUP_COLUMNS: list[str] = [f"off_player_{i}" for i in range(1, 6)] + [f"def_player_{i}" for i in range(1, 6)]

# Fraction of on-court rows that may have at least one null player slot before
# we treat the rotation payload as degraded. A healthy gamerotation produces
# ~0% null rows; a one-sided-missing payload produces ~100%. Threshold of 2%
# gives generous headroom while still catching the one-sided failure mode.
_ROTATION_NULL_TOLERANCE = 0.02  # >2% of actions missing a player slot => degraded rotation, fall back to pbp

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

POSSESSIONS_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Utf8,
    "period": pl.Int64,
    "possession_number": pl.Int64,
    "offense_team_id": pl.Int64,
    "defense_team_id": pl.Int64,
    "start_order_index": pl.Int64,
    "end_order_index": pl.Int64,
    "start_seconds_remaining": pl.Float64,
    "end_seconds_remaining": pl.Float64,
    "points": pl.Int64,
    "is_second_chance": pl.Boolean,
    "number_in_period": pl.Int64,
    "possession_start_type": pl.Utf8,
    "count_as_possession": pl.Boolean,
    # WP1 event detail (team-level counts within the possession)
    "fg2a": pl.Int64,
    "fg2m": pl.Int64,
    "fg3a": pl.Int64,
    "fg3m": pl.Int64,
    "fta": pl.Int64,
    "ftm": pl.Int64,
    "oreb": pl.Int64,
    "dreb": pl.Int64,
    "tov": pl.Int64,
}

#: Schema of the per-shooter companion frame from :func:`build_possession_shooting`.
POSSESSION_SHOOTING_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Utf8,
    "possession_number": pl.Int64,
    "player_id": pl.Int64,
    "team_id": pl.Int64,
    "fg2a": pl.Int64,
    "fg2m": pl.Int64,
    "fg3a": pl.Int64,
    "fg3m": pl.Int64,
    "fta": pl.Int64,
    "ftm": pl.Int64,
}

# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

_FT_NofN_RE = re.compile(r"(\d+)\s+of\s+(\d+)")

# G-League single-FT format: one free throw worth N points ("Free Throw 1PT",
# "Free Throw 2PT", "Free Throw 3PT").  Each event is a standalone FT trip and
# is therefore always the *last* (and only) FT of that trip.
_FT_GL_PT_RE = re.compile(r"Free Throw \d+\s*PT\b")


def _is_last_ft(sub_type: str) -> bool:
    """Return True if *sub_type* represents the final free throw of a trip.

    NBA/WNBA: matches ``'N of N'`` patterns where both numbers are equal —
    ``'Free Throw 2 of 2'``, ``'Free Throw 1 of 1'``, ``'Free Throw Flagrant
    3 of 3'``, etc.  ``'Free Throw Technical'`` does NOT match (no ``N of N``
    substring).

    G-League: also matches ``'Free Throw {N}PT'`` (``'Free Throw 1PT'``,
    ``'Free Throw 2PT'``, ``'Free Throw 3PT'`` — and the optional-space variant
    ``'Free Throw 2 PT'``, since the regex tolerates the space via ``\\s*``) —
    the G-League single-FT rule where one free throw is worth the value of the
    fouled shot.  These are standalone trips, so the event is always the last
    (and only) FT of its trip.
    """
    s = sub_type or ""
    if _FT_GL_PT_RE.search(s):
        return True
    m = _FT_NofN_RE.search(s)
    return bool(m and m.group(1) == m.group(2))


def _offense_from_events(
    events: list[dict],
    home_id: int,
    away_id: int,
) -> int:
    """Determine the offense team for a possession from its events.

    Priority: first scoring/shooting/rebound/turnover event with a
    non-empty ``location`` field (these are reliably attributed to the
    ball-holding team).  Falls back to any non-foul event with a
    ``location``.  Returns 0 if attribution is impossible (e.g.
    period-boundary-only groups).

    A TECHNICAL free throw is skipped in both passes: its ``location``
    reflects whoever benefits from the opponent's technical foul, not the
    team about to have the ball once play resumes, so it must not drive the
    group's offense attribution any more than it may seed
    :func:`_build_possession_groups`'s ``current_offense`` (same rationale,
    same real-fixture case — see that function's docstring/comment).

    A rebound that is a placeholder, or follows no missed shot or missed FT
    (``row["_offense_cue"]`` False, set by :func:`_build_possession_groups`),
    is skipped too: a team rebound after a shot-clock turnover or a made FT,
    a rebound after a steal, or an offensive rebound the pbp logs after its own
    putback. Its ``location`` is the team that just had the ball, and it opened
    possessions for the wrong team (the other team's basket then fell in that
    possession). Such a rebound decides the offense only when no other row of
    the group with a side (``location`` ``h`` / ``v``) can, a last-second
    heave, say: every other cue, a jump ball or a heave's ``other`` row
    included, is tried first.

    A ``violation`` row is skipped in the strict pass as well: the feed files
    an offensive violation as a turnover, so a ``violation`` row is the
    defense's (delay of game, kicked ball). Four NBA 2025-26 end-of-period
    groups (a delay of game, then the other team's heave and team rebound)
    gave the defense the possession.
    """
    scoring_types = frozenset(("made_shot", "missed_shot", "free_throw", "turnover", "rebound"))
    non_foul_types = frozenset(("foul", "period", "timeout", "substitution"))
    for strict in (True, False):
        for wanted in (scoring_types, None):
            cues = [
                ev
                for ev in events
                if not (ev.get("event_type") == "free_throw" and is_technical_ft_row(ev))
                and ((ev.get("_offense_cue", True) and ev.get("event_type") != "violation") or not strict)
            ]
            for ev in cues:
                et = ev.get("event_type") or ""
                loc = ev.get("location") or ""
                if loc in ("h", "v") and (et in wanted if wanted else et not in non_foul_types):
                    return home_id if loc == "h" else (away_id if loc == "v" else 0)
    return 0


def _ft_made(ev: dict) -> bool:
    """A made free throw carries a real score string (same signal as boundary detection)."""
    return is_made_ft_row(ev)


def _event_detail(
    events: list[dict],
    offense: int,
    home_id: int,
    away_id: int,
) -> dict[str, int]:
    """Team-level counting-stat detail for one possession group, offense-filtered.

    Every count is filtered to the event's *resolved* team
    (:func:`~sportsdataverse.nba.nba_possession_rules.resolve_event_team`):
    ``fg2*``/``fg3*``/``fta``/``ftm`` only count when the shot/FT's team ==
    ``offense``; ``tov`` only counts a turnover whose team == ``offense``.
    This keeps ``points == 2*fg2m + 3*fg3m + ftm`` exact now that technical
    FTs are ordinary inline events: a DEFENSE technical FT shooter is present
    in the group but its team != offense, so it is not counted here;
    :func:`_assemble` credits it, points and shots, to that team's next
    possession (:func:`~sportsdataverse.nba.nba_possession_rules.credit_defense_scoring`).
    The one league where the identity does not hold
    is the G League from 2019-20 (``rules/nbagl.yaml``
    ``nbagl-2020-single-free-throw``): a single ``'Free Throw 2PT'`` /
    ``'3PT'`` attempt counts ``fta = ftm = 1`` but is worth 2 or 3 points.
    ``points`` is a score DELTA (see :func:`_assemble`), so it is right either
    way; only ``ftm`` is an attempt count there, never a point count
    (``tests/nbagl/test_nbagl_engine.py::test_nbagl_single_free_throw_points_come_from_the_score``).

    ``oreb``/``dreb`` additionally require the rebound to be a *real* rebound
    (``ev.get("_is_real_rebound", True)`` — the placeholder-exclusion flag
    :func:`_build_possession_groups` annotates during the scan via
    :func:`~sportsdataverse.nba.nba_possession_rules.is_real_rebound`):
    ``oreb`` counts real rebounds whose resolved team == ``offense``; ``dreb``
    counts real rebounds whose resolved team is nonzero and != ``offense``.

    Args:
        events: The possession group's event rows (row-dicts from
            ``enhanced_pbp.to_dicts()``), rebound rows carrying the
            ``_is_real_rebound`` annotation from the scan.
        offense: Resolved offense team ID for this possession (0 if
            unattributable at the time of the call — see
            :func:`build_possessions`, which resolves ``offense`` via
            delta-attribution before calling this helper).
        home_id: Home team ID.
        away_id: Away team ID.

    Returns:
        Dict with keys ``fg2a, fg2m, fg3a, fg3m, fta, ftm, oreb, dreb, tov``
        (all ``int`` counts for this possession group).
    """
    d = {
        "fg2a": 0,
        "fg2m": 0,
        "fg3a": 0,
        "fg3m": 0,
        "fta": 0,
        "ftm": 0,
        "oreb": 0,
        "dreb": 0,
        "tov": 0,
    }
    for ev in events:
        et = ev.get("event_type") or ""
        team = resolve_event_team(ev, home_id, away_id)
        if et in ("made_shot", "missed_shot"):
            if offense == 0 or team != offense:
                continue
            three = int(ev.get("shot_value") or 0) == 3
            d["fg3a" if three else "fg2a"] += 1
            if et == "made_shot":
                d["fg3m" if three else "fg2m"] += 1
        elif et == "free_throw":
            if offense == 0 or team != offense:
                continue
            d["fta"] += 1
            if _ft_made(ev):
                d["ftm"] += 1
        elif et == "turnover":
            if offense == 0 or team != offense:
                continue
            d["tov"] += 1
        elif et == "rebound":
            if not ev.get("_is_real_rebound", True):
                continue
            if team == 0:
                continue
            if offense != 0 and team == offense:
                d["oreb"] += 1
            elif team != offense:
                d["dreb"] += 1
    return d


def _shooting_rows(events: list[dict], game_id: str, poss_num: int, home_id: int, away_id: int) -> list[dict]:
    """Per-shooter shooting lines for one possession group (person_id-attributed events only).

    Companion to :func:`_event_detail`: instead of one team-level row per
    possession, emits one row per distinct shooter (``person_id``) who
    attempted a shot or free throw during the possession's events. Reuses the
    ``shot_value`` 2/3 split convention and the :func:`_ft_made` score-string
    signal for free-throw makes. Unlike :func:`_event_detail`, ALL shooters
    are kept regardless of resolved team — a defense technical FT shooter
    (excluded from the team-level columns) still appears here with its own
    ``team_id``.

    Args:
        events: The possession group's event rows (row-dicts from
            ``enhanced_pbp.to_dicts()``).
        game_id: The game identifier to stamp onto each output row.
        poss_num: The 1-indexed possession number to stamp onto each output row.
        home_id: Home team ID (for :func:`resolve_event_team`).
        away_id: Away team ID (for :func:`resolve_event_team`).

    Returns:
        List of row-dicts (one per shooter), each with keys ``game_id``,
        ``possession_number``, ``player_id``, ``team_id``, and the six
        shooting-count keys ``fg2a, fg2m, fg3a, fg3m, fta, ftm``. Events with
        ``person_id == 0`` (unattributable to a shooter) are skipped — they
        still count toward the team-level :func:`_event_detail` totals but
        cannot be attributed to a player here.
    """
    by_shooter: dict[int, dict[str, int]] = {}
    for ev in events:
        et = ev.get("event_type") or ""
        if et not in ("made_shot", "missed_shot", "free_throw"):
            continue
        pid = int(ev.get("person_id") or 0)
        if pid == 0:
            continue
        s = by_shooter.setdefault(
            pid,
            {
                "team_id": resolve_event_team(ev, home_id, away_id),
                "fg2a": 0,
                "fg2m": 0,
                "fg3a": 0,
                "fg3m": 0,
                "fta": 0,
                "ftm": 0,
            },
        )
        if et == "free_throw":
            s["fta"] += 1
            if _ft_made(ev):
                s["ftm"] += 1
        else:
            three = int(ev.get("shot_value") or 0) == 3
            s["fg3a" if three else "fg2a"] += 1
            if et == "made_shot":
                s["fg3m" if three else "fg2m"] += 1
    return [{"game_id": game_id, "possession_number": poss_num, "player_id": pid, **s} for pid, s in by_shooter.items()]


def _resolve_teams(df: pl.DataFrame) -> tuple[int, int]:
    """Return ``(home_team_id, away_team_id)`` from the PBP frame.

    Counts the non-zero ``team_id`` rows filed under each side (``location`` ``'h'`` / ``'v'``)
    and takes the pair of two different teams with the most rows on their own sides
    (:func:`~sportsdataverse.nba.nba_possession_rules._pick_home_away`: ties go to the smaller
    id, and a side with no pair of different teams is ``0``, which :func:`_assemble` turns into
    an empty frame).

    The feed sometimes files a row under the wrong side: in ``0029600879`` (1996-97 MIA @ CHH)
    one Heat steal carries ``location='h'``. Taking the first of each side's unique ids (an
    order polars does not promise) picked the Heat as home, so home and away were the same team
    and every possession went to the Heat.
    """
    counts = (
        df.filter(pl.col("location").is_in(["h", "v"]) & (pl.col("team_id") != 0)).group_by("location", "team_id").len()
    )
    by_side: dict[str, dict[int, int]] = {"h": {}, "v": {}}
    for loc, team, n in counts.iter_rows():
        by_side[loc][int(team)] = int(n)
    return _pick_home_away(by_side)


def _possession_start_type(
    prev_end_row: Optional[dict],
    prev_rows: Optional[list[dict]],
    cur_rows: list[dict],
) -> str:
    """Coarse pbpstats ``possession_start_type`` (``possession.py:206-242``; no shot-type buckets).

    ``OffDeadball``: period start / team rebound / dead-ball turnover /
    unresolved. ``OffTimeout``: a timeout at the possession boundary (see below).
    ``OffMadeShot`` / ``OffMissedShot``: prior boundary was a made shot-or-FT /
    a player defensive rebound. ``OffLiveBallTurnover``: prior boundary was a steal.

    **Timeout rule (pbpstats ``possession_has_timeout`` /
    ``previous_possession_has_timeout``, ``possession.py:146-191``).** A timeout
    does NOT unconditionally make the next possession ``OffTimeout``; only a
    timeout *at the boundary* does. Faithfully:

    * **Previous possession** — counts only when the timeout's clock equals THIS
      possession's start time (i.e. it was called as the ball changed hands), and
      the timeout is not sandwiched before a same-clock non-technical free throw.
    * **Current possession** — a timeout not at the possession's end time counts
      (again excluding the FT sandwich); a timeout AT the end time counts only if a
      real turnover follows at the same clock (call timeout, then turn it over).

    The earlier "any timeout row anywhere in either possession" shortcut
    over-fired: a timeout called mid-possession, far from either boundary, wrongly
    relabelled the next possession ``OffTimeout`` and erased its real start type.
    Measured against the pbpstats-live oracle on the three committed fixtures, that
    accounted for the largest single mismatch family (~20 possessions/game); see
    ``tests/nba/test_nba_play_context_oracle.py``.

    Real-fixture verification note: the v3 feed's ``"STEAL"`` text does NOT
    live on the ``Turnover``-type row's own ``description`` (verified against
    all three canonical fixtures -- zero ``event_type == "turnover"`` rows
    contain ``"steal"``). It lives on a *companion* row sharing the same
    ``action_number`` with an empty ``actionType`` (``event_type == "other"``,
    e.g. ``"Nwora STEAL (1 STL)"``). Because the turnover row is itself the
    boundary event that flushes the previous possession group, that companion
    row always lands as the first row of the NEXT group -- i.e. ``cur_rows``,
    not ``prev_end_row``. The steal signal is therefore read from
    ``cur_rows`` (``.casefold()`` applied for case-insensitivity), not from
    ``prev_end_row``'s own description.
    """

    def _clock(row: dict) -> float:
        return float(row.get("seconds_remaining") or 0.0)

    def _is_ft_sandwich(nxt: Optional[dict], timeout_clock: float, *, exclude_technical: bool) -> bool:
        """pbpstats: skip a timeout that sits before/between the FTs of one trip.

        pbpstats applies this exclusion ASYMMETRICALLY (``possession.py``):

        * ``possession_has_timeout`` (154-159) checks
          ``and not next_event.is_technical_ft`` -- a timeout before a same-clock
          *technical* FT is NOT a sandwich, so it still counts as a real timeout.
        * ``previous_possession_has_timeout`` (185-189) omits that clause -- a
          same-clock FT of ANY kind (technical included) IS a sandwich and
          suppresses the timeout.

        ``exclude_technical`` selects between the two: ``True`` for the
        current-possession call (technical FT is not a sandwich), ``False`` for
        the previous-possession call (any same-clock FT is a sandwich).
        """
        if nxt is None or (nxt.get("event_type") or "") != "free_throw":
            return False
        if exclude_technical and is_technical_ft_row(nxt):
            return False
        return _clock(nxt) == timeout_clock

    def _previous_possession_has_timeout(rows: Optional[list[dict]], start_time: float) -> bool:
        rows = rows or []
        for i, r in enumerate(rows):
            if (r.get("event_type") or "") != "timeout" or _clock(r) != start_time:
                continue
            # the event after a boundary timeout is the first row of THIS possession
            nxt = rows[i + 1] if i + 1 < len(rows) else (cur_rows[0] if cur_rows else None)
            # previous-possession sandwich test: any same-clock FT suppresses (no
            # technical carve-out -- pbpstats possession.py:185-189).
            if not _is_ft_sandwich(nxt, _clock(r), exclude_technical=False):
                return True
        return False

    def _possession_has_timeout(rows: list[dict], end_time: float) -> bool:
        for i, r in enumerate(rows):
            if (r.get("event_type") or "") != "timeout":
                continue
            clock = _clock(r)
            if clock != end_time:
                nxt = rows[i + 1] if i + 1 < len(rows) else None
                # current-possession sandwich test keeps pbpstats' technical carve-out.
                if not _is_ft_sandwich(nxt, clock, exclude_technical=True):
                    return True
            else:
                # timeout at the end of the possession: only a same-clock turnover
                # after it means the timeout actually started the next possession.
                # pbpstats also requires ``not is_no_turnover`` here (possession.py:169-173),
                # but that guards a stats_nba "No Turnover" placeholder event; the v3/cdn
                # feed types turnovers by actionType and emits no such row, so the plain
                # event_type test is exact for this feed.
                for later in rows[i + 1 :]:
                    if (later.get("event_type") or "") == "turnover" and _clock(later) == clock:
                        return True
        return False

    if prev_end_row is None:
        return "OffDeadball"
    if cur_rows:
        start_time = _clock(cur_rows[0])
        end_time = _clock(cur_rows[-1])
        if _possession_has_timeout(cur_rows, end_time) or _previous_possession_has_timeout(prev_rows, start_time):
            return "OffTimeout"
    et = prev_end_row.get("event_type") or ""
    if et in ("made_shot", "free_throw"):
        return "OffMadeShot"
    if et == "rebound":
        # pbpstats calls a TEAM rebound a dead-ball start (``player1_id == 0``,
        # possession.py:225-227). On the v3 feed a team rebound does NOT set
        # ``person_id`` to 0 -- it stuffs the TEAM id into ``person_id`` and sets
        # ``team_id`` to 0 (e.g. action 109 of 0022100001: "Nets Rebound",
        # person_id=1610612751, team_id=0). So ``person_id != 0`` is NOT a
        # player test: it is true for every team rebound too, which mislabelled
        # them ``OffMissedShot``. ``team_id`` is the reliable discriminator --
        # verified across all three committed fixtures: every ``team_id == 0``
        # rebound carries a team id in ``person_id`` (20/19/19) and every
        # ``team_id != 0`` rebound carries a real player id (98/67/75).
        return "OffMissedShot" if int(prev_end_row.get("team_id") or 0) != 0 else "OffDeadball"
    if et == "turnover":
        has_steal = any("steal" in (r.get("description") or "").casefold() for r in cur_rows or [])
        return "OffLiveBallTurnover" if has_steal else "OffDeadball"
    return "OffDeadball"


def _forward_fill_scores(rows: list) -> None:
    """Stamp a running ``_home`` / ``_away`` score onto every pbp row, in place.

    Two payload dialects exist and they disagree about what a NON-scoring row
    reports. Modern games (2018+) carry the running total on every row; older
    ones leave it as the literal string ``"0"`` on rebounds, misses and
    substitutions, populating it only on scoring rows.

    ``"0"`` is a truthy string, so accepting any non-empty value let those rows
    reset the running score to zero. Possession points are a score DIFFERENCE,
    so differencing against a collapsed score produced possessions worth up to
    +/-140 points -- around 40% of pre-2018 possessions -- and wrecked the RAPM
    fit built on them (response std 38.7 vs 1.2 on modern seasons) while leaving
    modern seasons untouched.

    A basketball score never decreases, so a backward step is ignored. That
    resolves both dialects without having to detect which one a game is in.
    """
    last_home = 0
    last_away = 0
    for row in rows:
        sh = (row.get("score_home") or "").strip()
        sa = (row.get("score_away") or "").strip()
        if sh:
            value = int(sh)
            if value >= last_home:
                last_home = value
        if sa:
            value = int(sa)
            if value >= last_away:
                last_away = value
        row["_home"] = last_home
        row["_away"] = last_away


def _count_as_possession(
    prev_poss_end_seconds: float,
    end_seconds: float,
    group_rows: list[dict],
    rows_after_in_period: list[dict],
) -> bool:
    """pbpstats ``count_as_possession`` (``enhanced_pbp_item.py:180-208``).

    A possession STARTING with <=2s left in the period counts only if a made
    FT or made FG occurs before the period ends.

    The possession's *start* reference is ``prev_poss_end_seconds`` — the
    ``seconds_remaining`` of the event that ended the PREVIOUS possession, i.e.
    the moment the ball changed hands (period start → a large sentinel). This
    is the faithful port of pbpstats, whose salvage branch walks ``prev_event``
    back to the previous possession-ending event and tests
    ``prev_event.seconds_remaining > 2`` (``enhanced_pbp_item.py:194-197``) —
    NOT the current possession's own first-event clock. A possession whose
    first event is already inside the final 2s (e.g. a defensive rebound of a
    last-second miss) still counts as a real possession as long as it *started*
    (the ball changed hands) with >2s on the clock. Passing the group's own
    first-event seconds here (the prior bug) under-counted exactly those
    end-of-period possessions relative to the pbpstats-live oracle.

    Deliberate divergence: the salvage scan here is scoped to the same period
    (``rows_after_in_period`` stops at the period boundary); pbpstats' own
    ``next_event`` walk is unscoped and could in principle look past a period
    boundary. Documented trade-off, not a bug.
    """
    if end_seconds > 2.0 or prev_poss_end_seconds > 2.0:
        return True
    for r in list(group_rows) + list(rows_after_in_period):
        if (r.get("event_type") or "") in ("free_throw", "made_shot"):
            return True
    return False


# ---------------------------------------------------------------------------
# Core possession builder
# ---------------------------------------------------------------------------

# Event types that reliably indicate which team is on offense (shot attempts and
# turnovers).  Administrative events such as ``"other"`` (Delay of Game),
# ``"jump_ball"``, ``"replay"``, and ``"foul"`` carry a ``location`` but do NOT
# tell us who is shooting, so they must not seed ``current_offense`` — doing so
# mis-labels the subsequent rebound as offensive or defensive.
_OFFENSE_SEEDING_TYPES = frozenset(("missed_shot", "made_shot", "free_throw", "turnover"))


def _build_possession_groups(
    rows: list[dict],
    home_id: int,
    away_id: int,
) -> list[tuple[list[dict], bool, int]]:
    """Partition sorted PBP rows into possession groups (pbpstats-faithful).

    Boundary decisions are fully delegated to the rule dispatcher
    :func:`~sportsdataverse.nba.nba_possession_rules.is_possession_ending_event`
    (built on a per-game :class:`~sportsdataverse.nba.nba_possession_rules.EventContext`),
    which folds in the and-1 / away-from-play / transition-take / inbound FT
    exceptions and the rare jump-ball-changes-possession case. Rebound rows
    are annotated in-place with ``row["_is_real_rebound"]`` (the placeholder
    exclusion from :func:`~sportsdataverse.nba.nba_possession_rules.is_real_rebound`)
    so downstream consumers (:func:`_event_detail`'s ``oreb``/``dreb``) don't
    have to recompute it. Technical free throws are ordinary inline events —
    the dispatcher's free-throw branch already returns False for them via
    ``is_technical_ft_row`` inside ``ft_ends_possession``, so no separate
    isolation is needed.

    Returns a list of ``(events, is_second_chance, offense_team_id)`` tuples.
    Groups with ``offense_team_id == 0`` have no attributable offense and
    are excluded from point counting (but included for score-tracking).
    """
    groups: list[tuple[list[dict], bool, int]] = []
    current: list[dict] = []
    is_sc = False
    current_offense = 0
    prev_period: Optional[int] = None
    deferred = False  # the boundary waits one row (a rebound logged after its putback)

    def _flush() -> None:
        nonlocal current, is_sc, current_offense
        if current:
            off = _offense_from_events(current, home_id, away_id)
            groups.append((current, is_sc, off))
        current = []
        is_sc = False
        current_offense = 0

    ctx = build_event_context(rows)

    for i, row in enumerate(rows):
        et = row.get("event_type") or ""
        loc = row.get("location") or ""
        period: int = row.get("period") or 0

        # Period change → flush current possession
        if prev_period is not None and period != prev_period:
            _flush()
        prev_period = period

        # Annotate rebound rows with the real-rebound placeholder-exclusion
        # verdict once here, so both this scan's second-chance flagging and
        # _event_detail's oreb/dreb attribution read the same computed value.
        if et == "rebound":
            row["_is_real_rebound"] = is_real_rebound(ctx, i)
            row["_offense_cue"] = rebound_can_set_offense(ctx, i)

        current.append(row)

        # Track offense team: only shot attempts and turnovers seed this —
        # administrative events (``"other"``, ``"foul"``, ``"jump_ball"``,
        # ``"replay"``) carry a location but do not identify the offensive team,
        # so they must be excluded to avoid mis-classifying the subsequent
        # rebound as offensive vs defensive. A TECHNICAL free throw is also
        # excluded here even though it belongs to the ordinary ``"free_throw"``
        # event category -- its shooter is whoever benefits from the opponent's
        # technical foul, not the team about to have the ball once play resumes.
        # Since techs are no longer isolated into their own group, seeding from
        # one would mislabel the real shot/rebound that follows (verified
        # against a real fixture case: a tech FT wrongly seeding the opposing
        # team, causing the next team's own missed shot + defensive rebound to
        # be attributed to the tech-FT shooter's team instead).
        ev_team = home_id if loc == "h" else (away_id if loc == "v" else 0)
        can_seed = et in _OFFENSE_SEEDING_TYPES and not (et == "free_throw" and is_technical_ft_row(row))
        if current_offense == 0 and ev_team != 0 and can_seed:
            current_offense = ev_team

        # Second-chance flagging: a REAL offensive rebound extends the
        # possession (the dispatcher itself never treats it as a boundary,
        # since it only returns True for a rebound resolving to the DEFENSE).
        if et == "rebound" and row.get("_is_real_rebound", True):
            reb_team = resolve_event_team(row, home_id, away_id)
            if current_offense != 0 and reb_team != 0 and reb_team == current_offense:
                is_sc = True

        # A putback the pbp logs before its own offensive rebound (same team, same clock): the
        # rebound belongs to the possession the putback ends, so the boundary moves past it.
        row["_putback_rebound"] = deferred  # this row ends a putback's possession (for _assemble)
        ends = deferred or is_possession_ending_event(ctx, i, current_offense, home_id, away_id)
        deferred = ends and not deferred and is_rebound_logged_after_its_putback(rows, i + 1)
        if ends and not deferred:
            _flush()

    _flush()  # remaining events
    return groups


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def _assemble(enhanced_pbp: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Shared possession-construction pass: build both companion frames in one traversal.

    Does the full possession-group traversal exactly once — empty guards, home/away
    team resolution, score forward-fill, and the group loop — and emits both the
    team-level possession frame (:data:`POSSESSIONS_SCHEMA`) and the per-shooter
    companion frame (:data:`POSSESSION_SHOOTING_SCHEMA`) from it.
    :func:`build_possessions` and :func:`build_possession_shooting` are thin
    wrappers over this function's two return slots.

    Args:
        enhanced_pbp: Polars DataFrame with schema ``ENHANCED_PBP_SCHEMA`` (from
            :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`).
            An empty or malformed frame returns ``(empty_possessions,
            empty_shooting)`` — never raises.

    Returns:
        Tuple ``(possessions, shooting)`` — the first with schema
        :data:`POSSESSIONS_SCHEMA`, the second with schema
        :data:`POSSESSION_SHOOTING_SCHEMA`.
    """
    empty_poss = pl.DataFrame(schema=POSSESSIONS_SCHEMA)
    empty_shooting = pl.DataFrame(schema=POSSESSION_SHOOTING_SCHEMA)

    if enhanced_pbp is None or enhanced_pbp.height == 0:
        return empty_poss, empty_shooting

    try:
        home_id, away_id = _resolve_teams(enhanced_pbp)
    except Exception:
        return empty_poss, empty_shooting

    if home_id == 0 or away_id == 0:
        return empty_poss, empty_shooting

    try:
        game_id: str = str(enhanced_pbp["game_id"][0])
    except Exception:
        return empty_poss, empty_shooting

    # Sort by order_index and convert to row-dicts for imperative traversal
    rows = enhanced_pbp.sort("order_index").to_dicts()

    _forward_fill_scores(rows)

    groups = _build_possession_groups(rows, home_id, away_id)

    # Per-period last-row index, for count_as_possession's period-scoped salvage scan.
    # rows[i]["order_index"] == i (the frame is sorted by order_index before to_dicts()),
    # so this can be sliced by plain list index.
    period_end_index: dict[int, int] = {}
    for idx, r in enumerate(rows):
        period_end_index[int(r.get("period") or 0)] = idx

    # Build output rows with score-delta points
    prev_home = 0
    prev_away = 0
    records: list[dict] = []
    shooting: list[dict] = []
    poss_num = 0

    # possession_start_type context: tracked across EVERY group (including ones
    # dropped for lacking an attributable offense) so a timeout/turnover inside
    # a dropped group still informs the next emitted possession's start type —
    # this reflects true event chronology, not output chronology.
    prev_end_row: Optional[dict] = None
    prev_group_rows: Optional[list[dict]] = None
    prev_group_period: Optional[int] = None
    # number_in_period resets on the period of the last EMITTED record (dropped
    # groups don't consume a slot in the per-period possession count).
    prev_record_period: Optional[int] = None
    number_in_period = 0
    # (record index, defense team, defense score delta, defense shot counts): see credit_defense_scoring
    carries: list[tuple[int, int, int, dict[str, int]]] = []

    for events, is_sc, offense in groups:
        end_home: int = events[-1]["_home"]
        end_away: int = events[-1]["_away"]
        # the row that ended the possession, for the next one's start type: a putback, not the
        # rebound the pbp logs after it
        ender = events[-2] if events[-1].get("_putback_rebound") else events[-1]
        cur_period = int(events[0].get("period") or 0)

        if prev_group_period is not None and cur_period != prev_group_period:
            start_type = "OffDeadball"
        else:
            start_type = _possession_start_type(prev_end_row, prev_group_rows, events)

        if offense == 0:
            # Unattributable group (no scoring/shooting/rebound/turnover event
            # to assign offense from — e.g. a standalone technical FT or an
            # opening tip-off group).  Never silently drop a score delta: if
            # the score moved inside this group, attribute the points to the
            # team whose score actually increased (delta direction), so total
            # points still reconcile.  If no score change, dropping it is fine.
            home_delta = end_home - prev_home
            away_delta = end_away - prev_away
            if home_delta <= 0 and away_delta <= 0:
                prev_home = end_home
                prev_away = end_away
                prev_end_row = ender
                prev_group_rows = events
                prev_group_period = cur_period
                continue
            offense = home_id if home_delta > 0 else away_id

        defense = away_id if offense == home_id else home_id
        start_ev = events[0]
        end_ev = events[-1]

        pts = (end_home - prev_home) if offense == home_id else (end_away - prev_away)

        poss_num += 1
        if prev_record_period is None or cur_period != prev_record_period:
            number_in_period = 1
        else:
            number_in_period += 1
        prev_record_period = cur_period

        start_seconds = float(start_ev.get("seconds_remaining") or 0.0)
        end_seconds = float(end_ev.get("seconds_remaining") or 0.0)
        end_idx = int(end_ev.get("order_index") or 0)
        period_last_idx = period_end_index.get(cur_period, end_idx)
        rows_after_in_period = rows[end_idx + 1 : period_last_idx + 1]
        # pbpstats-faithful count_as_possession start reference: the moment the
        # ball changed hands = the PREVIOUS possession-ending event's clock, not
        # this possession's own first-event clock. The first possession of a
        # period (no same-period predecessor) started at the period tip → a
        # large sentinel so it always counts (end_seconds > 2 dominates anyway).
        if prev_end_row is not None and prev_group_period == cur_period:
            prev_poss_end_seconds = float(prev_end_row.get("seconds_remaining") or 0.0)
        else:
            prev_poss_end_seconds = 720.0
        count_flag = _count_as_possession(prev_poss_end_seconds, end_seconds, events, rows_after_in_period)

        detail = _event_detail(events, int(offense), home_id, away_id)
        records.append(
            {
                "game_id": game_id,
                "period": int(start_ev.get("period") or 0),
                "possession_number": poss_num,
                "offense_team_id": int(offense),
                "defense_team_id": int(defense),
                "start_order_index": int(start_ev.get("order_index") or 0),
                "end_order_index": int(end_ev.get("order_index") or 0),
                "start_seconds_remaining": start_seconds,
                "end_seconds_remaining": end_seconds,
                "points": int(pts),
                "is_second_chance": bool(is_sc),
                "number_in_period": number_in_period,
                "possession_start_type": start_type,
                "count_as_possession": count_flag,
                **detail,
            }
        )
        shooting.extend(_shooting_rows(events, game_id, poss_num, home_id, away_id))
        def_pts = (end_home - prev_home) if defense == home_id else (end_away - prev_away)
        def_shots = {k: v for k, v in _event_detail(events, defense, home_id, away_id).items() if k in SHOT_KEYS}
        if def_pts != 0 or any(def_shots.values()):
            carries.append((len(records) - 1, defense, def_pts, def_shots))

        prev_home = end_home
        prev_away = end_away
        prev_end_row = ender
        prev_group_rows = events
        prev_group_period = cur_period

    if not records:
        return empty_poss, empty_shooting
    credit_defense_scoring(records, carries)

    return (
        pl.DataFrame(records, schema=POSSESSIONS_SCHEMA),
        pl.DataFrame(shooting, schema=POSSESSION_SHOOTING_SCHEMA) if shooting else empty_shooting,
    )


def build_possessions(enhanced_pbp: pl.DataFrame) -> pl.DataFrame:
    """Build one row per possession from an enhanced play-by-play DataFrame.

    Consumes the output of
    :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`.
    Possession boundaries follow pbpstats-core rules: made field goal,
    turnover, defensive rebound, made last free throw of a trip, or end of
    period.  An offensive rebound extends the current possession and sets
    ``is_second_chance = True``.

    Points are the offense team's score delta over the possession, derived
    by forward-filling ``score_home`` / ``score_away`` and differencing at
    possession boundaries.  The sum of ``points`` per offense team is
    reconciled against the boxscore oracle for the three canonical fixture
    games.  A score by the defense inside a possession (a technical or
    flagrant free throw, or a basket a misplaced boundary puts there) is
    credited to the scoring team's next counted possession, so each team's
    possession points add up to its final score.

    Thin wrapper over :func:`_assemble`, which does the shared possession-group
    traversal once and also produces the per-shooter companion frame consumed
    by :func:`build_possession_shooting`.

    Args:
        enhanced_pbp: Polars DataFrame with schema
            ``ENHANCED_PBP_SCHEMA`` (from
            :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`).
            An empty or malformed frame returns a zero-row frame with
            ``POSSESSIONS_SCHEMA`` — never raises.

    Returns:
        Polars DataFrame with schema :data:`POSSESSIONS_SCHEMA`.  One row
        per possession, ordered by ``possession_number`` ascending.  Includes
        nine team-level event-detail count columns (``fg2a``, ``fg2m``,
        ``fg3a``, ``fg3m``, ``fta``, ``ftm``, ``oreb``, ``dreb``, ``tov``)
        computed by :func:`_event_detail` from the possession's events, each
        filtered to the offense team (except ``dreb``, which counts the
        defense's real rebounds).  ``points`` is the offense's score step over
        the possession plus any score the team made while on defense since
        its previous possession (a technical FT), which
        :func:`~sportsdataverse.nba.nba_possession_rules.credit_defense_scoring`
        credits to its next counted possession in the same period, shots and
        all; ``points == 2*fg2m + 3*fg3m + ftm`` holds except where a
        challenge posts points on a replay row with no made-shot row, and in
        the G League, where a single free throw can be worth 2 or 3 (see
        :func:`_event_detail`).  Also includes three pbpstats-parity
        columns from :func:`_possession_start_type` / :func:`_count_as_possession`:
        ``number_in_period`` (Int64, the flat ``possession_number`` reset to 1
        at the start of each period -- pbpstats' ``number``), ``possession_start_type``
        (Utf8, one of ``OffDeadball``/``OffTimeout``/``OffMadeShot``/
        ``OffMissedShot``/``OffLiveBallTurnover`` -- every period's first
        possession is ``OffDeadball``), and ``count_as_possession`` (Boolean,
        False only for a possession starting with <=2s left in the period
        with no made FT/FG salvaging it before the period ends).

    Example:
        Quick start::

            import json, pathlib
            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            from sportsdataverse.nba.nba_possessions import build_possessions

            payload = json.loads(pathlib.Path("playbyplayv3.json").read_text())
            pbp = enhanced_pbp_from_payload(payload)
            poss = build_possessions(pbp)
            print(poss.shape, poss.schema["offense_team_id"])

        Boxscore reconciliation check::

            import polars as pl
            pts = poss.group_by("offense_team_id").agg(pl.col("points").sum())
            print(pts)

        See Also:
            * `nba_api`_ -- reference Python client for stats.nba.com
            * `nflverse`_ -- analogous NFL possession engine

        .. _nba_api: https://github.com/swar/nba_api
        .. _nflverse: https://nflverse.nflverse.com
    """
    return _assemble(enhanced_pbp)[0]


def build_possession_shooting(enhanced_pbp: pl.DataFrame) -> pl.DataFrame:
    """Build the per-shooter companion frame from an enhanced play-by-play DataFrame.

    Companion to :func:`build_possessions`: instead of one team-level row per
    possession, emits one row per distinct shooter (``player_id``) per
    possession, with their own ``fg2a/fg2m/fg3a/fg3m/fta/ftm`` counts. Shares
    the same possession-group traversal as :func:`build_possessions` via
    :func:`_assemble` — the two frames are always built from a single
    consistent pass over the play-by-play. Consumed by WP2's luck-adjusted
    shooting response.

    Args:
        enhanced_pbp: Polars DataFrame with schema
            ``ENHANCED_PBP_SCHEMA`` (from
            :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`).
            An empty or malformed frame returns a zero-row frame with
            ``POSSESSION_SHOOTING_SCHEMA`` — never raises.

    Returns:
        Polars DataFrame with schema :data:`POSSESSION_SHOOTING_SCHEMA`. One
        row per ``(possession_number, player_id)`` pair. Events with
        ``person_id == 0`` are skipped (unattributable to a shooter — they
        still count toward :func:`build_possessions`' team-level totals).
        Per-possession sums of the six shooting columns match the
        corresponding :func:`build_possessions` columns exactly.

    Example:
        Quick start::

            import json, pathlib
            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            from sportsdataverse.nba.nba_possessions import build_possession_shooting

            payload = json.loads(pathlib.Path("playbyplayv3.json").read_text())
            pbp = enhanced_pbp_from_payload(payload)
            sh = build_possession_shooting(pbp)
            print(sh.shape, sh.schema["player_id"])

        Per-player shooting totals::

            import polars as pl
            totals = sh.group_by("player_id").agg(
                pl.col("fg3m").sum(), pl.col("ftm").sum()
            )
            print(totals.head())

        See Also:
            * `nba_api`_ -- reference Python client for stats.nba.com
            * `nflverse`_ -- analogous NFL possession engine

        .. _nba_api: https://github.com/swar/nba_api
        .. _nflverse: https://nflverse.nflverse.com
    """
    return _assemble(enhanced_pbp)[1]


# ---------------------------------------------------------------------------
# Task 3: on-court lineup attachment
# ---------------------------------------------------------------------------

#: Schema for the 10 lineup columns appended by :func:`attach_possession_lineups`.
_LINEUP_ATTACHMENT_SCHEMA: dict[str, pl.DataType] = {
    **{f"off_player_{i}": pl.Int64 for i in range(1, 6)},
    **{f"def_player_{i}": pl.Int64 for i in range(1, 6)},
}


#: Rows logged while the ball is dead. A substitution's own row still lists the five before the swap, and a timeout,
#: review or steal/block row (``other``) is typed ahead of it, so none of them says who plays the possession.
_BEFORE_LIVE_EVENTS = ("substitution", "timeout", "replay", "period", "violation", "other")


def _lineup_actions(possessions: pl.DataFrame, enhanced_pbp: pl.DataFrame) -> list[int | None]:
    """Per possession, the ``action_number`` whose lineup plays it.

    The possession's first row that is not in :data:`_BEFORE_LIVE_EVENTS`; its first row when it has no other.
    """
    span = possessions.select(
        pl.col("start_order_index", "end_order_index").cast(pl.Int64), pl.int_range(pl.len()).alias("_row")
    )
    pbp = enhanced_pbp.select(
        pl.col("order_index", "action_number").cast(pl.Int64), pl.col("event_type").fill_null("")
    ).sort("order_index")
    live = pbp.filter(~pl.col("event_type").is_in(_BEFORE_LIVE_EVENTS)).select(
        pl.col("order_index").alias("_live"), pl.col("action_number").alias("_live_action")
    )
    return (
        span.join(
            pbp.select("order_index", "action_number").unique("order_index", keep="last"),
            left_on="start_order_index",
            right_on="order_index",
            how="left",
        )
        .sort("start_order_index")
        .join_asof(live, left_on="start_order_index", right_on="_live", strategy="forward")
        .sort("_row")
        .select(
            pl.when(pl.col("_live") <= pl.col("end_order_index"))
            .then(pl.col("_live_action"))
            .otherwise(pl.col("action_number"))
        )
        .to_series()
        .to_list()
    )


def attach_possession_lineups(
    possessions: pl.DataFrame,
    oncourt: pl.DataFrame,
    enhanced_pbp: pl.DataFrame,
    *,
    home_team_id: int,
) -> pl.DataFrame:
    """Attach the 5v5 on-court lineup to each possession (the RAPM stint matrix).

    For each possession, looks up the 10 players on court at its first live
    action, then splits them into ``off_player_1..5`` (offense) and
    ``def_player_1..5`` (defense) by comparing ``offense_team_id`` to
    *home_team_id*.  The rows logged before the ball is live (a substitution,
    a timeout, a review, the period marker) are passed over: they still list
    the player about to leave.  A possession with nothing else takes the
    lineup of its first row.

    The *oncourt* frame is home/away-keyed
    (``home_player_1..5`` / ``away_player_1..5``).  When ``offense_team_id``
    matches *home_team_id*, ``home_player_*`` become ``off_player_*`` and
    ``away_player_*`` become ``def_player_*``; otherwise the assignment is
    flipped.

    *home_team_id* MUST come from the canonical, deterministic
    :func:`~sportsdataverse.nba.nba_lineups.boxscore_home_away` — the **same**
    source the *oncourt* frame was built with.  Passing it explicitly avoids
    a non-deterministic home/away inference that could silently swap the
    whole game's offense/defense columns.

    Mapping ``order_index`` → ``action_number`` is done via the
    *enhanced_pbp* frame which carries both columns.

    Args:
        possessions: Output of :func:`build_possessions`.  Must contain
            ``start_order_index`` / ``end_order_index`` (Int64) and
            ``offense_team_id`` (Int64).
        oncourt: Output of
            :func:`~sportsdataverse.nba.nba_lineups.players_on_court_from_rotation`.
            Must contain ``action_number`` (Int64) and
            ``home_player_1..5`` / ``away_player_1..5`` (Int64).
        enhanced_pbp: The same enhanced PBP frame passed to both
            :func:`build_possessions` and
            :func:`~sportsdataverse.nba.nba_lineups.players_on_court_from_rotation`.
            Used for ``order_index``, ``action_number`` and ``event_type``.
        home_team_id: Integer team ID of the home team, from
            :func:`~sportsdataverse.nba.nba_lineups.boxscore_home_away`.

    Returns:
        The *possessions* frame with ten additional Int64 columns:
        ``off_player_1..5`` and ``def_player_1..5``.  Every row is populated
        (no nulls) when the on-court frame covers all actions.  Returns the
        possessions frame with null-filled lineup columns on genuinely
        empty/malformed input — never raises on empty input.  Real lookup or
        column errors (e.g. a renamed column) are NOT swallowed; they surface.

    Example:
        Quick start::

            import json, pathlib
            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            from sportsdataverse.nba.nba_lineups import (
                boxscore_home_away, parse_rotation_resultsets,
                players_on_court_from_rotation,
            )
            from sportsdataverse.nba.nba_possessions import (
                build_possessions, attach_possession_lineups,
            )

            root = pathlib.Path("tests/fixtures/nba_engine/0022200001")
            enh = enhanced_pbp_from_payload(json.loads((root / "playbyplayv3.json").read_text()))
            box = json.loads((root / "boxscoretraditionalv3.json").read_text())
            rot = parse_rotation_resultsets(json.loads((root / "gamerotation.json").read_text()))
            home, away = boxscore_home_away(box)
            oncourt = players_on_court_from_rotation(enh, rot, home_team_id=home, away_team_id=away)
            poss = attach_possession_lineups(build_possessions(enh), oncourt, enh, home_team_id=home)
            print(poss[["off_player_1", "def_player_1"]].head())

        See Also:
            * `nba_api`_ -- reference Python client for stats.nba.com
            * `hoopR`_ -- R package providing equivalent lineup utilities

        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    # Never-raise contract: ONLY genuinely empty/malformed input is tolerated.
    if possessions is None or possessions.height == 0:
        return (
            possessions.with_columns([pl.lit(None).cast(pl.Int64).alias(c) for c in _LINEUP_ATTACHMENT_SCHEMA])
            if possessions is not None
            else pl.DataFrame(schema={**POSSESSIONS_SCHEMA, **_LINEUP_ATTACHMENT_SCHEMA})
        )

    if oncourt is None or oncourt.height == 0 or enhanced_pbp is None or enhanced_pbp.height == 0:
        # Genuinely empty oncourt / pbp → null lineup columns (no source data).
        null_cols = [pl.lit(None).cast(pl.Int64).alias(c) for c in _LINEUP_ATTACHMENT_SCHEMA]
        return possessions.with_columns(null_cols)

    # ----------------------------------------------------------------------
    # Step 1: the action whose lineup each possession takes.
    # ----------------------------------------------------------------------
    lineup_actions = _lineup_actions(possessions, enhanced_pbp)

    # ----------------------------------------------------------------------
    # Step 2: build action_number → lineup dict from oncourt frame.
    # ----------------------------------------------------------------------
    home_cols = [f"home_player_{i}" for i in range(1, 6)]
    away_cols = [f"away_player_{i}" for i in range(1, 6)]
    action_to_lineup: dict[int, dict] = {
        int(r["action_number"]): r for r in oncourt.select(["action_number"] + home_cols + away_cols).to_dicts()
    }

    # ----------------------------------------------------------------------
    # Step 3: for each possession, resolve the lineup and flip to
    #         offense/defense orientation using the explicit home_team_id.
    # ----------------------------------------------------------------------
    off_cols_data: dict[str, list[Optional[int]]] = {f"off_player_{i}": [] for i in range(1, 6)}
    def_cols_data: dict[str, list[Optional[int]]] = {f"def_player_{i}": [] for i in range(1, 6)}

    for offense_team, action_num in zip(possessions["offense_team_id"].to_list(), lineup_actions):
        offense_id = int(offense_team)
        lineup = action_to_lineup.get(action_num) if action_num is not None else None

        if lineup is None:
            # No on-court coverage for this action — leave null (test catches it).
            for i in range(1, 6):
                off_cols_data[f"off_player_{i}"].append(None)
                def_cols_data[f"def_player_{i}"].append(None)
            continue

        # Deterministic flip: offense is home iff offense_team_id == home_team_id.
        offense_is_home = offense_id == home_team_id

        if offense_is_home:
            for i in range(1, 6):
                off_cols_data[f"off_player_{i}"].append(lineup[f"home_player_{i}"])
                def_cols_data[f"def_player_{i}"].append(lineup[f"away_player_{i}"])
        else:
            for i in range(1, 6):
                off_cols_data[f"off_player_{i}"].append(lineup[f"away_player_{i}"])
                def_cols_data[f"def_player_{i}"].append(lineup[f"home_player_{i}"])

    # ----------------------------------------------------------------------
    # Step 4: build the lineup DataFrame and hstack onto possessions.
    # ----------------------------------------------------------------------
    lineup_df = pl.DataFrame(
        {**off_cols_data, **def_cols_data},
        schema=_LINEUP_ATTACHMENT_SCHEMA,
    )
    return possessions.hstack(lineup_df)


# ---------------------------------------------------------------------------
# Raw payload store (read-through against a hoopR-nba-stats-raw checkout)
# ---------------------------------------------------------------------------

#: A store root spec: one root for every endpoint, or a per-endpoint mapping
#: (``"*"`` is the default key). ``None`` -> env vars; ``""`` -> disabled.
RawStoreDir = Optional[Union[str, Path, Mapping[str, Union[str, Path]]]]


def _resolve_store_root(endpoint: str, root: RawStoreDir) -> Optional[str]:
    """Resolve one endpoint's store root: mapping entry > scalar arg > per-endpoint env > generic env.

    The per-endpoint env var is ``SDV_PY_NBA_RAW_JSON_DIR_{ENDPOINT}`` (slug
    upper-cased, e.g. ``SDV_PY_NBA_RAW_JSON_DIR_PLAYBYPLAYV3``); it beats the
    generic ``SDV_PY_NBA_RAW_JSON_DIR`` so payload families can live in
    independent trees. An empty-string value at any level disables the store
    for that endpoint.
    """
    resolved: Optional[Union[str, Path]]
    if isinstance(root, Mapping):
        resolved = root.get(endpoint, root.get("*"))
        if resolved is None:
            resolved = _env_store_root(endpoint)
    elif root is not None:
        resolved = root
    else:
        resolved = _env_store_root(endpoint)
    if resolved is None or not str(resolved):
        return None
    return str(resolved)


def _env_store_root(endpoint: str) -> Optional[str]:
    """Per-endpoint env root (``SDV_PY_NBA_RAW_JSON_DIR_{ENDPOINT}``), else the generic one."""
    per_endpoint = os.environ.get(f"SDV_PY_NBA_RAW_JSON_DIR_{endpoint.upper()}")
    if per_endpoint is not None:
        return per_endpoint
    return os.environ.get("SDV_PY_NBA_RAW_JSON_DIR")


def _env_flag(name: str) -> bool:
    """A boolean env switch: only ``1`` / ``true`` / ``yes`` (any case) turn it on, so ``0`` / ``false`` stay off."""
    return os.environ.get(name, "").strip().lower() in ("1", "true", "yes")


def _is_url_root(root: str) -> bool:
    """A store root that is an HTTP(S) base (the raw repo served over URL) rather
    than a local checkout — e.g. ``raw.githubusercontent.com/.../nba_stats/json`` or
    a CDN like ``cdn.jsdelivr.net/gh/...``. URL roots make the compile clone-free in
    CI: the committed per-game JSON is fetched over HTTP instead of read off disk."""
    return raw_source.is_url(root)


def _season_dir_for_game(game_id: str) -> str:
    """Season subdirectory for a game id, matching the committed raw layout.

    Digits 4-5 of the id are the season START year; cross-year leagues (NBA
    ``"00"`` / G-League ``"20"``) label the season by its END year (+1), while
    WNBA (``"10"``) seasons are single calendar years (no shift). ``>= 46``
    selects the 1900s (no NBA game ids predate 1946).
    """
    yy = game_id[3:5]
    if not yy.isdigit():
        return "unknown"
    year = 1900 + int(yy) if int(yy) >= 46 else 2000 + int(yy)
    return str(year if game_id.startswith("10") else year + 1)


def _raw_store_relpath(endpoint: str, game_id: str, suffix: str = "") -> str:
    """Store-relative path for one payload: ``{endpoint}/{season}/{game_id}{suffix}.json``.

    Shared by the filesystem (:func:`_raw_store_path`) and URL
    (:func:`_through_raw_store`) backends so both address the identical committed
    layout. An unpadded id (``"22300001"``) is padded to the ten-character form
    first, so it lands in the same season folder (and file) as ``"0022300001"``.
    """
    game_id = str(game_id).zfill(10)
    return f"{endpoint}/{_season_dir_for_game(game_id)}/{game_id}{suffix}.json"


def _http_get_json(url: str, *, timeout: Optional[float] = None) -> Optional[dict]:
    """GET a committed raw JSON over HTTP; ``None`` on 404 / error / non-JSON.

    For URL store roots only. These are GitHub/CDN URLs (NOT stats.nba.com), so a
    plain ``requests.get`` is correct — the TLS/JA3 impersonation the stats API
    needs does not apply. Module-level so tests monkeypatch it without a network.
    Timeout defaults to ``SDV_PY_NBA_RAW_JSON_HTTP_TIMEOUT`` (30s).
    """
    import requests

    if timeout is None:
        timeout = float(os.environ.get("SDV_PY_NBA_RAW_JSON_HTTP_TIMEOUT", "30"))
    try:
        resp = requests.get(url, timeout=timeout)
    except requests.RequestException:
        # Connection/timeout: not a miss. Silence here would make an unreachable
        # host (or a typo'd base) look exactly like "this season has no data" for
        # every game in the sweep.
        logger.warning("raw store: request failed for %s", url, exc_info=True)
        return None
    if resp.status_code == 404:
        return None  # ordinary miss -- the capture simply isn't in the store
    if resp.status_code != 200:
        logger.warning("raw store: HTTP %s for %s", resp.status_code, url)
        return None
    try:
        return json.loads(raw_source.decompress(resp.content))
    except ValueError:
        logger.warning("raw store: undecodable JSON at %s", url)
        return None


def _store_get_json(root: str, relpath: str) -> Optional[dict]:
    """One capture from a store, committed as ``relpath`` or ``relpath.gz``; ``None`` when neither can be read.

    A file that is there but unreadable is logged, and the other name is still tried.
    """
    base = root.rstrip("/") if _is_url_root(root) else root
    for name in raw_source.candidates(base, relpath):
        if _is_url_root(base):
            payload = _http_get_json(f"{base}/{name}")
            if payload is not None:
                raw_source.remember(base, name)
                return payload
            continue
        path = Path(base) / name
        if not path.exists():
            continue
        try:
            return json.loads(raw_source.decompress(path.read_bytes()))
        except (OSError, ValueError):
            logger.warning("raw store: unreadable %s", path)
    return None


def _raw_store_path(
    endpoint: str,
    game_id: str,
    suffix: str = "",
    *,
    root: RawStoreDir = None,
) -> Optional[Path]:
    """Resolve the raw-store path for one payload, or ``None`` when disabled.

    The store root comes from *root* when given, else the
    ``SDV_PY_NBA_RAW_JSON_DIR`` env var (explicit arg > env > disabled —
    the same precedence as ``compile_nba_season``'s ``cache_dir``). The root
    is canonically a ``hoopR-nba-stats-raw`` checkout's ``nba_stats/json``
    directory. Layout: ``{root}/{endpoint}/{season}/{game_id}{suffix}.json``,
    where ``season`` is the season END year — the NBA stats pipeline's
    end-year convention, matching ``compile_nba_season`` (digits 4-5 of the
    game id are the start year, so ``0029600001`` -> ``1997`` for 1996-97
    and ``0022300001`` -> ``2024`` for 2023-24; NBA game ids before 1946
    don't exist, so ``>= 46`` selects the 1900s).

    Args:
        endpoint: stats.nba.com endpoint slug (e.g. ``"playbyplayv3"``).
        game_id: Ten-character NBA game identifier.
        suffix: Optional filename suffix (e.g. ``"_p3"`` for per-period
            payloads) inserted before ``.json``.
        root: Explicit store root spec (:data:`RawStoreDir`): a single path
            for every endpoint, or a per-endpoint mapping with an optional
            ``"*"`` default key. ``None`` falls back to the env vars
            (per-endpoint ``SDV_PY_NBA_RAW_JSON_DIR_{ENDPOINT}``, then the
            generic ``SDV_PY_NBA_RAW_JSON_DIR``); an empty string at any
            level force-disables the store for that endpoint.

    Returns:
        Absolute :class:`~pathlib.Path`, or ``None`` when the store is off.
    """
    resolved = _resolve_store_root(endpoint, root)
    if resolved is None or _is_url_root(resolved):
        # URL roots carry no filesystem Path — _through_raw_store serves them over
        # HTTP. A caller that only wants a local path (existence checks) gets None.
        return None
    return Path(resolved) / _raw_store_relpath(endpoint, game_id, suffix)


def nba_raw_store_season_frame(
    endpoint: str,
    season: int,
    variant: Optional[str] = None,
    *,
    result_set: Optional[str] = None,
    raw_store_dir: RawStoreDir = None,
) -> Optional["pl.DataFrame"]:
    """Read a committed SEASON-LEVEL capture from the raw store, parsed to a frame.

    The per-game half of the store is served by the read-through per-game path;
    this is the season-keyed half (``leaguegamelog``, ``playerindex``,
    ``leaguedashplayerbiostats``, ...) that the ``-raw`` scraper writes as

    * ``{endpoint}/{season}/{variant}.json`` -- parameterized captures, where
      *variant* is the slugified parameter sweep (e.g. ``"regular-season"``,
      ``"regular-season_totals"``), and
    * ``{endpoint}/{season}.json`` -- unparameterized captures (e.g.
      ``playerindex``), i.e. ``variant=None``.

    Roots may be a local checkout or an ``http(s)://`` base (the raw repo served
    over raw.githubusercontent / a CDN), so a consumer -- notably the
    ``hoopR-nba-stats-data`` model producer -- runs clone-free in CI against the
    same committed tree the per-game compile reads.

    .. note::
        Both halves of the store key the season **END** year (2024 = 2023-24):
        ``leaguegamelog/2024/`` and ``playbyplayv3/2024/`` hold the same season.
        Until 2026-09-30 this season-level half was filed under the START year,
        so a caller that still subtracts one reads the previous season -- silently.

    Args:
        endpoint: stats.nba.com endpoint slug (the store subdirectory).
        season: Season **END** year (2024 = 2023-24) -- the key both halves of
            the store are filed under.
        variant: Capture variant slug, or ``None`` for an unparameterized capture.
        result_set: Named result set to return when the payload carries several;
            defaults to the first frame that parses.
        raw_store_dir: Store root spec (dir or URL base) or per-endpoint mapping;
            ``None`` falls back to the env vars, ``""`` disables.

    Returns:
        The parsed :class:`polars.DataFrame`, or ``None`` when the store is
        unset, the capture is absent, or the payload carries no usable frame --
        so a caller can cleanly fall back to a live fetch.

    Example:
        Read a committed season capture from a URL store::

            from sportsdataverse.nba import nba_raw_store_season_frame
            base = "https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-stats-raw/main/nba_stats/json"
            logs = nba_raw_store_season_frame("leaguegamelog", 2024, "regular-season", raw_store_dir=base)

        Fall back to a live fetch when the capture is absent::

            frame = nba_raw_store_season_frame("playerindex", 2024, raw_store_dir=base)
            positions = frame if frame is not None else nba_stats_playerindex(season="2023-24")

        See Also:
            * `nba_api`_ -- reference Python client for stats.nba.com
            * `hoopR`_ -- R companion package for NBA/MBB data

        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    from sportsdataverse.nba.nba_stats_parsers import parse_nba_stats_result_sets

    root = _resolve_store_root(endpoint, raw_store_dir)
    if not root:
        return None
    relpath = f"{endpoint}/{season}/{variant}.json" if variant else f"{endpoint}/{season}.json"
    raw = _store_get_json(root, relpath)
    if not raw:
        return None
    parsed = parse_nba_stats_result_sets(raw, result_set=result_set)
    if isinstance(parsed, dict):  # multi-set payload: take the first usable frame
        parsed = next((f for f in parsed.values() if isinstance(f, pl.DataFrame) and f.height), None)
    if not isinstance(parsed, pl.DataFrame) or parsed.is_empty():
        return None
    return parsed


def _through_raw_store(
    endpoint: str,
    game_id: str,
    fetch: Callable[[], dict],
    *,
    suffix: str = "",
    store_dir: RawStoreDir = None,
    readonly: Optional[bool] = None,
) -> dict:
    """Read-through raw store: a local JSON wins, the network fills misses.

    With ``SDV_PY_NBA_RAW_JSON_DIR`` unset (and read-only off) this is exactly
    ``fetch()``; read-only with no store root raises, see below. On a
    hit the committed per-game JSON (``.json`` or ``.json.gz``) is returned without touching the network
    (offline rebuilds). On a miss the payload is fetched and persisted
    atomically (tmp + rename) so an interrupted run can't leave a torn file.
    A present-but-unreadable file falls back to ``fetch()`` and is rewritten;
    a persist failure logs a warning and never fails the pipeline.

    **Read-only mode means OFFLINE — no writes AND no fetches.** The committed
    store is the only source: a hit is returned, a miss raises
    :class:`~sportsdataverse.errors.RawStoreMissError`. This is the mode for
    compile/build consumers (e.g. the hoopR-nba-stats-data possession warm) so
    that only the raw repo's own scrape sweep ever fills the store — separation
    of concerns between the -raw (scrape + push) and -data (compile + release)
    repos. Enabled per call via *readonly* or ambiently via
    ``SDV_PY_NBA_RAW_JSON_READONLY`` set to ``1`` / ``true`` / ``yes`` (explicit
    arg > env; ``0`` / ``false`` leave it off). Read-only with no store root at
    all (unset, or ``""``) is offline with nothing to read, so every call raises
    rather than fetching.

    .. versionchanged:: 0.2.0
        Read-only with no store root used to fall through to ``fetch()``.

    .. versionchanged:: 0.0.76
        Read-only used to suppress only the *persist*, so a miss still hit the
        live API. A partially-captured store therefore completed itself from
        the network and the "offline" build was neither offline nor
        reproducible. A miss now raises.

    URL store roots are offline by construction (nothing can be written to a
    URL) and keep their own contract: a miss returns ``{}`` so a compile over a
    partially-captured tree served from raw.githubusercontent / a CDN skips the
    absent game exactly as it skips a genuinely dataless one. That path never
    reaches the live API, so it was never part of this trap.

    Args:
        endpoint: stats.nba.com endpoint slug (store subdirectory).
        game_id: Ten-character NBA game identifier.
        fetch: Zero-arg callable performing the live fetch. Not called at all
            when *readonly* resolves true.
        suffix: Optional filename suffix forwarded to :func:`_raw_store_path`.
        store_dir: Explicit store root spec — single path or per-endpoint
            mapping (``None`` -> env vars; ``""`` -> disabled), forwarded
            to :func:`_raw_store_path`.
        readonly: Explicit read-only flag; ``None`` defers to the env var.

    Returns:
        Raw payload ``dict`` (from disk on hit, from ``fetch()`` on miss when
        writes are allowed).

    Raises:
        RawStoreMissError: Read-only, and the store holds no readable capture
            for this endpoint/game (or no store root is set at all).
    """
    root = _resolve_store_root(endpoint, store_dir)
    ro = _env_flag("SDV_PY_NBA_RAW_JSON_READONLY") if readonly is None else readonly
    if root is None:
        if ro:
            raise RawStoreMissError(
                f"raw store read-only but no store root is set: cannot read endpoint {endpoint!r}, "
                f"game {game_id!r}. Set the store root (raw_store_dir / SDV_PY_NBA_RAW_JSON_DIR), "
                "or drop read-only to allow a live fetch."
            )
        return fetch()
    if _is_url_root(root):
        # URL store: offline-authoritative and inherently read-only (you can't
        # write to a URL). A root is a URL precisely where the live stats API is
        # unreachable — GitHub Actions with no proxy — so a miss returns empty
        # rather than falling back to a live fetch that would hang. The caller
        # then skips that game/endpoint just as it does for a genuinely-absent one.
        return _store_get_json(root, _raw_store_relpath(endpoint, game_id, suffix)) or {}
    path = Path(root) / _raw_store_relpath(endpoint, game_id, suffix)
    stored = _store_get_json(root, _raw_store_relpath(endpoint, game_id, suffix))
    if stored is not None:
        return stored
    if ro:
        # Read-only == offline. Fetching here (the pre-0.0.76 behavior) made a
        # partially-captured store complete itself over the network, so a build
        # that looked reproducible was partly live; returning {} instead would
        # make an incomplete compile look complete. Fail loudly, name the key.
        raise RawStoreMissError(
            f"raw store read-only: no usable capture for endpoint {endpoint!r}, game {game_id!r} "
            f"(expected {path}). Capture it in the -raw repo, or drop read-only to allow a live fetch."
        )
    payload = fetch()
    # Never persist an empty/dataless payload. A stats.nba.com fetch that
    # returns a bare ``{}`` (a transient failure, an empty envelope, or a
    # genuinely-dataless endpoint like gamerotation for very old games) is
    # indistinguishable from a real capture once on disk, and a present file
    # counts as a cache HIT that never refetches — so caching ``{}`` poisons
    # the game permanently. Leaving it unwritten keeps it retryable. A valid
    # payload for these endpoints always carries ``resultSets``/``resource``,
    # so it is never falsy.
    if not payload:
        return payload
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.parent / (path.name + ".tmp")
        tmp.write_text(json.dumps(payload), encoding="utf-8")
        os.replace(tmp, path)
    except OSError:
        logger.warning("raw store: persist failed for %s", path, exc_info=True)
    return payload


# ---------------------------------------------------------------------------
# Task 4: Network fetchers (module-level so tests can monkeypatch them)
# ---------------------------------------------------------------------------


def _fetch_pbp(
    game_id: str,
    league_id: str = "00",
    *,
    proxy_url: Optional[str] = None,
    raw_store_dir: RawStoreDir = None,
    raw_store_readonly: Optional[bool] = None,
) -> dict:
    """Fetch raw play-by-play v3 payload from stats.nba.com.

    Args:
        game_id: Ten-character NBA game identifier.
        league_id: League identifier (accepted for API symmetry; not forwarded
            to ``nba_stats_playbyplayv3`` which does not expose it).
        proxy_url: Optional proxy URL forwarded to the underlying transport.
        raw_store_dir: Explicit raw-store root, or a per-endpoint mapping
            (``None`` -> env vars; see :func:`_resolve_store_root`).
        raw_store_readonly: Explicit read-only flag (``None`` -> env var).

    Returns:
        Raw ``dict`` from ``nba_stats_playbyplayv3`` (or the raw store when
        enabled and holding this game).
    """
    from sportsdataverse.nba.nba_stats import nba_stats_playbyplayv3

    return _through_raw_store(
        "playbyplayv3",
        game_id,
        lambda: nba_stats_playbyplayv3(game_id=game_id, return_parsed=False, proxy_url=proxy_url),
        store_dir=raw_store_dir,
        readonly=raw_store_readonly,
    )


def _fetch_rotation(
    game_id: str,
    league_id: str = "00",
    *,
    proxy_url: Optional[str] = None,
    raw_store_dir: RawStoreDir = None,
    raw_store_readonly: Optional[bool] = None,
) -> dict:
    """Fetch raw gamerotation payload from stats.nba.com.

    Args:
        game_id: Ten-character NBA game identifier.
        league_id: League identifier (default ``"00"`` for NBA).
        proxy_url: Optional proxy URL forwarded to the underlying transport.
        raw_store_dir: Explicit raw-store root, or a per-endpoint mapping
            (``None`` -> env vars; see :func:`_resolve_store_root`).
        raw_store_readonly: Explicit read-only flag (``None`` -> env var).

    Returns:
        Raw ``dict`` from ``nba_stats_gamerotation`` (or the raw store when
        enabled and holding this game).
    """
    from sportsdataverse.nba.nba_stats import nba_stats_gamerotation

    return _through_raw_store(
        "gamerotation",
        game_id,
        lambda: nba_stats_gamerotation(game_id=game_id, league_id=league_id, return_parsed=False, proxy_url=proxy_url),
        store_dir=raw_store_dir,
        readonly=raw_store_readonly,
    )


def _fetch_box(
    game_id: str,
    league_id: str = "00",
    *,
    proxy_url: Optional[str] = None,
    raw_store_dir: RawStoreDir = None,
    raw_store_readonly: Optional[bool] = None,
) -> dict:
    """Fetch raw boxscore traditional v3 payload from stats.nba.com.

    Args:
        game_id: Ten-character NBA game identifier.
        league_id: League identifier (accepted for API symmetry; not forwarded
            to ``nba_stats_boxscoretraditionalv3`` which does not expose it).
        proxy_url: Optional proxy URL forwarded to the underlying transport.
        raw_store_dir: Explicit raw-store root, or a per-endpoint mapping
            (``None`` -> env vars; see :func:`_resolve_store_root`).
        raw_store_readonly: Explicit read-only flag (``None`` -> env var).

    Returns:
        Raw ``dict`` from ``nba_stats_boxscoretraditionalv3`` (or the raw
        store when enabled and holding this game).
    """
    from sportsdataverse.nba.nba_stats import nba_stats_boxscoretraditionalv3

    return _through_raw_store(
        "boxscoretraditionalv3",
        game_id,
        lambda: nba_stats_boxscoretraditionalv3(game_id=game_id, return_parsed=False, proxy_url=proxy_url),
        store_dir=raw_store_dir,
        readonly=raw_store_readonly,
    )


def _fetch_box_periods(
    game_id: str,
    n_periods: int,
    *,
    league_id: str = "00",
    proxy_url: Optional[str] = None,
    raw_store_dir: RawStoreDir = None,
    raw_store_readonly: Optional[bool] = None,
) -> Dict[int, dict]:
    """Fetch per-period range-boxscores (one ``boxscoretraditionalv3`` call per period).

    Each period's payload is captured at that period's opening-tick window
    (:func:`~sportsdataverse.nba.nba_lineups._period_start_range`, the Task 1
    quarter-box grounding window; WNBA games take theirs from
    :func:`~sportsdataverse.scrape.stats.periods.period_start_range`) via
    :data:`~sportsdataverse.nba.nba_lineups._QUARTER_BOX_RANGE_TYPE`. Feeds
    :func:`~sportsdataverse.nba.nba_lineups.players_on_court_from_quarter_boxscores`
    for ``lineup_source="quarter_box"``.

    Module-level so tests can monkeypatch it, mirroring :func:`_fetch_pbp` /
    :func:`_fetch_rotation` / :func:`_fetch_box`.

    Args:
        game_id: Ten-character NBA game identifier.
        n_periods: Number of periods to fetch, 1-indexed (e.g. ``4`` for a
            regulation game with no overtime).
        league_id: League identifier. Picks the period windows; not forwarded
            to ``nba_stats_boxscoretraditionalv3``, which has no ``league_id``
            parameter.
        proxy_url: Optional proxy URL forwarded to the underlying transport.
        raw_store_dir: Explicit raw-store root, or a per-endpoint mapping
            (``None`` -> env vars; see :func:`_resolve_store_root`).
        raw_store_readonly: Explicit read-only flag (``None`` -> env var).

    Returns:
        ``{period: raw_boxscoretraditionalv3_range_payload}`` — one entry for
        every period from 1 to *n_periods* inclusive.
    """
    from sportsdataverse.nba.nba_lineups import _QUARTER_BOX_RANGE_TYPE, _period_start_range
    from sportsdataverse.nba.nba_stats import nba_stats_boxscoretraditionalv3
    from sportsdataverse.scrape.stats.periods import period_start_range, season_of

    def _fetch_all_periods_live() -> dict:
        """Live-fill every period into ONE period-keyed dict ``{"1": payload, ...}``.

        This is the committed shape the -raw scraper writes and the -data repos
        consume — a single ``boxscoretraditionalv3_period/{season}/{game}.json``
        per game. Persisting the live fill in that same shape keeps the store
        single-form (the old per-period ``_p{n}`` files never matched the
        committed layout, so a store read always missed).

        Any empty period (a throttled ``{}``) makes the whole fill ``{}``, which
        the store never persists. ``{"1": {}, "2": {}, ...}`` is truthy, so
        returning it would write a dataless file that every later run reads as
        a hit; a partial game would be persisted as complete the same way.
        """
        built: Dict[str, dict] = {}
        for period in range(1, n_periods + 1):
            if league_id == "10":
                sr, er = period_start_range(period, season_of(game_id, league_id), league_id)
            else:
                sr, er = _period_start_range(period)
            payload = nba_stats_boxscoretraditionalv3(
                game_id=game_id,
                start_range=sr,
                end_range=er,
                range_type=_QUARTER_BOX_RANGE_TYPE,
                return_parsed=False,
                proxy_url=proxy_url,
            )
            if not payload:
                return {}
            built[str(period)] = payload
        return built

    combined = _through_raw_store(
        "boxscoretraditionalv3_period",
        game_id,
        _fetch_all_periods_live,
        store_dir=raw_store_dir,
        readonly=raw_store_readonly,
    )

    # ``combined`` maps period -> range payload; JSON keys are strings on disk /
    # over URL, but a live in-process build could hand back ints. Normalize to
    # ``{int period: payload}`` up to n_periods, dropping empty periods.
    out: Dict[int, dict] = {}
    for period in range(1, n_periods + 1):
        payload = combined.get(str(period)) or combined.get(period)
        if payload:
            out[period] = payload
    return out


# ---------------------------------------------------------------------------
# Public fetcher
# ---------------------------------------------------------------------------

_FULL_SCHEMA: dict[str, pl.DataType] = {
    **POSSESSIONS_SCHEMA,
    **_LINEUP_ATTACHMENT_SCHEMA,
}


def nba_possessions(
    game_id: str,
    league_id: str = "00",
    *,
    lineup_source: str = "auto",
    period_boxscores: Optional[Dict[int, dict]] = None,
    proxy_url: Optional[str] = None,
    raw_store_dir: RawStoreDir = None,
    raw_store_readonly: Optional[bool] = None,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, pd.DataFrame]:
    """Fetch and build the possession-level lineup stint matrix for a single game.

    Makes two to four live network calls (play-by-play v3, optionally game
    rotation, boxscore traditional v3, and optionally one
    ``boxscoretraditionalv3`` range call per period) then chains
    :func:`~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`,
    :func:`~sportsdataverse.nba.nba_lineups.boxscore_home_away`,
    the selected on-court lineup producer,
    :func:`build_possessions`, and :func:`attach_possession_lineups` to
    produce the RAPM stint design matrix.

    The four module-level fetchers (:func:`_fetch_pbp`, :func:`_fetch_rotation`,
    :func:`_fetch_box`, :func:`_fetch_box_periods`) are monkeypatchable for
    offline tests.

    Args:
        game_id: Ten-character NBA game identifier (e.g. ``"0022200001"``).
        league_id: League identifier (default ``"00"`` for NBA).  In Phase 2,
            only ``nba_gamerotation`` forwards ``league_id``; ``playbyplayv3``
            and ``boxscoretraditionalv3`` have no ``league_id`` parameter, so
            a non-``"00"`` value does not change the pbp or boxscore output.
            Full WNBA/G-League support is a later phase.
        lineup_source: Which on-court lineup producer to use.  One of:

            - ``"rotation"`` — fetch ``gamerotation`` and use
              :func:`~sportsdataverse.nba.nba_lineups.players_on_court_from_rotation`.
              **Strict mode**: raises :exc:`ValueError` if the gamerotation
              endpoint returns no on-court data; there is no fallback.
            - ``"quarter_box"`` — fetch one ``boxscoretraditionalv3`` range
              payload per period (or use *period_boxscores* if supplied) and
              use
              :func:`~sportsdataverse.nba.nba_lineups.players_on_court_from_quarter_boxscores`
              (exact-seeds a period from its range-box when unambiguous,
              otherwise falls back to the same pbp inference as ``"pbp"`` —
              never raises on a missing/empty period map, so this mode has
              no strict failure case of its own).
            - ``"pbp"`` — skip the rotation and per-period-box fetches
              entirely and use
              :func:`~sportsdataverse.nba.nba_lineups.players_on_court_from_pbp`
              (~96.7 % agreement with rotation; requires no extra network call).
            - ``"auto"`` (default) — try rotation first; on failure or an
              empty/degraded on-court frame, try quarter_box; on failure or an
              empty on-court frame there, fall back to pbp.

            The returned frame gains a constant ``lineup_source`` column
            (``"rotation"``, ``"quarter_box"``, or ``"pbp"``) recording which
            producer was used.
        period_boxscores: Optional pre-fetched ``{period:
            raw_boxscoretraditionalv3_range_payload}`` map for
            ``lineup_source="quarter_box"`` (or the ``"auto"`` chain's
            quarter_box step). When ``None`` (default) and quarter_box is
            reached, :func:`_fetch_box_periods` fetches it. Ignored for
            ``"rotation"``/``"pbp"``.
        proxy_url: Optional proxy URL forwarded to every network call this
            function makes (pbp, rotation, box, and the per-period boxes).
            ``stats.nba.com`` hangs rather than errors on datacenter/cloud
            IPs, so an unattended host (CI, a droplet) MUST supply a proxy;
            see :func:`~sportsdataverse.nba.nba_season_compile.compile_nba_season`'s
            ``proxy_provider`` to rotate one per game across a season.
        raw_store_dir: Explicit raw JSON store root for the payloads this
            function fetches — a single path for every endpoint, or a
            per-endpoint mapping (keys ``playbyplayv3`` /
            ``boxscoretraditionalv3`` / ``gamerotation`` /
            ``boxscoretraditionalv3_period``, ``"*"`` as default) so payload
            families can live in independent trees. ``None`` (default) falls
            back to the env vars (``SDV_PY_NBA_RAW_JSON_DIR_{ENDPOINT}``,
            then ``SDV_PY_NBA_RAW_JSON_DIR``); ``""`` force-disables.
            Mapping entry > scalar arg > per-endpoint env > generic env —
            same spirit as ``compile_nba_season``'s ``cache_dir``.
        raw_store_readonly: If ``True``, the store is the ONLY source: hits are
            read and a miss raises :class:`~sportsdataverse.errors.RawStoreMissError`
            rather than falling back to the live API (pure-consumer, fully
            offline mode); with no store root set, every fetch raises.
            ``None`` (default) defers to ``SDV_PY_NBA_RAW_JSON_READONLY``
            (on for ``1`` / ``true`` / ``yes`` only).
        return_as_pandas: If ``True``, return a :class:`pandas.DataFrame`
            instead of :class:`polars.DataFrame`.

    Returns:
        Polars (or pandas) DataFrame with schema combining
        :data:`POSSESSIONS_SCHEMA`, the ten lineup columns
        ``off_player_1..5`` / ``def_player_1..5``, and a ``lineup_source``
        Utf8 column.  One row per possession.
        Empty or malformed payloads return a zero-row frame.

    Raises:
        ValueError: *lineup_source* is not one of ``"auto"`` / ``"rotation"`` /
            ``"pbp"`` / ``"quarter_box"``.
        RawStoreMissError: Read-only raw store with no capture for a payload
            this call needs. Under ``lineup_source="auto"`` an uncaptured
            ``gamerotation`` only triggers the quarter_box / pbp fallback; the
            error escapes when the pbp or boxscore payload itself is absent.

    Example:
        Quick start (rotation, default)::

            from sportsdataverse.nba.nba_possessions import nba_possessions
            df = nba_possessions("0022200001")
            print(df.shape, df["off_player_1"].dtype)

        Pure-pbp lineups (no rotation fetch)::

            df_pbp = nba_possessions("0022200001", lineup_source="pbp")
            print(df_pbp["lineup_source"].unique())

        Quarter-box lineups (per-period range-boxscore exact seeding)::

            df_qb = nba_possessions("0022200001", lineup_source="quarter_box")
            print(df_qb["lineup_source"].unique())

        Pandas output::

            df_pd = nba_possessions("0022200001", return_as_pandas=True)
            print(type(df_pd))

        RAPM stint aggregation::

            import polars as pl
            stints = df.group_by(
                [f"off_player_{i}" for i in range(1, 6)]
                + [f"def_player_{i}" for i in range(1, 6)]
            ).agg(pl.col("points").sum(), pl.len().alias("possessions"))
            print(stints.head())

        See Also:
            * `nba_api`_ -- reference Python client for stats.nba.com
            * `hoopR`_ -- R package providing equivalent lineup utilities

        .. _nba_api: https://github.com/swar/nba_api
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
    from sportsdataverse.nba.nba_lineups import (
        boxscore_home_away,
        parse_rotation_resultsets,
        players_on_court_from_pbp,
        players_on_court_from_quarter_boxscores,
        players_on_court_from_rotation,
    )

    if lineup_source not in ("auto", "rotation", "pbp", "quarter_box"):
        raise ValueError(f"lineup_source must be 'auto'|'rotation'|'pbp'|'quarter_box', got {lineup_source!r}")

    raw_pbp = _fetch_pbp(
        game_id, league_id, proxy_url=proxy_url, raw_store_dir=raw_store_dir, raw_store_readonly=raw_store_readonly
    )
    raw_box = _fetch_box(
        game_id, league_id, proxy_url=proxy_url, raw_store_dir=raw_store_dir, raw_store_readonly=raw_store_readonly
    )
    enh = enhanced_pbp_from_payload(raw_pbp, league_id=league_id)
    home, away = boxscore_home_away(raw_box)

    def _from_pbp() -> "tuple[pl.DataFrame, str]":
        return players_on_court_from_pbp(enh, raw_box, home_team_id=home, away_team_id=away), "pbp"

    def _from_rotation() -> "tuple[pl.DataFrame, str]":
        raw_rot = _fetch_rotation(
            game_id, league_id, proxy_url=proxy_url, raw_store_dir=raw_store_dir, raw_store_readonly=raw_store_readonly
        )
        rot = parse_rotation_resultsets(raw_rot)
        # A malformed rotation (stints off five players' game time) comes back empty too.
        oc = players_on_court_from_rotation(enh, rot, home_team_id=home, away_team_id=away, league_id=league_id)
        if oc.is_empty():
            raise ValueError("rotation produced empty (or rejected malformed) on-court frame")
        # Coverage guard: a partially-degraded rotation payload (e.g. one side missing
        # stints) yields a non-empty frame with null player slots. Treat that as a
        # failure so "auto" falls back to the complete pbp reconstruction.
        _slot_cols = [f"home_player_{i}" for i in range(1, 6)] + [f"away_player_{i}" for i in range(1, 6)]
        _null_row_frac = oc.select(
            (pl.sum_horizontal([pl.col(c).is_null() for c in _slot_cols]) > 0).mean().alias("f")
        )["f"][0]
        if _null_row_frac is not None and _null_row_frac > _ROTATION_NULL_TOLERANCE:
            raise ValueError(f"rotation on-court frame has {_null_row_frac:.1%} rows with null slots")
        return oc, "rotation"

    def _from_quarter_box() -> "tuple[pl.DataFrame, str]":
        pb = period_boxscores
        if pb is None:
            n_periods = int(enh["period"].max() or 0) if not enh.is_empty() else 0
            pb = _fetch_box_periods(
                game_id,
                n_periods,
                league_id=league_id,
                proxy_url=proxy_url,
                raw_store_dir=raw_store_dir,
                raw_store_readonly=raw_store_readonly,
            )
        oc = players_on_court_from_quarter_boxscores(enh, pb, raw_box, home_team_id=home, away_team_id=away)
        if oc.is_empty():
            raise ValueError("quarter_box produced empty on-court frame")
        return oc, "quarter_box"

    if lineup_source == "pbp":
        oc, used = _from_pbp()
    elif lineup_source == "rotation":
        oc, used = _from_rotation()
    elif lineup_source == "quarter_box":
        oc, used = _from_quarter_box()
    else:  # auto: rotation primary, quarter_box secondary, pbp final fallback
        try:
            oc, used = _from_rotation()
        except Exception as exc:  # noqa: BLE001 - fall back on any rotation failure
            logger.warning("nba_possessions(%s): rotation failed (%s) -> quarter_box fallback", game_id, exc)
            try:
                oc, used = _from_quarter_box()
            except Exception as exc2:  # noqa: BLE001 - fall back on any quarter_box failure
                logger.warning("nba_possessions(%s): quarter_box failed (%s) -> pbp fallback", game_id, exc2)
                oc, used = _from_pbp()

    poss = build_possessions(enh)
    df = attach_possession_lineups(poss, oc, enh, home_team_id=home).with_columns(pl.lit(used).alias("lineup_source"))

    if return_as_pandas:
        return _as_pandas(df)
    return df
