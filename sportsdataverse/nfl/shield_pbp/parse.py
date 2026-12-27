"""Core play parser: Shield ``driveChart`` -> base nflverse-shape play frame.

Builds the play-level spine — one row per play with identifiers, possession,
down/distance/field-position, clock, play_type and per-play stat outcomes
(via :func:`sportsdataverse.nfl.shield_pbp.stat_ids.sum_play_stats`). Downstream modules
(players/description/features/labels) enrich this frame; the parity harness
diffs it against ``sportsdataverse.nfl.load_nfl_pbp``.

Possession is resolved by assigning each play to the drive whose
``[startedPlaySequenceNumber, endedPlaySequenceNumber]`` range contains the
play's ``playSequenceNumber`` (the feed's ``driveSequence`` is unreliable).
Plays falling between drives (kickoffs / PATs / timeouts) get a null posteam.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Dict, List, Optional

import polars as pl
from sportsdataverse.nfl.model_vars import (
    NFLVERSE_BARE_CLOCK_LAST_SEASON,
    NFLVERSE_DRIVE_CODE_NO_COMMA_LAST_SEASON,
    NFLVERSE_DRIVE_PROVIDER_TEXT_LAST_SEASON,
    NFLVERSE_OLD_FEED_LAST_SEASON,
    NFLVERSE_STATLESS_NO_PLAY_FIRST_SEASON,
    SHIELD_PENALTY_TRY_FIRST_SEASON,
    SHIELD_PENALTY_TRY_LAST_SEASON,
)
from sportsdataverse.nfl.shield_pbp.game_id import _RELOCATED, _nflverse_abbr, _team_abbr, nflverse_game_id

from sportsdataverse.nfl.shield_pbp.stat_ids import sum_play_stats


def _clock_to_seconds(clock: Optional[str]) -> Optional[int]:
    """Convert a ``"MM:SS"`` game clock to integer seconds remaining in the quarter.

    Faithful port of ``utils.R :: time_to_seconds`` (reference §4): the R
    original parses the string with ``strptime(time, "%M:%S")`` and subtracts
    the ``strptime("0", "%S")`` epoch, which is arithmetically just
    ``minutes*60 + seconds`` but fails silently to ``NA`` on anything that
    doesn't parse as ``"MM:SS"``. This never raises on malformed input (empty
    string, ``None``, non-numeric parts, missing ``":"``) — it returns
    ``None`` instead, matching ``strptime``'s ``NA``-on-failure semantics.
    """
    if not clock or ":" not in clock:
        return None
    mm, ss = clock.split(":", 1)
    try:
        return int(mm) * 60 + int(ss)
    except ValueError:
        return None


# Reference §4 Site 2 — helper_scrape_nfl.R :: get_pbp_nfl hardcoded raw-clock-string
# typo corrections (lines 261-265). Verbatim: exactly these 2 (game_id, play_id) pairs
# in nflfastR's own raw scrape had a corrupted ``time`` field; the fix is applied to
# the raw clock string before any seconds-remaining computation touches it.
_CLOCK_TYPO_FIXES: Dict[tuple[str, int], str] = {
    ("2012_04_NO_GB", 1085): "3:34",
    ("2012_16_BUF_MIA", 2571): "8:31",
}


def _apply_clock_typo_fix(game_id: Optional[str], play_id: Optional[int], clock: Optional[str]) -> Optional[str]:
    """Apply the 2-row hardcoded raw-clock-string correction (reference §4 Site 2)."""
    if game_id is None or play_id is None:
        return clock
    return _CLOCK_TYPO_FIXES.get((game_id, play_id), clock)


def _impute_clock(clock: Optional[str], desc: Optional[str]) -> Optional[str]:
    """Null-clock / marker-row imputation (reference §4 Site 3), applied to the
    raw display-clock string before :func:`_clock_to_seconds` converts it.

    Two rules, in this exact order (matching ``add_nflscrapr_mutations``'s two
    sequential ``dplyr::if_else`` calls):

    1. A quarter-end row (``desc`` contains the literal substring
       ``"END QUARTER"``) OR an ``"END GAME"`` row whose clock is missing ->
       force ``"00:00"`` (0 seconds remaining in the quarter).
    2. A synthetic kickoff-of-game marker row (``desc == "GAME"``) -> force
       ``"15:00"`` (900 seconds remaining — start of Q1).

    A genuinely missing clock on any other row is left as-is (``None``
    propagates through to ``quarter_seconds_remaining`` unchanged — matching
    nflfastR, which does not impute a value there).
    """
    if desc and "END QUARTER" in desc:
        clock = "00:00"
    elif desc == "END GAME" and not clock:
        clock = "00:00"
    if desc == "GAME":
        clock = "15:00"
    return clock


# The feed's ``yardLine`` string uses NFL *gamebook* club abbreviations, which
# differ from nflverse's club abbreviation (used for ``posteam``) for four clubs.
# Without this normalization ``side == posteam`` is False for these clubs, the
# own-side flip (``100 - yd``) is skipped, and the club is mis-located to the
# opponent's red zone — corrupting ``yardline_100`` and every model that consumes
# it (ep/epa/wp). Enumerated across the 1999-2025 raw corpus:
#   JAC -> JAX (Jaguars, 1999-2019), LAR -> LA (Rams, 2016+),
#   BLT -> BAL / CLV -> CLE (2006). Each maps to exactly one nflverse abbr in
#   every era it appears, so the rename is season-independent. From 2026 the feed
#   writes Arizona's side as the club's own "AZ" (posteam is nflverse "ARI"); a
#   1999-2026 rescan of nfl-raw finds no other side token outside the game's two clubs.
_GAMEBOOK_TO_NFLVERSE: Dict[str, str] = {"JAC": "JAX", "LAR": "LA", "BLT": "BAL", "CLV": "CLE", "AZ": "ARI"}


def _yardline_100(yard_line: Optional[str], posteam: Optional[str]) -> Optional[int]:
    """Distance (yards) from the possession team to the opponent's goal line.

    ``"50"`` -> 50. ``"BAL 32"`` -> 68 if posteam is BAL (own 32), else 32. The
    parsed side abbreviation is normalized from the feed's gamebook scheme to
    nflverse (e.g. ``"LAR" -> "LA"``) before the own-side comparison, so the flip
    fires for clubs whose gamebook abbr differs from ``posteam``.
    Returns None when the field position or possession is unknown.
    """
    if not yard_line or posteam is None:
        return None
    yard_line = yard_line.strip()
    if yard_line == "50":
        return 50
    parts = yard_line.rsplit(" ", 1)
    if len(parts) != 2:
        return None
    side, num = parts
    side = _GAMEBOOK_TO_NFLVERSE.get(side, side)
    try:
        yd = int(num)
    except ValueError:
        return None
    return 100 - yd if side == posteam else yd


def _game_half(quarter: Optional[int]) -> Optional[str]:
    if quarter is None:
        return None
    if quarter in (1, 2):
        return "Half1"
    if quarter in (3, 4):
        return "Half2"
    return "Overtime"


def _seconds_remaining(quarter: Optional[int], qsr: Optional[int]) -> tuple[Optional[int], Optional[int]]:
    """(half_seconds_remaining, game_seconds_remaining) from quarter + quarter-seconds."""
    if quarter is None or qsr is None:
        return None, None
    if quarter in (1, 2):
        half = (2 - quarter) * 900 + qsr
        game = (4 - quarter) * 900 + qsr
    elif quarter in (3, 4):
        half = (4 - quarter) * 900 + qsr
        game = (4 - quarter) * 900 + qsr
    else:  # overtime (qtr >= 5) — reference §4 Site 4: once regulation ends there
        # is no "game clock" concept, so nflfastR defines game_seconds_remaining
        # as simply equal to quarter_seconds_remaining (NOT 0) in OT.
        half = qsr
        game = qsr
    return half, game


_KICK_PLAY_TYPES = {
    "FIELD_GOAL": "field_goal",
    "PUNT": "punt",
    "KICK_OFF": "kickoff",
    "FREE_KICK": "kickoff",
    "XP_KICK": "extra_point",
}
# Stat-outcome fallback for every other feed type, first match wins.
_STAT_PLAY_TYPES = (
    ("pass_attempt", "pass"),
    ("rush_attempt", "run"),
    ("field_goal_attempt", "field_goal"),
    ("extra_point_attempt", "extra_point"),
    ("punt_attempt", "punt"),
    ("kickoff_attempt", "kickoff"),
)
# nflfastR's UNSPECIFIED branch: a penalty first, then these, else no_play (mostly declined penalties in punt / FG
# formation, which don't count as a play).
_UNSPECIFIED_PLAY_TYPES = (
    ("penalty", "no_play"),
    ("pass_attempt", "pass"),
    ("rush_attempt", "run"),
    ("punt_attempt", "punt"),
    ("field_goal_attempt", "field_goal"),
)


# What the 1999-2002 Shield feed leaves ``UNSPECIFIED`` (and a kick with an accepted penalty ``PENALTY``), as nflverse's
# feed of those seasons types it.
_OLD_FEED_KICK_TYPES = (
    ("punt_attempt", "PUNT"),
    ("extra_point_attempt", "XP_KICK"),
    ("field_goal_attempt", "FIELD_GOAL"),
)


def _old_feed(season: int | None) -> bool:
    return season is not None and season <= NFLVERSE_OLD_FEED_LAST_SEASON


def _feed_type(shield_play_type: Optional[str], row: Dict[str, Any], season: int | None) -> Optional[str]:
    """The feed's ``playType``, a kick of the 1999-2002 feed given the type nflverse has for it.

    Checked on every Shield play of 2001 and 2002 that nflverse has too: all 451 punts, 201 extra points and 166
    field goals typed ``UNSPECIFIED`` or ``PENALTY``, and the 454 ``FREE_KICK`` kickoffs. From 2003 nflverse keeps
    the feed's own types.
    """
    if not _old_feed(season):
        return shield_play_type
    if shield_play_type == "FREE_KICK":
        return "KICK_OFF"
    if shield_play_type in ("UNSPECIFIED", "PENALTY"):
        return next((label for col, label in _OLD_FEED_KICK_TYPES if row.get(col) == 1), shield_play_type)
    return shield_play_type


def _play_type_nfl(shield_play_type: Optional[str], row: Dict[str, Any], *, season: int | None = None) -> Optional[str]:
    """nflverse ``play_type_nfl``: the feed's own ``playType``, an intercepted pass relabelled from 2003.

    nflverse's feed types an intercepted pass ``INTERCEPTION`` where the Shield feed keeps
    ``PASS``; on 2024 that relabel covers every intercepted pass (405 of 405) and leaves 29 of
    47,365 joined plays differing (nflverse's ``FUMBLE_RECOVERED_BY_OPPONENT`` and a few
    interceptions the stats do not carry). Through 2002 nflverse keeps an intercepted pass
    ``PASS`` (all 107 in the Shield games of 2001-2002).
    """
    if _old_feed(season):
        return shield_play_type
    if shield_play_type == "PASS" and int(row.get("interception") or 0) == 1:
        return "INTERCEPTION"
    return shield_play_type


# Three reviewed illegal forward passes after a credited run. The Shield
# player boxes reconcile only after removing the second action. Losman
# (2005 BUF-TB) and Harrington (ARI-DET) have the same wording but their
# boxes count both actions. Never apply a blanket text rule.
_ILLEGAL_FORWARD_PASS = {
    ("2004_08_NYG_MIN", 3977): ("00-0003739", 11, (3, 6, 10, 14)),
    ("2004_10_PHI_DAL", 3457): ("00-0011022", 2, (7, 10, 14, 93)),
    ("2005_08_GB_CIN", 3633): ("00-0005106", 4, (3, 10, 15, 21, 79)),
}


def _credited_stats(game_id: str | None, play: dict) -> list[dict]:
    """Remove only uncredited throws on the reviewed plays. Preserve the raw feed."""
    stats: list[dict] = play.get("stats") or []
    play_id = play.get("playId")
    if game_id is None or not isinstance(play_id, int):
        return stats
    reviewed = _ILLEGAL_FORWARD_PASS.get((game_id, play_id))
    if reviewed is None or "Illegal Forward Pass" not in (play.get("playDescription") or ""):
        return stats
    player, yards, codes = reviewed
    if tuple(s.get("statType") for s in stats) != codes:
        return stats
    if any(s.get("gsisPlayerId") != player for s in stats if s["statType"] in (10, 14, 15)):
        return stats
    if any(s.get("yards") != yards for s in stats if s["statType"] == 10):
        return stats
    # Favre's 11-yard toss to Franks is excluded from both passing and receiving totals.
    if 21 in codes and any(
        s.get("yards") != 11 or (s["statType"] == 21 and s.get("gsisPlayerId") != "00-0019644")
        for s in stats
        if s["statType"] in (15, 21)
    ):
        return stats
    return [s for s in stats if s["statType"] not in (14, 15, 21)]


def _play_type(
    row: Dict[str, Any], shield_play_type: Optional[str], desc: Optional[str] = None, *, season: int | None = None
) -> Optional[str]:
    """nflverse-style play_type from the summed stat outcomes + the feed's playType.

    Follows nflfastR's ``translate_play_type_nfl``: the feed's kick types win outright (a blocked-kick
    recovery pass or a nullified kickoff keeps its kick class), and a ``PENALTY`` play is ``no_play``
    unless the penalty was enforced between downs on a pass or run. An ``UNSPECIFIED`` play is ``no_play``
    when it carries a penalty or no pass / rush / punt / field-goal attempt; the 1999 and 2000 releases leave stat-less
    UNSPECIFIED rows untyped. Preserve that behavior for an unknown season too. Other feed types fall back to the stat outcomes.
    An extra-point attempt is ``extra_point`` even where the feed says ``UNSPECIFIED`` or ``PENALTY``: the 2001-2004 feed
    has no ``XP_KICK`` type (2,632 of its tries, every one ``extra_point`` in nflverse); no later play has that shape.
    qb_kneel / qb_spike are refined later from the description; this assigns the base class
    (pass/run/punt/field_goal/kickoff/extra_point/no_play).
    """
    kick = _KICK_PLAY_TYPES.get(shield_play_type or "")
    if kick is not None:
        return kick
    if shield_play_type in ("UNSPECIFIED", "PENALTY") and row.get("extra_point_attempt") == 1:
        return "extra_point"
    has_pass = row.get("pass_attempt") == 1
    has_rush = row.get("rush_attempt") == 1
    if shield_play_type == "PENALTY":
        between_downs = "enforced between downs" in (desc or "").lower()
        if has_pass and between_downs:
            return "pass"
        if has_rush and between_downs:
            return "run"
        return "no_play"
    if shield_play_type == "UNSPECIFIED":
        # The empty-stat fallback changes at 2001 in nflverse. Most of these are
        # standalone declined penalties. GAME and period markers have other feed types.
        if not row and (season is None or season < NFLVERSE_STATLESS_NO_PLAY_FIRST_SEASON):
            return None
        return next((label for col, label in _UNSPECIFIED_PLAY_TYPES if row.get(col) == 1), "no_play")
    return next((label for col, label in _STAT_PLAY_TYPES if row.get(col) == 1), None)


def _drive_ranges(drives: List[Dict[str, Any]]) -> List[tuple[float, float, Optional[str]]]:
    """(startSeq, endSeq, teamId) per drive, for play->possession assignment.

    An **open** drive — the in-progress drive of a live game, which carries
    ``endedPlaySequenceNumber: null`` (also ``endedPlayId`` / ``endedDescription``
    null) — still carries its ``teamId`` and ``startedPlaySequenceNumber``, so it
    gets a synthetic end: the next drive's start (exclusive) when a later drive
    exists, else ``+inf``. Dropping it (the pre-live behavior) left every play of
    the current drive with a null ``posteam``, hence null ``defteam`` /
    ``yardline_100`` / ``score_differential`` and a ``fixed_drive`` that never
    advanced. Finals are unaffected: every drive there has both endpoints.

    Drives missing ``startedPlaySequenceNumber`` are skipped (nothing anchors them).
    """
    out: List[List[Any]] = []
    for d in drives or []:
        start = d.get("startedPlaySequenceNumber")
        if start is None:
            continue
        end = d.get("endedPlaySequenceNumber")
        out.append([float(start), None if end is None else float(end), d.get("teamId")])
    out.sort(key=lambda r: r[0])
    for i, row in enumerate(out):
        if row[1] is None:
            row[1] = (out[i + 1][0] - 1.0) if i + 1 < len(out) else float("inf")
    return [(r[0], r[1], r[2]) for r in out]


def _posteam_for(seq: Optional[float], ranges: List[tuple[float, float, Optional[str]]]) -> Optional[str]:
    if seq is None:
        return None
    for start, end, team_id in ranges:
        if start <= seq <= end:
            return team_id
    return None


# A handful of stat columns are integer-ish indicators we want present (as 0) on
# every row so the frame schema is stable for downstream joins.
_BASE_INDICATORS = [
    "pass_attempt",
    "complete_pass",
    "incomplete_pass",
    "interception",
    "rush_attempt",
    "sack",
    "touchdown",
    "pass_touchdown",
    "rush_touchdown",
    "return_touchdown",
    "field_goal_attempt",
    "field_goal_made",
    "field_goal_missed",
    "field_goal_blocked",
    "extra_point_attempt",
    "two_point_attempt",
    "punt_attempt",
    "kickoff_attempt",
    "penalty",
    "fumble",
    "fumble_lost",
    "qb_hit",
    "safety",
    "timeout",
    "first_down_rush",
    "first_down_pass",
    "first_down_penalty",
    # --- defensive / tackling indicators (team_stats enablement) ---
    "solo_tackle",
    "assist_tackle",
    "tackle_with_assist",
    "tackled_for_loss",
    "fumble_forced",
    "fumble_not_forced",
    "fumble_out_of_bounds",
    # --- special-teams return flags (exact punt_returns / kickoff_returns inputs;
    #     calculate_stats.R assigns statIds 37/38/39 + 49/50 to the receiving team) ---
    "punt_fair_catch",
    "punt_downed",
    "punt_out_of_bounds",
    "kickoff_fair_catch",
    "kickoff_out_of_bounds",
    # --- extra-point sub-results (drive extra_point_result) ---
    "extra_point_good",
    "extra_point_failed",
    "extra_point_blocked",
    "extra_point_safety",
    "extra_point_aborted",
    # --- two-point sub-results (drive two_point_conv_result) ---
    "two_point_rush_good",
    "two_point_rush_failed",
    "two_point_rush_safety",
    "two_point_pass_good",
    "two_point_pass_failed",
    "two_point_pass_safety",
    "two_point_pass_reception_good",
    "two_point_pass_reception_failed",
    "two_point_return",
    # --- nflverse play_by_play flags (stat ids 6-9, 2, 20/30, 41-43/102, 51-52/105-106, laterals, 403-406) ---
    "third_down_converted",
    "third_down_failed",
    "fourth_down_converted",
    "fourth_down_failed",
    "punt_blocked",
    "punt_inside_twenty",
    "punt_in_endzone",
    "kickoff_inside_twenty",
    "kickoff_in_endzone",
    "kickoff_downed",
    "own_kickoff_recovery",
    "own_kickoff_recovery_td",
    "lateral_reception",
    "lateral_rush",
    "lateral_return",
    "lateral_recovery",
    "defensive_two_point_attempt",
    "defensive_two_point_conv",
    "defensive_extra_point_attempt",
    "defensive_extra_point_conv",
    # --- 2024 dynamic kickoff (stat ids 421-427; nflverse has no column for them) ---
    "kickoff_short_of_landing_zone",
    "kickoff_landing_zone_touchback",
    "kickoff_end_zone_touchback",
]
_BASE_NUMERICS = [
    "yards_gained",
    "air_yards",
    "yards_after_catch",
    "passing_yards",
    "rushing_yards",
    "receiving_yards",
    "penalty_yards",
    "kick_distance",
    "return_yards",
    "lateral_rushing_yards",
    "lateral_receiving_yards",
]
# Exact per-play stat-id count / yards-sum accumulators (int, default 0) that close
# the team_stats parity gaps. Each maps 1:1 onto a nflfastR calculate_stats.R term:
#   def_tackles_for_loss        = sum(stat_id == 402)            (count of 402 credits)
#   def_tackles_for_loss_yards  = sum((stat_id == 402) * yards)
#   td_ids_touchdown            = count of td_ids() TD stats -> exact def_tds downstream
#   misc_yards                  = sum((stat_id %in% 63:64) * yards)
#   fumble_recovery_own_lateral_yards = sum((stat_id %in% 57:58) * yards)
#   fumble_recovery_opp_lateral_yards = sum((stat_id %in% 61:62) * yards)
_BASE_COUNTS = [
    "def_tackles_for_loss",
    "def_tackles_for_loss_yards",
    "td_ids_touchdown",
    "misc_yards",
    "fumble_recovery_own_lateral_yards",
    "fumble_recovery_opp_lateral_yards",
]
_BASE_PLAYERS = [
    "passer_player_id",
    "passer_player_name",
    "rusher_player_id",
    "rusher_player_name",
    "receiver_player_id",
    "receiver_player_name",
    "td_player_id",
    "td_player_name",
    "td_team",
    "penalty_team",
    "timeout_team",
    # --- kicking / punting / returns ---
    "kicker_player_id",
    "kicker_player_name",
    "punter_player_id",
    "punter_player_name",
    "punt_returner_player_id",
    "punt_returner_player_name",
    "kickoff_returner_player_id",
    "kickoff_returner_player_name",
    "return_team",
    # --- defensive single-writer slots ---
    "interception_player_id",
    "interception_player_name",
    "sack_player_id",
    "sack_player_name",
    "safety_player_id",
    "safety_player_name",
    "blocked_player_id",
    "blocked_player_name",
    "penalty_player_id",
    "penalty_player_name",
    # --- defensive FILL-group slots (de-duped multi-participant) ---
    "solo_tackle_1_player_id",
    "solo_tackle_1_player_name",
    "solo_tackle_1_team",
    "solo_tackle_2_player_id",
    "solo_tackle_2_player_name",
    "solo_tackle_2_team",
    "assist_tackle_1_player_id",
    "assist_tackle_1_player_name",
    "assist_tackle_1_team",
    "assist_tackle_2_player_id",
    "assist_tackle_2_player_name",
    "assist_tackle_2_team",
    "assist_tackle_3_player_id",
    "assist_tackle_3_player_name",
    "assist_tackle_3_team",
    "assist_tackle_4_player_id",
    "assist_tackle_4_player_name",
    "assist_tackle_4_team",
    "tackle_with_assist_1_player_id",
    "tackle_with_assist_1_player_name",
    "tackle_with_assist_1_team",
    "tackle_with_assist_2_player_id",
    "tackle_with_assist_2_player_name",
    "tackle_with_assist_2_team",
    "tackle_for_loss_1_player_id",
    "tackle_for_loss_1_player_name",
    "tackle_for_loss_2_player_id",
    "tackle_for_loss_2_player_name",
    "half_sack_1_player_id",
    "half_sack_1_player_name",
    "half_sack_2_player_id",
    "half_sack_2_player_name",
    "qb_hit_1_player_id",
    "qb_hit_1_player_name",
    "qb_hit_2_player_id",
    "qb_hit_2_player_name",
    "pass_defense_1_player_id",
    "pass_defense_1_player_name",
    "pass_defense_2_player_id",
    "pass_defense_2_player_name",
    "forced_fumble_player_1_player_id",
    "forced_fumble_player_1_player_name",
    "forced_fumble_player_1_team",
    "forced_fumble_player_2_player_id",
    "forced_fumble_player_2_player_name",
    "forced_fumble_player_2_team",
    "fumbled_1_player_id",
    "fumbled_1_player_name",
    "fumbled_1_team",
    "fumbled_2_player_id",
    "fumbled_2_player_name",
    "fumbled_2_team",
    "fumble_recovery_1_player_id",
    "fumble_recovery_1_player_name",
    "fumble_recovery_1_team",
    "fumble_recovery_1_yards",
    "fumble_recovery_2_player_id",
    "fumble_recovery_2_player_name",
    "fumble_recovery_2_team",
    "fumble_recovery_2_yards",
    # --- own-kickoff recovery + lateral player slots ---
    "own_kickoff_recovery_player_id",
    "own_kickoff_recovery_player_name",
    "lateral_receiver_player_id",
    "lateral_receiver_player_name",
    "lateral_rusher_player_id",
    "lateral_rusher_player_name",
    "lateral_sack_player_id",
    "lateral_sack_player_name",
    "lateral_interception_player_id",
    "lateral_interception_player_name",
    "lateral_punt_returner_player_id",
    "lateral_punt_returner_player_name",
    "lateral_kickoff_returner_player_id",
    "lateral_kickoff_returner_player_name",
]

# Points scored ON a play by its scoringPlayType (attributed to scoringTeamId).
# Drives the per-play running score, which steps correctly at each scoring play
# (TD +6 at the TD, PAT +1 at the PAT) — unlike a bundled TD+PAT summary step.
_SCORING_POINTS = {"TOUCHDOWN": 6, "PAT": 1, "PAT2": 2, "FIELD_GOAL": 3, "SAFETY": 2}


def _reg_weeks(season: Optional[int]) -> int:
    """Regular-season weeks: 17 through 2020, 18 from 2021 (nflverse numbers playoff weeks after them)."""
    return 17 if (season is not None and season <= 2020) else 18


def _drive_text(yard_line: Optional[str]) -> Optional[str]:
    """``"SD 20"`` -> ``"LAC 20"``: nflverse's drive yard lines name the side by its current abbreviation."""
    parts = (yard_line or "").strip().rsplit(" ", 1)
    if len(parts) != 2:
        return yard_line.strip() if yard_line and yard_line.strip() else None
    side = _GAMEBOOK_TO_NFLVERSE.get(parts[0], parts[0])
    return f"{_RELOCATED.get(side, side)} {parts[1]}"


def _drive_transition(description: Optional[str], season: Optional[int] = None) -> Optional[str]:
    """nflverse's code for a Shield drive description, in the season's convention.

    ``"Blocked FG, Downs"`` -> ``"BLOCKED_FG,_DOWNS"`` (2003+), ``"BLOCKED_FG_DOWNS"`` (2001-2002), or the text as it is
    through 2000 (:data:`~sportsdataverse.nfl.model_vars.NFLVERSE_DRIVE_PROVIDER_TEXT_LAST_SEASON`).
    """
    if not description:
        return None
    if season is not None and season <= NFLVERSE_DRIVE_PROVIDER_TEXT_LAST_SEASON:
        return description
    gsis_2001 = season is not None and season <= NFLVERSE_DRIVE_CODE_NO_COMMA_LAST_SEASON
    if gsis_2001:
        description = description.replace(",", "")
    code = description.upper().replace(" ", "_")
    code = {"END_OF_GAME": "END_GAME", "END_OF_HALF": "END_HALF"}.get(code, code)
    # 2001-2002 nflverse leaves a drive the clock ended with no transition
    return None if gsis_2001 and code in ("END_GAME", "END_HALF") else code


def _drive_record(seq: Any, drive_by_seq: Dict[Any, Dict[str, Any]], season: Optional[int] = None) -> Dict[str, Any]:
    """The ``drive`` number and the drive's own summary from ``driveChart.drives[]``, as nflfastR reads them.

    nflfastR lifts its ``drive_*`` columns from the provider's per-drive object, joined on the play's drive
    number; the play's ``driveSequence`` is that join key (on 2015 it reproduces nflverse's play count, time of
    possession, penalty yards and first downs on every play). Prefixed ``_sd_`` until
    :func:`sportsdataverse.nfl.shield_pbp.drives.add_drive_detail` swaps them in.

    Through 2000 nflverse follows nflfastR's old-game rules instead (:data:`~sportsdataverse.nfl.model_vars.
    NFLVERSE_DRIVE_PROVIDER_TEXT_LAST_SEASON`): the provider's text, an unpadded clock, no penalty yards, a score
    only for a touchdown or field goal, and the previous drive's end as the start transition.
    """
    d = drive_by_seq.get(seq) or {}
    old = season is not None and season <= NFLVERSE_DRIVE_PROVIDER_TEXT_LAST_SEASON

    def flag(v: Any) -> Optional[int]:
        return None if v is None else int(bool(v))

    def clock(v: Optional[str]) -> Optional[str]:
        if not v:
            return None
        return v[1:] if old and len(v) == 5 and v.startswith("0") else (v if old else v.zfill(5))

    if old:
        prev = drive_by_seq.get(seq - 1) if isinstance(seq, int) else None
        started = (prev or {}).get("endedDescription")
        scored = d.get("endedDescription") in ("Touchdown", "Field Goal") if d else None
    else:
        started = d.get("startedDescription")
        gsis_2001 = season is not None and season <= NFLVERSE_DRIVE_CODE_NO_COMMA_LAST_SEASON
        scored = d.get("endedWithScore") if gsis_2001 else d.get("totalEndedWithScore")

    return {
        "drive": seq if d else None,
        # the aggregate fills in only where nflverse has a value without a record: a play naming a drive that has
        # none (a live game's open drive), or any play through 2000 (nflfastR's old-game path)
        "_sd_fill": bool(old or (isinstance(seq, int) and seq > 0 and not d)),
        "_sd_old": old,  # through 2000 nflverse has no penalty yards and unpadded clocks: never fill those
        "_sd_drive_play_count": d.get("plays"),
        "_sd_drive_time_of_possession": d.get("timeOfPossession"),
        "_sd_drive_first_downs": d.get("firstDowns"),
        "_sd_drive_inside20": flag(d.get("inside20")),
        "_sd_drive_ended_with_score": flag(scored),
        "_sd_drive_quarter_start": d.get("startedQuarter"),
        "_sd_drive_quarter_end": d.get("endedQuarter"),
        "_sd_drive_yards_penalized": None if old else d.get("yardsGainedByPenalty"),
        "_sd_drive_start_transition": _drive_transition(started, season) if d else None,
        "_sd_drive_end_transition": _drive_transition(d.get("endedDescription"), season),
        "_sd_drive_game_clock_start": clock(d.get("startedClock")),
        "_sd_drive_game_clock_end": clock(d.get("endedClock")),
        "_sd_drive_start_yard_line": _drive_text(d.get("startedYardLine")),
        "_sd_drive_end_yard_line": _drive_text(d.get("endedYardLine")),
        "_sd_drive_play_id_started": d.get("startedPlayId"),
        "_sd_drive_play_id_ended": d.get("endedPlayId"),
        # nflfastR joins the provider's drive onto every play: ``ydsnet`` is its yards plus penalty yards
        "ydsnet": d.get("yardsGainedNet"),
        "drive_real_start_time": d.get("startedTime"),
    }


def _nflverse_week(week: Any, season: Optional[int], season_type: Optional[str]) -> Any:
    """Shield's week, with playoff weeks continued past the regular season as nflverse (and its game_id) number them."""
    return int(week) + _reg_weeks(season) if season_type == "POST" and week is not None else week


def _resolve_teams_and_game_id(
    game: Dict[str, Any], season: Optional[int], game_id: Optional[str]
) -> tuple[Optional[str], Optional[str], Dict[str, str], Optional[str]]:
    """Resolve home/away nflverse abbrs, a teamId->abbr map, and the game_id.

    Shared by :func:`parse_game` and :func:`sportsdataverse.nfl.shield_pbp.playstats.build_playstats_frame`
    (both need the same ``teamId`` (UUID) -> nflverse abbr resolution to turn a
    Shield stat entry's raw ``teamId`` into a ``team_abbr`` column).
    """
    summary = game.get("summary") or {}
    home_abbr = _nflverse_abbr(_team_abbr(game["homeTeam"]), season) if game.get("homeTeam") else None
    away_abbr = _nflverse_abbr(_team_abbr(game["awayTeam"]), season) if game.get("awayTeam") else None
    team_by_id: Dict[str, str] = {}
    for side, abbr in (("homeTeam", home_abbr), ("awayTeam", away_abbr)):
        tid = (summary.get(side) or {}).get("teamId")
        if tid is not None and abbr is not None:
            team_by_id[tid] = abbr

    if game_id is None:
        game_id = nflverse_game_id(game, reg_weeks=_reg_weeks(season)) if game.get("homeTeam") else None

    return home_abbr, away_abbr, team_by_id, game_id


def _merge_base_stats(row: dict[str, Any], stat_row: dict[str, Any]) -> None:
    """Populate the stable play columns with nflfastR defaults for missing stats."""
    for col in _BASE_INDICATORS:
        row[col] = int(stat_row.get(col) or 0)
    for col in _BASE_COUNTS:
        # nflfastR sums these; the per-play value when no stat fires is 0 (not null).
        row[col] = int(stat_row.get(col) or 0)
    for col in _BASE_NUMERICS:
        row[col] = stat_row.get(col)
    for col in _BASE_PLAYERS:
        row[col] = stat_row.get(col)
    if stat_row and row["yards_gained"] is None:
        # No yardage stat fires on a play that gained nothing, or on a try. nflfastR writes 0 there
        # (2 on a good try); only rows with no stats at all (END QUARTER, GAME, a delay notice) stay null.
        # The drive and series results compare this with ydstogo, so a null loses the turnover on downs of
        # a fourth-down incompletion. The feed's own yardsGained is no substitute: it credits 9 yards to a
        # blocked field goal.
        good_try = stat_row.get("two_point_rush_good") or stat_row.get("two_point_pass_good")
        row["yards_gained"] = 2 if good_try else 0


def _penalty_try(play: dict[str, Any], team: str) -> bool:
    """Match an uncredited try between a touchdown and the live attempt.

    The XP board is also used for between-downs notices. Require evidence
    of a kick or conversion formation, and only a penalty stat. In particular,
    a blocked kick can mention a defensive two-point return in its text.
    """
    if play.get("playType") not in ("PENALTY", "XP_KICK") or play.get("playScored"):
        return False
    board = (play.get("prePlayByPlay") or "").split()
    if len(board) < 2 or board[1] != "XP" or _GAMEBOOK_TO_NFLVERSE.get(board[0], board[0]) != team:
        return False
    stats = play.get("stats") or []
    if len(stats) != 1 or stats[0].get("statType") != 93:
        return False
    desc = play.get("playDescription") or ""
    return play["playType"] == "XP_KICK" or any(
        marker in desc
        for marker in ("(Kick formation)", "(Pass formation)", "extra point", "TWO-POINT CONVERSION ATTEMPT")
    )


def _try_possession(
    play: dict[str, Any],
    stat_row: dict[str, Any],
    posteam: str | None,
    last_td_team: str | None,
    pending_try: str | None,
    recover_penalties: bool,
) -> tuple[str | None, str | None]:
    """Return this play's offense and the team still eligible for another nullified try."""
    if posteam is None:
        # Tries after defensive and return touchdowns fall between drive
        # ranges. nflfastR assigns the scoring team for fixed_drive.
        if stat_row.get("extra_point_attempt") == 1 or stat_row.get("two_point_attempt") == 1:
            posteam = last_td_team
        # Only a penalty-only try can extend a sequence (BAL at MIA, 2015).
        # Keep the original spot and attempt flags on each nullified play.
        elif pending_try is not None and recover_penalties and _penalty_try(play, pending_try):
            return pending_try, pending_try
    return posteam, None


def _drive_chart(game: Mapping[str, Any]) -> Mapping[str, Any]:
    """Allow missing charts but reject malformed provider data before indexing rows."""
    chart = game.get("driveChart")
    if chart is None:
        return {}
    if not isinstance(chart, Mapping):
        raise ValueError("Shield driveChart must be an object")
    for key in ("plays", "drives"):
        rows = chart.get(key)
        if rows is not None and (not isinstance(rows, list) or any(not isinstance(row, Mapping) for row in rows)):
            raise ValueError(f"Shield driveChart.{key} must be an array of objects")
    return chart


def parse_game(game: Dict[str, Any], game_id: Optional[str] = None) -> pl.DataFrame:
    """Parse one Shield game payload into a base play-level polars frame.

    Args:
        game: A single Shield game object (one ``nfl/raw/{season}/{game_id}.json``).
        game_id: Override the nflverse game_id; computed from the payload when None.

    Returns:
        A polars DataFrame, one row per play (sorted by play sequence), carrying
        identifiers, possession, down/distance/field-position, clock fields,
        play_type, and the summed per-play stat columns. Empty payloads return a
        zero-row frame.
    """
    season = int(game["season"]) if game.get("season") is not None else None
    season_type = game.get("seasonType")
    week = _nflverse_week(game.get("week"), season, season_type)
    dc = _drive_chart(game)
    plays = dc.get("plays") or []

    home_abbr, away_abbr, team_by_id, game_id = _resolve_teams_and_game_id(game, season, game_id)

    ranges = _drive_ranges(dc.get("drives") or [])
    drive_by_seq = {d.get("sequence"): d for d in dc.get("drives") or [] if d.get("sequence") is not None}

    rows: List[Dict[str, Any]] = []
    last_td_team: str | None = None
    pending_try: str | None = None
    # Earlier backfills and the 1999 correction live in nfl-data. Limit this to the replayed seasons.
    recover_penalties = (
        season is not None
        and SHIELD_PENALTY_TRY_FIRST_SEASON <= season <= SHIELD_PENALTY_TRY_LAST_SEASON
        and season_type in ("REG", "POST")
    )
    for p in plays:
        if p.get("playDeleted"):
            continue
        seq = p.get("playSequenceNumber")
        pos_team_id = _posteam_for(float(seq) if seq is not None else None, ranges)
        posteam = team_by_id.get(pos_team_id) if pos_team_id else None
        stat_row = sum_play_stats(_credited_stats(game_id, p))
        posteam, pending_try = _try_possession(p, stat_row, posteam, last_td_team, pending_try, recover_penalties)
        if p.get("playScored") and p.get("scoringPlayType") == "TOUCHDOWN":
            last_td_team = team_by_id.get(p.get("scoringTeamId"))
            pending_try = last_td_team
        defteam = None
        if posteam is not None:
            defteam = away_abbr if posteam == home_abbr else home_abbr

        # Resolve every teamId-valued stat column to an nflverse abbr. Covers the
        # scalar team cols (td/penalty/timeout/return) plus the FILL-group ``*_team``
        # slots (tackles, fumbles, forced fumbles, recoveries) used by team_stats.
        for tcol in stat_row:
            if tcol.endswith("_team") and stat_row.get(tcol) in team_by_id:
                stat_row[tcol] = team_by_id[stat_row[tcol]]

        quarter = p.get("quarter")
        play_id = p.get("playId")
        clock_str = _apply_clock_typo_fix(game_id, play_id, p.get("clockTime"))
        clock_str = _impute_clock(clock_str, p.get("playDescription"))
        qsr = _clock_to_seconds(clock_str)
        half_sr, game_sr = _seconds_remaining(quarter, qsr)

        feed_type = _feed_type(p.get("playType"), stat_row, season)
        row: Dict[str, Any] = {
            "game_id": game_id,
            "season": season,
            "week": week,
            "season_type": season_type,
            "play_id": p.get("playId"),
            "play_seq": float(seq) if seq is not None else None,
            "posteam": posteam,
            "defteam": defteam,
            "home_team": home_abbr,
            "away_team": away_abbr,
            "home": 1 if (posteam is not None and posteam == home_abbr) else 0,
            "qtr": quarter,
            "game_half": _game_half(quarter),
            # Feed uses down=0 for non-scrimmage plays (kickoffs/PATs/timeouts);
            # nflverse leaves down null there.
            "down": (p.get("down") or None),
            "ydstogo": p.get("yardsRemaining"),
            "yardline_100": _yardline_100(p.get("yardLine"), posteam),
            "goal_to_go": 1 if p.get("playIsGoalToGo") else 0,
            "quarter_seconds_remaining": qsr,
            "half_seconds_remaining": half_sr,
            "game_seconds_remaining": game_sr,
            "play_type": _play_type(stat_row, feed_type, p.get("playDescription"), season=season),
            "yards_gained": None,  # _merge_base_stats
            "desc": p.get("playDescription"),
            # SDV extension: the same text with each player's jersey number ("31-Da.Johnson"), which nflfastR's
            # name-to-id rules read (2020 HOU's two "D.Johnson" rushers, #25 and #31). On 96-100% of plays in 1999
            # and from 2003; mostly null in the 2000-02 thin-feed years.
            "desc_with_jersey_numbers": p.get("playDescriptionWithJerseyNumbers"),
            "shield_play_type": p.get("playType"),
            "play_type_nfl": _play_type_nfl(feed_type, stat_row, season=season),
            "special_teams_play_type": p.get("specialTeamsPlayType"),
            "sp": 1 if p.get("playScored") else 0,  # nflverse scoring-play indicator
        }
        _merge_base_stats(row, stat_row)
        # Per-play points (for the running score), attributed to home/away.
        pts = _SCORING_POINTS.get(p.get("scoringPlayType"), 0) if p.get("playScored") else 0
        score_team = team_by_id.get(p.get("scoringTeamId"))
        row["_points_home"] = pts if score_team == home_abbr else 0
        row["_points_away"] = pts if score_team == away_abbr else 0
        row.update(
            _drive_record(p.get("driveSequence"), drive_by_seq, season)
            | _feed_play_fields(p, clock_str, feed_type, season)
        )
        rows.append(row)

    if not rows:
        return pl.DataFrame()

    # infer_schema_length=None scans all rows: sparse player/team columns are null
    # for the first 100+ plays in many games, which would otherwise be inferred as
    # Null dtype and then fail when a later string value appears.
    df = pl.DataFrame(rows, infer_schema_length=None).with_columns(pl.col("desc_with_jersey_numbers").cast(pl.String))
    # Native orders by play_seq; nflfastR's arrange() puts NA-clock rows first
    # within quarter -- no ported rule depends on that ordering (verified in
    # the final whole-branch review).
    df = _quarter_end_possession(df.sort("play_seq"))
    df = _add_special_teams_derivations(df)
    return _add_feed_columns(df)


def _quarter_end_possession(df: pl.DataFrame) -> pl.DataFrame:
    """The team on an ``END QUARTER`` row, by nflfastR's rule: the next row's team, within the half.

    A drive's range of play sequences usually runs past the whistle, so the row would keep the team whose drive just
    ended. nflfastR reads the team of the row after it in the same half instead, which leaves ``END QUARTER 2`` and
    ``END QUARTER 4`` with none: a half is over and nobody has the ball (nflverse, every such row 1999 to 2026).

    A quarter that has only just ended in a game still being played has no row after it yet. The first and third
    quarters keep the feed's team there, because the ball does not change hands.
    """
    # (the feed gives these rows no yard line, so yardline_100 is null whoever has the ball)
    newest = (pl.int_range(pl.len()) == pl.len() - 1) & ~pl.col("qtr").is_in([2, 4])
    df = df.with_columns(
        _ends_quarter=pl.col("desc").fill_null("").str.contains("END QUARTER") & ~newest,
        _next_team=pl.col("posteam").shift(-1).over("game_half", order_by="play_seq"),
    )
    is_home = pl.col("_next_team") == pl.col("home_team")  # null when nobody has the ball
    replacement = {
        "posteam": pl.col("_next_team"),
        "defteam": pl.when(is_home).then("away_team").when(~is_home).then("home_team"),
        "home": is_home.fill_null(False).cast(pl.Int64),
    }
    return df.with_columns(
        pl.when("_ends_quarter").then(new).otherwise(pl.col(col)).alias(col) for col, new in replacement.items()
    ).drop("_ends_quarter", "_next_team")


# The feed play types nflverse's ``special_teams_play`` flags (2007 / 2014 / 2024: every KICK_OFF, PUNT and XP_KICK
# play, and nothing else -- not FIELD_GOAL, not FREE_KICK). Through 2002 it flags FIELD_GOAL too.
_SPECIAL_TEAMS_FEED_TYPES = ("KICK_OFF", "PUNT", "XP_KICK")


def _feed_play_fields(
    p: Dict[str, Any], clock: Optional[str], feed_type: Optional[str], season: int | None
) -> Dict[str, Any]:
    """nflverse's raw-feed play columns, read off one Shield play (nflfastR ``get_pbp_nfl``).

    nflverse reads 1999-2002 from an older feed, and its formats are kept for those seasons: in 1999-2000 ``time``
    has no leading zero (``"4:14"``) except on the quarter and game ends (``"00:00"``) and ``quarter_end`` is set on
    ``END GAME`` too; through 2002 ``time_of_day`` is the bare local ``"16:05:18"`` (the Shield value is the same
    stadium time under a wrong ``Z``).
    """
    desc, start = p.get("playDescription") or "", p.get("playStartTime")
    bare_clock = season is not None and season <= NFLVERSE_BARE_CLOCK_LAST_SEASON
    if _old_feed(season):
        start = start and start[11:19]
        if bare_clock and clock and clock.startswith("0") and not desc.startswith("END "):
            clock = clock[1:]
    return {
        "time": clock,  # the display clock after the GAME / END QUARTER imputation, as nflfastR's ``time``
        "quarter_end": int("END QUARTER" in desc or (bare_clock and "END GAME" in desc)),
        "order_sequence": p.get("playSequenceNumber"),
        "time_of_day": start,
        "end_clock_time": p.get("playEndTime"),
        "play_deleted": 0,  # the parser skips deleted plays
        "special_teams_play": int(
            feed_type in _SPECIAL_TEAMS_FEED_TYPES or (feed_type == "FIELD_GOAL" and _old_feed(season))
        ),
        "_yrdln": _drive_text(p.get("yardLine")),
    }


def _add_feed_columns(df: pl.DataFrame) -> pl.DataFrame:
    """``yrdln`` / ``side_of_field`` from the feed's yard line, plus the feed columns nflverse publishes empty.

    nflfastR splits the side off the raw yard line, then fills an empty yard line (a timeout, a quarter end)
    from the next play, so ``side_of_field`` stays null there while ``yrdln`` does not. Midfield is ``MID 50``,
    also where the 1999-2016 feed names a team there (``"DAL 50"``); 1999's ``side_of_field`` is ``MID`` with it.
    ``play_clock`` is ``"0"`` and ``st_play_type`` / ``end_yard_line`` are null on every nflverse play of
    2007, 2014 and 2024; the Shield feed carries none of the three, so they are published as nflverse has them.
    """
    yard_line = pl.col("_yrdln").cast(pl.Utf8)
    raw = yard_line.str.replace(r"^(?:[A-Z]+ )?50$", "MID 50")
    side = pl.when(pl.col("season") == 1999).then(raw).otherwise(yard_line)
    # cast even when a game has no value (a pregame payload has no drive record, most games no lateral)
    text: tuple[str, ...] = ("time", "time_of_day", "end_clock_time", "drive_real_start_time")
    text += tuple(c for c in _BASE_PLAYERS if c.endswith(("_player_id", "_player_name")))
    return df.with_columns(
        [pl.col(c).cast(pl.Utf8) for c in text],
        side_of_field=side.str.split(" ").list.first(),
        yrdln=pl.when(yard_line.is_null()).then(raw.shift(-1)).otherwise(raw),
        ydsnet=pl.col("ydsnet").cast(pl.Int64),
        order_sequence=pl.col("order_sequence").cast(pl.Float64),
        # ponytail: constants matching nflverse's feed; read the real field if Shield ever carries one
        play_clock=pl.lit("0"),
        st_play_type=pl.lit(None, pl.Utf8),
        end_yard_line=pl.lit(None, pl.Utf8),
    ).drop("_yrdln")


# nflverse play_types that count as special teams (helper_additional_functions.R).
_SPECIAL_PLAY_TYPES = ("extra_point", "field_goal", "kickoff", "punt")


def _add_special_teams_derivations(df: pl.DataFrame) -> pl.DataFrame:
    """Derive ``two_point_conv_result``, ``extra_point_result`` and ``special``.

    Faithful port of nflfastR's mutations:

    * ``two_point_conv_result`` — from the two_point_*_good / _failed / _safety /
      _return sub-indicators when ``two_point_attempt == 1``
      (``helper_add_nflscrapr_mutations.R``).
    * ``extra_point_result`` — from the extra_point_good / _failed / _blocked /
      _safety / _aborted sub-indicators (``aggregate_game_stats_kicking.R``).
    * ``special`` — 1 when ``play_type`` is a special-teams type
      (``helper_additional_functions.R``).

    Args:
        df: The base play frame (post per-row stat merge), carrying the
            two_point_* / extra_point_* sub-indicator columns.

    Returns:
        The frame with ``two_point_conv_result`` (success/failure/safety/return/
        None), ``extra_point_result`` (good/failed/blocked/safety/aborted/None),
        and ``special`` (Int64 0/1) added.
    """
    two_pt = pl.col("two_point_attempt") == 1
    df = df.with_columns(
        two_point_conv_result=pl.when(
            two_pt
            & (
                (pl.col("two_point_rush_good") == 1)
                | (pl.col("two_point_pass_good") == 1)
                | (pl.col("two_point_pass_reception_good") == 1)
            )
        )
        .then(pl.lit("success"))
        .when(
            two_pt
            & (
                (pl.col("two_point_rush_failed") == 1)
                | (pl.col("two_point_pass_failed") == 1)
                | (pl.col("two_point_pass_reception_failed") == 1)
            )
        )
        .then(pl.lit("failure"))
        .when(two_pt & ((pl.col("two_point_rush_safety") == 1) | (pl.col("two_point_pass_safety") == 1)))
        .then(pl.lit("safety"))
        .when(two_pt & (pl.col("two_point_return") == 1))
        .then(pl.lit("return"))
        .otherwise(None),
        extra_point_result=pl.when(pl.col("extra_point_good") == 1)
        .then(pl.lit("good"))
        .when(pl.col("extra_point_failed") == 1)
        .then(pl.lit("failed"))
        .when(pl.col("extra_point_blocked") == 1)
        .then(pl.lit("blocked"))
        .when(pl.col("extra_point_safety") == 1)
        .then(pl.lit("safety"))
        .when(pl.col("extra_point_aborted") == 1)
        .then(pl.lit("aborted"))
        .otherwise(None),
        special=pl.col("play_type").is_in(_SPECIAL_PLAY_TYPES).fill_null(False).cast(pl.Int64),
    )
    return df


## ``fixed_drive`` (+ ``drive_*`` detail columns) has moved to
## :func:`sportsdataverse.nfl.shield_pbp.drives.add_drive_detail` — the faithful 9-rule §8 cascade
## needs ``field_goal_result`` (a labels-stage column) and post-description
## ``play_type``, neither of which exist yet at this point in the pipeline. See
## ``sportsdataverse/nfl/shield_pbp/build.py`` for the new wiring position (after ``add_labels``).
