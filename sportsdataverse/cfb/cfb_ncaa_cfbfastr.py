"""Map stats.ncaa.org MFB pbp (``parse_cfb_ncaa_pbp`` output) to cfbfastR-named columns.

Takes the 49-column NCAA structural frame and emits as many of the ~330
cfbfastR ``cfb_pbp`` columns as a raw-text parser can honestly produce -- ids,
pos/def teams, period/clock, down/distance/yards_to_goal, running scores,
participant names (cfbfastR "First Last" naming, the tacklers, sackers, hurriers,
pass breakup, forced fumble, penalized player, holder and long snapper among them),
play-type labels, and the flag family. Model outputs (EPA/WP/...) and ESPN athlete
ids are out of scope by design: NCAA states no ESPN id, and none is invented.

The private _ncaa_game module reconciles page evidence without multiplying
plays. Here we walk one contest in page order, credit each play, repair end
spots, then append any omitted overtime possessions. Window columns use this
final order. Season denotes the fall year, including bowls played in January.

Input: the frame from :func:`sportsdataverse.cfb.cfb_ncaa_pbp.parse_cfb_ncaa_pbp`.
Optional ``drives`` / ``linescore`` frames (from
:mod:`sportsdataverse.cfb.cfb_ncaa_box`) refine period + home/away when the
full bundle is available; ``ot_drives`` takes a
:func:`sportsdataverse.cfb.cfb_ncaa_box.parse_cfb_ncaa_drives` frame (overtime
rows are selected internally via ``period > 4``).

**Provenance.** Graduated from the ``ncaa-mfb-football-raw`` producer's
``python/mfb_cfbfastr.py`` (behavior-preserving port; the four heuristics --
FCS defense-labeled-drive majority vote, away/home checkpoint-slot vote,
linescore-arbitrated score snapping, OT synthesis -- are unchanged).
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.cfb._ncaa_game import (
    _TRY_ON_ROW_RE as _TRY_ON_ROW_RE,
)
from sportsdataverse.cfb._ncaa_game import (
    Game,
    GameClock,
    Scoreboard,
    _exact_side,
    decode_game,
    ruling,
)
from sportsdataverse.cfb._ncaa_game import (
    _end_code_aliases as _end_code_aliases,
)
from sportsdataverse.cfb.cfb_ncaa_cfbfastr_extras import (
    _FLAGS as _FLAGS,  # re-exported: the tests read it from here
)
from sportsdataverse.cfb.cfb_ncaa_cfbfastr_extras import (
    _actor_names,
    _first_last,
    _native_extras,
)
from sportsdataverse.cfb.cfb_ncaa_cfbfastr_extras import (
    _norm_team as _norm_team,
)
from sportsdataverse.cfb.cfb_ncaa_pbp import (
    _NAME,
    _RECOVERED_BY_RE,
    _REVIEW_RE,
    _YL_TOKEN,
    _match_code,
    _norm_code,
    _split_yard_line,
    _yl_candidates,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "CFBFASTR_SCHEMA",
    "to_cfbfastr",
]

_TRAILING_CLOCK_RE = re.compile(r"clock (\d{1,2}:\d{2})")
# the spot a penalty is enforced TO, on pages that state the walk-off ("PENALTY IND
# Holding 10 yards from FIU49 to IND41"). Older pages write "10 yards to the VU32",
# which the parser's own end-yard-line rule already reads.
_PENALTY_SPOT_RE = re.compile(rf"\d+ yards? from {_YL_TOKEN} to ({_YL_TOKEN})(?!\w)", re.I)
_INT_BY_RE = re.compile(rf"intercepted by ({_NAME})")
_RET_YDS_RE = re.compile(r"return (\d+) yards", re.I)
# XP result. Anchored on the attempt (NC13): a bare "good" also reads out of a
# tackler's name -- "kick attempt failed ( blocked by Yeoman,Corey) ... (Gooden,Darius)"
# scored the missed kick. Both cases appear; "NO GOOD"/"no good" must not match.
_KICK_GOOD_RE = re.compile(r"attempt\s+good", re.I)
# NC20: a two-point try is good on "rush attempt Successful" (2025 pages) and "rush attempt good" /
# "pass attempt to Black, Tarik good" (pages through 2021), the word not a player's surname: not "Good, Sam"
# (a capitalized given name after the comma; "Successful PENALTY ..." still counts) and not past a " by "
# ("... deflected by Sam Good"). "failed" / "no good" is a miss, and so is an incompletion, an
# interception or a break-up.
_TWO_POINT_GOOD_RE = re.compile(
    r"(?:pass|run|rush) attempt(?: to (?:(?! by )[^()])*?)? (?:successful|good)\b(?!,\s*(?-i:[A-Z][a-z]))", re.I
)
_TWO_POINT_MISS_RE = re.compile(r"\bno good\b|\bfailed\b|unsuccessful|incomplete|intercept|broken up", re.I)
# the try printed on the touchdown's own row (2019-era pages): "..., HARRIS, Clayton kick attempt good."
_SAME_ROW_TRY_RE = re.compile(rf"kick attempt good|{_TWO_POINT_GOOD_RE.pattern}", re.I)


def _two_point_good(text: str) -> bool:
    text = _REVIEW_RE.split(text, 1)[0]  # the ruling, not a review's reprinted "(Original Play: ...)"
    m = _TWO_POINT_GOOD_RE.search(text)
    return m is not None and not _TWO_POINT_MISS_RE.search(text, m.start())


#: play rows that are game furniture, not plays (dropped from the cfbfastR frame
#: after they've fed the stateful pass).
_MARKER_TYPES = {"drive_start", "coin_toss"}


#: end_how -> cfbfastR play_type label for synthesized OT rows. Every value is
#: one cfbfastR publishes; a code with no entry falls back to "Unknown" rather
#: than leaking the raw NCAA drive code into play_type.
_OT_END_HOW_LABEL = {
    # "Uncategorized Touchdown" is cfbfastR's label for a touchdown it cannot
    # attribute to a rush/pass/return; a synthesized OT row is a drive summary,
    # so the scoring play behind it is exactly that -- unattributable.
    "TD": "Uncategorized Touchdown",
    "FG": "Field Goal Good",
    "FGA": "Field Goal Missed",
    "PUNT": "Punt",
    "INT": "Interception Return",
    "FUMB": "Fumble Recovery (Opponent)",
    "SAF": "Safety",
    # cfbfastR has no play-level label for a downs turnover (the drive result
    # carries it); the last play of such a drive is unknowable from a summary.
    "DOWNS": "Unknown",
    "HALF": "End of Game",
    "END": "End of Game",
}

#: every emitted column, in order. The stateful pass builds the leading
#: columns; the trailing window/lag columns (from ``lag_pos_team`` on) are
#: polars ops appended after frame construction. Dtypes were frozen from the
#: mapper's output on the committed real-game fixture corpus.
CFBFASTR_SCHEMA: dict[str, pl.DataType] = {
    # ids / context
    "game_id": pl.Int64,
    "id_play": pl.Int64,
    "drive_id": pl.Int64,
    "game_play_number": pl.Int64,
    "half_play_number": pl.Int64,
    "drive_play_number": pl.Int64,
    "drive_number": pl.Int64,
    "season": pl.Int64,
    "year": pl.Int64,
    "week": pl.Int64,
    "period": pl.Int64,
    "half": pl.Int64,
    "clock.minutes": pl.Int64,
    "clock.seconds": pl.Int64,
    "TimeSecsRem": pl.Int64,
    "Under_two": pl.Boolean,
    # teams
    "pos_team": pl.Utf8,
    "def_pos_team": pl.Utf8,
    "offense_play": pl.Utf8,
    "defense_play": pl.Utf8,
    "home": pl.Utf8,
    "away": pl.Utf8,
    # score (after the play, cfbfastR convention for offense/defense_score)
    "pos_team_score": pl.Int64,
    "def_pos_team_score": pl.Int64,
    "offense_score": pl.Int64,
    "defense_score": pl.Int64,
    "pos_score_diff": pl.Int64,
    "score_pts": pl.Int64,
    "scoring_play": pl.Boolean,
    "scoring": pl.Boolean,
    # situation
    "down": pl.Int64,
    "distance": pl.Int64,
    "yard_line": pl.Utf8,
    "yards_to_goal": pl.Int64,
    "yards_to_goal_end": pl.Int64,
    "Goal_To_Go": pl.Boolean,
    "log_ydstogo": pl.Float64,
    "yards_gained": pl.Int64,
    # typing
    "play_type": pl.Utf8,
    "orig_play_type": pl.Utf8,
    "play_text": pl.Utf8,
    "rush": pl.Boolean,
    "rush_td": pl.Boolean,
    "pass": pl.Boolean,
    "pass_td": pl.Boolean,
    "pass_attempt": pl.Boolean,
    "completion": pl.Boolean,
    "target": pl.Boolean,
    "sack": pl.Boolean,
    "sack_vec": pl.Boolean,
    "int": pl.Boolean,
    "int_td": pl.Boolean,
    "turnover_vec": pl.Boolean,
    "downs_turnover": pl.Boolean,
    "touchdown": pl.Boolean,
    "td_play": pl.Boolean,
    "safety": pl.Boolean,
    "fumble_vec": pl.Boolean,
    "punt": pl.Boolean,
    "punt_play": pl.Boolean,
    "kickoff_play": pl.Boolean,
    "kick_play": pl.Boolean,
    "fg_inds": pl.Boolean,
    "fg_made": pl.Boolean,
    "punt_blocked": pl.Boolean,
    "punt_fair_catch": pl.Boolean,
    "firstD_by_yards": pl.Boolean,
    "firstD_by_penalty": pl.Boolean,
    # penalties
    "penalty_flag": pl.Boolean,
    "penalty_no_play": pl.Boolean,
    "penalty_declined": pl.Boolean,
    "penalty_offset": pl.Boolean,
    "penalty_text": pl.Utf8,
    "yds_penalty": pl.Int64,
    # participants (cfbfastR "First Last")
    "rusher_player_name": pl.Utf8,
    "passer_player_name": pl.Utf8,
    "receiver_player_name": pl.Utf8,
    "interception_player_name": pl.Utf8,
    "punter_player_name": pl.Utf8,
    "punt_returner_player_name": pl.Utf8,
    "fg_kicker_player_name": pl.Utf8,
    "kickoff_player_name": pl.Utf8,
    "kickoff_returner_player_name": pl.Utf8,
    # the defense and the try unit, also "First Last" (:func:`_actor_names`)
    "solo_tackle_1_player_name": pl.Utf8,
    "assist_tackle_1_player_name": pl.Utf8,
    "assist_tackle_2_player_name": pl.Utf8,
    "sack_player_name": pl.Utf8,
    "sack_player_name2": pl.Utf8,
    "qb_hurry_player_name": pl.Utf8,
    "qb_hurry_player_name2": pl.Utf8,
    "pass_breakup_player_name": pl.Utf8,
    "fumble_forced_player_name": pl.Utf8,
    "penalty_player_name": pl.Utf8,
    "holder_player_name": pl.Utf8,
    "long_snapper_player_name": pl.Utf8,
    "formation": pl.Utf8,
    "out_of_bounds": pl.Boolean,
    # the parser's native extras and play-text flags (cfb_ncaa_text_flags), as they are there
    "qb_scramble": pl.Boolean,
    "run_direction": pl.Utf8,
    "pass_depth": pl.Utf8,
    "pass_direction": pl.Utf8,
    "air_yards": pl.Int64,
    "pass_breakup": pl.Boolean,
    "qb_hurry": pl.Boolean,
    "kickoff_onside": pl.Boolean,
    "touchback": pl.Boolean,
    "kickoff_tb": pl.Boolean,
    "punt_tb": pl.Boolean,
    "kickoff_fair_catch": pl.Boolean,
    "kickoff_oob": pl.Boolean,
    "punt_oob": pl.Boolean,
    "kickoff_downed": pl.Boolean,
    "punt_downed": pl.Boolean,
    "muffed": pl.Boolean,
    "muffed_player_name": pl.Utf8,
    "kick_blocked": pl.Boolean,
    "kick_block_player_name": pl.Utf8,
    "replay_or_challenge": pl.Int64,
    "replay_or_challenge_result": pl.Utf8,
    "timeout_team": pl.Utf8,
    "qb_spike": pl.Boolean,
    "targeting": pl.Boolean,
    "lateral": pl.Boolean,
    "yds_rushed": pl.Int64,
    "yds_receiving": pl.Int64,
    "yds_sacked": pl.Int64,
    "yds_punted": pl.Int64,
    "yds_punt_return": pl.Int64,
    "yds_kickoff": pl.Int64,
    "yds_kickoff_return": pl.Int64,
    "yds_int_return": pl.Int64,
    "yds_fg": pl.Int64,
    "drive_result": pl.Utf8,
    "drive_scoring": pl.Boolean,
    "ot_synthesized": pl.Boolean,
    "game_completed": pl.Boolean,
    # window/lag bookkeeping (appended after the stateful pass)
    "lag_pos_team": pl.Utf8,
    "lead_pos_team": pl.Utf8,
    "lag_play_type": pl.Utf8,
    "lead_play_type": pl.Utf8,
    "lag_play_text": pl.Utf8,
    "lead_play_text": pl.Utf8,
    "change_of_pos_team": pl.Boolean,
    "play_after_turnover": pl.Boolean,
    "n_plays_in_game": pl.UInt32,
}

#: columns appended by the window/lag pass (not part of the row dicts).
_WINDOW_COLS = (
    "lag_pos_team",
    "lead_pos_team",
    "lag_play_type",
    "lead_play_type",
    "lag_play_text",
    "lead_play_text",
    "change_of_pos_team",
    "play_after_turnover",
    "n_plays_in_game",
)

_ROW_SCHEMA: dict[str, pl.DataType] = {k: t for k, t in CFBFASTR_SCHEMA.items() if k not in _WINDOW_COLS}


def _clock_secs(clock: str | None) -> int | None:
    if not clock or ":" not in clock:
        return None
    mm, ss = clock.split(":", 1)
    try:
        return int(mm) * 60 + int(ss)
    except ValueError:
        return None


def _split_end_yard_line(token: str | None, codes: list[str], aliases: dict[str, str]) -> tuple[str | None, int] | None:
    """(game side code, yard) of a play-text end yard line: the game's codes, then a learned
    alias, then the shared rule's prefix match.

    The learned alias comes first because a prefix match can be confidently wrong: in
    Tulane (TLN) at Tulsa (TUL), the text's "TULANE30" starts with the OTHER team's code.
    """
    if not token:
        return None
    exact = _exact_side(token, codes)
    if exact:
        return exact
    alias = next(((aliases[_norm_code(c)], n) for c, n in _yl_candidates(token) if _norm_code(c) in aliases), None)
    return alias or _split_yard_line(token, codes)


def _penalty_end_ytg(
    text: str | None,
    offense: str | None,
    own_side: dict[str, str],
    codes: list[str],
    aliases: dict[str, str],
) -> int | None:
    """``yards_to_goal`` of the spot a penalty enforced on this row walks the ball to.

    Measured in the CURRENT offense's frame, exactly like the row's own ``end_ytg``, so
    the end-state loop's change-of-possession arm still flips it for the next offense.
    ``None`` when the row states no walk-off (declined/offsetting penalties, and the
    older pages that write the enforcement spot as a plain "to the VU32" -- there the
    parser's own end yard line is already the post-enforcement spot).

    The reprinted "(Original Play: ...)" of an overturned call is cut first (NC5): the
    enforcement that stands is the one before the review note.
    """
    if not text or offense not in own_side:
        return None
    spots = _PENALTY_SPOT_RE.findall(_REVIEW_RE.split(text, 1)[0])
    if not spots:
        return None
    end = _split_end_yard_line(spots[-1], codes, aliases)
    if end is None:
        return None
    end_side, end_num = end
    return 100 - end_num if end_side is not None and own_side[offense] == end_side else end_num


def _recovering_team(text: str, own_side: dict[str, str], aliases: dict[str, str]) -> str | None:
    """The team named by the play's last "recovered by <code>", or None when the code
    cannot be placed (the game's codes, then a learned alias, then a unique prefix)."""
    recov = _RECOVERED_BY_RE.findall(_REVIEW_RE.split(text, 1)[0])
    if not recov:
        return None
    codes = list(own_side.values())
    code = _match_code(recov[-1], codes) or aliases.get(_norm_code(recov[-1]))
    return next((t for t, c in own_side.items() if c == code), None)


def _td_by_defense(
    r: dict[str, Any],
    offense: str | None,
    own_side: dict[str, str],
    end: tuple[str | None, int] | None,
    recovered: str | None,
) -> bool:
    """Whether a TOUCHDOWN row was scored by its drive's DEFENSE (a return touchdown).

    The team that last recovered a fumble scored it (a page can print "recovered by
    WKU ... at WKU29 TOUCHDOWN" without narrating the return, so this comes before
    the geometry). Else the end spot says whose end zone the ball reached: ending on
    the offense's own side means the other team ran it back. Without either, fall
    back to the text: an interception, a fumble recovery, or a punt / field goal.
    """
    if recovered is not None and offense is not None:
        return recovered != offense
    if end is not None and end[0] is not None and offense in own_side:
        return own_side[offense] == end[0]
    return r["turnover_type"] in ("interception", "fumble") or r["play_type"] in ("punt", "field_goal")


#: NC17 -- columns a play wiped out by penalty ("... NO PLAY.") must not carry.
#: ``_NO_PLAY_FALSE`` are outcome flags, ``_NO_PLAY_NULL`` the yardage columns plus
#: ``fg_made`` (null off a field-goal attempt); the
#: ESPN processor reaches the same state by typing the row "Penalty" (every one of
#: these is gated on a flag that type turns off).
_NO_PLAY_FALSE = (
    "rush",
    "rush_td",
    "pass",
    "pass_td",
    "pass_attempt",
    "completion",
    "target",
    "sack",
    "sack_vec",
    "int",
    "int_td",
    "turnover_vec",
    "downs_turnover",
    "touchdown",
    "td_play",
    "safety",
    "punt",
    "punt_play",
    "kickoff_play",
    "kick_play",
    "fg_inds",
    "kickoff_tb",
    "punt_tb",
    "punt_fair_catch",
    "kickoff_fair_catch",
    "kickoff_oob",
    "punt_oob",
    "kickoff_downed",
    "punt_downed",
)
_NO_PLAY_NULL = (
    # not a flag here: this mapper leaves ``fg_made`` null on every row that is not a
    # field-goal attempt (2013-2025 as published), so a wiped row is null too, never
    # False -- False would count it as a miss in made / (made + missed)
    "fg_made",
    "yards_gained",
    "yds_rushed",
    "yds_receiving",
    "yds_sacked",
    "yds_punted",
    "yds_punt_return",
    "yds_kickoff",
    "yds_kickoff_return",
    "yds_int_return",
    "yds_fg",
)


def _scrimmage_label(r: dict[str, Any], pt: str, td: bool, return_td: bool) -> str:
    """Resolve recoveries before the offensive label, including on a kneel or sack."""
    if td and return_td:
        if r["turnover_type"] == "interception":
            return "Interception Return Touchdown"
        return "Fumble Recovery (Opponent) Touchdown"
    if not td and r["is_fumble"] and "recovered by" in (r["play_text"] or "").lower():
        return "Fumble Recovery (Opponent)" if r["turnover_type"] == "fumble" else "Fumble Recovery (Own)"
    if pt in ("rush", "kneel"):
        return "Rushing Touchdown" if td else "Rush"
    if pt == "sack":
        return "Sack"
    # cfbfastR collapses interception variants to one non-TD label.
    if r["turnover_type"] == "interception":
        return "Interception Return Touchdown" if td else "Interception Return"
    if r["pass_complete"]:
        return "Passing Touchdown" if td else "Pass Reception"
    return "Pass Incompletion"


def _kick_label(r: dict[str, Any], pt: str, td: bool, return_td: bool) -> str:
    """Resolve punts, kickoffs and field goals in cfbfastR's return convention."""
    blocked = "blocked" in (r["play_text"] or "").lower()
    if pt == "punt":
        if td:
            if not return_td:
                return "Punt Team Fumble Recovery Touchdown"
            return "Blocked Punt Touchdown" if blocked else "Punt Return Touchdown"
        return "Blocked Punt" if blocked else "Punt"
    if pt == "kickoff":
        if td:
            return "Kickoff Return Touchdown" if return_td else "Kickoff Team Fumble Recovery Touchdown"
        # a returned kickoff is its own cfbfastR label; a touchback / fair
        # catch / downed / out-of-bounds kick stays "Kickoff"
        return "Kickoff Return (Offense)" if r["return_yards"] is not None else "Kickoff"
    if td and return_td:
        return "Blocked Field Goal Touchdown" if blocked else "Missed Field Goal Return Touchdown"
    if blocked:
        return "Blocked Field Goal"
    return "Field Goal Good" if r["fg_made"] else "Field Goal Missed"


def _play_type_label(r: dict[str, Any], return_td: bool = False) -> str:
    """Map the NCAA structural play_type to the cfbfastR play_type vocabulary.

    ``return_td``: a touchdown scored by the team NOT in possession at the snap
    (for a kickoff: by the receiving team), labeled the way cfbfastR does.
    """
    pt, td = r["play_type"], bool(r["is_touchdown"])
    if pt in ("rush", "kneel", "pass", "sack"):
        return _scrimmage_label(r, pt, td, return_td)
    if pt in ("punt", "kickoff", "field_goal"):
        return _kick_label(r, pt, td, return_td)
    if pt == "extra_point":
        return "Extra Point Good" if _KICK_GOOD_RE.search(r["play_text"] or "") else "Extra Point Missed"
    if pt == "two_point":
        return "Two Point Pass" if r["passer"] else "Two Point Rush"
    if pt == "penalty":
        return "Penalty"
    if pt == "timeout":
        return "Timeout"
    if pt == "period_marker":
        return "End Period"
    return "Unknown"


_Row = dict[str, Any]


@dataclass
class _Numbers:
    """Counts of emitted rows, independent of the page's marker positions."""

    game_play_number: int = 0
    half_play_number: int = 0
    half: int = 1
    drive_counts: dict[int | None, int] = field(default_factory=dict)

    def observe_half(self, half: int) -> None:
        if half != self.half:
            self.half_play_number = 0
            self.half = half

    def advance(self, drive: int | None) -> None:
        self.game_play_number += 1
        self.half_play_number += 1
        self.drive_counts[drive] = self.drive_counts.get(drive, 0) + 1


@dataclass(frozen=True)
class _Play:
    """Scoring and field position after resolving the possession on this row."""

    offense: str | None
    defense: str | None
    pts_off: int
    pts_def: int
    kicker: str | None
    return_td: bool
    end: tuple[str | None, int] | None


def _try_points(kind: str, text: str) -> int:
    if kind == "extra_point" and _KICK_GOOD_RE.search(text):
        return 1
    if kind == "two_point" and _two_point_good(text):
        return 2
    return 0


def _same_row_try(kind: str, text: str) -> int:
    if kind in ("extra_point", "two_point"):
        return 0
    tm = _SAME_ROW_TRY_RE.search(text)
    if tm is None:
        return 0
    if tm.group(0).lower().startswith("kick"):
        return 1
    return 2 if _two_point_good(text[tm.start() :]) else 0


def _points(
    r: _Row, offense: str | None, defense: str | None, def_td: bool, try_team: str | None, board: Scoreboard
) -> tuple[int, int]:
    # A wiped attempt is reprinted on its own row (NC13).
    kind = r["play_type"]
    if r["no_play"] or kind in ("timeout", "period_marker", "drive_start", "coin_toss"):
        return 0, 0
    text = r["play_text"] or ""
    pts_off = pts_def = 0
    if r["is_touchdown"]:
        if def_td:
            pts_def += 6
            board.last_td_team = defense
        else:
            pts_off += 6
            board.last_td_team = offense
        extra = _same_row_try(kind, text)
        if board.last_td_team == defense:
            pts_def += extra
        else:
            pts_off += extra
    if kind == "field_goal" and r["fg_made"]:
        pts_off += 3
    attempt = _try_points(kind, text)
    if try_team == defense:
        pts_def += attempt
    else:
        pts_off += attempt
    if r["is_safety"]:
        pts_def += 2
    return pts_off, pts_def


def _credit_play(r: _Row, game: Game, board: Scoreboard) -> _Play:
    """Award points before orienting the play to cfbfastR's possession convention."""
    text = r["play_text"] or ""
    offense = game.title_team.get(r["drive_number"]) or r["offense"]
    defense = next((t for t in game.teams if t != offense), None) if offense else None

    # running score -- award points to the right side of the ball
    end = _split_end_yard_line(r["end_yard_line"], game.side_codes, game.end_aliases)
    recovered = _recovering_team(text, game.own_side, game.end_aliases) if r["is_fumble"] else None
    def_td = bool(r["is_touchdown"]) and _td_by_defense(r, offense, game.own_side, end, recovered)
    return_td = def_td
    # the kicking team owns the kickoff spot's side (the row sits in either drive)
    kicker = (
        next((t for t, sd in game.own_side.items() if sd == r["yard_line_side"]), defense)
        if r["play_type"] == "kickoff"
        else None
    )
    if kicker and r["is_touchdown"]:
        # a kickoff's return TD is the RECEIVING team's
        return_td = (defense if def_td else offense) != kicker
    # NC16: a try belongs to the team that scored the touchdown, not to the drive's
    # offense -- and when the page prints both teams' tries in one block, the drive
    # offense is wrong for one of the pair. The kicker names the team when the page
    # knows him; the touchdown he is kicking for otherwise (a defensive TD's try is
    # the drive DEFENSE's). Resolved for every try, made or missed, so the row's
    # ``pos_team``/``def_pos_team`` agree with where the point lands.
    try_team = None
    if r["play_type"] in ("extra_point", "two_point"):
        try_team = game.kicker_team.get(r["kicker"] or "") if r["play_type"] == "extra_point" else None
        if try_team not in (offense, defense):
            try_team = board.last_td_team or offense
    pts_off, pts_def = _points(r, offense, defense, def_td, try_team, board)
    board.award(offense, pts_off)
    board.award(defense, pts_def)
    # cfbfastR attributes tries to the kicking team (NC16) and kickoffs to
    # the receiver (NC19), even on an onside kick recovered by the kicker.
    if try_team == defense or (kicker is not None and offense == kicker and defense is not None):
        offense, defense = defense, offense
        pts_off, pts_def = pts_def, pts_off
    return _Play(offense, defense, pts_off, pts_def, kicker, return_td, end)


def _play_columns(r: _Row, return_td: bool, teams: list[str], season: int | None) -> _Row:
    """Map the ruling to play-type, penalty, participant and yardage fields."""
    text = r["play_text"] or ""
    pt = r["play_type"]
    is_rush = pt in ("rush", "kneel")
    is_pass_att = pt == "pass"
    is_sack = pt == "sack"
    completion = bool(r["pass_complete"]) if is_pass_att else False
    interception = r["turnover_type"] == "interception"
    int_m = _INT_BY_RE.search(text)
    ret_m = _RET_YDS_RE.search(text)
    return {
        # typing
        "play_type": _play_type_label(r, return_td),
        "orig_play_type": pt,
        "play_text": r["play_text"],
        "rush": is_rush,
        "rush_td": is_rush and bool(r["is_touchdown"]) and not return_td,
        "pass": is_pass_att or is_sack,
        "pass_td": is_pass_att and completion and bool(r["is_touchdown"]) and not return_td,
        "pass_attempt": is_pass_att,
        "completion": completion,
        "target": is_pass_att and r["receiver"] is not None,
        "sack": is_sack,
        "sack_vec": is_sack,
        "int": interception,
        "int_td": interception and bool(r["is_touchdown"]),
        "turnover_vec": bool(r["is_turnover"]) or r["turnover_type"] == "fumble",
        "downs_turnover": r["turnover_type"] == "downs",
        "touchdown": bool(r["is_touchdown"]),
        "td_play": bool(r["is_touchdown"]),
        "safety": bool(r["is_safety"]),
        "fumble_vec": bool(r["is_fumble"]),
        "punt": pt == "punt",
        "punt_play": pt == "punt",
        "kickoff_play": pt == "kickoff",
        "kick_play": pt == "field_goal" or pt == "extra_point",
        "fg_inds": pt == "field_goal",
        "fg_made": r["fg_made"],
        "punt_blocked": pt == "punt" and "blocked" in text.lower(),
        "punt_fair_catch": pt == "punt" and bool(r["fair_catch"]),
        "firstD_by_yards": bool(r["is_first_down"]) and not bool(r["penalty_flag"]),
        "firstD_by_penalty": bool(r["is_first_down"]) and bool(r["penalty_flag"]),
        # penalties
        "penalty_flag": bool(r["penalty_flag"]),
        "penalty_no_play": bool(r["no_play"]),
        # the parser's flags read the ruling only (a review's reprinted original play is not the play);
        # a frame parsed before they existed falls back to the text
        "penalty_declined": bool(r["penalty_declined"])
        if r.get("penalty_declined") is not None
        else "declined" in text.lower(),
        "penalty_offset": bool(r["penalty_offset"])
        if r.get("penalty_offset") is not None
        else "off-setting" in text.lower() or "offsetting" in text.lower(),
        "penalty_text": r["penalty_type"],
        "yds_penalty": r["penalty_yards"],
        # participants (cfbfastR "First Last")
        "rusher_player_name": _first_last(r["rusher"], teams=teams) if is_rush else None,
        "passer_player_name": _first_last(r["passer"]) if (is_pass_att or is_sack) else None,
        "receiver_player_name": _first_last(r["receiver"]),
        "interception_player_name": _first_last(int_m.group(1)) if int_m and interception else None,
        "punter_player_name": _first_last(r["punter"]),
        "punt_returner_player_name": _first_last(r["returner"]) if pt == "punt" else None,
        "fg_kicker_player_name": _first_last(r["kicker"]) if pt in ("field_goal", "extra_point") else None,
        "kickoff_player_name": _first_last(r["kicker"]) if pt == "kickoff" else None,
        "kickoff_returner_player_name": _first_last(r["returner"]) if pt == "kickoff" else None,
        **_actor_names(r, is_sack, teams),
        **_native_extras(r, pt, season, teams),
        "yds_rushed": r["yards_gained"] if is_rush else None,
        "yds_receiving": r["yards_gained"] if completion else None,
        "yds_sacked": -r["yards_gained"] if is_sack and r["yards_gained"] is not None else None,
        "yds_punted": r["punt_yards"],
        "yds_punt_return": r["return_yards"] if pt == "punt" else None,
        "yds_kickoff": r["kick_yards"],
        "yds_kickoff_return": r["return_yards"] if pt == "kickoff" else None,
        "yds_int_return": int(ret_m.group(1)) if ret_m and interception else None,
        "yds_fg": r["fg_distance"],
        "drive_result": r["drive_result"],
        "drive_scoring": r["drive_scored"],
        "ot_synthesized": False,
    }


def _situation(r: _Row, game: Game, play: _Play) -> _Row:
    """Spots are yards from goal. Missing side or yard number leaves the start spot unknown."""
    offense, kicker, end = play.offense, play.kicker, play.end
    own_side = game.own_side
    side, num = r["yard_line_side"], r["yard_line_number"]
    ytg = None
    # cfbfastR keeps a kickoff on the RECEIVING team (``pos_team`` == ESPN's
    # ``return_team``) but measures its spot in the KICKING team's direction -- 65
    # from the kicking team's own 35 -- so the kicker, not possession, sets the frame.
    ref = kicker or offense
    if side is not None and num is not None and ref in own_side:
        ytg = 100 - num if own_side[ref] == side else num
    end_ytg = None
    if end and offense in own_side:
        end_side, end_num = end
        end_ytg = 100 - end_num if end_side is not None and own_side[offense] == end_side else end_num
    return {
        # situation
        "down": r["down"],
        "distance": r["distance"],
        "yard_line": r["yard_line"],
        "yards_to_goal": ytg,
        "yards_to_goal_end": end_ytg,
        "Goal_To_Go": (r["distance"] is not None and ytg is not None and ytg <= r["distance"]),
        "log_ydstogo": math.log(r["distance"]) if r["distance"] else None,
        "yards_gained": r["yards_gained"],
    }


def _identifiers(game: Game, numbers: _Numbers, dn: int | None) -> _Row:
    """Derive per-game identifiers in emission order. Missing contest IDs stay null."""
    gid = game.game_id
    return {
        "game_id": gid,
        "id_play": gid * 10_000 + numbers.game_play_number if gid else None,
        "drive_id": gid * 100 + dn if gid and dn else None,
        "game_play_number": numbers.game_play_number,
        "half_play_number": numbers.half_play_number,
        "drive_play_number": numbers.drive_counts[dn],
        "drive_number": dn,
        "season": game.season,
        "year": game.season,
        "week": game.week,
    }


def _score_columns(
    game: Game, offense: str | None, defense: str | None, pos_score: int | None, def_score: int | None
) -> _Row:
    """Project the post-play score in possession coordinates."""
    return {
        "pos_team": offense,
        "def_pos_team": defense,
        "offense_play": offense,
        "defense_play": defense,
        "home": game.home,
        "away": game.away,
        "pos_team_score": pos_score,
        "def_pos_team_score": def_score,
        "offense_score": pos_score,
        "defense_score": def_score,
        "pos_score_diff": pos_score - def_score if pos_score is not None and def_score is not None else None,
    }


def _project_play(r: _Row, period: int, game: Game, numbers: _Numbers, play: _Play, score: dict[str, int]) -> _Row:
    """Use regulation seconds remaining. Overtime displays 0:00 but has null TimeSecsRem."""
    text = r["play_text"] or ""
    dn = r["drive_number"]
    offense, defense = play.offense, play.defense
    clock = r["clock"]
    if not clock:
        cm = _TRAILING_CLOCK_RE.search(text)
        clock = cm.group(1) if cm else None
    secs = _clock_secs(clock) if period <= 4 else 0
    time_secs_rem = (4 - period) * 900 + secs if secs is not None and period <= 4 else None
    scoring_play = bool(play.pts_off or play.pts_def)
    pos_score = score.get(offense, 0) if offense else None
    def_score = score.get(defense, 0) if defense else None
    row: _Row = {
        **_identifiers(game, numbers, dn),
        "period": period,
        "half": numbers.half,
        "clock.minutes": secs // 60 if secs is not None else None,
        "clock.seconds": secs % 60 if secs is not None else None,
        "TimeSecsRem": time_secs_rem,
        "Under_two": time_secs_rem is not None and time_secs_rem <= 120,
        **_score_columns(game, offense, defense, pos_score, def_score),
        "score_pts": play.pts_off - play.pts_def,
        "scoring_play": scoring_play,
        "scoring": scoring_play,
        **_situation(r, game, play),
        **_play_columns(r, play.return_td, game.teams, game.season),
    }
    if r["no_play"]:
        # NC17: the page prints the whole nullified attempt ("... rush for 7 yards
        # ... PENALTY ... NO PLAY."), so every outcome the text states belongs to a
        # play that did not happen. Same cut the ESPN processor makes with
        # ``_PENALTY_NEGATED_TEXT`` (``cfb_pbp.py``): the row becomes a "Penalty"
        # play whose outcome flags are all False and whose yardage columns are all
        # null. It keeps its participants, its ``penalty_*`` columns, its spot and
        # its first-down marks -- measured on the published espn_cfb 2025 pbp, all
        # 7,382 "Penalty"-typed no-play rows carry 0 True in each of these flags and
        # 100% null in each of these yardage columns, with names still populated.
        row.update(dict.fromkeys(_NO_PLAY_FALSE, False))
        row.update(dict.fromkeys(_NO_PLAY_NULL, None))
        row["play_type"] = "Penalty"
    return row


def _walk_plays(game: Game, all_rows: list[_Row], clock: GameClock, board: Scoreboard, numbers: _Numbers) -> list[_Row]:
    """Read page order once. Markers change state but have no target row."""
    rows: list[_Row] = []
    prev_drive: int | None = None
    for i, source in enumerate(all_rows):
        r, ruled = ruling(source)
        period = clock.observe(game, i, r, ruled)
        numbers.observe_half(1 if period <= 2 else 2 if period <= 4 else 3)
        dn = r["drive_number"]
        if dn != prev_drive:
            board.snap(prev_drive)
            prev_drive = dn
        play = _credit_play(r, game, board)
        if game.last_play_of_drive.get(dn) == i:
            board.snap(dn)
        if r["play_type"] in _MARKER_TYPES:
            continue
        numbers.advance(dn)
        rows.append(_project_play(r, period, game, numbers, play, board.score))
    return rows


def _kickoff_end(cur: _Row, nxt: _Row | None, pen_end: int | None) -> None:
    # the row already sits with the receiving team, so a returned kickoff's end
    # spot needs no flip; only a touchback leaves no spot in the text
    if pen_end is None and "touchback" in (cur["play_text"] or "").lower():
        # 75 is right for every season this serves: stats.ncaa.org football starts 2013, after
        # the 2012 rule (cfb/model_vars.py TOUCHBACK_YARDLINE_BY_SEASON: 80 through 2011)
        cur["yards_to_goal_end"] = 75
    elif cur["yards_to_goal_end"] is None and nxt is not None and nxt["half"] == cur["half"]:
        cur["yards_to_goal_end"] = nxt["yards_to_goal"]
    elif nxt is not None and nxt["half"] == cur["half"] and nxt["pos_team"] == cur["def_pos_team"]:
        # the kicking team kept the ball (an onside kick it recovered): its direction
        cur["yards_to_goal_end"] = 100 - cur["yards_to_goal_end"]


def _possession_end(cur: _Row, nxt: _Row, pen_end: int | None) -> None:
    if nxt["pos_team"] == cur["pos_team"]:
        return
    if pen_end is None and "touchback" in (cur["play_text"] or "").lower():
        cur["yards_to_goal_end"] = 80
    elif cur["yards_to_goal_end"] is not None:
        # a SAFETY hands over the ball but its end spot is already the old
        # offense's own goal line, which is the frame cfbfastR keeps (~99)
        if not cur["safety"]:
            cur["yards_to_goal_end"] = 100 - cur["yards_to_goal_end"]
    elif nxt["orig_play_type"] in ("rush", "pass", "sack", "kneel"):
        cur["yards_to_goal_end"] = nxt["yards_to_goal"]


def _repair_end_spots(rows: list[_Row], game: Game) -> None:
    """Resolve end spots in the next possessor's coordinates before synthesizing OT."""
    # cfbfastR end state: yards_to_goal_end is measured for the team holding the ball
    # AFTER the play -- 0 on a touchdown; flipped to the new offense when possession
    # changes (kickoff, punt, turnover, downs); a touchback puts it at the receiver's 25
    # (kickoff) or 20; an unknown end spot takes the next snap's yards_to_goal. A penalty
    # enforced on the row's own play beats the play's end spot AND the touchback default,
    # since the page states where the ball was actually walked to; a touchdown still wins.
    chain = [x for x in rows if x["orig_play_type"] not in ("timeout", "period_marker")]
    for cur, nxt in zip(chain, [*chain[1:], None], strict=True):
        # a penalty enforced on the play's OWN row moves the ball after the play, so the
        # play's end yard line is the PRE-enforcement spot and the next snap disagrees
        # with it. Measured in this offense's frame, so the change-of-possession arm
        # below still flips it.
        pen_end = (
            _penalty_end_ytg(cur["play_text"], cur["pos_team"], game.own_side, game.side_codes, game.end_aliases)
            if cur["penalty_flag"]
            else None
        )
        if pen_end is not None:
            cur["yards_to_goal_end"] = pen_end
        if cur["touchdown"]:
            cur["yards_to_goal_end"] = 0
        elif cur["orig_play_type"] == "kickoff":
            _kickoff_end(cur, nxt, pen_end)
        elif nxt is not None and nxt["half"] == cur["half"] and None not in (cur["pos_team"], nxt["pos_team"]):
            _possession_end(cur, nxt, pen_end)


def _overtime_row(
    od: _Row,
    game: Game,
    numbers: _Numbers,
    score: dict[str, int],
    scoring: bool,
    summary_text: str | None,
) -> _Row:
    """Project one drive summary, leaving unobserved play-level outcomes null."""
    offense = od["team"]
    defense = next((t for t in game.teams if t != offense), None)
    pos_s = score.get(offense) if offense else None
    def_s = score.get(defense) if defense else None
    # an overtime possession starts 1st & 10 at the 25, so a ONE-play drive's
    # summary row IS that snap and its down/distance are known (a 3OT+ two-point
    # try starts at the 3 and is not a down, which the yard-line check excludes).
    opening_snap = od["n_plays"] == 1 and str(od["start_yard_line"] or "").endswith("25")
    row: _Row = dict.fromkeys(_ROW_SCHEMA)
    row.update(
        {
            **_identifiers(game, numbers, od["drive_number"]),
            "period": od["period"],
            "half": 3,
            **_score_columns(game, offense, defense, pos_s, def_s),
            "scoring_play": scoring,
            "scoring": scoring,
            "yard_line": od["start_yard_line"],
            "down": 1 if opening_snap else None,
            "distance": 10 if opening_snap else None,
            "play_type": _OT_END_HOW_LABEL.get(od["end_how"], "Unknown"),
            "orig_play_type": "ot_drive",
            "play_text": summary_text
            or (
                f"{offense} OT drive ({od['end_how']}): "
                f"{od['n_plays']} plays, {od['yards']} yards, "
                f"{od['start_yard_line']} to {od['end_yard_line']}"
            ),
            "touchdown": od["end_how"] == "TD",
            "td_play": od["end_how"] == "TD",
            "fg_inds": od["end_how"] in ("FG", "FGA"),
            "fg_made": od["end_how"] == "FG" if od["end_how"] in ("FG", "FGA") else None,
            "punt": od["end_how"] == "PUNT",
            "punt_play": od["end_how"] == "PUNT",
            # NC14: the drive ended on an intercepted pass, so the synthesized
            # row is a pass play -- cfbfastR's "Interception Return" label and
            # ``int`` never stand without it.
            "pass": od["end_how"] == "INT",
            "pass_attempt": od["end_how"] == "INT",
            "int": od["end_how"] == "INT",
            "turnover_vec": od["end_how"] in ("INT", "FUMB", "DOWNS"),
            "downs_turnover": od["end_how"] == "DOWNS",
            "drive_result": od["end_how"],
            "drive_scoring": scoring,
            "ot_synthesized": True,
        }
    )
    return row


def _settle_overtime(rows: list[_Row], official_final: dict[str, int], score: dict[str, int]) -> None:
    # mop-up: OT tails no surface checkpoints (3OT+ two-point shootouts,
    # walk-off return TDs) leave the last synthesized row short of the
    # official final -- reconcile it against the linescore per-team finals.
    if (
        rows
        and rows[-1].get("ot_synthesized")
        and official_final
        and rows[-1]["pos_team"] in official_final
        and rows[-1]["def_pos_team"] in official_final
    ):
        last = rows[-1]
        want_pos = official_final[last["pos_team"]]
        want_def = official_final[last["def_pos_team"]]
        if (last["pos_team_score"], last["def_pos_team_score"]) != (
            want_pos,
            want_def,
        ):
            last["pos_team_score"], last["def_pos_team_score"] = want_pos, want_def
            last["offense_score"], last["defense_score"] = want_pos, want_def
            last["pos_score_diff"] = want_pos - want_def
            last["scoring_play"] = last["scoring"] = True
            score[last["pos_team"]] = want_pos
            score[last["def_pos_team"]] = want_def


def _append_overtime(
    rows: list[_Row],
    game: Game,
    numbers: _Numbers,
    score: dict[str, int],
    ot_drives: pl.DataFrame | None,
    scoring_summary: pl.DataFrame | None,
) -> None:
    """Append only omitted overtime possessions, preserving the printed plays."""
    checkpoint, official_final = game.sources.checkpoint, game.sources.final
    snap_first, snap_second = game.sources.slots
    # --- OT synthesis: stats.ncaa.org pbp pages omit OT drives. Rebuild them
    # (one row per drive) from the drives tab, with scores walked through the
    # scoring-summary running-score checkpoints. Rows are flagged
    # ot_synthesized=True; play_text is the summary's real description when it
    # ships one, else an honest synthesized descriptor.
    max_pbp_drive = max((r["drive_number"] for r in rows if r["drive_number"]), default=0)
    # official_final (built above, name-normalized) also serves as the mop-up
    # for OT tails no surface checkpoints (2-pt shootouts, walk-off return TDs).
    # Page-wise: does the pbp already reach the final (its titles include OT,
    # like some FBS pages do)? Then synthesize nothing. Drive numbers can NOT
    # be compared across the pbp and drives tabs (they misalign by one on some
    # pages), so the decision is score-based and synthesized drives renumber
    # from max_pbp_drive + 1.
    pbp_reaches_final = bool(
        checkpoint and official_final and sum(checkpoint[max(checkpoint)]) >= sum(official_final.values())
    )
    # the graduated parse_cfb_ncaa_drives frame carries the whole game; only
    # its overtime rows (period 5+) feed the synthesis.
    ot_rows = ot_drives.filter(pl.col("period") > 4) if ot_drives is not None and ot_drives.height else None
    # NC21: only a page that prints no overtime snap is rebuilt (2022+ pages); one that prints
    # them was walked above, and rebuilding it counted every OT possession twice.
    # A page printing only part of its overtime keeps the gap.
    if rows and not pbp_reaches_final and not game.sources.printed_overtime and ot_rows is not None and ot_rows.height:
        ot_checkpoints = (
            scoring_summary.filter(pl.col("period") > 4).to_dicts()
            if scoring_summary is not None and scoring_summary.height
            else []
        )
        ordered = sorted(ot_rows.to_dicts(), key=lambda d: d["drive_number"])
        for dn, od in enumerate(ordered, start=max_pbp_drive + 1):
            od["drive_number"] = dn
            offense = od["team"]
            scoring = od["end_how"] in ("TD", "FG", "SAF")
            summary_text = None
            if scoring and ot_checkpoints:
                cp = ot_checkpoints.pop(0)
                summary_text = cp["play_text"]
                if snap_first in score and snap_second in score and cp["score_away"] is not None:
                    # scoring-summary slots follow the same per-page order
                    score[snap_first], score[snap_second] = (
                        cp["score_away"],
                        cp["score_home"],
                    )
            elif scoring and offense in score:
                score[offense] += 3 if od["end_how"] == "FG" else 6
            numbers.advance(od["drive_number"])
            rows.append(_overtime_row(od, game, numbers, score, scoring, summary_text))
        _settle_overtime(rows, official_final, score)


def _project_frame(rows: list[_Row], game_completed: bool) -> pl.DataFrame:
    """Window over a single ordered game. The first lag and last lead remain null."""
    df = pl.DataFrame(rows, schema=_ROW_SCHEMA)
    # window/lag bookkeeping over the ordered game
    return df.with_columns(
        pl.lit(game_completed).alias("game_completed"),
        pl.col("pos_team").shift(1).alias("lag_pos_team"),
        pl.col("pos_team").shift(-1).alias("lead_pos_team"),
        pl.col("play_type").shift(1).alias("lag_play_type"),
        pl.col("play_type").shift(-1).alias("lead_play_type"),
        pl.col("play_text").shift(1).alias("lag_play_text"),
        pl.col("play_text").shift(-1).alias("lead_play_text"),
        (pl.col("pos_team") != pl.col("pos_team").shift(1)).alias("change_of_pos_team"),
        (pl.col("turnover_vec").shift(1) == True).alias("play_after_turnover"),  # noqa: E712
        pl.len().alias("n_plays_in_game"),
    )


def to_cfbfastr(
    pbp: pl.DataFrame,
    *,
    season: int | None = None,
    week: int | None = None,
    drives: pl.DataFrame | None = None,
    linescore: pl.DataFrame | None = None,
    drive_titles: pl.DataFrame | None = None,
    ot_drives: pl.DataFrame | None = None,
    scoring_summary: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """cfbfastR-named play frame from the NCAA structural pbp frame.

    Args:
        pbp: Output of :func:`sportsdataverse.cfb.cfb_ncaa_pbp.parse_cfb_ncaa_pbp`
            (one game).
        season: Season year (2025 = fall-2025), written to ``season``/``year``.
        week: Optional week number (from the schedule master).
        drives: Optional :func:`sportsdataverse.cfb.cfb_ncaa_box.parse_cfb_ncaa_drives`
            frame -- refines ``period`` per drive when quarter markers are
            missing from the pbp page.
        linescore: Optional
            :func:`sportsdataverse.cfb.cfb_ncaa_box.parse_cfb_ncaa_linescore`
            frame -- provides ``home``/``away`` team names and the official
            per-team finals.
        drive_titles: Optional
            :func:`sportsdataverse.cfb.cfb_ncaa_pbp.parse_cfb_ncaa_drive_titles`
            frame -- authoritative per-drive team labels (fixes graduated-parser
            team truncation) and running-score checkpoints the play-level score
            snaps to at each drive boundary (self-heals OT scoring rules +
            missed events).
        ot_drives: Optional
            :func:`sportsdataverse.cfb.cfb_ncaa_box.parse_cfb_ncaa_drives`
            frame for the OT-synthesis pass -- overtime rows (``period > 4``)
            are selected internally, so the full drives frame can be passed
            as-is.
        scoring_summary: Optional
            :func:`sportsdataverse.cfb.cfb_ncaa_box.parse_cfb_ncaa_scoring_summary`
            frame -- running-score checkpoints for the synthesized OT rows and
            the final-drive snap.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of ``polars``.

    Returns:
        A ``polars.DataFrame`` (or ``pandas.DataFrame`` when
        ``return_as_pandas``) with one row per play (markers/furniture dropped)
        and the columns of :data:`CFBFASTR_SCHEMA`. Empty input returns a
        **zero-row frame carrying the documented schema**. ``game_completed`` is
        True on every row when the score is not tied and either the page printed "End
        of game" in the fourth quarter or later (pages from 2021 also print it at
        halftime, which does not count) or, without that line, its last printed clock
        reads 0:00 in the fourth quarter or later (overtime has no game clock) with no
        touchdown waiting on its try. In overtime the line that ended regulation makes
        the game read True as soon as the overtime score is untied, after any untied
        possession, even while overtime goes on: pass ``completed=False`` to
        :func:`~sportsdataverse.cfb.cfb_ncaa_ep_wp.add_ep_wp` (which reads the flag) for
        a live game.

        The parser's scramble, run / pass direction, pass depth, air yards and
        play-text flags (``cfb_ncaa_text_flags``) come through as they are, the
        flags as booleans: ``pass_breakup``, ``qb_spike`` and
        ``replay_or_challenge`` (with its result) are null, not False, on a game
        whose text uses the older grammar (every game before 2020, about 400 in
        2021, a few through 2024), and ``touchback`` includes end-zone
        turnovers (``kickoff_tb`` / ``punt_tb``, the ESPN processor's kick-only
        flags, do not).

        Two conventions the NCAA page forces, both matching the ESPN processor:
        a play wiped out by a penalty ("... NO PLAY.") is typed ``"Penalty"``
        with every outcome flag ``False`` and every yards-gained column null (it
        keeps its participants, its ``penalty_*`` columns, its spot and
        ``air_yards``, the depth of a throw that was made, as ESPN's release
        does on 2,245 of its 7,576 2025 no-play rows) --
        except ``fg_made``, which is null there as on every row that is not a
        field-goal attempt; and a
        try is attributed to the team that scored the touchdown, so a
        block-printed pair of tries carries a different ``pos_team`` per row.

    Example:
        Quick start::

            from sportsdataverse.cfb import parse_cfb_ncaa_pbp, to_cfbfastr
            pbp = parse_cfb_ncaa_pbp(open("play_by_play_5362431.html").read(), contest_id=5362431)
            df = to_cfbfastr(pbp, season=2024)
            print(df.shape)

        Final score from the running-score columns::

            df.select("pos_team", "pos_team_score", "def_pos_team", "def_pos_team_score").row(-1)

        See Also:
            * `cfbfastR`_ -- the ESPN-sourced college-football ``cfb_pbp``
              frame (R) whose column vocabulary this mapper targets

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    if pbp.height == 0:
        empty = pl.DataFrame(schema=CFBFASTR_SCHEMA)
        return empty.to_pandas() if return_as_pandas else empty
    game, source = decode_game(
        pbp,
        season=season,
        week=week,
        drives=drives,
        linescore=linescore,
        drive_titles=drive_titles,
        scoring_summary=scoring_summary,
    )
    board = Scoreboard(game.sources, dict.fromkeys(game.teams, 0))
    numbers, clock = _Numbers(), GameClock()
    rows = _walk_plays(game, source, clock, board, numbers)
    _repair_end_spots(rows, game)
    _append_overtime(rows, game, numbers, board.score, ot_drives, scoring_summary)
    df = _project_frame(rows, clock.completed(rows, board.score))
    return _as_pandas(df) if return_as_pandas else df
