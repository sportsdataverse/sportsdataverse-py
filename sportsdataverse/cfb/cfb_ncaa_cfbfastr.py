"""Map stats.ncaa.org MFB pbp (``parse_cfb_ncaa_pbp`` output) to cfbfastR-named columns.

Takes the 49-column NCAA structural frame and emits as many of the ~330
cfbfastR ``cfb_pbp`` columns as a raw-text parser can honestly produce -- ids,
pos/def teams, period/clock, down/distance/yards_to_goal, running scores,
participant names (cfbfastR "First Last" naming, the tacklers, sackers, hurriers,
pass breakup, forced fumble, penalized player, holder and long snapper among them),
play-type labels, and the flag family. Model outputs (EPA/WP/...) and ESPN athlete
ids are out of scope by design: NCAA states no ESPN id, and none is invented.

Stateful derivations (period from quarter markers, running scores, play
numbering) run in one ordered pass; window/lag columns are polars ops on top.

Input: the frame from :func:`sportsdataverse.cfb.cfb_ncaa_pbp.parse_cfb_ncaa_pbp`.
Optional ``drives`` / ``linescore`` frames (from
:mod:`sportsdataverse.cfb.cfb_ncaa_box`) refine period + home/away when the
full bundle is available; ``ot_drives`` takes a
:func:`sportsdataverse.cfb.cfb_ncaa_box.parse_cfb_ncaa_drives` frame (overtime
rows are selected internally via ``period > 4``).

**Provenance.** Graduated from the ``ncaa-mfb-football-raw`` producer's
``python/mfb_cfbfastr.py`` (behavior-preserving port; the four heuristics --
FCS defense-labelled-drive majority vote, away/home checkpoint-slot vote,
linescore-arbitrated score snapping, OT synthesis -- are unchanged).
"""

from __future__ import annotations

import math
import re
from typing import TYPE_CHECKING, Any, Optional, Union

import polars as pl

from sportsdataverse.cfb.cfb_ncaa_text_flags import _kick_downed, _kick_went_out
from sportsdataverse.cfb.model_vars import CFB_KICKOFF_FAIR_CATCH_TOUCHBACK_FROM
from sportsdataverse.cfb.cfb_ncaa_pbp import (
    _NAME,
    _RECOVERED_BY_RE,
    _REVIEW_RE,
    _YL_TOKEN,
    _end_yard_line,
    _match_code,
    _norm_code,
    _own_side_codes,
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
_QTR_MARKER_RE = re.compile(r"start of (\d)(?:st|nd|rd|th) quarter", re.I)
# Pages through 2021 print overtime snaps after ONE "Start of OT quarter" line for the whole
# overtime (sometimes riding an "End of game" line), not one per overtime period.
_OT_MARKER_RE = re.compile(r"start of ot quarter", re.I)
# Row types that are not a snap (None: a line the parser cannot classify, such as "Change of
# possession, ..."): a drive holding only these (the empty drive a page opens after the last
# overtime possession) is not an overtime possession.
_NON_SNAP_TYPES = frozenset({None, "unknown", "drive_start", "period_marker", "timeout", "coin_toss"})
_INT_BY_RE = re.compile(rf"intercepted by ({_NAME})")
_RET_YDS_RE = re.compile(r"return (\d+) yards", re.I)
_END_OF_GAME_RE = re.compile(r"end of game", re.I)
# a printed clock: "..., clock 00:07." or the 2024 pages' leading "(00:44) ..."
_PRINTED_CLOCK_RE = re.compile(r"clock (\d+):(\d+)|^\((\d+):(\d+)\)", re.I)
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
CFBFASTR_SCHEMA: "dict[str, pl.DataType]" = {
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

_ROW_SCHEMA: "dict[str, pl.DataType]" = {k: t for k, t in CFBFASTR_SCHEMA.items() if k not in _WINDOW_COLS}


def _norm_team(name: "str | None") -> str:
    """Normalize a team label for cross-surface matching: the linescore and the
    drive titles can disagree on variant spellings ('Saint Anselm' vs
    'St. Anselm')."""
    s = (name or "").lower().strip()
    s = re.sub(r"\bsaint\b", "st.", s)
    return re.sub(r"[^a-z0-9&]+", " ", s).strip()


#: a name suffix, never a first name and never title-cased ("III" is not "Iii").
_SUFFIX_TOKENS = frozenset({"jr", "jr.", "sr", "sr.", "ii", "ii.", "iii", "iii.", "iv", "iv.", "v", "v."})

#: "Last, Suffix,First" (2025: "Didio, Jr.,Mark") and the 2019 pages' "LAST, Suffix"
#: with no first name at all ("GILLIAM, Jr."). A roman-numeral suffix carries no
#: period, which is what keeps a "Smith,V." first initial out of this branch.
_LAST_SUFFIX_FIRST_RE = re.compile(r"^(?P<last>[^,]+),\s*(?P<suffix>Jr\.?|Sr\.?|II|III|IV|V)(?:,\s*(?P<first>.+))?$")


def _title_token(token: str) -> str:
    """Title-case a 2019-era shouted surname ("HARRIS" -> "Harris"); leave the rest alone.

    Deliberately conservative: only a token whose letters are ALL uppercase and at
    least three long is touched, so a two-letter token ("JR", "AJ"), a suffix, a
    mixed-case source ("McCord", "O'Brien") and the page's own "TEAM" survive. Each
    letter run is capitalized separately, so "ALEXANDER-STEVE" -> "Alexander-Steve"
    and "O'BRIEN" -> "O'Brien"; an all-caps "MCDONALD" cannot be told from a real
    "Mcdonald", so it is not guessed at.
    """
    letters = re.sub(r"[^A-Za-z]", "", token)
    if len(letters) < 3 or not letters.isupper() or token.lower() in _SUFFIX_TOKENS or letters.upper() == "TEAM":
        return token
    return re.sub(r"[A-Za-z]+", lambda m: m.group(0).capitalize(), token)


def _first_last(name: "str | None", *, teams: "Optional[list[str]]" = None) -> "str | None":
    """NCAA 'Last[ Suffix],First' -> cfbfastR 'First Last Suffix'.

    A 2019-era 'First Last' is already in that form (bar the shouted surname, see
    :func:`_title_token`), a 2025 jersey prefix ("#95 K.Kimble") is dropped, and a
    comma-separated suffix stays a suffix instead of becoming the first name
    ("Didio, Jr.,Mark" -> "Mark Didio Jr.", not "Jr. Didio"). ``teams``: the game's
    two team labels -- the 2025 pages print the team as the carrier on a team rush
    ("Shotgun Butler rush middle for 18 yards loss"), which cfbfastR writes as
    "TEAM" (16,008 published rows) and the 2019 pages already do.
    """
    if not name:
        return name
    name = re.sub(r"^#\d{1,2}\s", "", name)
    if teams and any(_norm_team(name) == _norm_team(t) for t in teams):
        return "TEAM"
    m = _LAST_SUFFIX_FIRST_RE.match(name)
    if m:
        parts = [m.group("first"), m.group("last"), m.group("suffix")]
    elif "," in name:
        last, first = name.split(",", 1)
        parts = [first, last]
    else:
        parts = [name]
    return " ".join(_title_token(tok) for part in parts if part for tok in part.split())


def _actor_names(r: dict[str, Any], is_sack: bool, teams: list[str] | None = None) -> dict[str, Any]:
    """The parser's tacklers, defenders, penalized player and try unit as cfbfastR "First Last" columns.

    Tacklers follow ESPN's CFB participant encoding: one name is a solo tackle, two are two
    assisted tackles (``assist_tackle_1/2``; NCAA never names a third, so the nflverse
    ``tackle_with_assist_1`` slot has nothing to hold here), and on a sack the bracketed names
    are the sackers, filed only under ``sack_player_*`` so the tackle columns never count a sack
    twice. ``formation`` stays the page's own label
    ("Shotgun", "No Huddle-Shotgun", ...). A team the page prints in a player's place ("... return
    0 yards (WestConn).") names no player, so it is dropped rather than written as "TEAM".
    """

    def player(name: str | None) -> str | None:
        out = _first_last(name, teams=teams)
        return None if out == "TEAM" else out

    t1, t2 = player(r.get("tackler_1")), player(r.get("tackler_2"))
    if t1 is None:
        t1, t2 = t2, None
    tackles = not is_sack and t1 is not None
    return {
        "solo_tackle_1_player_name": t1 if tackles and t2 is None else None,
        "assist_tackle_1_player_name": t1 if tackles and t2 is not None else None,
        "assist_tackle_2_player_name": t2 if tackles else None,
        "sack_player_name": t1 if is_sack else None,
        "sack_player_name2": t2 if is_sack else None,
        "qb_hurry_player_name": player(r.get("hurrier_1")),
        "qb_hurry_player_name2": player(r.get("hurrier_2")),
        "pass_breakup_player_name": player(r.get("broken_up_by")),
        "fumble_forced_player_name": player(r.get("forced_by")),
        "penalty_player_name": player(r.get("penalty_player")),
        "holder_player_name": player(r.get("holder")),
        "long_snapper_player_name": player(r.get("long_snapper")),
        "formation": r.get("formation"),
        "out_of_bounds": r.get("out_of_bounds"),
    }


#: "fair catch by Vanhorse,Solomon at IND09": the catch's yard line, on the receiving team's side.
_FAIR_CATCH_SPOT_RE = re.compile(r"(?i)fair catch by .+? at [^\d,]*?(\d{1,2})\b")
#: The parser's native extras and play-text flags the cfbfastR frame carries as they are: 0/1 flags become booleans
#: (null stays null: the older grammar cannot say, ``cfb_ncaa_text_flags``), names become "First Last".
_PASSED_THROUGH = (
    "qb_scramble",
    "run_direction",
    "pass_depth",
    "pass_direction",
    "air_yards",
    "replay_or_challenge_result",
    "timeout_team",
)
_FLAGS = (
    "pass_breakup",
    "qb_hurry",
    "kickoff_onside",
    "touchback",
    "muffed",
    "kick_blocked",
    "qb_spike",
    "targeting",
    "lateral",
)


def _native_extras(
    r: dict[str, Any], pt: str | None, season: int | None, teams: list[str] | None = None
) -> dict[str, Any]:
    """The parser's native extras and play-text flags, cfbfastR-typed (see ``_PASSED_THROUGH`` / ``_FLAGS``).

    ``replay_or_challenge`` stays a 0/1 integer, as the ESPN CFB release has it. The text's ``touchback`` also
    counts an end-zone interception or fumble; ``kickoff_tb`` / ``punt_tb`` are the ESPN processor's kick-only
    flags, with its 2018 rule that a kickoff fair-caught at or inside the 25 (or at no stated spot) is a
    touchback. ``kickoff_fair_catch`` / ``kickoff_oob`` / ``punt_oob`` are the kick's own (``_kick_went_out``); there
    are ``kickoff_downed`` / ``punt_downed``, null where the kick states no outcome (``_kick_downed``). A wiped-out
    run is no scramble (the no-play rule clears the touchbacks); ``qb_scramble`` stays null
    on a play that was never a run.
    """
    out: dict[str, Any] = {k: r.get(k) for k in _PASSED_THROUGH}
    out.update({k: None if r.get(k) is None else bool(r[k]) for k in _FLAGS})
    review = r.get("replay_or_challenge")
    out["replay_or_challenge"] = None if review is None else int(review)
    if r.get("no_play") and out["qb_scramble"] is not None:
        out["qb_scramble"] = False
    text = r.get("play_text") or ""
    spot = _FAIR_CATCH_SPOT_RE.search(text)
    fair_catch_tb = (
        pt == "kickoff"
        and bool(r.get("fair_catch"))
        and season is not None
        and season >= CFB_KICKOFF_FAIR_CATCH_TOUCHBACK_FROM
        and not (spot and int(spot.group(1)) > 25)
    )
    out["kickoff_tb"] = None if out["touchback"] is None else (out["touchback"] and pt == "kickoff") or fair_catch_tb
    out["punt_tb"] = None if out["touchback"] is None else out["touchback"] and pt == "punt"
    out["kickoff_fair_catch"] = pt == "kickoff" and bool(r.get("fair_catch"))
    ruled = _REVIEW_RE.split(text, 1)[0]
    kick_out = _kick_went_out(ruled)
    out["kickoff_oob"] = pt == "kickoff" and kick_out
    out["punt_oob"] = pt == "punt" and kick_out
    downed = _kick_downed(ruled) if pt in ("kickoff", "punt") else False
    out["kickoff_downed"] = downed if pt == "kickoff" else False
    out["punt_downed"] = downed if pt == "punt" else False
    for key in ("muffed_player_name", "kick_block_player_name"):
        name = _first_last(r.get(key), teams=teams)
        out[key] = None if name == "TEAM" else name  # a team in a player's place names no player
    return out


def _clock_secs(clock: "str | None") -> "int | None":
    if not clock or ":" not in clock:
        return None
    mm, ss = clock.split(":", 1)
    try:
        return int(mm) * 60 + int(ss)
    except ValueError:
        return None


def _exact_side(token: "str | None", codes: "list[str]") -> "tuple[str, int] | None":
    """(game side code, yard) when a token names one of the game's codes outright."""
    lookup = {_norm_code(c): c for c in codes}
    for code, num in _yl_candidates(token or ""):
        if _norm_code(code) in lookup:
            return lookup[_norm_code(code)], num
    return None


def _end_code_aliases(df: pl.DataFrame, own_side: "dict[str, str]") -> "dict[str, str]":
    """Map play-text side codes the drive headers never use ("OU" for "OKL") onto a game code.

    A clean gain of ``g`` yards from ``yards_to_goal`` ends ``yards_to_goal - g`` from
    the goal, so an unresolved text end token "X n" with ``n`` equal to that is the
    defense's side and with ``n`` equal to 100 minus it the offense's own side.
    Majority vote per text code.
    """
    codes = list(own_side.values())
    votes: "dict[str, dict[str, int]]" = {}
    clean = df.filter(
        pl.col("play_type").is_in(["rush", "pass", "sack"])
        & pl.col("yards_gained").is_not_null()
        & pl.col("end_yard_line").is_not_null()
        & (pl.col("penalty_flag") != True)  # noqa: E712
        & (pl.col("is_fumble") != True)  # noqa: E712
    )
    for r in clean.select("offense", "yard_line_side", "yard_line_number", "yards_gained", "end_yard_line").to_dicts():
        off, side, num = r["offense"], r["yard_line_side"], r["yard_line_number"]
        if off not in own_side or side is None or num is None or _exact_side(r["end_yard_line"], codes):
            continue
        to_go = (100 - num if own_side[off] == side else num) - r["yards_gained"]
        if not 0 < to_go < 100 or to_go == 50:
            continue
        opp = next(c for c in codes if c != own_side[off])
        for code, n in _yl_candidates(r["end_yard_line"]):
            owner = opp if n == to_go else own_side[off] if n == 100 - to_go else None
            if owner:
                tally = votes.setdefault(_norm_code(code), {})
                tally[owner] = tally.get(owner, 0) + 1
    return {k: max(v, key=lambda c: v[c]) for k, v in votes.items()}


def _split_end_yard_line(
    token: "str | None", codes: "list[str]", aliases: "dict[str, str]"
) -> "tuple[str | None, int] | None":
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
    text: "Optional[str]",
    offense: "Optional[str]",
    own_side: "dict[str, str]",
    codes: "list[str]",
    aliases: "dict[str, str]",
) -> "Optional[int]":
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


def _recovering_team(text: str, own_side: "dict[str, str]", aliases: "dict[str, str]") -> "Optional[str]":
    """The team named by the play's last "recovered by <code>", or None when the code
    cannot be placed (the game's codes, then a learned alias, then a unique prefix)."""
    recov = _RECOVERED_BY_RE.findall(_REVIEW_RE.split(text, 1)[0])
    if not recov:
        return None
    codes = list(own_side.values())
    code = _match_code(recov[-1], codes) or aliases.get(_norm_code(recov[-1]))
    return next((t for t, c in own_side.items() if c == code), None)


def _td_by_defense(
    r: "dict[str, Any]", offense: "Optional[str]", own_side: "dict[str, str]", end: Any, recovered: "Optional[str]"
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


def _play_type_label(r: "dict[str, Any]", return_td: bool = False) -> str:
    """Map the NCAA structural play_type to the cfbfastR play_type vocabulary.

    ``return_td``: a touchdown scored by the team NOT in possession at the snap
    (for a kickoff: by the receiving team), labelled the way cfbfastR does.
    """
    pt, td = r["play_type"], bool(r["is_touchdown"])
    blocked = "blocked" in (r["play_text"] or "").lower()
    if td and return_td and pt in ("rush", "kneel", "pass", "sack"):
        if r["turnover_type"] == "interception":
            return "Interception Return Touchdown"
        return "Fumble Recovery (Opponent) Touchdown"
    if (
        not td
        and r["is_fumble"]
        and pt in ("rush", "kneel", "pass", "sack")
        and "recovered by" in (r["play_text"] or "").lower()
    ):
        return "Fumble Recovery (Opponent)" if r["turnover_type"] == "fumble" else "Fumble Recovery (Own)"
    if pt == "rush" or pt == "kneel":
        return "Rushing Touchdown" if td else "Rush"
    if pt == "pass":
        if r["turnover_type"] == "interception":
            # cfbfastR collapses "Interception"/"Pass Interception"/"Pass
            # Interception Return" to one non-TD label in pbp_clean_pbp_dat.R
            return "Interception Return Touchdown" if td else "Interception Return"
        if r["pass_complete"]:
            return "Passing Touchdown" if td else "Pass Reception"
        return "Pass Incompletion"
    if pt == "sack":
        return "Sack"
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
    if pt == "field_goal":
        if td and return_td:
            return "Blocked Field Goal Touchdown" if blocked else "Missed Field Goal Return Touchdown"
        if blocked:
            return "Blocked Field Goal"
        return "Field Goal Good" if r["fg_made"] else "Field Goal Missed"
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


def to_cfbfastr(
    pbp: pl.DataFrame,
    *,
    season: "Optional[int]" = None,
    week: "Optional[int]" = None,
    drives: "Optional[pl.DataFrame]" = None,
    linescore: "Optional[pl.DataFrame]" = None,
    drive_titles: "Optional[pl.DataFrame]" = None,
    ot_drives: "Optional[pl.DataFrame]" = None,
    scoring_summary: "Optional[pl.DataFrame]" = None,
    return_as_pandas: bool = False,
) -> "Union[pl.DataFrame, pd.DataFrame]":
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
        True on every row when the page printed "End of game" in the fourth quarter
        or later (pages from 2021 also print it at halftime, which does not count);
        :func:`~sportsdataverse.cfb.cfb_ncaa_ep_wp.add_ep_wp` reads it.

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
    title_team: "dict[int, str]" = {}
    checkpoint: "dict[int, tuple[int, int]]" = {}  # drive -> (score_away, score_home)
    title_result: "dict[int, str]" = {}
    if drive_titles is not None and drive_titles.height:
        for t in drive_titles.to_dicts():
            dn = t["drive_number"]
            if t["team"]:
                title_team[dn] = t["team"]
            if t["result"]:
                title_result[dn] = t["result"]
            if t["score_away"] is not None and t["score_home"] is not None:
                checkpoint[dn] = (t["score_away"], t["score_home"])
    # Some (FCS) pages label every drive h5 with the DEFENSE. The per-drive
    # "X drive start at MM:SS" markers name the true offense, so majority-vote
    # the markers against the titles (prefix-matched -- markers use name
    # variants like "Southern (La.)" for title "Southern U.") and flip the
    # whole page's title assignment when the majority disagree.
    if title_team and len(set(title_team.values())) == 2:
        two = sorted(set(title_team.values()))

        def _match(marker: str) -> "Optional[str]":
            scores = {t: 0 for t in two}
            for t in two:
                n = 0
                for a, b in zip(marker.lower(), t.lower()):
                    if a != b:
                        break
                    n += 1
                scores[t] = n
            best = max(two, key=lambda t: scores[t])
            other = next(t for t in two if t != best)
            return best if scores[best] >= 4 and scores[best] > scores[other] else None

        agree = disagree = 0
        for r in pbp.filter(pl.col("play_type") == "drive_start").to_dicts():
            m = re.match(r"^(.+?) drive start at", r["play_text"] or "")
            marker_team = _match(m.group(1)) if m else None
            titled = title_team.get(r["drive_number"])
            if marker_team and titled in two:
                agree += marker_team == titled
                disagree += marker_team != titled
        if disagree > agree:
            flip = {two[0]: two[1], two[1]: two[0]}
            title_team = {dn: flip[t] for dn, t in title_team.items()}
    if title_team:
        # authoritative per-drive team labels fix truncated offense values
        pbp = pbp.with_columns(
            pl.col("drive_number")
            .replace_strict(title_team, default=None, return_dtype=pl.Utf8)
            .fill_null(pl.col("offense"))
            .alias("offense")
        )
    own_side = _own_side_codes(pbp.to_dicts())
    side_codes = list(own_side.values())
    end_aliases = _end_code_aliases(pbp, own_side) if own_side else {}
    teams = (
        sorted(set(title_team.values()))
        if len(set(title_team.values())) == 2
        else sorted(t for t in pbp.get_column("offense").unique().to_list() if t)
    )
    home = away = None
    if linescore is not None and linescore.height:
        ls = linescore.group_by("team", "home_away").len()
        for r in ls.to_dicts():
            if r["home_away"] == "home":
                home = r["team"]
            elif r["home_away"] == "away":
                away = r["team"]
    # Checkpoint slot -> team mapping. The title score pair is USUALLY
    # "away - home", but some (mostly FCS) pages emit it "home - away", so
    # trusting the linescore's away/home for SNAPPING swaps the whole game.
    # MAJORITY VOTE over every scoring drive whose checkpoint moved exactly one
    # slot (the mover is almost always the drive's own team; defensive TDs are
    # rare) decides which team owns the first slot. The linescore still
    # supplies the emitted home/away columns.
    snap_first, snap_second = away, home
    if checkpoint and len(teams) == 2:
        tally = dict.fromkeys(teams, 0)
        prev = (0, 0)
        for dn in sorted(checkpoint):
            ca, ch = checkpoint[dn]
            team = title_team.get(dn)
            if team in teams and title_result.get(dn) in ("TD", "FG"):
                if ca > prev[0] and ch == prev[1]:
                    tally[team] += 1
                elif ch > prev[1] and ca == prev[0]:
                    tally[team] -= 1
            prev = (ca, ch)
        if any(tally.values()):
            snap_first = max(teams, key=lambda t: tally[t])
            snap_second = next(t for t in teams if t != snap_first)
    if away not in teams or home not in teams:
        away, home = snap_first, snap_second
    drive_period: "dict[int, int]" = {}
    if drives is not None and drives.height:
        drive_period = {
            r["drive_number"]: r["quarter"]
            for r in drives.select("drive_number", "quarter").to_dicts()
            if r["drive_number"] is not None and r["quarter"] is not None
        }

    game_id = pbp.get_column("contest_id")[0]
    gid = int(game_id) if game_id and str(game_id).isdigit() else None

    # NC12: a "Start of Nth quarter" row OPENS the period it names (its clock is that
    # quarter's 15:00), and a drive that straddles the break keeps the drives tab's
    # starting quarter -- so the marker, not the drive, sets the period from there on.
    # ``drive_period`` only moves the period FORWARD (a page can print quarter 0).
    marker_period = 1
    last_td_team: "Optional[str]" = None
    score: "dict[str, int]" = {t: 0 for t in teams}
    game_play_number = 0
    half_play_number = 0
    prev_half = 1
    # the page prints "End of game" when the game is over, in the fourth quarter or later; pages
    # from 2021 also print it at halftime ("Clock 00:00, end of game, ..." is the same line).
    # ponytail: a game still in overtime after the line ending regulation reads complete; the
    # caller's add_ep_wp(completed=) overrides it.
    game_completed = False
    last_period, last_clock = 0, -1
    prev_drive: "Optional[int]" = None
    rows: "list[dict[str, Any]]" = []
    drive_play_counter: "dict[int, int]" = {}

    # the scoring summary is a SUPERSET of the drive-title checkpoints (some
    # pages score plays the final drive title never checkpoints -- e.g. a late
    # TD after the last titled drive), so the game's last drive snaps to its
    # final regulation running-score instead.
    last_reg_summary: "Optional[tuple[int, int]]" = None
    last_summary: "Optional[tuple[int, int]]" = None  # overtime included
    if scoring_summary is not None and scoring_summary.height:
        reg = scoring_summary.filter(
            (pl.col("period") <= 4) & pl.col("score_away").is_not_null() & pl.col("score_home").is_not_null()
        )
        if reg.height:
            last_reg_summary = (reg["score_away"][-1], reg["score_home"][-1])
        scored = scoring_summary.filter(pl.col("score_away").is_not_null() & pl.col("score_home").is_not_null())
        if scored.height:
            last_summary = (scored["score_away"][-1], scored["score_home"][-1])
    last_drive_number = max(checkpoint) if checkpoint else None
    # official per-team finals from the linescore (name-normalized onto the
    # title team labels) -- the arbiter when the titles and the scoring
    # summary disagree at game end (source self-inconsistencies exist:
    # Mercyhurst 5366186 titles say 55, the official book says 48).
    official_final: "dict[str, int]" = {}
    if linescore is not None and linescore.height and len(teams) == 2:
        for r in linescore.group_by("team").agg(pl.col("final").max()).to_dicts():
            if r["final"] is None or not r["team"]:
                continue
            match = next((t for t in teams if _norm_team(t) == _norm_team(r["team"])), None)
            if match:
                official_final[match] = r["final"]
        if len(official_final) != 2:
            official_final = {}

    def _final_matches(cand: "tuple[int, int]") -> bool:
        return (
            bool(official_final)
            and (
                official_final.get(snap_first or ""),
                official_final.get(snap_second or ""),
            )
            == cand
        )

    # NC13: a checkpoint that runs AHEAD of the plays walked so far counts a score twice
    # -- the page books the points a return touchdown scores on the ensuing kickoff into
    # the title of the drive BEFORE it, so snapping to it and then walking the return row
    # overshot, and the next checkpoint pulled the score back down. A checkpoint ahead of
    # the walk is therefore held as a target: the next drive's rows fill it (capped, so
    # they cannot pass it) and whatever they leave is applied at the next boundary. A
    # checkpoint behind the walk only ever raises -- the stated final, arbitrated below,
    # is the one checkpoint allowed to set the score outright.
    pending: "Optional[tuple[int, int]]" = None
    snapped: "set[Optional[int]]" = set()

    def _cap(team: "Optional[str]") -> "Optional[int]":
        """The outstanding checkpoint's level for ``team``, past which the walk may not go."""
        if pending is None or team is None:
            return None
        return pending[0] if team == snap_first else pending[1] if team == snap_second else None

    def _award(team: "Optional[str]", pts: int) -> None:
        if not team or not pts:
            return
        cap = _cap(team)
        current = score.get(team, 0)
        walked = current + pts
        # the cap is a ceiling, never a floor: a checkpoint can be AHEAD for one team
        # and BEHIND for the other, and the walk must not take points off the board
        score[team] = walked if cap is None else max(current, min(walked, cap))

    def _raise_to(cp: "tuple[int, int]") -> None:
        for team, level in ((snap_first, cp[0]), (snap_second, cp[1])):
            if team is not None:
                score[team] = max(score[team], level)

    def _snap(drive: "Optional[int]") -> None:
        """Settle the running score against the checkpoint of a finished drive."""
        nonlocal pending
        if snap_first not in score or snap_second not in score or drive in snapped:
            return
        snapped.add(drive)
        if pending is not None:
            # the previous drive's checkpoint is due: the plays had their chance to reach it
            _raise_to(pending)
            pending = None
        if drive == last_drive_number and last_reg_summary is not None:
            cp = checkpoint.get(drive) if drive is not None else None
            # candidates: title checkpoint vs summary final. The official
            # linescore arbitrates; without its vote, take the further-along
            # one (the summary trails on OT pages).
            if cp is not None and _final_matches(cp):
                score[snap_first], score[snap_second] = cp
                return
            # NC21: an overtime game's last titled drive is an OT drive, and 2014 pages title
            # OT drives "0 - 0": the regulation summary set the final back to the tie. The
            # summary's own last running score is the final when the linescore agrees.
            if ot_drive_period and last_summary is not None and _final_matches(last_summary):
                score[snap_first], score[snap_second] = last_summary
                return
            if _final_matches(last_reg_summary) or sum(last_reg_summary) >= sum(cp or (0, 0)):
                score[snap_first], score[snap_second] = last_reg_summary
                return
        if drive in checkpoint:
            cp = checkpoint[drive]
            if cp[0] > score[snap_first] or cp[1] > score[snap_second]:
                pending = cp
            else:
                _raise_to(cp)

    all_rows = pbp.to_dicts()
    # NC13: which team a kicker kicks for. A page can print both teams' tries in one
    # block after a touchdown ("Dalmas,Jonah kick attempt good." then "Sappington,Atticus
    # kick attempt good.", 5361987), and only the name says whose try is whose -- crediting
    # both to the drive's offense put Boise St. one point past its own final. The
    # unambiguous rows vote: a kickoff is kicked from the kicking team's own side, and a
    # field goal by the drive's offense.
    kicker_votes: "dict[str, dict[str, int]]" = {}
    for r in all_rows:
        who = r["kicker"]
        if not who:
            continue
        if r["play_type"] == "kickoff":
            team = next((t for t, sd in own_side.items() if sd == r["yard_line_side"]), None)
        elif r["play_type"] == "field_goal":
            team = title_team.get(r["drive_number"]) or r["offense"]
        else:
            continue
        if team is None or team not in teams:
            continue
        votes = kicker_votes.setdefault(who, {})
        votes[team] = votes.get(team, 0) + 1
    kicker_team = {
        who: max(votes, key=lambda t: (votes[t], t)) for who, votes in kicker_votes.items() if len(votes) == 1
    }
    # the checkpoint is the score AFTER a drive, so the drive's LAST play must
    # emit exactly it (event-sourcing can't see OT-shootout scoring rules).
    last_play_of_drive: "dict[int, int]" = {
        r["drive_number"]: i for i, r in enumerate(all_rows) if r["drive_number"] is not None
    }
    # NC18: overtime on pages that print its snaps. Each period is two possessions, so
    # the k-th overtime drive with a snap (k from 0) plays in period 5 + k // 2, and the
    # clock reads 0:00 there as on ESPN (the page reprints the 15:00 it opened with).
    ot_start = next((i for i, r in enumerate(all_rows) if _OT_MARKER_RE.search(r["play_text"] or "")), None)
    ot_drive_period: "dict[int, int]" = {}
    if ot_start is not None:
        for r in all_rows[ot_start + 1 :]:
            dn = r["drive_number"]
            if dn is not None and dn not in ot_drive_period and r["play_type"] not in _NON_SNAP_TYPES:
                ot_drive_period[dn] = 5 + len(ot_drive_period) // 2
    ot_period = 5

    for i, r in enumerate(all_rows):
        text = r["play_text"] or ""
        # NC15: a replay review reprints the call it took away ("... PLAY OVERTURNED.
        # (Original Play: ... TOUCHDOWN ...)") and a penalty can wipe a touchdown off the
        # board ("TOUCHDOWN nullified by penalty"). The RULING -- the text before the
        # review note, the NC5 cut this module already applies to penalty spots and
        # fumble recoveries -- also governs whether the play scored and where it ended,
        # so a frame parsed before that cut does not score, label or measure a play the
        # review reversed.
        ruled = _REVIEW_RE.split(text, 1)[0]
        if r["is_touchdown"] and ("TOUCHDOWN" not in ruled or "TOUCHDOWN nullified" in ruled):
            r = {**r, "is_touchdown": False, "end_yard_line": _end_yard_line(ruled)}
        # the same cut settles "NO PLAY": a review can OVERTURN the call that was wiped
        # out, and the reprint -- not the ruling -- is the text carrying "NO PLAY", so a
        # bundle parsed before this cut marks a play that stands as a no-play (NC17).
        if r["no_play"] and "NO PLAY" not in ruled:
            r = {**r, "no_play": False}
        qm = _QTR_MARKER_RE.search(text.lower())
        if qm:
            marker_period = int(qm.group(1))
        period = max(drive_period.get(r["drive_number"]) or 0, marker_period)
        if ot_start is not None and i >= ot_start:
            # a drive with no snap (the trailing empty one) stays in the period before it
            ot_period = ot_drive_period.get(r["drive_number"], ot_period)
            period = ot_period
        half = 1 if period <= 2 else 2 if period <= 4 else 3
        if period >= 4 and _END_OF_GAME_RE.search(text):
            game_completed = True
        last_period = period
        cm = _PRINTED_CLOCK_RE.search(text)
        if cm:
            last_clock = sum(int(g) for g in cm.groups() if g is not None)  # 0 only at 0:00
        if half != prev_half:
            half_play_number = 0
            prev_half = half

        if r["drive_number"] != prev_drive:
            _snap(prev_drive)
            prev_drive = r["drive_number"]

        offense = title_team.get(r["drive_number"]) or r["offense"]
        defense = next((t for t in teams if t != offense), None) if offense else None

        # running score -- award points to the right side of the ball
        end = _split_end_yard_line(r["end_yard_line"], side_codes, end_aliases)
        recovered = _recovering_team(text, own_side, end_aliases) if r["is_fumble"] else None
        def_td = bool(r["is_touchdown"]) and _td_by_defense(r, offense, own_side, end, recovered)
        return_td = def_td
        # the kicking team owns the kickoff spot's side (the row sits in either drive)
        kicker = (
            next((t for t, sd in own_side.items() if sd == r["yard_line_side"]), defense)
            if r["play_type"] == "kickoff"
            else None
        )
        if kicker and r["is_touchdown"]:
            # a kickoff's return TD is the RECEIVING team's
            return_td = (defense if def_td else offense) != kicker
        pts_off = pts_def = 0
        # NC16: a try belongs to the team that scored the touchdown, not to the drive's
        # offense -- and when the page prints both teams' tries in one block, the drive
        # offense is wrong for one of the pair. The kicker names the team when the page
        # knows him; the touchdown he is kicking for otherwise (a defensive TD's try is
        # the drive DEFENSE's). Resolved for every try, made or missed, so the row's
        # ``pos_team``/``def_pos_team`` agree with where the point lands.
        try_team = None
        if r["play_type"] in ("extra_point", "two_point"):
            try_team = kicker_team.get(r["kicker"] or "") if r["play_type"] == "extra_point" else None
            if try_team not in (offense, defense):
                try_team = last_td_team or offense
        # a play walked back by a penalty ("... NO PLAY.") never scored -- the page
        # reprints the attempt that replaces it on its own row (NC13)
        if not r["no_play"] and r["play_type"] not in (
            "timeout",
            "period_marker",
            "drive_start",
            "coin_toss",
        ):
            if r["is_touchdown"]:
                if def_td:
                    pts_def += 6
                    last_td_team = defense
                else:
                    pts_off += 6
                    last_td_team = offense
                if r["play_type"] not in ("extra_point", "two_point"):
                    tm = _SAME_ROW_TRY_RE.search(text)
                    if tm and (tm.group(0).lower().startswith("kick") or _two_point_good(text[tm.start() :])):
                        try_pts = 1 if tm.group(0).lower().startswith("kick") else 2
                        if last_td_team == defense:
                            pts_def += try_pts
                        else:
                            pts_off += try_pts
            if r["play_type"] == "field_goal" and r["fg_made"]:
                pts_off += 3
            # XP/2pt belong to whoever scored the preceding TD (a defensive TD's
            # try is kicked by the drive's DEFENSE, so drive offense is wrong).
            if r["play_type"] == "extra_point" and _KICK_GOOD_RE.search(text):
                if try_team == defense:
                    pts_def += 1
                else:
                    pts_off += 1
            if r["play_type"] == "two_point" and _two_point_good(text):
                if try_team == defense:
                    pts_def += 2
                else:
                    pts_off += 2
            if r["is_safety"]:
                pts_def += 2
        _award(offense, pts_off)
        _award(defense, pts_def)
        if try_team == defense:
            # the kicking team owns the try row: swap possession so the row's labels
            # agree with the side the point was awarded to (NC16)
            offense, defense = defense, offense
            pts_off, pts_def = pts_def, pts_off
        elif kicker is not None and offense == kicker and defense is not None:
            # NC19: cfbfastR, like ESPN, keeps every kickoff on the RECEIVING team. A page files
            # some in the kicking team's drive: an onside kick the kicker recovers (which then
            # reads as the change of possession it is), or a kickoff printed at the end of the
            # scoring drive or the half's opening drive.
            offense, defense = defense, offense
            pts_off, pts_def = pts_def, pts_off
        if last_play_of_drive.get(r["drive_number"]) == i:
            _snap(r["drive_number"])

        if r["play_type"] in _MARKER_TYPES:
            continue
        game_play_number += 1
        half_play_number += 1
        dn = r["drive_number"]
        drive_play_counter[dn] = drive_play_counter.get(dn, 0) + 1

        clock = r["clock"]
        if not clock:
            cm = _TRAILING_CLOCK_RE.search(text)
            clock = cm.group(1) if cm else None
        secs = _clock_secs(clock) if period <= 4 else 0
        time_secs_rem = (4 - period) * 900 + secs if secs is not None and period <= 4 else None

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

        pt = r["play_type"]
        is_rush = pt in ("rush", "kneel")
        is_pass_att = pt == "pass"
        is_sack = pt == "sack"
        completion = bool(r["pass_complete"]) if is_pass_att else False
        interception = r["turnover_type"] == "interception"
        scoring_play = bool(pts_off or pts_def)
        int_m = _INT_BY_RE.search(text)
        ret_m = _RET_YDS_RE.search(text)

        pos_score = score.get(offense, 0) if offense else None
        def_score = score.get(defense, 0) if defense else None
        rows.append(
            {
                # ids / context
                "game_id": gid,
                "id_play": gid * 10_000 + game_play_number if gid else None,
                "drive_id": gid * 100 + dn if gid and dn else None,
                "game_play_number": game_play_number,
                "half_play_number": half_play_number,
                "drive_play_number": drive_play_counter[dn],
                "drive_number": dn,
                "season": season,
                "year": season,
                "week": week,
                "period": period,
                "half": half,
                "clock.minutes": secs // 60 if secs is not None else None,
                "clock.seconds": secs % 60 if secs is not None else None,
                "TimeSecsRem": time_secs_rem,
                "Under_two": time_secs_rem is not None and time_secs_rem <= 120,
                # teams
                "pos_team": offense,
                "def_pos_team": defense,
                "offense_play": offense,
                "defense_play": defense,
                "home": home,
                "away": away,
                # score (after the play, cfbfastR convention for offense/defense_score)
                "pos_team_score": pos_score,
                "def_pos_team_score": def_score,
                "offense_score": pos_score,
                "defense_score": def_score,
                "pos_score_diff": pos_score - def_score if pos_score is not None and def_score is not None else None,
                "score_pts": pts_off - pts_def,
                "scoring_play": scoring_play,
                "scoring": scoring_play,
                # situation
                "down": r["down"],
                "distance": r["distance"],
                "yard_line": r["yard_line"],
                "yards_to_goal": ytg,
                "yards_to_goal_end": end_ytg,
                "Goal_To_Go": (r["distance"] is not None and ytg is not None and ytg <= r["distance"]),
                "log_ydstogo": math.log(r["distance"]) if r["distance"] else None,
                "yards_gained": r["yards_gained"],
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
        )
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
            rows[-1].update(dict.fromkeys(_NO_PLAY_FALSE, False))
            rows[-1].update(dict.fromkeys(_NO_PLAY_NULL, None))
            rows[-1]["play_type"] = "Penalty"

    # cfbfastR end state: yards_to_goal_end is measured for the team holding the ball
    # AFTER the play -- 0 on a touchdown; flipped to the new offense when possession
    # changes (kickoff, punt, turnover, downs); a touchback puts it at the receiver's 25
    # (kickoff) or 20; an unknown end spot takes the next snap's yards_to_goal. A penalty
    # enforced on the row's own play beats the play's end spot AND the touchback default,
    # since the page states where the ball was actually walked to; a touchdown still wins.
    chain = [x for x in rows if x["orig_play_type"] not in ("timeout", "period_marker")]
    for cur, nxt in zip(chain, [*chain[1:], None]):
        # a penalty enforced on the play's OWN row moves the ball after the play, so the
        # play's end yard line is the PRE-enforcement spot and the next snap disagrees
        # with it. Measured in this offense's frame, so the change-of-possession arm
        # below still flips it.
        pen_end = (
            _penalty_end_ytg(cur["play_text"], cur["pos_team"], own_side, side_codes, end_aliases)
            if cur["penalty_flag"]
            else None
        )
        if pen_end is not None:
            cur["yards_to_goal_end"] = pen_end
        if cur["touchdown"]:
            cur["yards_to_goal_end"] = 0
        elif cur["orig_play_type"] == "kickoff":
            # the row already sits with the receiving team, so a returned kickoff's end
            # spot needs no flip; only a touchback leaves no spot in the text
            if pen_end is None and "touchback" in (cur["play_text"] or "").lower():
                # 75 is right for every season this serves: stats.ncaa.org football starts 2013, after
                # the 2012 rule (cfb/model_vars.py TOUCHBACK_YARDLINE_BY_SEASON: 80 through 2011)
                cur["yards_to_goal_end"] = 75
            elif cur["yards_to_goal_end"] is None and nxt is not None and nxt["half"] == cur["half"]:
                cur["yards_to_goal_end"] = nxt["yards_to_goal"]
        elif nxt is not None and nxt["half"] == cur["half"] and None not in (cur["pos_team"], nxt["pos_team"]):
            if nxt["pos_team"] == cur["pos_team"]:
                continue
            if pen_end is None and "touchback" in (cur["play_text"] or "").lower():
                cur["yards_to_goal_end"] = 75 if cur["orig_play_type"] == "kickoff" else 80
            elif cur["yards_to_goal_end"] is not None:
                # a SAFETY hands over the ball but its end spot is already the old
                # offense's own goal line, which is the frame cfbfastR keeps (~99)
                if not cur["safety"]:
                    cur["yards_to_goal_end"] = 100 - cur["yards_to_goal_end"]
            elif nxt["orig_play_type"] in ("rush", "pass", "sack", "kneel"):
                cur["yards_to_goal_end"] = nxt["yards_to_goal"]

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
    # ponytail: page-level, not per possession; a page printing only part of its OT keeps the gap.
    if rows and not pbp_reaches_final and not ot_drive_period and ot_rows is not None and ot_rows.height:
        ot_checkpoints = (
            scoring_summary.filter(pl.col("period") > 4).to_dicts()
            if scoring_summary is not None and scoring_summary.height
            else []
        )
        template = dict.fromkeys(rows[-1].keys())
        n_synth = 0
        for od in sorted(ot_rows.to_dicts(), key=lambda d: d["drive_number"]):
            n_synth += 1
            od = dict(od)
            od["drive_number"] = max_pbp_drive + n_synth
            offense = od["team"]
            defense = next((t for t in teams if t != offense), None)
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
            game_play_number += 1
            half_play_number += 1
            pos_s = score.get(offense) if offense else None
            def_s = score.get(defense) if defense else None
            # an overtime possession starts 1st & 10 at the 25, so a ONE-play drive's
            # summary row IS that snap and its down/distance are known (a 3OT+ two-point
            # try starts at the 3 and is not a down, which the yard-line check excludes).
            opening_snap = od["n_plays"] == 1 and str(od["start_yard_line"] or "").endswith("25")
            row = dict(template)
            row.update(
                {
                    "game_id": gid,
                    "id_play": gid * 10_000 + game_play_number if gid else None,
                    "drive_id": gid * 100 + od["drive_number"] if gid else None,
                    "game_play_number": game_play_number,
                    "half_play_number": half_play_number,
                    "drive_play_number": 1,
                    "drive_number": od["drive_number"],
                    "season": season,
                    "year": season,
                    "week": week,
                    "period": od["period"],
                    "half": 3,
                    "pos_team": offense,
                    "def_pos_team": defense,
                    "offense_play": offense,
                    "defense_play": defense,
                    "home": home,
                    "away": away,
                    "pos_team_score": pos_s,
                    "def_pos_team_score": def_s,
                    "offense_score": pos_s,
                    "defense_score": def_s,
                    "pos_score_diff": pos_s - def_s if pos_s is not None and def_s is not None else None,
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
            rows.append(row)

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

    # no such line (about 2% of pages): the page ends in the fourth quarter or later, its last
    # printed clock 0:00 ("... GOOD, clock 00:00.", "Clock 00:00."), with the score not tied
    if last_period >= 4 and last_clock == 0 and len(set(score.values())) > 1:
        game_completed = True
    df = pl.DataFrame(rows, schema=_ROW_SCHEMA)
    # window/lag bookkeeping over the ordered game
    df = df.with_columns(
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
    return df.to_pandas() if return_as_pandas else df
