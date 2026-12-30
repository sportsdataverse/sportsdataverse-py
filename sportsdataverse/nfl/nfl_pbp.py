from __future__ import annotations

import copy
import json
import logging
import os
import re
import time
import warnings
from collections.abc import Iterator
from functools import reduce
from typing import Any
from typing import Literal as _Literal
from typing import overload as _overload
from importlib.resources import files as _resource_files

import numpy as np
import pandas as pd
import polars as pl
from xgboost import Booster, DMatrix


def _nfl_resource_filename(package: str, resource: str) -> str:
    """Drop-in replacement for the deprecated ``pkg_resources.resource_filename``.

    Uses :func:`importlib.resources.files` (stdlib, available since Python 3.9)
    and resolves the path eagerly. Mirrors the equivalent helper in cfb_pbp.py.
    """
    return str(_resource_files(package).joinpath(resource))


def _team_mascot(team: dict) -> str:
    """Return a team's mascot, tolerating franchises ESPN ships without one.

    ESPN omits ``team.name`` for mascot-less franchises -- the 2020-2021
    Washington Football Team (id 28) is the canonical case, shipping only
    ``location`` / ``abbreviation`` / ``displayName``. Derive the mascot from
    ``displayName`` with the location prefix removed, then fall back to
    ``displayName`` and finally ``location`` so a team always has a label.
    """
    name = team.get("name")
    if name:
        return str(name)
    display = str(team.get("displayName") or "")
    location = str(team.get("location") or "")
    if display and location and display.startswith(location):
        remainder = display[len(location) :].strip()
        if remainder:
            return remainder
    return display or location


from sportsdataverse._codegen_runtime import _cast_ids_int64, _download_json
from sportsdataverse.dl_utils import download
from sportsdataverse.football.attribution import (
    _abbr_compat,
    add_attribution_cols as _add_attribution_cols,
    add_penalty_enforcement_cols as _add_penalty_enforcement_cols,
    refine_play_types_post_attribution as _refine_play_types_post_attribution,
)
from sportsdataverse.football.espn_drives import flatten_drives as _flatten_drives
from sportsdataverse.football._qbr import add_qbr_features as _add_qbr_features
from sportsdataverse.football.box import build_situation_box as _build_situation_box
from sportsdataverse.football.box import _receiver_box, _team_rush_tables
from sportsdataverse.nfl import _box_tables
from sportsdataverse.nfl.vendor_wording import _LONG_WORDING_RE, _league_wording
from sportsdataverse.football.box import _home_first, _ordered_rows
from sportsdataverse.football.box import _avg_start_ep, _first_down_box, _first_down_by_yards, _first_down_flag
from sportsdataverse.football.box import _one_name_per_player
from sportsdataverse.football.box import build_defensive_players_box as _build_defensive_players_box
from sportsdataverse.football.box import build_specialists_box as _build_specialists_box
from sportsdataverse.football.box import fill_numbers as _fill_numbers
from sportsdataverse.football.box import group_totals as _group_totals
from sportsdataverse.football.attribution import _FumbleTale, _Side, _TextRow
from sportsdataverse.football.espn_box import _SummaryHeader
from sportsdataverse.football.espn_box import summary_header as _summary_header
from sportsdataverse.football.espn_box import espn_passes_defended as _espn_passes_defended
from sportsdataverse.football.espn_box import parse_espn_player_box as _parse_espn_player_box
from sportsdataverse.football.espn_box import parse_espn_team_box as _parse_espn_team_box
from sportsdataverse._xgb import xgb_threads as _xgb_threads
from sportsdataverse.football.espn_text import ABBREVIATED_NAME as _ABBREVIATED_NAME
from sportsdataverse.football.espn_text import PASS_DEPTH_RE as _PASS_DEPTH_RE
from sportsdataverse.football.espn_text import PASS_DIRECTION_RE as _PASS_DIRECTION_RE
from sportsdataverse.football.espn_text import add_pass_names as _add_pass_names
from sportsdataverse.football.espn_text import before_turnover as _before_turnover
from sportsdataverse.football.espn_text import returned_for_touchdown as _returned_for_touchdown
from sportsdataverse.football.espn_text import rush_direction as _rush_direction
from sportsdataverse.football.play_participants import coalesce_participants as _coalesce_participants
from sportsdataverse.football.play_participants import _LATERAL_RE, _LATERAL_ROLES
from sportsdataverse.nfl.nfl_participant_slots import add_participant_slots as _add_participant_slots
from sportsdataverse.football.play_flags import add_play_flags as _add_play_flags
from sportsdataverse.football.possession_flags import add_possession_flags as _add_possession_flags
from sportsdataverse.nfl.nfl_text_flags import (
    add_qb_hit as _add_qb_hit,
    crew_from_text as _crew_from_text,
    fill_crew_from_text as _fill_crew_from_text,
)
from sportsdataverse.nfl.shield_pbp.description import _add_desc_flags
from sportsdataverse.football.stat_yardage import repair_drive_payload as _repair_drive_payload
from sportsdataverse.football.stat_yardage import repair_stat_yardage as _repair_stat_yardage
from sportsdataverse.football.try_scorer import touchdown_by_start_team as _td_by_start_team
from sportsdataverse.football.usage_box import SECTIONS as _USAGE_SECTIONS
from sportsdataverse.football._nfl_usage_yards import is_final as _is_final_usage_game
from sportsdataverse.football._nfl_usage_yards import is_full_game as _is_full_usage_game
from sportsdataverse.football.usage_box import create_usage_box as _create_usage_box
from sportsdataverse.football.usage_box import xp_kick_team as _xp_kick_team
from sportsdataverse.football.series import add_series_data as _add_series_data
from sportsdataverse.football import _play_categories as _categories
from sportsdataverse.football.fixed_drives import add_fixed_drives_series as _add_fixed_drives_series
from sportsdataverse.nfl.ep_wp import (
    CP_FEATURES,
    EP_FEATURES,
    WP_NAIVE_FEATURES,
    WP_SPREAD_FEATURES,
    _DEFAULT_ROOF,
    _EP_POINT_VALUES,
    _TRY_TYPES,
    _XYAC_OUT_COLS,
    _espn_cp_features,
    _espn_ep_features,
    _espn_wp_features,
    _load_model as _ep_wp_load_model,
    _models_strict,
    _newest_live_play,
    _newest_play_flipped,
    _next_play,
    _wp_dead_penalty,
    _wp_placeholder,
    calculate_epa,
    calculate_wpa,
    calculate_xpass,
)
from sportsdataverse.nfl._ot_wp import _FAILED_TRY, _EspnOvertime
from sportsdataverse.nfl.model_vars import (
    ESPN_FULL_KICK_TEXT_FROM,
    ESPN_UNTOLD_NO_PLAY_FROM,
    FIRST_18_WEEK_SEASON,
    ESPN_PERIOD_REPAIR_BEFORE,
    SPREAD_TIME_DECAY_EXPONENT,
    touchback_yardline_expr,
    home_team_roof,
    defense_score_vec,
    end_change_vec,
    ep_class_to_score_mapping,
    int_vec,
    kickoff_turnovers,
    clock_stoppage_vec,
    kickoff_vec,
    normalplay,
    offense_score_vec,
    penalty,
    punt_vec,
    qbr_vars,
    scores_vec,
    turnover_vec,
)
from sportsdataverse.cfb.cfb_pbp import _PENALTY_NEGATED_TEXT


def _touchdown_did_not_stand() -> pl.Expr:
    """Whether a touchdown the row's text or type names did not stand.

    The CFB rule (``cfb_pbp._touchdown_negated``, C-M1) with ESPN's ``scoringPlay`` as the gate. On
    a row ESPN did not score, the no-play marker ("TOUCHDOWN NULLIFIED by Penalty") or a replay
    reversal negates it: ESPN still types "... for 29 yards, TOUCHDOWN ... and the play was REVERSED"
    as a "Passing Touchdown" (291018018, 401671740; C-NF-6). So does a "Kickoff/Punt Return
    Touchdown" type whose text names no touchdown, from ``ESPN_FULL_KICK_TEXT_FROM`` (2009): ESPN
    types 2024 onside and short-of-landing-zone kicks that way (R808-4). Before 2009 the kick text
    is blank or bare ("KickOff"), so it can name no touchdown, and ESPN types plain returns that
    way too (251030010/1409, a punt return with no score change: nflverse epa +1.33, scored as a
    touchdown -5.55; task 2.28). There a try separates them: on nfl-raw 2002-2008 a try follows
    each of the 4 unscored return touchdowns nflverse counts and none of the 17 it does not. With no
    next play at all (a walk-off return) ESPN's typing stands.

    On a row ESPN scored, the "No Play" belongs to the try or to the ruling a reversal INTO the
    touchdown overturned (2812140120518, 4005542932688), and the NFL text has no CFB "clock" tail to
    cut those off at. Two markers still negate there. "Nullified by penalty" does unless the game's
    next row is a try (Extra Point / Two Point, made or not): only a touchdown that stood is followed
    by one, the foul having been enforced on the kickoff (3112180024175, R808-2). Of the 38 scored
    "nullified" rows 2006-24 only that one has a try next; 2911290162862 (nflverse 0) does not. A
    reversal negates when ESPN types the row a Safety: the touchdown was reversed into one
    (2911260083341, R808-3). ``__add_play_type_flags`` stores the result once as
    ``_td_did_not_stand`` for td_play, pass_td and rush_td. The try is the next real play of the game
    (``ep_wp._next_play``): a timeout or period row filed between a touchdown and its try is skipped.
    """
    text = pl.col("text")
    next_play = _next_play(pl.col("type.text"), pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False))
    try_follows = next_play.str.contains(r"^(?:Extra Point|Two Point|Two-Point)").fill_null(False)
    unscored = _PENALTY_NEGATED_TEXT + "|reversed"
    mistyped_return = (
        pl.col("type.text").is_in(["Kickoff Return Touchdown", "Punt Return Touchdown"])
        & ~text.str.contains("(?i)touchdown|for a TD").fill_null(False)  # pre-2009 kick text is often null
        & ((pl.col("season") >= ESPN_FULL_KICK_TEXT_FROM) | (next_play.is_not_null() & ~try_follows))
    )
    return (
        pl.when(pl.col("scoringPlay") == True)
        .then(
            (text.str.contains("(?i)nullified by penalty") & ~try_follows)
            | (text.str.contains("(?i)reversed") & (pl.col("type.text") == "Safety"))
        )
        .otherwise(text.str.contains(unscored) | mistyped_return)
        .fill_null(False)
    )


def _untyped_safety() -> pl.Expr:
    """A safety ESPN did not type as one, read from its end state (task 2.28).

    271021019/2661 is a "Blocked Punt" out of NYG's end zone, blank text, ``scoringPlay`` false
    (nflverse safety 1, epa 0.62; scored from its end state, 4.29). The scoring overlay keys on a
    safety's type, and the score repair takes an unscored row's 2 points for a feed error. The game
    says what happened: the defense's score rises by 2 on the row, and the next real play of the
    game is a free kick by the team that had the ball, from its own 20 (``start.yardsToEndzone`` 80;
    a kickoff row's ``start.team`` is the kicker). On nfl-raw 2002-2025 both together take 30 rows,
    every one a nflverse safety: 11 of the 15 ESPN left unscored and 19 it scored as a Sack, Blocked
    Punt, Fumble, Rush or Penalty (271223008/738, a blocked punt: epa 2.50, nflverse -0.01). Each
    guard has a counterexample: the free kick alone takes 64 rows (1 a safety: re-kicks, misfiled
    scores; 311218002/4196, a try before a kickoff moved back 15 yards), the rise alone 135 (2-point
    tries; 271216005/961, CLE's 2 points booked a row before B.Moorman's safety, which ESPN types
    "Safety" from the BUF 24), and without the kick a 2016 snap from the offense's own 20
    (400874522/79). The row keeps ESPN's type, so its sack, punt and player columns stand;
    ``calculate_epa`` reads the flag for the -2 overlay, and the EP block drops it.
    """
    stop = pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False)
    home = pl.col("start.pos_team.id") == pl.col("homeTeamId")
    rise = pl.when(home).then(pl.col("awayScore")).otherwise(pl.col("homeScore")) - pl.when(home).then(
        pl.col("awayScore").shift(1).over("game_id")
    ).otherwise(pl.col("homeScore").shift(1).over("game_id"))
    # ESPN types one free kick "Safety", unscored (271223008/764, after the punt blocked for a safety at 738)
    free_kick = pl.col("type.text").is_in([*kickoff_vec, "Safety"])
    kick = pl.struct(kick=free_kick, team=pl.col("start.team.id"), y2e=pl.col("start.yardsToEndzone"))
    nxt = _next_play(kick, stop).struct  # the next real play of the game
    return (
        # ponytail: the next three guards change no row of nfl-raw 2002-2025 (review #975); they keep a stoppage
        # row with a booked score, a scored or kick row, and another team's free kick from reading as a safety
        ~stop
        & ~pl.col("type.text").is_in([*kickoff_vec, *scores_vec]).fill_null(False)
        & (nxt.field("team") == pl.col("start.pos_team.id"))
        # a safety is worth exactly 2; ``>= 2`` changes no row either, but a 3+ rise there is a misbooked score
        & (rise == 2)
        & (nxt.field("kick") == True)
        & (nxt.field("y2e") == 80)
    ).fill_null(False)


# ESPN NFL play-text grammar. A ball-carrier is "X.Surname" (optionally
# "Ja.Surname", "A.St. Brown", "A.Van Ginkel", "D.Jones Jr."); the CFB text the
# older extractors were written for spells names out and never appears in the
# NFL feed. Rust regex has no lookaround, so each pattern anchors on the verb
# that follows the name instead. The name shape itself is shared with the CFB
# processor (the 2025 college feed writes the same abbreviated names) and lives
# in ``sportsdataverse.football.espn_text``.
_NFL_NAME = _ABBREVIATED_NAME
# ESPN's scoring-summary phrasing ("Denzel Boston 46 Yd pass from Deshaun Watson
# (Andre Szmyt Kick)", "Bri.Thomas 5 Yd Run") spells names out; group 1 + "." +
# group 2 folds them to the abbreviated form the rest of the game uses so a
# player's rows group together in the box. A double initial is already written the
# way the abbreviated grammar spells it ("T.J. Houshmandzadeh", "A.J. Feeley" --
# the ``[A-Z]\.[A-Z]\. `` alternative of ``football.espn_text.ABBREVIATED_NAME``),
# so group 1 takes the whole "T.J." and ``_abbreviated_name`` drops its trailing
# period; the fold reads "T.J.Houshmandzadeh", the same key ``__add_player_ids``
# builds from the box ("T.J."[:3] + "." + surname). Without it neither initial
# matched and the name column stayed null on 3,548 rows 2002-2026. The double
# initial alternative must swallow its OWN second period -- ``([A-Z](?:\.[A-Z])?)``
# with an optional period after it instead reads the modern abbreviated
# "A.Randle El" as initials "A.R" + "andle" and folds it to "A.R.El".
_NFL_LONG_NAME = r"([A-Z]\.[A-Z]\.|[A-Z])[A-Za-z'\-]* ((?:St\. )?[A-Z][A-Za-z'\-]+)"
# A generational suffix can sit between the surname and the yards ("Todd Gurley II 6 Yard Rush").
_NFL_NAME_SUFFIX = r"(?: (?:Jr|Sr)\.?| I{2,3}| IV| V)?"
# The yards are "Yd", "Yds", "Yrd", "Yrds", "Yards" or, on a gain of one, "Yard"; the boundary keeps "Floyd" out.
_NFL_YARDS_WORD = r"\b(?i:yr?ds?|yards?)"
_NFL_LEGACY_PASSER_RE = _NFL_YARDS_WORD + r" (?:TD )?[Pp]ass [Ff]rom " + _NFL_LONG_NAME
_NFL_LEGACY_RECEIVER_RE = (
    r"^(?:\(.*?\) )?" + _NFL_LONG_NAME + _NFL_NAME_SUFFIX + r" \d{1,3} " + _NFL_YARDS_WORD + r" (?:TD )?[Pp]ass"
)
_NFL_LEGACY_RUSHER_RE = (
    r"^(?:\(.*?\) )?" + _NFL_LONG_NAME + _NFL_NAME_SUFFIX + r" \d{1,3} " + _NFL_YARDS_WORD + r" (?:TD )?(?:Run|Rush)"
)
# ...and the other alternate phrasing ESPN slips in ("Kirk Cousins Pass Complete
# for 5 Yds to Michael Mayer", "Kirk Cousins Run for 5 Yds").
_NFL_LEGACY_PASSER_RE2 = r"^(?:\(.*?\) )?" + _NFL_LONG_NAME + r" [Pp]ass "
_NFL_LEGACY_RECEIVER_RE2 = r" to " + _NFL_LONG_NAME + r"\.?$"
_NFL_LEGACY_XP_KICKER_RE = r"\(" + _NFL_LONG_NAME + r" Kick(?: [A-Za-z]+)?\)"
_NFL_LEGACY_RUSHER_RE2 = r"^(?:\(.*?\) )?" + _NFL_LONG_NAME + r" [Rr]un for "
# ...and the 2015-19 scoring-summary shape "Jordan Reed Pass From Kirk Cousins for 12 Yrds".
_NFL_LEGACY_PASSER_RE3 = r"Pass From " + _NFL_LONG_NAME + _NFL_NAME_SUFFIX + r" for \d+ " + _NFL_YARDS_WORD
_NFL_LEGACY_RECEIVER_RE3 = r"^(?:\(.*?\) )?" + _NFL_LONG_NAME + _NFL_NAME_SUFFIX + r" Pass From "
# ...and its kicker / interceptor forms ("Caleb Sturgis 34 Yd Field Goal", "Malcolm
# Jenkins 34 Yrd Interception Return").
_NFL_LEGACY_FG_KICKER_RE = r"^(?:\(.*?\) )?" + _NFL_LONG_NAME + r" \d{1,3} (?:Yd|Yrd)s? (?:Field Goal|FG)"
_NFL_LEGACY_INTERCEPTOR_RE = r"^(?:\(.*?\) )?" + _NFL_LONG_NAME + r" \d{1,3} (?:Yd|Yrd)s? Interception Return"
# ...and its return touchdowns, the only text ESPN gives most of them in 2015-2022 ("Tony Pollard 100 Yd Kickoff
# Return (Two-Point Run Conversion Failed)", "Kene Nwangwu 98 Yrd KO Return G.Joseph extra point is GOOD", "Jakeem
# Grant Sr. 97 Yd Punt Return (Cairo Santos Kick)"). A "Yd Return of Blocked Punt" is not a punt return.
_NFL_LEGACY_KICK_RETURN_YDS_RE = r" (\d{1,3}) (?i:yr?ds?) (?:Kickoff|KO) Return"
_NFL_LEGACY_PUNT_RETURN_YDS_RE = r" (\d{1,3}) (?i:yr?ds?) Punt Return"
_NFL_LEGACY_KICK_RETURNER_RE = (
    r"^(?:\(.*?\) )?" + _NFL_LONG_NAME + _NFL_NAME_SUFFIX + r" \d{1,3} (?i:yr?ds?) (?:Kickoff|KO) Return"
)
_NFL_LEGACY_PUNT_RETURNER_RE = (
    r"^(?:\(.*?\) )?" + _NFL_LONG_NAME + _NFL_NAME_SUFFIX + r" \d{1,3} (?i:yr?ds?) Punt Return"
)
# The 2002-09 feed spells names out and tags the team -- "Clinton Portis (DEN)
# rushed left side for 1 yard", "Brian Griese (DEN) pass left side complete to
# Clinton Portis (DEN) for 9 yards", "Punt by Mark Royals (MIA) returned 15 yards
# by Deltha O'Neal (DEN) to the Miami 26", "Kickoff returned by Travis Minor (MIA)
# for 28 yards", "33 yard field goal by Jason Elam (DEN) is good" (2005-07 drop the
# tag), "Extra point by Jason Elam (DEN) is good", "intercepted by Montae Reagor
# (DEN)", "Denver fumble by Mike Anderson (DEN), recovered by Larry Chester (MIA)".
# A surname can run to three words there ("Antwaan Randle El", "Kimo von Oelhoffen", "Joe Dean Davenport");
# ``_abbreviated_name`` drops a "Jr.".
_NFL_TAGGED_NAME = (
    r"([A-Z]\.[A-Z]\.|[A-Z])[A-Za-z'\-]* "
    r"((?:St\. |(?:van|von|de|der|den) )?[A-Z][A-Za-z'\-]+(?: [A-Z][A-Za-z'\-]*){0,2})\.?"
)
_NFL_TEAM_TAG = r" \([A-Z]{2,3}\)"
_NFL_TAGGED_RUSHER_RE = r"^" + _NFL_TAGGED_NAME + _NFL_TEAM_TAG + r" rushed"
_NFL_TAGGED_PASSER_RE = r"^" + _NFL_TAGGED_NAME + _NFL_TEAM_TAG + r" (?:pass|sacked)"
_NFL_TAGGED_RECEIVER_RE = r"complete to " + _NFL_TAGGED_NAME + _NFL_TEAM_TAG
_NFL_TAGGED_PUNTER_RE = r"Punt by " + _NFL_TAGGED_NAME + _NFL_TEAM_TAG
_NFL_TAGGED_PUNT_RETURNER_RE = r"returned (?:-?\d+ yards? )?by " + _NFL_TAGGED_NAME + _NFL_TEAM_TAG
_NFL_TAGGED_KICK_RETURNER_RE = r"Kickoff returned by " + _NFL_TAGGED_NAME + _NFL_TEAM_TAG
_NFL_TAGGED_FG_KICKER_RE = r"field goal by " + _NFL_TAGGED_NAME
_NFL_TAGGED_XP_KICKER_RE = r"Extra point by " + _NFL_TAGGED_NAME
_NFL_TAGGED_INTERCEPTOR_RE = r"intercepted by " + _NFL_TAGGED_NAME
_NFL_TAGGED_FUMBLER_RE = r"fumble by " + _NFL_TAGGED_NAME
_NFL_TAGGED_RECOVERER_RE = r"recovered by (?:[A-Z]{2,} )*" + _NFL_TAGGED_NAME
# "left for" / "right for": a side with no gap, as the Yahoo adapter writes it (Yahoo gives no gap).
_NFL_RUSH_DIRECTION = r"(?:up the middle|(?:left|right) (?:end|tackle|guard|for)|scrambles|kneels)"
# Full names in two more wordings: "Ahmad Bradshaw rush over left end for 4 yards" (ESPN 2006-13) and, in the
# league's own, "Kevin Smith right tackle to DET 29 for 3 yards" (2004-16).
_NFL_LONG_NAME_RUSHER_RE = (
    r"^(?:\([^)]*\)\s*)*"
    + _NFL_LONG_NAME
    + _NFL_NAME_SUFFIX
    + r" (?:rush(?:ed)? |"
    + _NFL_RUSH_DIRECTION[3:-1]
    + r"\b)"
)
# A ball-carrier followed by a rush direction, or (aborted-snap recoveries: "J.Williams
# to DET 32 for 7 yards") by the spot / gain the run ends at.
_NFL_RUSHER_RE = (
    r"(" + _NFL_NAME + r") (?:" + _NFL_RUSH_DIRECTION[3:-1] + r"|to [A-Z]{2,3} -?\d|for (?:-?\d+ yards?|no gain))"
)
# A fumble-recovery row is a rush or a pass by its text; the CFB tests ("run
# for", "pass complete") never match NFL text, so these are the NFL equivalents.
_NFL_FUMBLE_ROW_RUSH_RE = _NFL_NAME + r" " + _NFL_RUSH_DIRECTION
_NFL_FUMBLE_ROW_PASS_RE = _NFL_NAME + r" (?:pass|sacked)|[A-Z][a-z]+ [A-Z][A-Za-z'\-]+ Pass (?:Complete|Incomplete)"
_NFL_SAFETY_PASS_RE = r"^(?:\([^)]*\)\s*)*" + _NFL_NAME + r" pass\b"
_NFL_SAFETY_CATCH_RE = _NFL_NAME + r" pass (?:(?:short|deep) )?(?:(?:left|right|middle) )?to " + _NFL_NAME
# A run ESPN typed by its fumble (or safety): an aborted snap, or the carrier first -- after any "(Shotgun)" /
# "(2:11)" prefix -- with a direction or the spot the run ended ("K.Collins to TEN 35 for -3 yards. FUMBLES").
# nflfastR scores all of these as runs. Kicks, punts and passes are excluded by _NFL_NOT_A_RUN_RE, which names
# the throw ("pass short", "pass incomplete") so a run's "Defensive Pass Interference" flag keeps it a run. An
# aborted snap from punt or field-goal formation is a run too (nflfastR: rush 1), so formations are not excluded.
# "J.Fields Aborted. J.Myers FUMBLES": the center is charged with the fumble, and the carry is still the man's who
# waited for the snap.
_NFL_CENTER_FUMBLE_RE = r"(" + _NFL_NAME + r") Aborted\. "
#: Group 1 is the yards of a sack: "sacked at PHI 28 for -9 yards", "sacked for no gain", "sacked by X for a loss of 0".
#: The first "for" after it, never the fumble return's: "sacked for -5 yards (T.Walker). FUMBLES, ... J.Latham for no gain."
_NFL_SACK_YARDS_RE = r"(?i)\bsacked (?:.*? )??for (-?\d+ yard|no gain)"
_NFL_ABORTED_SNAP_RE = r"FUMBLES \(Aborted\)|" + _NFL_NAME + r" Aborted\. "
_NFL_FUMBLE_ROW_RUN_RE = (
    _NFL_ABORTED_SNAP_RE
    + r"|^(?:\([^)]*\)\s*)*"
    + _NFL_NAME
    # Fox gives neither lane nor spot when the runner fumbles: "J.Brissett for -3 yards. J.Brissett FUMBLES"
    + r" (?:to [A-Z]{2,3} -?\d+ for|for (?:-?\d+ yards?|no gain)\b|"
    + _NFL_RUSH_DIRECTION[3:-1]
    + r")"
)
_NFL_NOT_A_RUN_RE = r"(?i)\bpass (?:complete|incomplete|short|deep|to|intended|intercepted)\b|sacked|spiked|\bpunts\b|\bkicks\b|extra point|two-point"
# The try ESPN writes on after a touchdown ("D.Fowler for 26 yards, TOUCHDOWN.G.Zuerlein extra point is GOOD").
_NFL_AFTER_TD_RE = r"(?s)\bTOUCHDOWN\b.*$"
# ESPN typed every 2009-13 pass "Pass", completed or not: a completion is a pass to a receiver for a gain
# (or no gain), and the text names an incompletion, interception, spike or sack when it is not one.
_NFL_CATCH_AT_SIDELINE_RE = r"\bpass (?:short|deep) (?:left|right) to .+ pushed ob at [A-Z]{2,3} \d{1,2}$"
_NFL_PASS_TYPE_COMPLETE_RE = r"(?i)\bpass\b.* to .*\bfor (?:-?\d+ yards?|no gain)"
_NFL_PASS_TYPE_NOT_COMPLETE_RE = r"(?i)incomplete|intercepted|spiked|sacked"
# "Lateral to K.Shakir pushed ob at HST 23 for 10 yards": the lateral recipient's
# yards are receiving yards in official scoring, credited to him, not the catcher.
_NFL_LATERAL_NAME_RE = r"Lateral to (" + _NFL_NAME + r")"
_NFL_LATERAL_YDS_RE = r"Lateral to " + _NFL_NAME + r"[^.]*? for (-?\d+) yards?"
# Where someone else ended up with it, or first touched it: "touched at KC 42, RECOVERED by KC-D.Sorensen at KC 41".
_NFL_RECOVERY_SPOT_RE = (
    r"(?:touched|(?:RECOVERED|recovered) by [A-Z]{2,3}-[^,]{2,25}?) at (?:([A-Z]{2,3}) )?(-?\d{1,2})\b"
)
# "FUMBLES", who forced it "(K.Neal)" and who else had a hand in it "[T.Dobbins]".
_NFL_FUMBLES = r"FUMBLES(?: \([^)]*\)| \[[^\]]*\])*"
# A spot: "DET 46", "50", or behind a goal line, "GB -2".
_NFL_SPOT = r"(?:([A-Z]{2,3}) )?(-?\d{1,2})"
# Where the carrier went down, to tell a spot ESPN wrote on the wrong half ("to MIA 34 for 6 yards ... ball out of bounds
# at BUF 34", mostly 2020-22).
_NFL_TACKLE_SPOT_RE = r"(?:to|at) ([A-Z]{2,3}) (\d{1,2}) for (?:no gain|-?\d+ yards?)"
# Where a carrier's own fumble ended the play: he fell on it and went nowhere (only a note may follow, such as
# "TEN-D.Moore was injured" or a challenge), or it rolled out of bounds.
_NFL_OWN_RECOVERY_END_RE = (
    _NFL_FUMBLES
    + r",(?: touched at [^,]+,)? and recovers at "
    + _NFL_SPOT
    + r"\.(?:\s*$|\s+(?:\*\*|[A-Z]{2,3}-|Officially|Caught)|\s*(?:P(?:enalty|ENALTY) on |The Replay |[A-Z][A-Za-z. ]+ challenged ))"
)
# ... or he got up with it: the gain ends where he was stopped ("and recovers at DET 46. C.Johnson to DET 46 for no
# gain").
_NFL_STOPPED_AT = r"\. " + _NFL_NAME + r" (?:to|pushed ob at|ran ob at) " + _NFL_SPOT + r" for (?:no gain|-?\d+ yards?)"
_NFL_OWN_ADVANCE_END_RE = (
    _NFL_FUMBLES + r",(?: touched at [^,]+,)? and recovers at (?:[A-Z]{2,3} )?\d{1,2}" + _NFL_STOPPED_AT
)
# The man who waited for a fumbled snap, once he has it: "and recovers at CLV 47. L.Jackson to CLV 29 for 18 yards".
_NFL_SNAP_END_RE = (
    r"(?:and recovers|recovered by [A-Z]{2,3}-" + _NFL_NAME + r") at (?:[A-Z]{2,3} )?-?\d{1,2}" + _NFL_STOPPED_AT
)
# A ball touched on its way out counts to where it was touched: "touched at BUF 48, ball out of bounds at BUF 47".
_NFL_FUMBLE_OUT_RE = _NFL_FUMBLES + r", (?:touched|ball out of bounds) at " + _NFL_SPOT + r"(?:\.|, ball out of bounds)"
# The passer's own fumble before the throw: "R.Wilson to MIN 44 for -5 yards. FUMBLES, and recovers at SEA 45. R.Wilson
# pass deep right to T.Lockett".
_NFL_FUMBLE_BEFORE_PASS_RE = r"(?s)^.*\bFUMBLES\b.*?\. (?:\([^)]*\) )*" + _NFL_NAME + r" pass "
#: ESPN's 2006-07 "Alex D. Smith pass complete to ...": the D. is his middle initial, not the start of "D. Smith".
_NFL_MIDDLE_INITIAL_RE = r"^([A-Z][a-z'\-]+) [A-Z]\. "
_NFL_PASSER_RE = r"(" + _NFL_NAME + r") (?:pass|sacked|spiked|spikes the ball)"
#: nflfastR's " spiked" (GSIS, CBS, Yahoo) plus Fox's "X spikes the ball." -- never a bare "spikes": T.Spikes is a name.
_NFL_SPIKE_RE = r" spiked| spikes the ball"
_NFL_RECEIVER_RE = r"(?:^|\s)(?:to|for) (" + _NFL_NAME + r")"
#: The receiver of a pass told again after a reversal: "... to T.Burks ... REVERSED. J.Daniels pass incomplete short left
#: to S.Diggs". Something must follow the name, since 2012 texts are cut off in the middle of it ("to J.Cotche").
_NFL_REVERSED_RECEIVER_RE = (
    r"REVERSED\.\s*(?:\([^)]*\)\s*)?"
    + _NFL_NAME
    + r" pass (?:incomplete )?(?:(?:short|deep) )?(?:(?:left|middle|right) )?to ("
    + _NFL_NAME
    + r")[ .]"
)
# "J.Goff pass deep left intended for A.St. Brown INTERCEPTED by C.Gonzalez": the intended
# receiver of an interception, who is targeted on it (nflverse's receiver on the play). Only
# before "INTERCEPTED": "Pass intended for A.Roberts, ball deflected & caught by S.Kelemete" is a
# completion to S.Kelemete.
_NFL_INTENDED_RE = r"intended for (" + _NFL_NAME + r") (?:INTERCEPTED|intercepted)"
# The CFB-era receiver chain reads "to (.+)" anywhere, so with no NFL receiver form on the play
# it returns a fragment ("short left." from "T.DeVito pass incomplete short left.", "stop" from
# "spiked the ball to stop the clock"). Its result is kept only when it reads as a name: every
# word capitalized.
_NFL_NAME_SHAPED = r"^[A-Z][A-Za-z'\-]*\.?(?: ?[A-Z][A-Za-z'\-]*\.?)*$"
# "Direct snap to J.Cribbs.  J.Cribbs pass deep right to Z.Sudfeld": the snap
# clause carries the first "to NAME" and is dropped before the receiver is read.
_NFL_DIRECT_SNAP_RE = r"Direct snap to " + _NFL_NAME + r"\.?\s*"


def _abbreviated_name(pattern: str) -> pl.Expr:
    """``"Deshaun Watson"`` -> ``"D.Watson"`` from a two-group ``_NFL_LONG_NAME`` match.

    Group 1 is the first name's initial, or both initials of a double initial with
    its trailing period ("T.J." -> "T.J.Houshmandzadeh"), which is stripped here so
    the one separator below is never doubled.
    """
    return pl.concat_str(
        [
            pl.col("text").str.extract(pattern, 1).str.strip_chars_end("."),
            pl.lit("."),
            pl.col("text").str.extract(pattern, 2).str.replace(_NFL_NAME_SUFFIX + "$", ""),
        ],
    )


# Defensive and special-teams grammar. Tacklers / defenders sit in a trailing
# "(NAME)" (or "(NAME; NAME)") group, assisted sacks read "(sack split by A and
# B)", the ball-hawk reads "INTERCEPTED by NAME" / "FUMBLES (NAME)" /
# "RECOVERED by ABBR-NAME", kickers "NAME kicks 65 yards" / "NAME 34 yard field
# goal" / "NAME extra point is GOOD", punters "NAME punts 46 yards", and the
# returner is the first name after the spot the kick landed at.
_NFL_SACK_SPLIT_1_RE = r"sack split by (" + _NFL_NAME + r") and"
_NFL_SACK_SPLIT_2_RE = r"sack split by " + _NFL_NAME + r" and (" + _NFL_NAME + r")"
_NFL_SACK_SOLO_RE = r"sacked[^()]*\((" + _NFL_NAME + r")"
_NFL_INTERCEPTOR_RE = r"INTERCEPTED by (" + _NFL_NAME + r")"
_NFL_PAREN_NAME_RE = r"\((" + _NFL_NAME + r")"
# "FUMBLES (Aborted)" is a bad snap and "FUMBLES (Team)" names nobody: neither was forced
_NFL_UNFORCED_FUMBLE_RE = r"FUMBLES \((?:Aborted|Team)\b"
_NFL_FUMBLE_FORCED_RE = r"FUMBLES \((" + _NFL_NAME + r")"
_NFL_RECOVERED_BY_RE = r"(?:RECOVERED|recovered) by [A-Z]{2,3}-(" + _NFL_NAME + r")"
_NFL_FUMBLER_RE = r"(" + _NFL_NAME + r") (?:FUMBLES|MUFFS)"
_NFL_PUNTER_RE = r"(" + _NFL_NAME + r") punts"
_NFL_PUNT_BLOCK_RE = r"punt is BLOCKED by (" + _NFL_NAME + r")"
# ESPN's long wording gives no spot and no snapper: "J.Kapinos punts 41 yards. L.Webb to BAL 32 for 3 yards".
_NFL_PUNT_RETURNER_RE = (
    r"(?:Center-"
    + _NFL_NAME
    + r"\.?|punts \d+ yards\.) ("
    + _NFL_NAME
    + r") (?:to (?:[A-Z]|50)|ran ob|pushed ob|MUFFS|returned punt|for )"
)
_NFL_FAIR_CATCH_RE = r"fair catch by (" + _NFL_NAME + r")"
_NFL_KICKER_RE = r"(" + _NFL_NAME + r") kicks"
_NFL_KICK_RETURNER_RE = (
    r"(?:to (?:[A-Z]{2,3} -?\d+|50)|end zone|at [A-Z]{2,3} \d+|kicks \d+ yards)\. ("
    + _NFL_NAME
    + r") (?:to (?:[A-Z]|50)|ran ob|pushed ob|MUFFS|returns the kickoff|\(didn't|for )"
)
_NFL_FG_KICKER_RE = r"(" + _NFL_NAME + r") \d{1,2} yard field goal"
# 2025 on the text puts the blocker in parentheses ("field goal is BLOCKED (J.Carter)"; nflverse's desc adds a jersey)
_NFL_FG_BLOCK_RE = r"field goal is BLOCKED (?:by |\((?:\d+-)?)(" + _NFL_NAME + r")"
_NFL_XP_KICKER_RE = r"(" + _NFL_NAME + r") extra point is"
_NFL_INT_RETURN_YDS_RE = r"INTERCEPTED by .*? for (-?\d+) yards?"
_NFL_FUMBLE_RETURN_YDS_RE = r"(?:RECOVERED|recovered) by [^.]*\. [^.]*? for (-?\d+) yards?"

# ESPN's NFL play text names teams by the league's own (GSIS-style) codes, which
# differ from ESPN's team abbreviations for a handful of clubs; the attribution
# parsers fold them before the prefix-tolerant match against home/away.
_NFL_TEXT_TEAM_ALIASES = {
    "ARZ": "ARI",
    "BLT": "BAL",
    "CLV": "CLE",
    "HST": "HOU",
    "JAC": "JAX",  # 2005-2008
    "WAS": "WSH",
    "LA": "LAR",
    "SL": "STL",
}
# NFL.com and Yahoo file a moved club's old games under its code today, and their play text keeps the code of the day
# ("SD 35" with home team LAC). A comparison that fails on the codes as given is made again on today's codes.
_NFL_MOVED_CLUBS = {"SD": "LAC", "OAK": "LV", "STL": "LAR"}
# The suffixes the shared name grammar admits (football.espn_text.ABBREVIATED_NAME):
# "Jr." / "Sr" after a comma or a space, a whole numeral after a comma or a space,
# and the vendor feed's "V" / lower-case-L "lll" / "ll".
_NFL_NAME_SUFFIX_RE = re.compile(r"(?:,? (?:Jr|Sr)\.?|,? (?:III|II|IV)\b| (?:V|lll|ll)\b)\.?$")
_NFL_RECOVERY_RE = re.compile(r"(?i)recovered by\s+([A-Z]{2,3})-")
# What follows a loose ball in the league's text, in the order told. Capitals carry the meaning: "RECOVERED by" is the
# other side's ball, "recovered by" the fumbler's own.
_NFL_FUMBLE_STEP_RE = re.compile(
    r"(?P<loose>\bFUMBLES\b|\bMUFFS\b)"
    r"|\b(?P<by>RECOVERED|recovered) by (?P<code>[A-Z]{2,3})-"
    r"|\b(?P<self>and recovers)\b"
    r"|\bball out of bounds(?P<out>[^.]*)"
    r"|\b(?P<dead>declared dead)\b"
)
_NFL_PENALTY_ON_RE = re.compile(r"(?i)penalty on\s+([A-Z]{2,3})\b")
# The 2002-2004 texts name the team instead ("5 yard penalty on Giants."). These are all the names they use beside the
# ones a code already fits (NE, NO, SF, KC, "Jax", "St. Louis"); no later season writes one after "penalty on".
_NFL_TEXT_TEAM_NAMES = {
    "arizona": "ARI",
    "atlanta": "ATL",
    "baltimore": "BAL",
    "buffalo": "BUF",
    "carolina": "CAR",
    "chicago": "CHI",
    "cincinnati": "CIN",
    "cleveland": "CLE",
    "dallas": "DAL",
    "denver": "DEN",
    "detroit": "DET",
    "giants": "NYG",
    "green bay": "GB",
    "houston": "HOU",
    "indy": "IND",
    "jets": "NYJ",
    "miami": "MIA",
    "minnesota": "MIN",
    "oakland": "OAK",
    "philly": "PHI",
    "pittsburgh": "PIT",
    "san diego": "SD",
    "seattle": "SEA",
    "tampa bay": "TB",
    "tennessee": "TEN",
    "washington": "WSH",
}
_NFL_PENALTY_ON_NAME_RE = re.compile(rf"(?i)penalty on\s+({'|'.join(_NFL_TEXT_TEAM_NAMES)})\b")
# one foul's clause, up to the next ("Penalty on WAS-M.Sellers, Ineligible Downfield Kick, declined. ")
_NFL_FOUL_CLAUSE_RE = re.compile(r"(?is)penalty on\s+([A-Z]{2,3})\b(.*?)(?=penalty on\s|\Z)")
# or "Face Mask (11 Yards), enforced"; Fox writes "10 yards, accepted"
_NFL_WALKED_OFF_RE = re.compile(r"(?i)(\d{1,3}) yards?\)?, (?:enforced|accepted)")
_NFL_ENFORCED_AT_RE = re.compile(r"(?i)enforced at\s+(?:([A-Z]{2,3})\s+)?(\d{1,2})\b")


def _lateral_full_names(play_df: pl.DataFrame, full_names: dict[str, str]) -> pl.DataFrame:
    """Give a lateral's credited catcher, carrier or returner the box score's full name.

    On a lateral the participants join keeps the text's player for those roles (ESPN lists the
    lateral's recipient there), so the name is the text's abbreviation ("A.St. Brown") while
    every other play carries ESPN's display name. Where the role's id resolves to an athlete in
    ``full_names`` (athlete id -> box-score display name), that name replaces the abbreviation;
    an unresolved id keeps the text's name. ``athlete_name``, set from the rusher on a run,
    follows the rusher's new name.
    """
    if not full_names or "text" not in play_df.columns:
        return play_df
    lateral = pl.col("text").fill_null("").str.contains(_LATERAL_RE)
    exprs = []
    new_rusher = None
    for name_col in sorted(_LATERAL_ROLES):
        id_col = name_col.replace("_name", "_id")
        if name_col not in play_df.columns or id_col not in play_df.columns:
            continue
        box_name = pl.col(id_col).cast(pl.Utf8).replace_strict(full_names, default=None, return_dtype=pl.Utf8)
        new = pl.when(lateral & pl.col(name_col).is_not_null() & box_name.is_not_null()).then(box_name)
        new = new.otherwise(pl.col(name_col))
        if name_col == "rusher_player_name":
            new_rusher = new
        exprs.append(new.alias(name_col))
    if new_rusher is not None and "athlete_name" in play_df.columns:
        follows = lateral & pl.col("athlete_name").eq_missing(pl.col("rusher_player_name"))
        exprs.append(pl.when(follows).then(new_rusher).otherwise(pl.col("athlete_name")).alias("athlete_name"))
    return play_df.with_columns(exprs) if exprs else play_df


def _nfl_norm_abbr(abbr: str) -> str:
    a = (abbr or "").upper()
    return _NFL_TEXT_TEAM_ALIASES.get(a, a)


def _nfl_side_of_abbrev(abbr: str | None, home: str | None, away: str | None) -> _Side | None:
    """``"home"`` / ``"away"`` for a play-text team code, or None when it matches
    neither side (or, degenerately, both)."""
    if not abbr:
        return None
    codes = (_nfl_norm_abbr(abbr), (home or "").upper(), (away or "").upper())

    def _compat(x: str, t: str) -> bool:
        return bool(t) and (x == t or t.startswith(x) or x.startswith(t))

    for a, h, w in (codes, tuple(_NFL_MOVED_CLUBS.get(code, code) for code in codes)):
        hs, ws = _compat(a, h), _compat(a, w)
        if hs and not ws:
            return "home"
        if ws and not hs:
            return "away"
    return None


def _nfl_same_club(abbr: pl.Expr, team: pl.Expr) -> pl.Expr:
    """``_abbr_compat`` for NFL codes, a moved club's old code included."""
    return _abbr_compat(abbr, team) | _abbr_compat(abbr.replace(_NFL_MOVED_CLUBS), team.replace(_NFL_MOVED_CLUBS))


def _nfl_parse_recovery_abbrevs(text: str | None) -> list[str]:
    """Ordered recovering-team codes from ``"RECOVERED by ARZ-W.Johnson"`` clauses,
    folded to ESPN's abbreviations (``CLV`` -> ``CLE``)."""
    return [_nfl_norm_abbr(m) for m in _NFL_RECOVERY_RE.findall(text or "")]


def _nfl_parse_recovery_sides(row: _TextRow) -> list[_Side | None]:
    """The side that recovered, per ``RECOVERED by`` clause, with a moved club's old code read as that club.

    A blocked kick picked up before anyone fumbles ("BLOCKED by ..., recovered by ARZ-R.Housler ... FUMBLES") is no
    fumble recovery, so the text counts from the first FUMBLES or MUFFS, where it has one.
    """
    text = row["_clean_text"] or ""
    loose = re.search(r"\b(?:FUMBLES|MUFFS)\b", text)
    codes = _nfl_parse_recovery_abbrevs(text[loose.start() :] if loose else text)
    return [_nfl_side_of_abbrev(code, row["homeTeamAbbrev"], row["awayTeamAbbrev"]) for code in codes]


# 2002-04: "Denver fumble by Danny Kanell (DEN), recovered by Dwayne Carswell (DEN), advanced for no gain."
_NFL_FUMBLE_BY_RE = re.compile(r"\bfumble by [^()]*\((?P<by>[A-Z]{3})\), recovered by [^()]*\((?P<to>[A-Z]{3})\)")


def _nfl_loose_balls(text: str) -> Iterator[tuple[bool, re.Match[str]]]:
    """What became of each FUMBLES or MUFFS, in order, and whether it was a muff."""
    muffed: bool | None = None
    for step in _NFL_FUMBLE_STEP_RE.finditer(text):
        if step["loose"]:
            muffed = step["loose"] == "MUFFS"
        elif muffed is not None:
            yield muffed, step
            muffed = None


def _nfl_parse_fumbles(row: _TextRow) -> _FumbleTale | None:
    """Who fumbled first and who lost the ball, from the league's own words, whatever ESPN calls the play.

    ESPN types a lost kickoff "Fumble Recovery (Opponent)" and gives it the kicker's team as the offense, so the side
    that fumbled can't come from the possession: "RECOVERED by TB-" is a ball the other team lost. A ball fumbled out of
    the end zone is lost as well ("ball out of bounds in End Zone, Touchback"), a kick muffed out of it isn't: that
    touchback is the receiver's. Nor is one that goes out elsewhere, is recovered by the man who dropped it or is
    declared dead.

    The 2002-04 texts name both men with their clubs, so the ball is lost when the two differ. Where the text has no
    fumble in either style, or stops before it says who has the ball, ESPN's "Fumble Recovery (Opponent)" still says the
    offense lost it; any other type gives None.
    """
    text = row["_clean_text"] or ""
    if named := _NFL_FUMBLE_BY_RE.search(text):
        return _FumbleTale(fumbler=None, lost="none" if named["by"] == named["to"] else "first")
    fumbler: _Side | None = None
    holder: _Side | None = None
    lost: set[_Side | _Literal["first"]] = set()
    told = False
    for muffed, end in _nfl_loose_balls(text):
        if end["by"]:
            side = _nfl_side_of_abbrev(end["code"], row["homeTeamAbbrev"], row["awayTeamAbbrev"])
            if side is None:
                return None
            other: _Side = "away" if side == "home" else "home"
            if end["by"] == "RECOVERED":
                lost.add(other)
            if not told:
                fumbler = other if end["by"] == "RECOVERED" else side
            holder = side
        elif "Touchback" in (end["out"] or "") and not muffed:
            lost.add(holder or "first")
        told = True
    if told:
        both = {"home", "away"} <= lost
        return _FumbleTale(fumbler=fumbler, lost="both" if both else min(lost, default="none"))
    # a blank, a stub like "Rush", or a text cut off after "REVERSED"
    if row["_play_type"] == "Fumble Recovery (Opponent)" and "INTERCEPTED" not in text:
        return _FumbleTale(fumbler=None, lost="first")
    return None


def _nfl_void_fumble() -> pl.Expr:
    """A fumble the box score charges to nobody.

    One on a play a penalty wiped out, one the text says the penalty took back, an onside kick the kicking team got
    back, or a ball fumbled out of the end zone for a safety.
    """
    return pl.col("penalty_no_play").fill_null(False) | pl.col("text").str.contains(
        r"(?i)nullified the fumble|penalty nullified [^.]*fumble|fumble recovery nullified"
        r"|kicks onside|onside kick formation|fumbled? out of bounds in end ?zone for (?:a )?safety"
    ).fill_null(False)


def _appended_score_order(rows: list[dict]) -> dict[int, int]:
    """Restore a score with a postgame id to its drive.

    ESPN files a few touchdowns this way: Cobb's catch at 14:52 of the fourth quarter follows Chicago's
    last snap by id (4005542074237), and Chicago was read as the offense. Require ESPN's drive and sequence orders to
    agree and the next play to carry the same score. The id itself must be unused between its neighbors.
    """
    if len(rows) < 3 or (rows[-1].get("period") or {}).get("number", 0) < 4:
        return {}
    i = max(range(len(rows)), key=lambda j: int(rows[j]["id"]))
    play = rows[i]
    if not 0 < i < len(rows) - 1 or not play.get("scoringPlay"):
        return {}
    if (play.get("period") or {}).get("number") not in (1, 2, 3, 4):
        return {}
    prev, nxt = rows[i - 1], rows[i + 1]
    seq = [str(row.get("sequenceNumber")) for row in (prev, play, nxt)]
    if not all(v.isdecimal() for v in seq) or not int(seq[0]) < int(seq[1]) < int(seq[2]):
        return {}
    position = int(prev["id"]) + 1
    if position >= int(nxt["id"]) or any(int(r["id"]) == position for r in rows):
        return {}
    if any(play.get(c) is None or play[c] != nxt.get(c) for c in ("homeScore", "awayScore")):
        return {}
    if not _score_clock_agrees(play, rows[i + 1 :]):
        return {}
    return {int(play["id"]): position}


def _score_clock_agrees(play: dict, following: list[dict]) -> bool:
    """Check that the remaining drive rows do not describe earlier snaps."""
    # The next drive can contain snaps from before the score. For example,
    # 4009516691181 is filed at 7:58 but describes a rush at 10:36.
    clock = re.fullmatch(r"(\d+):(\d+)", (play.get("clock") or {}).get("displayValue") or "")
    if clock is None:
        return False
    stamp = tuple(map(int, clock.groups()))
    for row in following:
        if (row.get("period") or {}).get("number") != play["period"]["number"]:
            continue
        snap = re.match(r"\((\d+):(\d+)\)", row.get("text") or "")
        if snap and tuple(map(int, snap.groups())) > stamp:
            return False
    return True


def _drop_refiled_plays(drives: dict, game_id: str | int) -> tuple[dict, dict[int, int]]:
    """Drop the second copies from the drives of the three games ESPN filed twice, and say how to sort the rest.

    Returns the drives, less those made only of copies, and ``{play id: the id to sort it by}`` for the plays whose own
    id isn't in game order. A kept play filed under another quarter than the league's gets the league's. Other games
    can have a score with a postgame id, but keep every play. The lists are in
    ``nfl/data/refiled_plays.json``, built by ``tools/build_nfl_refiled_plays.py``.

    Raises:
        ValueError: a listed play isn't in the game, so ESPN changed the feed and the list must be rebuilt.
    """
    path = _resource_files("sportsdataverse").joinpath("nfl/data/refiled_plays.json")
    game = json.loads(path.read_text(encoding="utf-8"))["games"].get(str(game_id))
    rows = [p for drive in (drives or {}).get("previous") or [] for p in drive["plays"]]
    if game is None:
        return drives, _appended_score_order(rows)
    filed = {int(p["id"]) for p in rows}
    if not filed:
        return drives, {}
    drop, order = set(game["drop"]), {int(i): n for i, n in game["order"].items()}
    quarter = {int(i): q for i, q in game["quarter"].items()}
    # more plays than the game keeps and no listed copy among them: the copies have new ids
    cleaned = drop.isdisjoint(filed) and len(filed) <= game["kept"]
    listed = {*order, *quarter} if cleaned else {*drop, *order, *quarter}
    gone = listed - filed
    if gone:
        raise ValueError(
            f"{game_id}: {len(gone)} plays listed in {path.name} aren't in the game, e.g. {min(gone)}. ESPN filed this "
            "game twice, and the list says which plays are copies; it no longer fits ESPN's feed. Update sportsdataverse, "
            "or rebuild the list with tools/build_nfl_refiled_plays.py."
        )
    kept = []
    for drive in drives["previous"]:
        plays = [p for p in drive["plays"] if int(p["id"]) not in drop]
        plays = [
            {**p, "period": {**p["period"], "number": quarter.get(int(p["id"]), p["period"]["number"])}} for p in plays
        ]
        if plays:
            kept.append({**drive, "plays": plays})
    return {**drives, "previous": kept}, order


def _nfl_parse_penalty_team_side(row: _TextRow) -> _Side | None:
    """The penalized side from ``"PENALTY on CLV-S.Williams, ..."`` or ``"5 yard penalty on Denver."``."""
    text = row["text"] or ""
    m = _NFL_PENALTY_ON_NAME_RE.search(text) or _NFL_PENALTY_ON_RE.search(text)
    if not m:
        return None
    code = _NFL_TEXT_TEAM_NAMES.get(m.group(1).lower(), m.group(1))
    return _nfl_side_of_abbrev(code, row["homeTeamAbbrev"], row["awayTeamAbbrev"])


def _read_long_wording(play_df: pl.DataFrame) -> pl.DataFrame:
    """Put ESPN's long wording ("Eli Manning pass incomplete to Steve Smith, broken up by Cedric Griffin.") in the
    league's for the steps that read ``text``. :func:`_restore_long_wording` gives the rows ESPN's own words back."""
    if not play_df["text"].str.contains(_LONG_WORDING_RE).any():
        return play_df
    told = [text if text is None else _league_wording(text) for text in play_df["text"].to_list()]
    # ESPN types a completion "Pass" (or, on two rows, "Pass Interception"), and the word "complete" is about to go.
    standing = _nfl_standing_text()
    caught = (
        pl.col("type.text").is_in(["Pass", "Pass Interception"])
        & standing.str.contains(r"pass (?:(?:short|deep) (?:left|middle|right) )?complete to ")
        & ~standing.str.contains(r"(?i)\bintercepted\b")
    )
    return play_df.with_columns(
        pl.when(caught).then(pl.lit("Pass Completion")).otherwise(pl.col("type.text")).alias("type.text"),
        _espn_text=pl.col("text"),
        text=pl.Series(told, dtype=pl.String),
    )


def _restore_long_wording(play_df: pl.DataFrame) -> pl.DataFrame:
    """Undo :func:`_read_long_wording`: ``text`` is published as ESPN wrote it."""
    if "_espn_text" not in play_df.columns:
        return play_df
    return play_df.with_columns(text=pl.col("_espn_text")).drop("_espn_text")


def _nfl_standing_text() -> pl.Expr:
    """The play's text as it stands after a replay reversal (needs ``end.down``).

    What is told before "the play was REVERSED" is told again after it if it stands. The 2012-2013 texts stop at 256
    characters, often before the second telling reaches the foul: a first down next says that a foul by the defense
    stood. One by the offense leaves no such sign, so it's dropped (340112029).
    """
    text = pl.col("text").fill_null("")
    standing = text.str.replace(r"(?s)^.*REVERSED", "")
    cut_off = (text.str.len_chars() == 256) & (pl.col("end.down") == 1) & ~standing.str.contains("(?i)penalty on")
    return pl.when(cut_off.fill_null(False)).then(text).otherwise(standing)


def _nfl_no_play() -> pl.Expr:
    """Whether a penalty wiped the play out (needs ``season``, ``scoringPlay``, ``orig_play_type``, ``end.down``).

    The league writes "No Play" on a snap that didn't count, and ESPN's box leaves it out. "TOUCHDOWN NULLIFIED by
    Penalty" alone takes back only the touchdown: the run counts up to the foul (3010170253543, "credited with 9-yard
    rush"); a kick that "is GOOD, NULLIFIED by Penalty" doesn't (2902010222447). "No player announced" isn't the marker.
    On a touchdown ESPN scored, the marker is the try's
    (4005542932688). Ten texts from September 2012 tell a false start and the snap before or after it on one row, typed
    as the snap, which counts (3209100132744).

    ESPN's own type says it where the text can't: a snap typed "Penalty" whose text stops at 256 characters before
    "No Play" (3312290043543), or never gets to the foul. The league called all 23 such plays since 2009 a No Play.
    """
    standing = _nfl_standing_text()
    text = pl.col("text").fill_null("")
    untold = (
        (pl.col("season") >= ESPN_UNTOLD_NO_PLAY_FROM)
        & (pl.col("orig_play_type") == "Penalty")
        & text.str.contains(rf"{_NFL_NAME} (?:pass|sacked|scrambles|kneels|spiked|punts|kicks|{_NFL_RUSH_DIRECTION})\b")
        & ~text.str.contains(r"(?i)\bno play\b|under review|\bend (?:of )?quarter")
        & (~text.str.contains("(?i)penalty") | ((text.str.len_chars() == 256) & ~text.str.contains(r"[.)]\s*$")))
    )
    marked = standing.str.contains("(?i)penalty") & standing.str.contains(
        r"(?i)\bno play\b|is good, nullified by penalty"
    )
    scored = (pl.col("scoringPlay") == True) & pl.col("orig_play_type").str.contains("Touchdown")  # noqa: E712
    two_snaps = (
        (pl.col("season") == 2012)
        & (pl.col("orig_play_type") != "Penalty")
        & pl.col("text").str.contains("(?i)false start|delay of game")
    )
    return (marked & ~scored.fill_null(False) & ~two_snaps.fill_null(False)) | untold.fill_null(False)


def _type_of_flagged_play() -> pl.Expr:
    """``type.text``, with a run, pass or sack that stood under a penalty typed as the play it was.

    A foul after the whistle is added to the play ("K.Walker right end to WSH 8 for 4 yards (B.St-Juste). PENALTY on
    WSH-B.St-Juste, Face Mask, 4 yards, enforced at WSH 8."), and the league counts both. Typed "Penalty" the row was
    nobody's carry or throw. A turnover, a score or a play the penalty wiped out keeps its type. Needs
    ``penalty_no_play``.
    """
    play = pl.col("text").str.replace(r"(?is)\s*\bpenalty on\b.*$", "")
    stood = (
        (pl.col("type.text") == "Penalty")
        & ~pl.col("penalty_no_play")
        & ~pl.col("text").str.contains(r"(?i)\b(?:no play|nullified|reversed|intercepted|fumbles?|touchdown|safety)\b")
    )
    snap = r"^(?:\([^)]*\)\s*)*" + _NFL_NAME
    # A passer over the line is a runner, and his pass doesn't count: "G.Minshew II scrambles up the middle to JAX 24
    # for 4 yards. G.Minshew II pass incomplete short right to L.Fournette. PENALTY on JAX-G.Minshew II, Illegal
    # Forward Pass, 5 yards, enforced at JAX 24." is the league's 4-yard run. CBS types it a pass, ESPN at times
    # "Penalty".
    ran = (
        pl.col("type.text").is_in(["Penalty", "Pass", "Pass Reception", "Pass Completion", "Pass Incompletion"])
        & ~pl.col("penalty_no_play")
        & pl.col("text").str.contains(
            f"(?s){snap} {_NFL_RUSH_DIRECTION}[^;]* for (?:-?\\d+ yards?|no gain)\\b.*{_NFL_NAME} pass\\b.*"
            r"PENALTY on [^,]+, Illegal Forward Pass, \d+ yards?, enforced"
        )
        & ~pl.col("text").str.contains(r"(?i)\b(?:no play|reversed|fumbles?|lateral|intercepted)\b")
    )
    return (
        pl.when(ran)
        .then(pl.lit("Rush"))
        .when(stood & play.str.contains(snap + r" sacked\b"))
        .then(pl.lit("Sack"))
        .when(stood & play.str.contains(snap + r" (?:pass incomplete|spiked)\b"))
        .then(pl.lit("Pass Incompletion"))
        .when(stood & play.str.contains(snap + r" pass\b.* for (?:-?\d+ yards?|no gain)\b"))
        .then(pl.lit("Pass Reception"))
        .when(stood & play.str.contains(snap + " " + _NFL_RUSH_DIRECTION + r".* for (?:-?\d+ yards?|no gain)\b"))
        .then(pl.lit("Rush"))
        .otherwise(pl.col("type.text"))
    )


def _box_split_lateral_tds(plays: pl.DataFrame) -> pl.DataFrame:
    """Credit a pass or return ESPN split into separate lateral rows on the same clock."""
    # Early feeds label the final lateral a rushing TD, including two
    # defensive returns. A receiver who made the original catch didn't
    # score either, so keep pass_td for his box separate from the passer's.
    lateral = pl.col("text").str.contains("(?i)took lateral").fill_null(False)
    score = lateral & pl.col("rush_td").eq(True)
    if not plays.select(score.any()).item():
        return plays.with_columns(_passer_td=pl.col("pass_td"))
    clock = ["game_id", "period.number", "clock.displayValue"]
    chain = (~lateral).cum_sum().alias("_chain")
    grouped = plays.with_columns(chain)
    source = pl.col("type.text").first().over(*clock, "_chain")
    split = score & source.is_in(["Pass Completion", "Interception Return", "Fumble Recovery (Opponent)"])
    completed = pl.col("completion").eq(True) & score.any().over(*clock, "_chain", "pos_team")
    return grouped.with_columns(
        _passer_td=pl.when(completed).then(True).otherwise(pl.col("pass_td")),
        rush_td=pl.when(split).then(False).otherwise(pl.col("rush_td")),
    ).drop("_chain")


def _nfl_run_again_ep() -> pl.Expr:
    """The expected points of a try or kickoff a penalty wiped out, null on every other row.

    It is run again from where the foul puts it, so it starts and ends at the value of another one: a kickoff row's
    ``EP_start_touchback``, else 0.92 for the team trying or receiving. On the rows ESPN typed "Penalty" the spot tells
    the two apart (a try starts inside the 50), and the kicker has the ball. nflverse's ``epa`` is within 0.14 of 0 on
    all 380 such plays of 2008-2026. Three of those rows carry a down (4008746013587, 4017728511290, 2811090341686).
    """
    down = pl.col("start.down").is_between(1, 4).fill_null(False)
    kickoff = pl.col("orig_play_type").is_in(kickoff_vec).fill_null(False)
    told = pl.col("text").str.contains(r"(?i)extra point|\(kick formation\)|free kick").fill_null(False)
    again = kickoff | ~down | told
    kicker = ~down & (pl.col("start.yardsToEndzone") >= 50)
    value = pl.when(kickoff).then(pl.col("EP_start_touchback")).when(kicker).then(-0.92).otherwise(0.92)
    # A foul enforced in the end zone can award a safety "No Play".
    # Even if ESPN omits the down, those two points stand (2811090341614).
    safety = (pl.col("type.text") == "Safety") & pl.col("scoringPlay")
    return pl.when(pl.col("penalty_no_play") & again & ~safety.fill_null(False)).then(value)


def _nfl_fouls_in_text(text: str) -> list[tuple[str, int]]:
    """``[(team code, yards), ...]`` of the fouls a play's text enforces, in order.

    A foul counts when its clause walks off yards: "PENALTY on ARI-A.Francisco, Illegal Block, 10 yards, enforced at
    WAS 49", or "10 yards, accepted" from Fox. A declined or offsetting one walks off none.
    """
    clauses = _NFL_FOUL_CLAUSE_RE.findall(text)
    fouls = [(team, _NFL_WALKED_OFF_RE.search(clause)) for team, clause in clauses]
    return [(team, int(yards.group(1))) for team, yards in fouls if yards]


def _nfl_enforced_fouls(play_df: pl.DataFrame) -> pl.DataFrame:
    """One row per enforced foul, charged to its own team, as ESPN's box counts them.

    ``penalized_team`` / ``yds_penalty`` hold a play's first foul, so a play that declines or offsets one foul and
    enforces another, or enforces two, needs its text read. Those plays give one row per enforced foul, with that
    foul's team and yards. So does a play whose first foul was wiped out by a replay reversal, which often leaves no
    foul and no row. Every other accepted play keeps its row untouched. On a play with two fouls the first
    keeps ``EPA_penalty``, which is the play's, and the first on the defense keeps ``penalty_1st_conv``.
    """
    if "end.down" not in play_df.columns:
        return _nfl_enforced_fouls(play_df.with_columns(pl.lit(None, pl.Int64).alias("end.down"))).drop("end.down")
    flagged = play_df.filter((pl.col("penalty_flag") == True).fill_null(False))  # noqa: E712
    negated = ((pl.col("penalty_declined") == True) | (pl.col("penalty_offset") == True)).fill_null(False)  # noqa: E712
    rows: list[tuple[int, int | None, int | None, bool, bool]] = []
    for i, row in enumerate(
        flagged.select(
            "text",
            "homeTeamAbbrev",
            "awayTeamAbbrev",
            # an id of another type (Float64, "34.0") still compares; one that isn't a number is null
            pl.col("homeTeamId", "awayTeamId", "def_pos_team")
            .cast(pl.Float64, strict=False)
            .cast(pl.Int64, strict=False),
            n=negated,
            standing=_nfl_standing_text(),
        ).iter_rows(named=True)
    ):
        fouls = _nfl_fouls_in_text(row["standing"])
        # the row holds the text's first foul, which a reversal may have wiped out
        reversed_first = _nfl_fouls_in_text((row["text"] or "").removesuffix(row["standing"]))[:1]
        if len(fouls) < 2 and not row["n"] and reversed_first in ([], fouls):
            rows.append((i, None, None, True, True))
            continue
        converted = False
        for k, (code, yards) in enumerate(fouls):
            side = _nfl_side_of_abbrev(code, row["homeTeamAbbrev"], row["awayTeamAbbrev"])
            team = row[f"{side}TeamId"] if side else None
            on_defense = team is not None and team == row["def_pos_team"]
            rows.append((i, team, yards, k == 0, on_defense and not converted))
            converted |= on_defense
    schema = {"i": pl.UInt32, "_team": pl.Int64, "_yards": pl.Int64, "_first": pl.Boolean, "_converts": pl.Boolean}
    fouls = pl.DataFrame(rows, schema=schema, orient="row", strict=False)
    out = fouls.join(flagged.with_row_index("i"), on="i", how="left", maintain_order="left")
    read = pl.col("_yards").is_not_null()
    return out.with_columns(
        *(
            pl.when(read).then(pl.col(new).cast(flagged.schema[c], strict=False)).otherwise(c).alias(c)
            for c, new in (
                ("penalized_team", "_team"),
                ("penalty_team_id", "_team"),
                ("yds_penalty", "_yards"),
                ("penalty_yards_signed", "_yards"),
            )
            if c in flagged.columns
        ),
        *(pl.when("_first").then(c).alias(c) for c in ("EPA_penalty",) if c in flagged.columns),
        *(pl.when("_converts").then(c).alias(c) for c in ("penalty_1st_conv",) if c in flagged.columns),
    ).select(flagged.columns)


def _nfl_parse_penalty_spot(row: _TextRow) -> str | None:
    """``"<side>:<yardline>"`` from ``"enforced at JAX 42"`` (``"mid:50"`` at midfield)."""
    m = _NFL_ENFORCED_AT_RE.search(row["penalty_text"] or "")
    if not m:
        return None
    abbr, yardline = m.group(1), m.group(2)
    if abbr is None:
        return f"mid:{yardline}" if yardline == "50" else None
    side = _nfl_side_of_abbrev(abbr, row["homeTeamAbbrev"], row["awayTeamAbbrev"])
    return f"{side}:{yardline}" if side else None


# "L.Cooke punts 58 yards to CLV 20" / "... to end zone" / "... to 50": the kick
# length plus the landing spot is the line of scrimmage (2008+ text).
_NFL_PUNT_LOS_RE = re.compile(r"(?i)\bpunts (\d{1,2}) yards? to (?:(end zone)|(?:([A-Z]{2,3}) )?(\d{1,2}))\b")


# One clause per penalty: "PENALTY on CAR-L.Kuechly, Defensive Pass Interference, 10 yards,
# enforced at PHI 5 - No Play." Declined and offsetting clauses carry no enforced yardage.
_NFL_PENALTY_CLAUSE_SPLIT_RE = re.compile(r"(?i)\bpenalty on\s+")
_NFL_PENALTY_ENFORCED_RE = re.compile(r"(?i)^([A-Z]{2,3})\b.*?, (\d{1,2}) yards?, enforced\b")


def _nfl_incompletion_end_y2e(
    text: str | None,
    start_y2e: int | None,
    down: int | None,
    offense_side: str | None,
    home_abbr: str | None,
    away_abbr: str | None,
) -> int | None:
    """Yards to the end zone where an incompletion leaves the ball, in the end team's frame.

    The pass gains nothing, so the ball stays at the line of scrimmage unless a penalty
    is enforced, which moves it toward the penalized team's goal (ESPN enforced every one
    of 839 sampled 2015-26 incompletion penalties at the line of scrimmage). Possession
    changes only on a 4th down the defense was not penalized on, and the spot then flips
    to the other team's frame -- the rule matches the next snap's team on 5,001 of 5,003
    sampled incompletions, where ESPN's own ``end.team`` matches on 4,680. None when a
    penalized team cannot be placed.
    """
    if start_y2e is None:
        return None
    pos, defence_penalised = start_y2e, False
    for clause in _NFL_PENALTY_CLAUSE_SPLIT_RE.split(text or "")[1:]:
        m = _NFL_PENALTY_ENFORCED_RE.match(clause)
        if not m:
            continue
        penalized = _nfl_side_of_abbrev(m.group(1), home_abbr, away_abbr)
        if penalized is None:
            return None
        defence_penalised |= penalized != offense_side
        pos += int(m.group(2)) if penalized == offense_side else -int(m.group(2))
    pos = min(max(pos, 1), 99)
    return pos if down != 4 or defence_penalised else 100 - pos


def _nfl_punt_los(
    text: str | None, punting_side: str | None, home_abbr: str | None, away_abbr: str | None
) -> int | None:
    """Yards to the end zone at a punt's line of scrimmage, read from its text (None if absent)."""
    m = _NFL_PUNT_LOS_RE.search(text or "")
    if not m:
        return None
    if m.group(2):
        spot = 0
    elif m.group(3) is None:
        spot = int(m.group(4))
    else:
        side = _nfl_side_of_abbrev(m.group(3), home_abbr, away_abbr)
        if side is None:
            return None
        spot = int(m.group(4)) if side != punting_side else 100 - int(m.group(4))
    los = int(m.group(1)) + spot
    return los if 0 < los < 100 else None


def _score_points(kinds: list[str], i: int, offensive: bool, text: str) -> tuple[int, bool]:
    """Points the row accounts for and whether its try is unlisted."""
    kind = kinds[i] or ""
    if kind == "Field Goal Good":
        return 3, False
    if kind == "Extra Point Good":
        return 1, False
    if (
        kind in {"Two Point Pass", "Two Point Rush", "Two-Point Conversion Good"}
        and offensive
        and not re.search(r"(?i)fail|no good|unsuccessful", text)
    ):
        return 2, False
    if "Safety" in kind and not offensive:
        return 2, False
    if "Touchdown" not in kind or kind not in (offense_score_vec if offensive else defense_score_vec):
        return 0, False
    # A made kick folded into the touchdown belongs on that row.
    if re.search(r"(?i)attempt succeeds|two.point (?:run|pass) conversion (?:good|succeeds)", text):
        return 8, False
    if re.search(r"(?i)extra point is good|\b[a-z.-]+ kick\)", text):
        return 7, False
    if re.search(r"(?i)kick|attempt|two.point|conversion|pat |no good", text):
        return 6, False
    following = next((k for k in kinds[i + 1 :] if k not in clock_stoppage_vec), None)
    return 6, bool(following and following not in _TRY_TYPES)


def _defer_early_points(
    scores: list[int | None],
    kinds: list[str],
    teams: list,
    scoring: list,
    texts: list,
    team: str | int | None,
    final: int | None,
    periods: list,
    clocks: list,
) -> list[int | None]:
    """Defer premature points until the play that earned them.

    ESPN sometimes posts both teams' finals on an earlier play (2510310233517,
    a Ravens field goal that also put Pittsburgh's next field goal on the
    board). Work back from the header, reserving only points we can identify
    on a later scoring play. Leave the existing repair alone unless the
    scoring plays account for the entire final and run in order.
    """
    if final is None or not scores or scores[-1] != final:
        return scores
    unlisted_tries = set()
    remaining = final
    caps = [final] * len(kinds)
    for i in reversed(range(len(kinds))):
        caps[i] = remaining
        if not scoring[i] or teams[i] is None:
            continue
        kind = kinds[i] or ""
        offensive = teams[i] == team
        # The opponent's successful kick reserves none of this team's
        # points, even when its clock is out of order (3001030131051).
        if not offensive and kind in {"Field Goal Good", "Extra Point Good"}:
            continue
        # Some summaries append an earlier score at the end of the game
        # (4016717304283). Moving points to that row would break the drive.
        if i and (
            None in (periods[i], periods[i - 1], clocks[i], clocks[i - 1])
            or periods[i] < periods[i - 1]
            or (periods[i] == periods[i - 1] and clocks[i] > clocks[i - 1])
        ):
            return scores
        points, missing_try = _score_points(kinds, i, offensive, texts[i] or "")
        remaining -= points
        if missing_try:
            unlisted_tries.add(i)
        if remaining < 0:
            return scores
    return _apply_score_caps(scores, caps, remaining, unlisted_tries, kinds, scoring)


def _apply_score_caps(
    scores: list[int | None], caps: list[int], remaining: int, unlisted_tries: set[int], kinds: list[str], scoring: list
) -> list[int | None]:
    """Apply only a complete reconciliation with evidence of early points."""
    # Some earlier games omit a try entirely (2601010213886). Credit a
    # folded kick only if every score is typed and a point for each missing
    # try exactly reconciles the header. Otherwise keep the original repair.
    if (
        remaining
        and remaining == len(unlisted_tries)
        and all(k or not flag for k, flag in zip(kinds, scoring, strict=True))
    ):
        later_kicks = 0
        for i in reversed(range(len(caps))):
            caps[i] -= later_kicks
            later_kicks += i in unlisted_tries
        remaining = 0
    # Leave a lone point on the TD alone. ESPN can book its kick there even
    # when it also sends a separate row, and the try model handles both.
    if remaining or not any(v is not None and v > cap + 1 for v, cap in zip(scores, caps, strict=True)):
        return scores
    return [min(v, cap) if v is not None else None for v, cap in zip(scores, caps, strict=True)]


def _nfl_repair_scores(
    scores: list[int | None], scoring: list, texts: list, final: int | None = None
) -> list[int | None]:
    """Carry a team's running score forward through ESPN's feed errors.

    A score only ever drops when a review takes points off the board (no such
    drop in 319 sampled 2002-26 drops; all were feed errors), and it only rises
    on a scoring play or on the row after one. Every other change is a feed
    error, replaced by the last accepted value -- which then anchors the next
    row, so a run of bad rows heals rather than re-seeding itself from the
    previous bad row.

    ``final`` is the header's final score for this team (None while the game is
    live), the one statement of the end state that does not come from a play
    row, and it anchors the rule the way CFB's ``_repair_scores`` does: a rise to
    exactly that score which the rest of the game keeps is the game's last
    points, however the feed typed the row, so it is never reverted. Without the
    anchor a 2008 safety (SD @ NO, 37-30 against a 37-32 header) and six 2017
    points carried by no scoring row at all (400951676, 6-9 against 12-9) were
    thrown away.
    """
    # A rise on the row after a scoring play that the rest of the game keeps is a
    # try ESPN recorded one row late (the 2006 feed puts it on the kickoff row);
    # one the feed takes back again is the error.
    later_min: list[int | None] = [None] * len(scores)
    m: int | None = None
    for i in range(len(scores) - 1, -1, -1):
        later_min[i] = m
        current = scores[i]
        if current is not None:
            m = current if m is None else min(m, current)
    out, prev, prev_scoring = [], None, False
    for i, (score, is_scoring, text) in enumerate(zip(scores, scoring, texts)):
        if score is not None and prev is not None:
            delta = score - prev
            following = later_min[i]
            # a try booked one row late: the row after a scoring play rises and the
            # rest of the game keeps it. A rise anywhere else is not accepted even
            # when kept -- the 2007 feed books a kick's points on the row BEFORE it.
            late_try = prev_scoring and not (following is not None and following < score)
            # the header's final, reached and kept to the last row: the real final score.
            is_final = final is not None and score == final and not (following is not None and following < score)
            if (delta < 0 and "revers" not in (text or "").lower()) or (
                delta > 1 and not is_scoring and not late_try and not is_final
            ):
                score = prev
        out.append(score)
        if score is not None:
            prev = score
        prev_scoring = bool(is_scoring)
    return out


# ESPN's summary names the venue but carries no roof; the models' one-hots come from
# the game-level ``roof`` column through ep_wp's feature builders (_roof_one_hots).
#
# ESPN venue id -> roof, for every venue nflverse's games.csv calls a dome or a
# retractable roof (open / closed) in 5+ games of 1999-2025, joined on ESPN's game id
# (nfl-raw summaries; ESPN ships venue ids from 2006, so earlier games take the default).
# ESPN doesn't say whether a retractable roof was open: those take "closed", nflverse's
# state in 83% of their games, which is retractable to EP and a dome to CP / xYAC.
# _NFL_OUTDOOR_VENUES lists the other venues of 5+ games. Both tables also key the Shield
# feed's venue uuids (every one of 3+ games is unanimous in games.csv once open is folded into
# closed and blank rows dropped), so a neutral Shield game at a dome (a Super Bowl at NRG) keeps
# its roof and one at Wembley stays outdoors whatever Shield's neutralSite says. A venue id in neither table (none before 2006, a venue first used
# later, a one-off international ground) takes the home team's roof that season
# (model_vars.home_team_roof), outdoors at a neutral site. That is right where
# games.csv is not: it gives the 2025-26 international games (Berlin, Sao Paulo, Munich, ...)
# the designated home team's own stadium and roof.
_NFL_VENUE_ROOF = {
    "16": "dome",  # Mall of America Field
    "1822": "dome",  # Rogers Centre
    "3493": "dome",  # Caesars Superdome
    "3494": "dome",  # The Dome at America's Center
    "3495": "dome",  # Georgia Dome
    "3727": "dome",  # Ford Field
    "3840": "dome",  # Metrodome
    "3888": "dome",  # RCA Dome
    "5239": "dome",  # U.S. Bank Stadium
    "6501": "dome",  # Allegiant Stadium
    "7065": "dome",  # SoFi Stadium
    "3687": "closed",  # AT&T Stadium
    "3812": "closed",  # Lucas Oil Stadium
    "3891": "closed",  # NRG Stadium
    "3970": "closed",  # State Farm Stadium
    "5348": "closed",  # Mercedes-Benz Stadium
    # Shield venue uuids (nfl-raw ``nfl/raw`` Shield feed joined to games.csv on game_id, 3+ games)
    "00081530-a57f-9bd1-0b4c-f32b7f2861a9": "dome",  # Alamodome
    "00081510-8d44-0c8b-d478-07ace72fbbef": "dome",  # Allegiant Stadium
    "00082870-94c7-53ad-b2bf-a1d334cf1512": "dome",  # Caesars Superdome
    "00085189-f7bd-c6f4-5265-d084a0c003e4": "dome",  # Edward Jones Dome
    "00082026-23fe-63b7-7d18-43cec01cfcfb": "dome",  # Ford Field
    "00082053-4ffe-8864-c99b-7b987f19457a": "dome",  # Georgia Dome
    "00082250-89fe-7b86-ef98-9062cd354256": "dome",  # Mall of America Field
    "00083685-79cc-da6a-e99f-9394807af518": "dome",  # Pontiac Silverdome
    "00083730-f472-9f0c-2aff-a67416e2a755": "dome",  # RCA Dome
    "00084575-b3b8-4668-1b2a-7e382e602183": "dome",  # Rogers Centre
    "00083005-73cf-76e4-0b7c-b1a83f72b2c5": "dome",  # SoFi Stadium
    "00085025-4574-5083-1722-94071ac9648b": "dome",  # The Kingdome
    "00081652-d8a8-d698-5b3f-31487c6624f7": "dome",  # U.S. Bank Stadium
    "00084948-addf-5f39-b283-02455f77c178": "closed",  # AT&T Stadium
    "00082878-4c6e-d80a-0da7-6f8355c339c2": "closed",  # Lucas Oil Stadium
    "00082076-29a1-1a41-96a5-14b0d14d1317": "closed",  # Mercedes-Benz Stadium
    "00083698-a263-8c18-f063-4dc45196bfef": "closed",  # Reliant Stadium
    "00081907-ad83-307e-8d26-209df8e6df50": "closed",  # State Farm Stadium
}
_NFL_OUTDOOR_VENUES = frozenset(
    {
        "24",  # Monster Park
        "50",  # Invesco Field
        "477",  # Los Angeles Memorial Coliseum
        "538",  # Dignity Health Sports Park
        "2455",  # Wembley Stadium
        "3622",  # Arrowhead Stadium
        "3628",  # Bank of America Stadium
        "3669",  # Candlestick Park
        "3673",  # Lumen Field
        "3679",  # Huntington Bank Field
        "3712",  # EverBank Stadium
        "3719",  # Northwest Stadium
        "3736",  # Giants Stadium
        "3738",  # Gillette Stadium
        "3752",  # Acrisure Stadium
        "3798",  # Lambeau Field
        "3806",  # Lincoln Financial Field
        "3810",  # Nissan Stadium (the open-air one; move the id if ESPN keeps it for the 2027 dome)
        "3814",  # M&T Bank Stadium
        "3839",  # MetLife Stadium
        "3867",  # Oakland Coliseum
        "3874",  # Paycor Stadium
        "3883",  # Highmark Stadium (Old)
        "3886",  # Raymond James Stadium
        "3932",  # SDCCU Stadium
        "3933",  # Soldier Field
        "3937",  # Empower Field at Mile High
        "3948",  # Hard Rock Stadium
        "3953",  # Huntington Bank Stadium (TCF Bank)
        "3954",  # Texas Stadium
        "4738",  # Levi's Stadium
        "5534",  # Tottenham Hotspur Stadium
        # Shield venue uuids
        "00085411-4ecf-6807-abb8-f9309b0cf6b0",  # Acrisure Stadium
        "00081769-78fe-4172-a6d6-395cf0141069",  # Bank of America Stadium
        "00080975-68e6-96d2-072e-78e9c9a71965",  # Candlestick Park
        "00083825-1a4b-a9f7-85db-37e0f984d08c",  # Cinergy Field
        "00085786-61c2-c519-196f-576acb0dcd5f",  # Empower Field at Mile High
        "00082108-46a8-fb55-f264-c8faa1c1849e",  # Estadio Banorte
        "00082049-e1c5-6172-a084-094f2c34a377",  # EverBank Stadium
        "00082032-7496-45bb-6c42-e0a5cce1a564",  # Foxboro Stadium
        "00081552-5c92-a7d0-fa55-fc0bb887fb88",  # GEHA Field at Arrowhead Stadium
        "00082056-8646-97ec-c4f0-77894b35f674",  # Giants Stadium
        "00081065-961a-76b2-de6a-b6da2602a129",  # Gillette Stadium
        "00082475-4308-d8ae-8935-f685fe5d20f2",  # Hard Rock Stadium
        "00083770-6add-eaf7-4975-0fb66a44b335",  # Highmark Stadium
        "00085780-1313-e95c-caa9-c352f75eb57e",  # Highmark Stadium
        "00081048-4259-348c-7701-2fa3c98bcd53",  # Huntington Bank Field
        "00082360-2186-e96c-a08c-16c1c0d82731",  # Husky Stadium
        "00082606-f7cb-15ed-a40a-f85cfda3ecdd",  # Lambeau Field
        "00082099-57dc-7d8f-dbdb-9a693342cda6",  # Levi's Stadium
        "00082769-1a91-621b-0c2d-27234c215dc0",  # Lincoln Financial Field
        "00082850-ff14-2151-c868-6818c371404b",  # Los Angeles Memorial Coliseum
        "00085315-d5b8-18a5-6c08-f91cd9144cb5",  # Lumen Field
        "00083695-126e-1517-91fe-aab634a526ea",  # M&T Bank Stadium
        "00084622-11b8-8c5d-8da3-1b129a55e2d2",  # Memorial Stadium
        "00083757-62dd-de21-f672-4d0ca5ad5a9e",  # MetLife Stadium
        "00083075-27ae-4207-305a-75ea700863ec",  # Mile High Stadium
        "00082350-52f3-e11f-8c49-0193cb89e66f",  # Nissan Stadium (the open-air one)
        "00082389-5f81-bc7b-7280-78260ea1be2a",  # Northwest Stadium
        "00083225-33a2-538c-1249-070062a82934",  # Oakland-Alameda County Stadium
        "00083530-fc9f-2795-83d8-308b54d591fe",  # Paycor Stadium
        "00084200-7433-30de-ef0f-182eac54b8c3",  # Qualcomm Stadium
        "00085112-8e54-c459-d387-fbee5839a8e7",  # ROKiT Field - Dignity Health Sports Park
        "00083697-451e-88a5-6695-aa32961fba3a",  # Raymond James Stadium
        "00084620-af4a-a315-44ad-cdc562bfc3ad",  # Soldier Field
        "00084935-b492-0b5c-0241-8d663c6320a2",  # Sun Devil Stadium
        "00085606-f092-adda-2887-0cd3702c3ca1",  # TCF Bank Stadium
        "00084947-1e35-7e5b-8c07-31944dd8026a",  # Texas Stadium
        "00085100-d431-2606-e931-f31190e1ff0c",  # Three Rivers Stadium
        "00083269-e42d-3664-7fd0-954465a6277c",  # Tiger Stadium
        "00085528-b0cf-8c3d-be4d-50f8eb4f9a31",  # Tottenham Hotspur Stadium
        "00085526-c421-a00f-2a5a-1030acbcc8a7",  # Twickenham Stadium
        "00085400-4c10-6170-9cfd-cdfd426bf6d2",  # Veterans Stadium
        "00085525-dc80-0059-df54-7c8d69e9fcfd",  # Wembley Stadium
    }
)
# ESPN's team abbreviation -> nflverse's, where they differ (every 1999-2025 nfl-raw game
# joined to games.csv on ESPN's game id: only these two disagree).
_ESPN_TO_NFLVERSE_TEAM = {"WSH": "WAS", "LAR": "LA"}


def _nfl_roof(
    game_info: dict | None, home_abbrev: str | None = None, season: int | None = None, neutral: bool = False
) -> str:
    """The game's roof: ``gameInfo.venue.indoor`` from an adapter, else the venue id, else the home team.

    A venue id in neither ``_NFL_VENUE_ROOF`` nor ``_NFL_OUTDOOR_VENUES`` (ESPN ships none before
    2006) takes ``home_team_roof(home_abbrev, season)``, unless the game is at a neutral site.
    """
    venue = (game_info or {}).get("venue") or {}
    indoor = venue.get("indoor")
    if indoor is True:
        return "dome"
    if indoor is False:
        return "outdoors"
    venue_id = venue.get("id")
    venue_id = None if venue_id is None else str(venue_id)
    if venue_id in _NFL_VENUE_ROOF:
        return _NFL_VENUE_ROOF[venue_id]
    if venue_id in _NFL_OUTDOOR_VENUES or neutral is True or home_abbrev is None or season is None:
        return _DEFAULT_ROOF
    team = str(home_abbrev).upper()
    return home_team_roof(_ESPN_TO_NFLVERSE_TEAM.get(team, team), int(season)) or _DEFAULT_ROOF


# "Timeout #1 by CLV at 04:52." (2008+; "Timeout #2 NYJ" occasionally drops "by"),
# "Timeout DENVER BRONCOS, clock 9:52.", "Indy timeout; 02:42 remaining 2nd quarter" (2002-2007).
_NFL_TIMEOUT_CODE_RE = re.compile(r"(?i)\btimeout\s*#\s*\d+\s*(?:by\s+)?([A-Z]{2,3})\b")
_NFL_TIMEOUT_NAME_RE = re.compile(r"(?i)^\s*timeout\s+(.+?),\s*clock\b|^\s*(.+?)\s+timeout\b")


def _nfl_timeout_side(text: str | None, home: tuple, away: tuple) -> str | None:
    """``"home"`` / ``"away"`` for the team a ``Timeout`` row charges, else None.

    ``home`` / ``away`` are ``(abbreviation, location, mascot, name_alt)``. The
    team token is parsed out of the text and matched whole -- a league code
    through ``_NFL_TEXT_TEAM_ALIASES`` (``CLV`` -> ``CLE``), a name against the
    location / mascot / "location mascot", else a nickname that starts with the
    abbreviation ("Indy", "Philly") -- so ``LV`` inside ``CLV`` or ``la`` inside
    "Cleveland" never charges the other side.
    """
    m = _NFL_TIMEOUT_CODE_RE.search(text or "")
    if m:
        return _nfl_side_of_abbrev(m.group(1), home[0], away[0])
    m = _NFL_TIMEOUT_NAME_RE.search(text or "")
    if not m:
        return None
    token = (m.group(1) or m.group(2)).strip().lower()

    def names(team: tuple) -> set[str]:
        abbr, loc, mascot, alt = (str(x or "").lower() for x in team)
        return {abbr, loc, mascot, alt, f"{loc} {mascot}"} - {""}

    for match in (lambda t: token in names(t), lambda t: len(t[0]) >= 2 and token.startswith(str(t[0]).lower())):
        h, a = match(home), match(away)
        if h != a:
            return "home" if h else "away"
    return None


def _nfl_turnover_in_text(row: dict) -> bool:
    """An interception, or a fumble whose last recovery is the defense's, by the play text."""
    text = row["text"] or ""
    if re.search(r"(?i)intercept", text):
        return True
    codes = _nfl_parse_recovery_abbrevs(text)
    side = _nfl_side_of_abbrev(codes[-1], row["homeTeamAbbrev"], row["awayTeamAbbrev"]) if codes else None
    return side is not None and side != ("home" if row["_offense_home"] else "away")


# A first down by penalty in ESPN's NFL text (C-H3). The feed never writes the CFB phrase "1st
# down"; it writes the accepted foul ("PENALTY on TB-V.Vea, Defensive Holding, 5 yards, enforced at
# TB 49."). The defense's automatic-first-down fouls convert on their own, any other accepted
# defensive foul only when its yards reach the line to gain on a play that does not stand. Against
# nflverse ``first_down_penalty`` (GSIS stat 5) on 199 nfl-raw games of 2010/2013/2017/2023: 674 of
# 682 found, 3 false positives (the CFB phrase found 226). The 2002-2008 feed writes no accepted-foul
# clause ("5 yard penalty on Giants.", "Face Mask (15 Yards)"), so those seasons find none (2007: 0 of 63).
#: ESPN's "..., 10 yards, enforced"; Fox writes "..., 10 yards, accepted" (no ESPN game does: 0 of 7,622).
_NFL_ACCEPTED_FOUL = r"(?i)penalty on [^,]+, [^,]+, \d+ yards?, (?:enforced|accepted)"
_NFL_AUTO_FIRST_DOWN_FOUL = (
    r"(?i)penalty on [^,]+, (?:defensive pass interference|defensive holding|illegal contact|illegal use of hands"
    r"|roughing the (?:passer|kicker|snapper)|unnecessary roughness|face ?mask[^,]*|horse collar[^,]*"
    r"|lowering the head[^,]*|leaping|personal foul[^,]*|disqualification|low block|taunting|tripping"
    # Fox names the side after the foul ("Unnecessary Roughness / Defense, 15 yards, accepted")
    r"|unsportsmanlike conduct)(?: / defense)?, \d+ yards?, (?:enforced|accepted)"
)


def _nfl_penalty_first_down() -> pl.Expr:
    """True where an accepted foul by the defense gave the offense a first down (needs ``penalized_team``).

    ``penalized_team`` names the play's first foul. The foul that gives the first down may be a later one, so its
    side is read from its own clause: a clause naming the first foul's team shares its side, one naming the other team
    is on the other side ("PENALTY on SEA-..., Defensive Offside, declined. PENALTY on ARI-..., Unnecessary
    Roughness, 15 yards, accepted" is the offense's foul, no first down). A foul that a replay reversal wiped
    out gives none.
    """
    told = pl.col("text").fill_null("")
    text = _nfl_standing_text()
    first_on_defense = pl.col("penalized_team") == pl.col("def_pos_team")
    # the same read as penalized_team's (``_NFL_PENALTY_ON_RE``), so the two always name one clause
    first_team = told.str.extract(_NFL_PENALTY_ON_RE.pattern, 1)

    def by_defense(pattern: str) -> pl.Expr:
        # the clause's team in penalized_team's own read (2-3 letters, ``_NFL_PENALTY_ON_RE``)
        team = text.str.extract(pattern.replace("penalty on [^,]+,", "penalty on ([A-Z]{2,3})\\b[^,]*,", 1), 1)
        same_side = (team == first_team).fill_null(True)
        return (same_side == first_on_defense).fill_null(False)

    # ESPN's yards on a wiped-out play can be the kick's (4017729422789, a 5-yard foul on 4th and 14) or have the wrong
    # sign (4013263823688, -5 on a defensive offside), so the foul's own clause is read
    wiped = pl.col("penalty_no_play").fill_null(False)
    foul_yards = text.str.extract(_NFL_WALKED_OFF_RE.pattern, 1).cast(pl.Float64, strict=False)
    gain = pl.when(wiped).then(foul_yards).otherwise(pl.col("statYardage"))
    gains_line = (
        text.str.contains(_NFL_ACCEPTED_FOUL)
        & (gain >= pl.col("start.distance")).fill_null(False)
        & (wiped | (pl.col("type.text") == "Penalty").fill_null(False))
        & by_defense(_NFL_ACCEPTED_FOUL)
    )
    auto = text.str.contains(_NFL_AUTO_FIRST_DOWN_FOUL) & by_defense(_NFL_AUTO_FIRST_DOWN_FOUL)
    return (
        pl.col("penalized_team").is_not_null()
        & ~pl.col("penalty_offset").fill_null(False)
        & ~pl.col("kickoff_play").fill_null(False)
        & ~pl.col("touchdown").fill_null(False)
        & ~pl.col("change_of_pos_team").fill_null(False)
        # a try, or a dead-ball foul after a play that stood, has no line to gain
        & pl.col("start.down").is_between(1, 4).fill_null(False)
        & (wiped | ~text.str.contains(r"(?i)enforced between downs"))
        # on a punt only a foul on the kicker or snapper is the kicking team's first down
        & (~pl.col("punt").fill_null(False) | text.str.contains(r"(?i)roughing the (?:kicker|snapper)|running into"))
        & (auto | gains_line)
    )


# ESPN's 2002-2004 wording: "10 yard penalty on Miami.", no foul and no word of a first down
_NFL_OLD_PENALTY_RE = r"(?i)^\s*\d+ yard penalty on "


def _nfl_new_series(snap: pl.Expr) -> pl.Expr:
    """Whether a snap (a struct of ``down``, ``distance`` and ``y2e``) is 1st and 10 or 1st and goal."""
    distance = snap.struct.field("distance")
    return (snap.struct.field("down") == 1) & ((distance == 10) | (distance == snap.struct.field("y2e")))


def _nfl_first_down_from_next_snap() -> pl.Expr:
    """A 2002-2004 penalty first down, inferred from the next snap because the text doesn't say (one game's frame).

    A foul by the defense that moves the ball forward gave one when the same team's next snap starts a new series: 1st
    down with 10 to go or goal to go, and not 1st and 15 becoming 1st and 10. A row right after a kickoff has the foul on
    the kick or its return, which is no offensive first down. With it, 56-64% of team-games equal ESPN's total, 18-23%
    without. A foul on a punt or turnover return can still count here where ESPN doesn't count it. Other wordings are
    left alone, and so is ``penalty_1st_conv``, which the series, play types, drives and attribution read.
    """
    kind = pl.col("type.text").str.to_lowercase().fill_null("")
    snap = pl.col("pass").fill_null(False) | pl.col("rush").fill_null(False)
    snap = snap | kind.str.contains("penalty|punt|field goal")
    here = pl.struct(
        team="pos_team",
        down="start.down",
        distance="start.distance",
        y2e=pl.col("start.yardsToEndzone").cast(pl.Float64),
    )
    following = pl.when(snap).then(here).backward_fill().shift(-1)
    nxt = following.struct
    gain = pl.col("start.yardsToEndzone") - nxt.field("y2e")
    replayed = (pl.col("start.down").fill_null(0) <= 1) & (nxt.field("distance") == pl.col("start.distance") - gain)
    return (
        pl.col("text").str.contains(_NFL_OLD_PENALTY_RE)
        & kind.str.contains("penalty")
        & (pl.col("penalized_team") == pl.col("def_pos_team"))
        & (nxt.field("team") == pl.col("pos_team"))
        & (gain > 0)
        & _nfl_new_series(following)
        & ~replayed
        & ~kind.shift(1).fill_null("").str.contains("kickoff")
    ).fill_null(False)


def _nfl_first_down_taken_back() -> pl.Expr:
    """A foul by the offense took back the first down the play's own yards gained (one game's frame).

    Holding on a 12-yard run leaves 2nd and 3; a dead-ball foul after it leaves 1st and 10. The text doesn't say which,
    so the same team's next snap in the half does: it isn't 1st down, or the play started on 1st down and the next
    snap isn't 1st and 10 or 1st and goal, which is the same series again (4011280842578, 1st and 10 to 1st and 8).
    Timeouts and ends of quarters are no snaps. With no next snap yet (the half's last play, a live game's last row),
    or when the ball changed hands, the play keeps its own answer. A touchdown that counts is never taken back.
    """
    kind = pl.col("type.text").str.to_lowercase().fill_null("")
    snap = _first_down_flag("pass") | _first_down_flag("rush") | kind.str.contains("penalty|punt|field goal")
    snap &= pl.col("start.down").is_between(1, 4).fill_null(False)
    here = pl.struct(team="pos_team", down="start.down", distance="start.distance", y2e="start.yardsToEndzone")
    following = pl.when(snap).then(here).backward_fill().shift(-1).over("half")
    nxt = following.struct
    same_series = (pl.col("start.down") == 1) & ~_nfl_new_series(following)
    by_offense = _first_down_flag("penalty_flag") & (pl.col("penalized_team") == pl.col("pos_team"))
    for wiped in ("penalty_no_play", "penalty_declined", "penalty_offset"):
        by_offense &= ~_first_down_flag(wiped)
    scored = _first_down_flag("td_play") & _first_down_flag("offense_score_play")
    lost = (nxt.field("team") == pl.col("pos_team")) & ((nxt.field("down") != 1) | same_series)
    return (by_offense & ~scored & lost).fill_null(False)


def _nfl_first_down_created() -> pl.Expr:
    """``first_down_created``: the play gave its offense a first down, by yards or by penalty (one game's frame).

    It counts as ESPN's NFL box does (:func:`sportsdataverse.football.box._first_down_by_yards`). The two parts that need
    the next snap are only here: a first down a foul by the offense took back, and the 2002-2004 penalty ones.
    """
    kept = _first_down_by_yards(nfl=True) & ~_nfl_first_down_taken_back()
    return kept | _first_down_flag("penalty_1st_conv") | _nfl_first_down_from_next_snap()


def _end_of_game_row() -> pl.Expr:
    """ESPN's "End of the game." admin row by its text: the 2002-05 feeds ship it untyped (C-M2)."""
    return pl.col("text").str.contains(r"(?i)^\s*end of (the )?game").fill_null(False)


def _misfiled_q2_pair(plays: pl.DataFrame) -> pl.Expr:
    """Two consecutive Q3 labels inside a Q2 drive, confirmed by both neighbors and the clock.

    In 3,216 ESPN summaries from 2002 to 2013 this matched 11 pairs. All 22 joined to the same Q2
    clock in the Shield build. Keep the ordinary single-row rule independent of drive metadata.
    """
    if not {"drive.id", "drive.start.period.number", "drive.end.period.number"} <= set(plays.columns):
        return pl.lit(False)
    period, secs = pl.col("period.number"), pl.col("_secs")
    admin = pl.col("type.text").str.to_lowercase().str.starts_with("end ").fill_null(False)
    inside = (
        (period == 3)
        & (pl.col("season") < ESPN_PERIOD_REPAIR_BEFORE)
        & (pl.col("drive.start.period.number").cast(pl.Int32, strict=False) == 2)
        & (pl.col("drive.end.period.number").cast(pl.Int32, strict=False) == 2)
        & ~admin
    )
    first = (
        inside
        & inside.shift(-1)
        & (pl.col("drive.id") == pl.col("drive.id").shift(-1))
        & (period.shift(1) == 2)
        & (period.shift(-2) == 2)
        & (secs.shift(1) >= secs)
        & (secs >= secs.shift(-1))
        & (secs.shift(-1) >= secs.shift(-2))
        & (secs.shift(1) > secs.shift(-2))
        & ~admin.shift(-2)
    ).fill_null(False)
    return first | first.shift(1, fill_value=False)


def _repair_espn_period(plays: pl.DataFrame) -> pl.DataFrame:
    """Sort one game's ESPN plays by ``_order`` and undo ESPN's out-of-place ``period.number`` (R832-10).

    Before ``ESPN_PERIOD_REPAIR_BEFORE`` ESPN sometimes files a play under a later period than the
    plays on both sides of it while the clock keeps running down across all three (261022011's Q2
    kickoff at 0:08 as period 3, so the half "ended" three times). Such a row takes its neighbors'
    period. Only a later period is lowered, and never just before an "End ..." admin row: raising
    a period, or lowering one ahead of a late quarter-end row, is what an out-of-order play id looks
    like, and there ESPN's period is right (measured on nfl-raw against nflverse ``qtr``;
    see the constant). ``clock.minutes`` / ``clock.seconds`` are the split clock strings.
    """
    secs = pl.col("clock.minutes").cast(pl.Int32, strict=False) * 60 + pl.col("clock.seconds").cast(
        pl.Int32, strict=False
    )
    period = pl.col("period.number")
    admin = pl.col("type.text").str.to_lowercase().str.starts_with("end ").fill_null(False)
    out_of_place = (
        (pl.col("season") < ESPN_PERIOD_REPAIR_BEFORE)
        & (period.shift(1) == period.shift(-1))
        & (period > period.shift(1))
        & (pl.col("_secs").shift(1) >= pl.col("_secs"))
        & (pl.col("_secs") >= pl.col("_secs").shift(-1))
        & ~admin.shift(-1)
    ).fill_null(False)
    return (
        plays.sort("_order", maintain_order=True)
        .with_columns(_secs=secs)
        .with_columns(
            pl.when(out_of_place)
            .then(period.shift(1))
            .when(_misfiled_q2_pair(plays))
            .then(2)
            .otherwise(period)
            .alias("period.number")
        )
        .drop("_secs")
    )


def _ends_a_half(half_play: pl.Expr) -> pl.Expr:
    """The play that ends a half, among the rows ``half_play`` marks as plays.

    The first half's last play, regulation's last play when the game goes to overtime, and a
    finished game's last play (nflfastR helper_add_ep_wp.R:710-724: its EPA is -EP_start unless it
    scored). It reads the next play, so a half that ends on a timeout ends on the play before it
    (C-NF-12); compared with lead_half in that column's own fill, it read the unfilled null on the
    game's last row (C-H2). Port of cfb_pbp.py __add_downs_data.
    """
    next_half = pl.when(half_play).then(pl.col("half")).shift(-1).backward_fill()
    next_period = pl.when(half_play).then(pl.col("period")).shift(-1).backward_fill()
    return half_play & (
        ((next_half != pl.col("half")) | ((pl.col("period") == 4) & (next_period >= 5))).fill_null(False)
        | (next_half.is_null() & (pl.col("status_type_completed") == True)).fill_null(False)
    )


def _snap_rank(stop: pl.Expr) -> pl.Expr:
    """Each snap's rank by ``sequenceNumber`` within its game and half; clock stoppages get none."""
    return pl.when(~stop).then(pl.col("sequenceNumber")).rank("ordinal").over("game_id", "half")


def _kickoff_next_snap(stop: pl.Expr) -> tuple[pl.Expr, pl.Expr, pl.Expr, pl.Expr, pl.Expr]:
    """The kick net-spot read for ``__add_downs_data``: ``(kickoff, punt, nxt, next_snap, kicker_recovers)``.

    Kickoff EPA (the owner's model) is EP(1st & 10 at the net spot, for the team with the ball
    after the kick) - EP(1st & 10 at the touchback spot), so every unscored kickoff (returned,
    out of bounds, penalty spot, onside recovered by either side) ends at a first down whatever
    down / distance ESPN ships; a touchback with no next snap to read is re-spotted later at the
    season's touchback spot (kickoff_tb & ~_kick_spot, EX-2.3-a). The net spot is
    where that team's next snap starts (ESPN's end yard line is flipped on some returns, R810-5).
    Pre-2014 play ids are not always in game order (R785-4), so the next snap by id must also be
    the next snap by sequenceNumber in the same game and half, and not another kickoff; otherwise ESPN's
    end yard line stands. It must also be the snap of the team with the ball after the kick: a
    kickoff row's start.pos_team.id is the receiving team in every era (ESPN's start.team is the
    kicker), unless the kicking team recovers (an onside kick, a muff, "Kickoff Team Fumble
    Recovery"; R810-3): the play type says so, or the text's last "RECOVERED by XXX" names the
    team of its own "kicks ... from XXX"; only the text after a REVERSED ruling counts (a reversed
    recovery, 301114003/3734, is the receiver's ball). ESPN files some kickoffs inside the kicking
    team's drive (401326517/1442), whose next snap is then not the receiver's.

    A punt ends the same way, at the receiver's next snap, in every era: ESPN's end yard line is often
    not the receiver's spot, in the bare pre-2009 "Punt" feed (280921001/594 ends 1 yard from the
    receiver's goal, his next snap is at his own 8; EX-2.19-a) and after it (400554340/1481, a fair
    catch at the MIN 16 and a holding foul on MIN, ends with MIN 8 yards from scoring, the MIN 8
    counted from the wrong goal; MIN's next snap is at its own 8, 92 to go; task 2.25). A punt
    whose next snap is the punting team's (a muff it recovered, a re-kick after a penalty) keeps
    ESPN's, and so does one whose next snap by id starts earlier in the half than the punt: ESPN
    filed a play out of order there (261113029/386 at 7:26 is followed by 416 at 11:45). As
    nflfastR's EPA reads the next play's whole start state, the punt takes that snap's clock as well
    (R963-3: 270930001/1000, at 14:37 of Q2, ended at a clock of 0, so the EP block's half-end clamp
    put it at the 99 instead of the receiver's 90); its down and distance already are the snap's.
    """
    kickoff = pl.col("type.text").is_in(kickoff_vec).fill_null(False)
    punt = pl.col("type.text").is_in(punt_vec).fill_null(False)
    receiver = pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
    receiver = receiver.then(pl.col("awayTeamId")).otherwise(pl.col("homeTeamId"))
    kick_abbr = pl.col("text").str.extract(r"(?i)\bkicks\b.*?\bfrom\s+([A-Z]{2,3})\s+\d", 1)
    ruled = pl.col("text").str.split("REVERSED").list.last()  # the play as it stands
    recovered_by = ruled.str.extract_all(r"RECOVERED by [A-Z]{2,3}\b").list.last().str.slice(13)
    kicker_recovers = (
        kickoff & (pl.col("type.text").is_in(kickoff_turnovers) | (recovered_by == kick_abbr))  # R810-3
    ).fill_null(False)
    after_kick = (
        pl.when(kicker_recovers)
        .then(pl.col("start.team.id"))
        .when(punt)
        .then(receiver)
        .otherwise(pl.col("start.pos_team.id"))
    )
    seq_rank = _snap_rank(stop)
    snap = pl.struct(
        y2e=pl.col("start.yardsToEndzone"),
        kick=kickoff,
        r=seq_rank,
        team=pl.col("start.pos_team.id"),
        clock=pl.col("start.TimeSecsRem"),
        adj=pl.col("start.adj_TimeSecsRem"),
    )
    # the next real play of the same game and half, written to ``_nxt`` (R963-4: a frame of several games)
    nxt = pl.when(~stop).then(snap).backward_fill().shift(-1).over("game_id", "half")
    next_snap = (
        (pl.col("_nxt").struct.field("kick") == False)
        & (pl.col("_nxt").struct.field("r") == seq_rank + 1)
        & (pl.col("_nxt").struct.field("team") == after_kick)  # the snap of the team with the ball
        & (~punt | (pl.col("_nxt").struct.field("clock") <= pl.col("start.TimeSecsRem")))  # not filed early
    ).fill_null(False)
    return kickoff, punt, nxt, next_snap, kicker_recovers


def _missed_fg_unblocked() -> pl.Expr:
    """An unscored missed field goal; a blocked kick is a live ball, so text saying blocked is not one."""
    return (
        (pl.col("type.text") == "Field Goal Missed")
        & ~pl.col("text").str.contains("(?i)block").fill_null(False)
        & ~(pl.col("scoringPlay") == True).fill_null(False)
    )


def _end_state_from_next_play(plays: pl.DataFrame) -> pl.DataFrame:
    """A play ends where the next play of its game and half starts (EX-1.5-d).

    ESPN's 2014-2021 feed states a growing share of play ``end`` objects with the defense's team
    id and a down/distance that does not follow from the play (2021: 30% of plain scrimmage
    plays), while the yard line stays right. nflfastR reads possession change and the next state
    off the next play; so does this, for ``end.team.id`` and ``end.down`` / ``end.distance``. No next
    play speaks for a score (its end is stated for the scorer and the try follows), the half's last
    play, or a play followed by a kickoff. A score keeps ESPN's ``end``. On the other two a plain
    snap (``normalplay`` or a penalty with no interception or lost fumble in its text, on downs 1-3 or a
    4th down that gains the line) keeps the ball, as nflfastR's possession does when a half ends
    (``helper_add_ep_wp.R:710-728`` scores it ``0 - ep``; drives and series are grouped by
    ``game_half``, ``helper_add_fixed_drives.R:29``), and a ``normalplay`` snap's down and distance
    follow from its own gain (a penalty keeps ESPN's). Anything else keeps ESPN's ``end``. A down
    is only replaced where ESPN states one (1-4): its ``-1`` on returned kickoffs and pre-2014
    missed field goals is C-H5 / EX-1.1-c (task 2.3).
    """
    stop = pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False)
    # the next real play of the same game and half (clock stoppages in between skipped)
    nxt = pl.struct(
        team=pl.col("start.pos_team.id"),
        down=pl.col("start.down"),
        dist=pl.col("start.distance"),
        kick=pl.col("type.text").is_in(kickoff_vec).fill_null(False),
    )
    plays = plays.with_columns(_nxt=pl.when(~stop).then(nxt).backward_fill().shift(-1).over("game_id", "half"))
    # ponytail: a Python pass over the rows (one game, ~180), so the parser runs where coverage traces it
    offense_home = (pl.col("start.pos_team.id") == pl.col("homeTeamId")).alias("_offense_home")
    rows = plays.select("text", "homeTeamAbbrev", "awayTeamAbbrev", offense_home).iter_rows(named=True)
    plays = plays.with_columns(_turnover=pl.Series([_nfl_turnover_in_text(r) for r in rows], dtype=pl.Boolean))
    n = pl.col("_nxt").struct
    # the snap's own gain, from ESPN's yard lines (right where its end team and down are not, and
    # unlike statYardage it counts a lateral's whole gain); an incompletion gains nothing
    home = pl.col("start.pos_team.id") == pl.col("homeTeamId")

    def _to_go(side: str) -> pl.Expr:
        line = pl.col(f"{side}.yardLine").cast(pl.Int64, strict=False)
        return pl.when(home).then(100 - line).otherwise(line)

    gain = pl.when(pl.col("type.text") == "Pass Incompletion").then(0).otherwise(_to_go("start") - _to_go("end"))
    gained = gain >= pl.col("start.distance")
    score = pl.col("scoringPlay").fill_null(False) | pl.col("type.text").is_in(scores_vec).fill_null(False)
    score &= ~pl.col("penalty_no_play")  # a good kick a penalty wiped out scored nothing (4010309311632)
    use = ~stop & ~score & pl.col("_nxt").is_not_null() & (n.field("kick") == False)
    held = (
        ~stop
        & ~score
        & ~use
        & pl.col("type.text").is_in([*normalplay, "Penalty"]).fill_null(False)
        # ESPN types a lateral fumbled away at the gun "Pass Reception": a turnover in the text keeps ESPN's end
        & ~pl.col("_turnover")
        & (pl.col("start.down").is_between(1, 3) | ((pl.col("start.down") == 4) & gained)).fill_null(False)
    )
    held_snap = held & pl.col("type.text").is_in(normalplay).fill_null(False) & gain.is_not_null()
    real_down = use & pl.col("end.down").is_between(1, 4) & n.field("down").is_between(1, 4) & (n.field("dist") > 0)
    return plays.with_columns(
        pl.when(use)
        .then(n.field("team"))
        .when(held)
        .then(pl.col("start.pos_team.id"))
        .otherwise(pl.col("end.team.id"))
        .alias("end.team.id"),
        pl.when(real_down)
        .then(n.field("down"))
        .when(held_snap)
        .then(pl.when(gained).then(1).otherwise(pl.col("start.down") + 1))
        .otherwise(pl.col("end.down"))
        .alias("end.down"),
        pl.when(real_down)
        .then(n.field("dist"))
        .when(held_snap)
        .then(pl.when(gained).then(10).otherwise(pl.col("start.distance") - gain))
        .otherwise(pl.col("end.distance"))
        .alias("end.distance"),
    ).drop("_nxt", "_turnover")


#: A kick a play's text tells, good or not.
_NFL_TOLD_KICK = r"(?i)\d+ yard field goal is|\bpunts -?\d+ yards?"


def _end_spot_from_next_snap(plays: pl.DataFrame) -> pl.DataFrame:
    """A play ends where the next snap of its game and half starts, when the evidence says ESPN's end is wrong.

    ``_end_state_from_next_play`` takes the end team, down and distance from the next snap but keeps
    ESPN's end yard line, which is often wrong: an interception touchback ends at the 99 where the next
    snap is at the 20, a return is counted from the other goal, and a catch that drew a flag ends at the
    99 or mirrored (401128098/1852, "to GB 3 for 61 yards", ended 97 from the goal). nflfastR reads the
    next play's state. A fumble or interception takes the next snap's spot outright (of 71 turnover plays
    more than 0.5 EPA from nflfastR on 154 games, 45 had the right end team and a yard line the next snap
    contradicts). Any other play takes it only when it is nearer the spot the play's own yardage implies
    (start minus ``statYardage``) than ESPN's end is: the next snap's start is itself mirrored on some rows
    (401772890/2481, a sack at the DAL 7 whose next snap reads 7 from the wrong goal), and there ESPN's end
    stands. The implied spot is read in the end team's frame, so a turnover on downs compares like with like
    (400951762/791). A punt, kickoff or field goal never takes it that way: its yardage is the kick's, and the
    receiver's next snap may be filed out of order (261113029/126); a punt a flag retyped "Penalty" takes the
    receiver's next snap and clocks, as the punt branch does (400951721/3623). An incompletion keeps the end
    ``_nfl_incompletion_end_y2e`` corrected: its 0 yards is no evidence against it (400791493/4472). On 154 games
    the summed play-level gap to nflfastR's EPA fell from 3,296 to 2,881 (r 0.964 to 0.978).
    Both read the next snap on the same terms: no score, no kick next (except after a kick a penalty wiped out, which is
    often kicked again), and the clock stoppages in between skipped. ``start.yardsToEndzone`` is final here, so it is the spot read,
    except before a field goal, which ESPN starts at the kick spot, not the line of scrimmage (331124022/1541:
    a sack fumble the offense keeps at the IND 30, then a field goal "starting" at the 38). The next play by id
    must also be the next by sequenceNumber and not start later on the clock, the guards of
    ``_kickoff_next_snap``: pre-2014 ids are not always in game order (281123030/4024, an interception at 2:09
    whose next play by id is the passer's own at 2:37), and that play's spot is not where this one ended.
    """
    stop = pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False)
    wiped = pl.col("penalty_no_play")
    score = (pl.col("scoringPlay").fill_null(False) | pl.col("type.text").is_in(scores_vec).fill_null(False)) & ~wiped
    kick = pl.col("type.text").is_in(kickoff_vec) | pl.col("type.text").str.contains(r"(?i)field goal")
    seq_rank = _snap_rank(stop)
    field_goal = (
        pl.col("type.text").str.contains("(?i)field goal")
        | (wiped & pl.col("text").str.contains(r"(?i)\d+ yard field goal is"))
    ).fill_null(False)
    nxt = pl.struct(
        y2e=pl.when(field_goal & (pl.col("start.yard") > 0))
        .then(pl.col("start.yard"))
        .otherwise(pl.col("start.yardsToEndzone")),
        kick=kick.fill_null(False),
        field_goal=field_goal,
        r=seq_rank,
        clock=pl.col("start.TimeSecsRem"),
        adj=pl.col("start.adj_TimeSecsRem"),
    )
    turnover = pl.col("text").str.contains(r"(?i)fumble|intercept|muff").fill_null(False)
    plays = plays.with_columns(_nxt=pl.when(~stop).then(nxt).backward_fill().shift(-1).over("game_id", "half"))
    n = pl.col("_nxt").struct
    in_order = (n.field("r") == seq_rank + 1) & (n.field("clock") <= pl.col("start.TimeSecsRem"))
    # the spot the play's own yardage implies; the next snap wins only if it is strictly nearer than ESPN's end
    implied = pl.col("start.yardsToEndzone") - pl.col("statYardage").cast(pl.Float64, strict=False)
    # in the end team's frame: a turnover on downs ends 100 - implied from the new offense's goal (2017_17_CLE_PIT 791)
    flipped = pl.col("end.pos_team.id") != pl.col("start.pos_team.id")
    implied = pl.when(flipped).then(100 - implied).otherwise(implied)
    nearer = (n.field("y2e") - implied).abs() < (pl.col("end.yardsToEndzone") - implied).abs()
    # a kick's yardage is the kick's, not the receiver's spot, and _kickoff_next_snap / the punt branch own those ends.
    # A flag can retype a punt "Penalty" (2017_08_ATL_NYJ 3623, "punts 51 yards ... TOUCHDOWN NULLIFIED", ESPN's end in
    # the punter's frame): like the punt branch, the receiver's next snap ends it
    flagged_punt = ~pl.col("type.text").is_in(punt_vec) & pl.col("text").str.contains(r"(?i)\bpunts -?\d+ yards?")
    own_kick = (kick | pl.col("type.text").is_in(punt_vec) | flagged_punt).fill_null(False)
    told_kick = own_kick | pl.col("text").str.contains(_NFL_TOLD_KICK).fill_null(False)  # most are typed "Penalty"
    # an incompletion's end is already corrected (_nfl_incompletion_end_y2e moves it by an enforced penalty), and its
    # statYardage is the pass's 0, so the yardage is no evidence against that end
    incompletion = (pl.col("type.text") == "Pass Incompletion").fill_null(False)
    ready = ~stop & ~score & n.field("y2e").is_between(1, 99) & in_order
    guards = ready & (n.field("kick") == False)  # noqa: E712
    takes_punt_snap = ((flagged_punt & flipped).fill_null(False) & guards).fill_null(False)
    # a kick a penalty wiped out ends where the same offense snaps next; ESPN's end is the kick's (400951576716)
    wiped_kick = wiped & told_kick & ~flipped.fill_null(True) & (guards | (ready & n.field("field_goal")))
    use = wiped_kick | ((turnover | takes_punt_snap | (nearer.fill_null(False) & ~own_kick & ~incompletion)) & guards)
    return plays.with_columns(
        pl.when(use.fill_null(False))
        .then(n.field("y2e"))
        .otherwise(pl.col("end.yardsToEndzone"))
        .alias("end.yardsToEndzone"),
        # the punt branch carries the snap's clocks too (R963-3); a retyped punt never reaches it
        *(
            pl.when(takes_punt_snap).then(n.field(f)).otherwise(pl.col(c)).alias(c)
            for f, c in (("clock", "end.TimeSecsRem"), ("adj", "end.adj_TimeSecsRem"))
        ),
        # read by calculate_epa (an end team taken from an out-of-order play is no evidence), dropped after it
        _next_in_order=in_order.fill_null(False),
    ).drop("_nxt")


# "td" : float(p[0]),
# "opp_td" : float(p[1]),
# "fg" : float(p[2]),
# "opp_fg" : float(p[3]),
# "safety" : float(p[4]),
# "opp_safety" : float(p[5]),
# "no_score" : float(p[6])
qbr_model_file = _nfl_resource_filename("sportsdataverse", "nfl/models/qbr_model.ubj")
qbr_model = Booster({"nthread": _xgb_threads()})
qbr_model.load_model(qbr_model_file)
# ep_model and wp_model are loaded lazily via _ep_wp_load_model() (lru_cache)
# so that import succeeds even when .ubj files are absent.

logger = logging.getLogger("sdv.nfl_pbp")
logger.addHandler(logging.NullHandler())


def _standing_ruling(text: pl.Expr) -> pl.Expr:
    """The play text of the ruling that stands: after "... and the play was REVERSED." the text restates the play.

    2008-12 also have "Play Challenged by Replay Assistant and REVERSED."

    A fumble the replay took away (2025-26: 14 of 100 fumble texts) is no fumble: ESPN types the play by the final
    ruling ("Pass Incompletion"), lists no fumbler, and nflverse has neither the fumble nor the fumbler.
    """
    return text.fill_null("").str.replace(r"(?s)^.*\b(?:was|and) REVERSED\b\.?", "")


def _names_forcer(text: pl.Expr) -> pl.Expr:
    """The text says who forced a fumble: "FUMBLES (T.Watt)" or "forced by Champ Bailey"."""
    return text.str.contains("(?i)forced by") | (
        text.str.replace_all(_NFL_UNFORCED_FUMBLE_RE, "").str.contains(r"FUMBLES \([A-Z]")
    )


def _add_forced_fumbles(play_df: pl.DataFrame) -> pl.DataFrame:
    """Flag the fumbles somebody forced, and count the defense's as ``havoc``.

    The text or, on a scoring summary ("Budda Baker 36 Yd Fumble Return"), ESPN's player list names him; that list is
    joined late, so this runs again after it. One the replay took away, or on a play a penalty wiped out, isn't counted.
    One forced off a returner, by a kick's coverage or after an interception, is no havoc.
    """
    text = pl.col("text").fill_null("")
    # a name from the text is no proof here: it can come from before the reversal
    listed = pl.col("fumble_forced_player_name").is_not_null() & ~_names_forcer(text)
    return play_df.with_columns(
        forced_fumble=(_names_forcer(_standing_ruling(text)) | listed)
        & pl.col("fumble_vec").fill_null(False)
        & ~pl.col("penalty_no_play").fill_null(False)
    ).with_columns(
        havoc=pl.col("havoc")
        | (
            pl.col("forced_fumble")
            & (pl.col("forced_fumble_team") == pl.col("def_pos_team")).fill_null(False)
            & ~pl.col("kickoff_play").fill_null(False)
        )
    )


def _play_text(text: pl.Expr) -> pl.Expr:
    """The words that say what the play was and gained: the ruling that stands, or all of them where it is not restated.

    ESPN cuts some long texts off ("... and the play was REVERSED. L.Bl", "... REVERSED. (Shotgun)"), so a restatement
    counts only when it tells a play and ends as a sentence does. A pass's result is told before either ("pass
    incomplete d", 3210280064601; "for 6 yards (C.Culliver). Pass 6, YAC 0", 3211250183275).
    """
    ruling = _standing_ruling(text).str.strip_chars()
    told = r"(?i)\bfor (?:no gain|-?\d+ y)|incomplete|intercepted|fumbles|sacked|spiked|punts|kicks|field goal|no play"
    whole = ruling.str.contains(told) & ruling.str.contains(r"[.)]$")
    threw = ruling.str.contains(r"\bpass (?:incomplete\b|.* to .*\bfor (?:no gain|-?\d+ yards?)\b)")
    # ESPN's 256-character cutoff can fall just after the receiver went out of bounds,
    # before the yards (3309150344034). The initial incomplete ruling no longer stands.
    caught = ruling.str.contains(_NFL_CATCH_AT_SIDELINE_RE)
    return pl.when(whole | threw | caught).then(ruling).otherwise(text.fill_null(""))


def _from_the_throw(text: pl.Expr) -> pl.Expr:
    """*text* without a fumble the passer had before he threw; an overturned fumble told before the throw is not one."""
    return (
        pl.when(text.str.contains("REVERSED"))
        .then(text)
        .otherwise(text.str.replace(_NFL_FUMBLE_BEFORE_PASS_RE, "pass "))
    )


def _muffed_punt() -> pl.Expr:
    """A punt its returner muffs ("29-B.Codrington MUFFS catch"): nflverse's fumble, the muffer its fumbled_1.

    Read from the text, not the ``punt`` flag: ESPN types a muff the kicking team recovers by the recovery.
    """
    return _standing_ruling(pl.col("text")).str.contains(r"\bpunts\b.*\bMUFFS\b")


def _pre_fumble_carrier() -> pl.Expr:
    """The ball carrier the standing ruling's text names before ``FUMBLES``: the passer sacked, the receiver or runner.

    ESPN types a fumble return touchdown or a fumble on a penalized play by the result, so the play flags miss its
    carrier. Only the ruling that stands counts (:func:`_standing_ruling`).
    """
    ruling = _standing_ruling(pl.col("text"))
    pre = ruling.str.split("FUMBLES").list.first()
    return pl.when(ruling.str.contains("FUMBLES", literal=True)).then(
        pl.coalesce(
            pre.str.extract(r"(" + _NFL_NAME + r") sacked\b", 1),
            pre.str.extract(r"\bpass\b[^.]*? to (" + _NFL_NAME + r")", 1),
            pre.str.extract(r"(" + _NFL_NAME + r") " + _NFL_RUSH_DIRECTION, 1),
        )
    )


def _legacy_rush_name() -> pl.Expr:
    """Seed the carrier from older free-form ESPN descriptions before parsing NFL names."""
    return (
        pl.when(pl.col("rush") == True)
        .then(
            pl.col("text")
            .str.extract(
                r"(?i)(.{0,25} )run |(?i)(.{0,25} )\d{0,2} Yd Run|(?i)(.{0,25} )rush |(?i)(.{0,25} )rushed ",
            )
            .str.replace(r"(?i) run |(?i) \d+ Yd Run|(?i) rush ", "")
            .str.replace(r" \((.+)\)", ""),
        )
        .otherwise(None)
    )


def _nfl_rush_name() -> pl.Expr:
    """Prefer NFL player tokens over the legacy match until aborted snaps are resolved."""
    return (
        pl.when(pl.col("rush") == True)
        .then(
            pl.coalesce(
                pl.col("text").str.extract(_NFL_RUSHER_RE, 1),
                _abbreviated_name(_NFL_LEGACY_RUSHER_RE),
                _abbreviated_name(_NFL_LEGACY_RUSHER_RE2),
                _abbreviated_name(_NFL_TAGGED_RUSHER_RE),
                _abbreviated_name(_NFL_LONG_NAME_RUSHER_RE),
                pl.col("rush_player"),
            ),
        )
        .otherwise(pl.col("rush_player"))
    )


def _aborted_snap_carrier() -> pl.Expr:
    """The rusher: on an aborted-snap run the fumbler, even when a teammate then ran with the ball.

    nflfastR's rusher on 98 of 110 2009 aborted-snap runs, and on 85 of the 86 a teammate finished. A
    nameless snap ("(Punt formation) FUMBLES (Aborted)") leaves the formation in ``fumble_player``,
    so the fumbler is used only when it reads as a player's name. When the center is charged ("J.Fields Aborted.
    J.Myers FUMBLES") the carry is Fields's.
    """
    return (
        pl.when((pl.col("rush") == True) & pl.col("text").str.contains(_NFL_CENTER_FUMBLE_RE))
        .then(pl.col("text").str.extract(_NFL_CENTER_FUMBLE_RE, 1))
        .when(
            (pl.col("rush") == True)  # noqa: E712
            & pl.col("text").str.contains(r"FUMBLES \(Aborted\)")
            & pl.col("fumble_player").str.strip_chars().str.contains("^" + _NFL_NAME)
        )
        .then(pl.col("fumble_player"))
        .otherwise(pl.col("rush_player"))
    )


#: ESPN ``type.text`` -> nflverse ``play_type_nfl`` (ESPN carries no NFL play type). Fit 2026-11-24 as the
#: majority nflverse value per ESPN type over the joined plays of the even seasons 2006-2024 (types seen on
#: fewer than 5 plays dropped). The full rule (``_espn_play_type_nfl``) agrees with nflverse on 98.5-99.5%
#: of every odd season 2007-2025, out of sample (mean 99.31%). Before 2006 the ESPN play id does not embed the
#: GSIS play_id, so those seasons cannot be checked. Reproducible from the public releases: join
#: sportsdataverse-data ``espn_nfl_pbp`` to nflverse-data ``play_by_play`` on (``nflverse_game_id``, the ESPN
#: ``id`` minus its game-id prefix). A type not listed is ``UNSPECIFIED``, nflverse's own catch-all.
ESPN_PLAY_TYPE_NFL: dict[str, str] = {
    "Blocked Field Goal": "FIELD_GOAL",
    "Blocked Field Goal Touchdown": "FIELD_GOAL",
    "Blocked PAT": "XP_KICK",
    "Blocked Punt": "PUNT",
    "Blocked Punt Touchdown": "PUNT",
    "Defensive 2pt Conversion": "PAT2",
    "Extra Point Good": "XP_KICK",
    "Extra Point Missed": "XP_KICK",
    "Field Goal Good": "FIELD_GOAL",
    "Field Goal Missed": "FIELD_GOAL",
    "Interception Return": "INTERCEPTION",
    "Interception Return Touchdown": "INTERCEPTION",
    "Kickoff": "KICK_OFF",
    "Kickoff Return (Offense)": "KICK_OFF",
    "Kickoff Return Touchdown": "KICK_OFF",
    "Kickoff Team Fumble Recovery": "KICK_OFF",
    "Missed Field Goal Return": "FIELD_GOAL",
    "Muffed Punt Recovery (Opponent)": "PUNT",
    "Pass": "PASS",
    "Pass Completion": "PASS",
    "Pass Incompletion": "PASS",
    "Pass Reception": "PASS",
    "Passing Touchdown": "PASS",
    "Penalty": "PENALTY",
    "Punt": "PUNT",
    "Punt (Safety)": "PUNT",
    "Punt Return Touchdown": "PUNT",
    "Punt Team Fumble Recovery": "PUNT",
    "Rush": "RUSH",
    "Rushing Touchdown": "RUSH",
    "Sack": "SACK",
    "Timeout": "TIMEOUT",
    "Two Point Pass": "PAT2",
    "Two Point Rush": "PAT2",
    # not in the fit: labels this processor itself gives a standalone two-point try
    # (``__add_new_play_types``); none in 2002-2026 published data, but the code path exists
    "Two-Point Conversion Good": "PAT2",
    "Two-Point Conversion Missed": "PAT2",
}
#: ESPN types whose nflverse label depends on what happened on the play: read from the pass/rush flags.
_ESPN_FLAG_RESOLVED_TYPES = (
    "Fumble",
    "Fumble Recovery (Own)",
    "Fumble Recovery (Own) Touchdown",
    "Fumble Recovery (Opponent)",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
    "Safety",
    "Unknown",
)


def _espn_play_type_nfl() -> pl.Expr:
    """nflverse ``play_type_nfl`` from ESPN ``type.text`` and the processor's play flags.

    A penalty no-play is ``PENALTY`` and a sack ``SACK`` whatever ESPN typed them; a fumble / safety
    type takes ``PASS`` / ``RUSH`` from the flags; every other play uses :data:`ESPN_PLAY_TYPE_NFL`.
    """
    t = pl.col("type.text")
    flagged = t.is_in(list(_ESPN_FLAG_RESOLVED_TYPES))
    return (
        pl.when(pl.col("penalty_no_play") == True)  # noqa: E712
        .then(pl.lit("PENALTY"))
        .when(pl.col("sack") == True)  # noqa: E712
        .then(pl.lit("SACK"))
        .when(flagged & (pl.col("pass") == True))  # noqa: E712
        .then(pl.lit("PASS"))
        .when(flagged & (pl.col("rush") == True))  # noqa: E712
        .then(pl.lit("RUSH"))
        .otherwise(t.replace_strict(ESPN_PLAY_TYPE_NFL, default="UNSPECIFIED", return_dtype=pl.Utf8))
        .cast(pl.Utf8)
    )


#: Last season under a relocated franchise's old abbreviation, which nflverse's ``game_id`` keeps.
_NFLVERSE_GAME_ID_RELOCATIONS = {"LA": (2015, "STL"), "LAC": (2016, "SD"), "LV": (2019, "OAK")}


def _espn_nflverse_game_id() -> pl.Expr:
    """nflverse ``game_id`` (``YYYY_WW_AWAY_HOME``) from the ESPN header columns of a processor frame.

    ESPN numbers postseason weeks 1-5 with the Pro Bowl as week 4; nflverse continues the regular season's
    count (17 weeks through 2020, 18 from 2021), so the Super Bowl of 2024 is week 22. Abbreviations are
    nflverse's for the season (``WSH`` -> ``WAS``, ``LAR`` -> ``LA``, the Rams ``STL`` through 2015). A preseason
    game gets the Shield builder's ``PRE<week>`` token; a game between non-NFL sides (the Pro Bowl), or one whose ESPN
    header has no week, is null.
    Matches the schedule's id on every game of 2007, 2014, 2019 and 2024.
    """
    from sportsdataverse.nfl.datasets import team_abbr_mapping_norelocate

    season, week, st = (pl.col(c).cast(pl.Int64) for c in ("season", "week", "seasonType"))
    weeks = pl.when(season >= FIRST_18_WEEK_SEASON).then(18).otherwise(17)
    wk = (
        pl.when(st == 2)
        .then(week.cast(pl.Utf8).str.zfill(2))
        .when(st == 3)
        .then((weeks + week - (week >= 5).cast(pl.Int64)).cast(pl.Utf8).str.zfill(2))
        .when(st == 1)
        .then(pl.format("PRE{}", week))
    )
    clubs = set(team_abbr_mapping_norelocate.values()) - {"AFC", "NFC", "NFL"}

    def abbr(c: str) -> pl.Expr:
        a = pl.col(c).replace_strict(team_abbr_mapping_norelocate, default=None, return_dtype=pl.Utf8)
        for new, (last, old) in _NFLVERSE_GAME_ID_RELOCATIONS.items():
            a = pl.when((a == new) & (season <= last)).then(pl.lit(old)).otherwise(a)
        return pl.when(a.is_in(clubs)).then(a)

    return pl.format("{}_{}_{}_{}", season, wk, abbr("awayTeamAbbrev"), abbr("homeTeamAbbrev"))


#: ESPN types that already ARE the try's own row (the pre-2014 feed, and its rare later strays): never split
#: again. Taken from :data:`ESPN_PLAY_TYPE_NFL`, so a new PAT type learned there is covered here too.
_ESPN_SEPARATE_PAT_TYPES = tuple(t for t, v in ESPN_PLAY_TYPE_NFL.items() if v in ("XP_KICK", "PAT2"))
#: Touchdown-row columns a split PAT row copies (game, clock, possession and drive context).
_PAT_CONTEXT_COLUMNS = (
    "game_id",
    "nflverse_game_id",
    "season",
    "seasonType",
    "season_type",
    "week",
    "homeTeamId",
    "awayTeamId",
    "homeTeamAbbrev",
    "awayTeamAbbrev",
    "homeTeamName",
    "awayTeamName",
    "period.number",
    "period",
    "clock.displayValue",
    "clock.minutes",
    "clock.seconds",
    "half",
    "pos_team",
    "pos_team_id",
    "def_pos_team",
    "def_pos_team_id",
    "drive.id",
    "homeScore",
    "awayScore",
    "game_play_number",
    "sequenceNumber",
)


def _espn_pat_try_columns(pat_text: pl.Expr, paa: pl.Expr, schema: pl.Schema) -> list[pl.Expr]:
    """A split PAT row's derived columns: ``type.text``, the two results, ``play_type_nfl``, ``aborted_play``, and
    the holder / long snapper its text names ("Center-X, Holder-Y").

    Results come from ESPN's own columns where the feed has them, else from the try's text; a blocked PAT
    is ``blocked`` (ESPN leaves it null). Used by :func:`split_pat_rows` on its touchdown rows.
    """
    xp = pl.col("xp_attempt") == True  # noqa: E712
    blocked = (paa == "Blocked PAT").fill_null(False) | pat_text.str.contains(r"(?i)\bblocked\b").fill_null(False)
    xp_from_text = (
        pl.when(pat_text.str.contains(r"(?i)\bno good\b|\bfailed\b|\bmissed\b"))
        .then(pl.lit("failed"))
        # "is GOOD", or the summary form naming the kicker alone ("(Joey Slye Kick)"): a made kick
        .when(pat_text.is_not_null())
        .then(pl.lit("good"))
    )
    xp_col = pl.col("extra_point_result") if "extra_point_result" in schema else pl.lit(None, dtype=pl.Utf8)
    xp_result = pl.when(xp).then(pl.when(blocked).then(pl.lit("blocked")).otherwise(pl.coalesce(xp_col, xp_from_text)))
    tp_from_text = (
        pl.when(pat_text.str.contains(r"(?i)attempt succeeds|\bsucceed"))
        .then(pl.lit("success"))
        .when(pat_text.str.contains(r"(?i)attempt fails|\bfail"))
        .then(pl.lit("failure"))
    )
    tp_col = pl.col("two_point_conv_result") if "two_point_conv_result" in schema else pl.lit(None, dtype=pl.Utf8)
    two_pass = pl.coalesce(
        pl.when(paa.is_in(["Two Point Pass", "Two Point Rush"])).then(paa == "Two Point Pass"),
        pat_text.str.contains(r"(?i)\bpass").fill_null(False),
    )
    type_text = (
        pl.when(xp & (xp_result == "blocked"))
        .then(pl.lit("Blocked PAT"))
        .when(xp & (xp_result == "failed"))
        .then(pl.lit("Extra Point Missed"))
        .when(xp & (xp_result == "good"))
        .then(pl.lit("Extra Point Good"))
        .when(xp)
        .then(pl.lit("Extra Point"))
        .when(two_pass)
        .then(pl.lit("Two Point Pass"))
        .otherwise(pl.lit("Two Point Rush"))
    )
    cols = [
        type_text.cast(schema["type.text"]).alias("type.text"),
        xp_result.cast(pl.Utf8).alias("extra_point_result"),
        pl.when(~xp).then(pl.coalesce(tp_col, tp_from_text)).cast(pl.Utf8).alias("two_point_conv_result"),
        pl.when(xp).then(pl.lit("XP_KICK")).otherwise(pl.lit("PAT2")).alias("play_type_nfl"),
    ]
    if "aborted_play" in schema:
        aborted = pat_text.str.contains("Aborted", literal=True).fill_null(False)
        cols.append(aborted.cast(schema["aborted_play"]).alias("aborted_play"))
    cols += [e.alias(c) for c, e in _crew_from_text(pat_text.fill_null("")).items() if c in schema]
    return cols


def _espn_pat_scoring_side(td: pl.DataFrame, pat: pl.DataFrame) -> pl.DataFrame:
    """Give each split PAT row the possession of the team that scored, not the touchdown row's offense.

    On a pick-six, a fumble or punt return touchdown, the try belongs to the touchdown row's DEFENSE.
    ESPN's end-of-play possession (``end.pos_team.id``) names the scoring side; where a feed lacks it,
    ``defense_score_play`` decides. Against nflverse's PAT ``posteam`` (2024, 1,339 PATs) this moves the
    copied context from 95.9% to 99.85% agreement (2019: 91.6% to 96.7%). ``td`` and ``pat`` are row-aligned.
    """
    flip = pl.lit(False)
    if "defense_score_play" in td.columns:
        flip = (pl.col("defense_score_play") == True).fill_null(False)  # noqa: E712
    # the defense's numeric team id: NFLPlayProcess output carries it as ``def_pos_team`` itself; the
    # flattened release adds ``def_pos_team_id`` (and makes ``def_pos_team`` the name)
    def_id = "def_pos_team_id" if "def_pos_team_id" in td.columns else "def_pos_team"
    if "end.pos_team.id" in td.columns and def_id in td.columns and td.schema[def_id].is_numeric():
        end_says = pl.col("end.pos_team.id").cast(pl.Int64) == pl.col(def_id).cast(pl.Int64)
        flip = end_says.fill_null(flip)
    f = pl.lit(td.select(flip.fill_null(False).alias("f"))["f"])
    pairs = [
        (a, b)
        for a, b in (("pos_team", "def_pos_team"), ("pos_team_id", "def_pos_team_id"))
        # the two sides can differ in width (the live frame: Int64 vs Int32); never swap across kinds
        if {a, b} <= set(pat.columns) and pat.schema[a].is_numeric() == pat.schema[b].is_numeric()
    ]
    s = pat.schema
    return pat.with_columns(
        *[
            e
            for a, b in pairs
            for e in (
                pl.when(f).then(pl.col(b)).otherwise(pl.col(a)).cast(s[a]).alias(a),
                pl.when(f).then(pl.col(a)).otherwise(pl.col(b)).cast(s[b]).alias(b),
            )
        ]
    )


def split_pat_rows(plays: pl.DataFrame) -> pl.DataFrame:
    """Give every PAT that ESPN folded into its touchdown row a row of its own, as nflverse does.

    From about 2014 ESPN reports the extra point or two-point try inside the touchdown play
    (``xp_attempt`` / ``two_point_attempt`` on the touchdown row); nflverse keeps it as its own
    ``XP_KICK`` / ``PAT2`` row. This is opt-in: :class:`NFLPlayProcess` output keeps ESPN's rows, and this
    function returns a new frame with one extra row after each such touchdown. Older seasons, where ESPN
    already emits the try as its own row, are returned as they are, and so is a try a penalty wiped out
    (a ``Penalty`` / no-play row that carries the PAT flags; ESPN lists the re-try as its own row).

    The split row copies the touchdown row's game / clock / possession context, takes the try's part of
    the play text, and carries the try: ``xp_attempt`` / ``two_point_attempt``, ``extra_point_result``
    (``good`` / ``failed`` / ``blocked``; ESPN leaves a blocked PAT null), ``two_point_conv_result``
    (``success`` / ``failure``), ``play_type_nfl`` (``XP_KICK`` / ``PAT2``) and ``type.text``. The results come
    from ESPN's columns where the feed has them, else from the text. The touchdown row hands the try over
    (its PAT flags become ``False`` and its PAT results null). Other columns are null but the try's holder / snapper.

    ESPN gives the try no id, so the split row's ``id`` is the touchdown's ``id + 1`` and ``pat_of_id`` names
    the touchdown (null on every other row). Its ``game_play_number`` is the touchdown's.

    Args:
        plays: ``NFLPlayProcess(...).plays_frame`` (one game or many).

    Returns:
        The rows of ``plays`` in their original order, each folded try right after its touchdown, plus
        ``pat_of_id`` (Int64).

    Raises:
        ValueError: If a synthetic id (touchdown ``id + 1``) is already a play's id.

    Example:
        Split the tries out of a processed game::

            from sportsdataverse.nfl import NFLPlayProcess, split_pat_rows
            proc = NFLPlayProcess(gameId=401671740)
            proc.espn_nfl_pbp()
            proc.run_processing_pipeline()
            plays = split_pat_rows(proc.plays_frame)
    """
    key = pl.lit(None, dtype=pl.Int64).alias("pat_of_id")
    if not {"id", "text", "type.text", "xp_attempt", "two_point_attempt"} <= set(plays.columns):
        return plays.with_columns(key)
    has = set(plays.columns)
    text = pl.col("text").fill_null("")
    pat_text = pl.coalesce(
        text.str.extract(r"(TWO-POINT CONVERSION ATTEMPT\..*)$", 1),
        text.str.extract(r"TOUCHDOWN\.?\s*(.*\bextra point\b.*)$", 1),
        text.str.extract(r"(\S+ extra point .*)$", 1),
        # ESPN's scoring-summary form: "(Joey Slye Kick)" (good), "(... PAT failed)", "(... PAT blocked)"
        text.str.extract(r"\(([^()]*\b(?:PAT|Kick)\b[^()]*)\)\s*$", 1),
    )
    paa = pl.col("pointAfterAttempt.text") if "pointAfterAttempt.text" in has else pl.lit(None, dtype=pl.Utf8)
    # a try a penalty wiped out keeps the PAT flags on a Penalty / no-play row: never a PAT of its own
    nullified = pl.col("type.text") == "Penalty"
    if "penalty_no_play" in has:
        nullified = nullified | (pl.col("penalty_no_play") == True)  # noqa: E712
    folded = (
        ((pl.col("xp_attempt") == True) | (pl.col("two_point_attempt") == True))  # noqa: E712
        & ~pl.col("type.text").is_in(list(_ESPN_SEPARATE_PAT_TYPES))
        & ~nullified.fill_null(False)
        # evidence of the try itself: its text, or ESPN's pointAfterAttempt (a flag alone is not enough;
        # 2019 has 13 touchdown rows flagged with no try in the text, and nflverse has no PAT for them)
        & (pat_text.is_not_null() | paa.is_not_null())
    ).fill_null(False)
    marked = plays.with_row_index("_pat_row").with_columns(folded.alias("_pat_folded"))
    is_folded = pl.col("_pat_folded") == True  # noqa: E712
    td = marked.filter(is_folded)
    if td.is_empty():
        return plays.with_columns(key)
    clash = set((td["id"].cast(pl.Int64) + 1).to_list()) & set(plays["id"].cast(pl.Int64).to_list())
    if clash:
        raise ValueError(f"split_pat_rows: synthetic PAT id(s) {sorted(clash)[:5]} already belong to a play")

    pat = td.select(
        "_pat_row",
        *[c for c in _PAT_CONTEXT_COLUMNS if c in has],
        (pl.col("id").cast(pl.Int64) + 1).alias("id"),
        pl.col("id").cast(pl.Int64).alias("pat_of_id"),
        pat_text.cast(plays.schema["text"]).alias("text"),
        "xp_attempt",
        "two_point_attempt",
        *_espn_pat_try_columns(pat_text, paa, plays.schema),
    )
    pat = _espn_pat_scoring_side(td, pat)
    cleared = marked.with_columns(
        pl.when(is_folded).then(False).otherwise(pl.col("xp_attempt")).alias("xp_attempt"),
        pl.when(is_folded).then(False).otherwise(pl.col("two_point_attempt")).alias("two_point_attempt"),
        *[
            pl.when(is_folded).then(None).otherwise(pl.col(c)).alias(c)
            for c in ("extra_point_result", "two_point_conv_result")
            if c in has
        ],
        key,
    )
    rows = [cleared.with_columns(_pat_ord=pl.lit(0)), pat.with_columns(_pat_ord=pl.lit(1))]
    return (
        pl.concat(rows, how="diagonal_relaxed")  # no-2pt game: two_point_conv_result is Null, the try's String
        .sort(["_pat_row", "_pat_ord"])
        .drop("_pat_row", "_pat_ord", "_pat_folded")
    )


#: The summary sections the processor reads, in the order ``raw=True`` returns them; an absent section
#: defaults to ``{}`` when it is in ``_NFL_SUMMARY_DICT_KEYS``, else ``[]``.
_NFL_SUMMARY_KEYS = (
    "boxscore",
    "format",
    "gameInfo",
    "drives",
    "leaders",
    "broadcasts",
    "predictor",
    "pickcenter",
    "againstTheSpread",
    "odds",
    "winprobability",
    "header",
    "scoringPlays",
    "videos",
    "standings",
)
_NFL_SUMMARY_DICT_KEYS = ("boxscore", "format", "gameInfo", "drives", "predictor", "header", "standings")


#: Play columns ESPN ships only on some games and plays (C-L10), so ``json_normalize`` left them out of
#: the others: ``wallclock`` (2015+), ``pointAfterAttempt`` (2014+, and ``extra_point_result`` derived
#: from it), and the structured ``penalty`` / ``review`` / ``yardsAfterCatch`` objects (2025+; a
#: ``review.team.$ref`` marks a coach's challenge, ``review.type`` an official's review). Every processed
#: frame carries them with these dtypes (``__documented_dtypes``), the same dtypes the CFB frame has where it
#: carries them. ESPN sends the numbers as JSON integers, so they are Int64. Files published before 0.2.0 have
#: them as Float64: pandas floats an integer column with a gap. CFB does not pin them yet: its absent columns
#: stay absent (``tests/cfb/schema_allowlist.yaml``).
_OPTIONAL_PLAY_COLS: dict[str, pl.DataType] = {
    "wallclock": pl.String(),
    "extra_point_result": pl.String(),
    "pointAfterAttempt.abbreviation": pl.String(),
    "pointAfterAttempt.id": pl.Int64(),
    "pointAfterAttempt.text": pl.String(),
    "pointAfterAttempt.value": pl.Int64(),
    "penalty.status.slug": pl.String(),
    "penalty.status.text": pl.String(),
    "penalty.type.slug": pl.String(),
    "penalty.type.text": pl.String(),
    "penalty.yards": pl.Int64(),
    "review.team.$ref": pl.String(),
    "review.type": pl.String(),
    "review.upheld": pl.Boolean(),
    "yardsAfterCatch": pl.Int64(),
}


#: A field goal the text says was blocked, whatever ESPN typed it ("... field goal BLOCKED.", "47 yd FG BLOCKED").
_FG_BLOCKED_TEXT = r"(?i)\bfield goal\b[^.]*\bblocked\b|\bfg blocked\b"


def _espn_ot_possession_frame(play_df: pl.DataFrame, game_id: int | str) -> pl.DataFrame:
    """The ESPN plays as the overtime possession number reads them (``_ot_wp.ot_possession_number``).

    One row per play, in play order: ``game_id``, ``qtr`` (the period), ``posteam`` (the offense's id),
    ``drive`` (the play's drive numbered in the order the drives first appear; null without a drive id) and
    ``kickoff_attempt`` (kickoffs don't change the possession). ESPN files some kickoffs as a drive of their own
    (most of 2012 and 2013, a few games since), which counted the receiver's possession twice: a kickoff belongs to
    the drive it starts.
    """
    stoppage = pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False)
    kickoff = pl.col("type.text").is_in(kickoff_vec).fill_null(False)
    team = pl.col("start.pos_team.id")
    starts_next = kickoff & ~_next_play(kickoff, stoppage) & (_next_play(team, stoppage) == team)
    play_df = play_df.with_columns(
        pl.when(starts_next.fill_null(False))
        .then(_next_play(pl.col("drive.id"), stoppage))
        .otherwise(pl.col("drive.id"))
        .alias("drive.id")
    )
    return play_df.with_columns(pl.int_range(pl.len()).alias("_row")).select(
        pl.lit(str(game_id)).alias("game_id"),
        pl.col("period").cast(pl.Float64).alias("qtr"),
        pl.col("start.pos_team.id").cast(pl.Utf8).alias("posteam"),
        pl.when(pl.col("drive.id").is_not_null())
        .then(pl.col("_row").min().over("drive.id"))
        .rank("dense")
        .cast(pl.Float64)
        .alias("drive"),
        (
            pl.col("kickoff_play").cast(pl.Float64)
            if "kickoff_play" in play_df.columns
            else pl.lit(None, dtype=pl.Float64)
        ).alias("kickoff_attempt"),
    )


def _espn_ot_context(play_df: pl.DataFrame, game_id: int | str) -> tuple[pl.DataFrame, list[pl.Expr]]:
    """``(frame, exprs)``: the plays with an ``_ot_possession`` column when the game has overtime, and the
    expressions that give a decision view its ``ot_possession`` and ``season_type``.

    The overtime model values a state by its possession number, which only the full game gives: drives in the
    order they appear, possession changes inside a drive, and kickoffs that don't change it
    (:func:`sportsdataverse.nfl._ot_wp.ot_possession_number`). Without ESPN's season type every game reads as
    regular season (a null ``season_type`` is REG), never as a week parsed out of the numeric ESPN id.
    """
    from sportsdataverse.nfl import _ot_wp

    exprs: list[pl.Expr] = []
    src = play_df
    has_ot = "drive.id" in play_df.columns and bool(
        play_df.select((pl.col("period") > 4).fill_null(False).any()).item()
    )
    if has_ot:
        src = play_df.with_columns(
            pl.Series(
                "_ot_possession",
                _ot_wp.ot_possession_number(_espn_ot_possession_frame(play_df, game_id)),
                dtype=pl.Float64,
            )
        )
        exprs.append(pl.col("_ot_possession").alias("ot_possession"))
    exprs.append(
        (
            pl.when(pl.col("seasonType").cast(pl.Int64) == 3).then(pl.lit("POST")).otherwise(pl.lit("REG"))
            if "seasonType" in play_df.columns
            else pl.lit(None, dtype=pl.Utf8)
        ).alias("season_type")
    )
    return src, exprs


def _espn_overtime(play_df: pl.DataFrame, game_id: int | str) -> _EspnOvertime:
    """The game's overtime plays, ready for nflfastR's overtime model (no rows in a game that had none)."""
    frame, _ = _espn_ot_context(play_df, game_id)
    possession = frame["_ot_possession"].to_numpy() if "_ot_possession" in frame.columns else None
    return _EspnOvertime(play_df, possession)


def _end_team_margin(play_df: pl.DataFrame) -> pl.Expr:
    """The end team's margin after each play.

    ``end.pos_score_diff`` is the START team's margin, so it is negated on a score, or a live game's newest play,
    that ESPN's end state hands to the other team.
    """
    scored = (pl.col("scoringPlay") == True) | (pl.col("td_play") == True)  # noqa: E712
    flipped = pl.col("start.pos_team.id") != pl.col("end.pos_team.id")
    return (
        pl.when((scored & flipped) | _newest_play_flipped(play_df))
        .then(-pl.col("end.pos_score_diff"))
        .otherwise(pl.col("end.pos_score_diff"))
    )


def _value_newest_score(play_df: pl.DataFrame, end_margin: pl.Series, wp_end: np.ndarray, model: Booster) -> None:
    """Value, in place, a live game's newest play when a kickoff follows it: a score, or the end of the first half.

    Any other play ends where ESPN says. After a score ESPN's end is a placeholder (the scorer at a goal line, no
    down), so the page undervalued it by 4 to 5 points until the kickoff came. The value is the kickoff's own: the
    receiver at the touchback spot. A touchdown whose try is still to come is weighed by the try's odds.
    """
    live = play_df.with_row_index("_i").with_columns(_margin=end_margin).filter(_newest_live_play(play_df))
    if live.is_empty():
        return
    row = live.row(0, named=True)
    seconds, end_home = row["end.TimeSecsRem"], row["end.is_home"]
    if row["_margin"] is None or seconds is None or row["period"] > 4 or (row["period"] == 4 and seconds <= 0):
        return
    lead = row["_margin"] if end_home else -row["_margin"]  # the home team's, before and after the play
    points = lead - (row["pos_score_diff_start"] if row["start.is_home"] else -row["pos_score_diff_start"])
    half_over = row["period"] == 2 and seconds <= 0 and not row["penalty_no_play"]  # the snap is run again
    is_try = row["type.text"] in _TRY_TYPES  # a try filed on its own row: good or not, its team kicks off
    if not (half_over or is_try) and (points == 0 or not (row["scoringPlay"] or row["td_play"])):
        return
    scorer_home = points > 0
    # a try to come: (its odds, its points); the odds are those of the board __process_wpa builds for a filed try
    tries = [(1.0, 0)]
    if abs(points) == 6 and not re.search(_FAILED_TRY, row["text"] or ""):
        behind = lead if scorer_home else -lead
        two = behind == -2 or re.search(r"(?i)two-point conversion", row["text"] or "")
        tries = [(0.46, 2), (0.54, 0)] if two else [(0.92, 1), (0.08, 0)]
    kicked_first = row["firstHalfKickoffTeamId"]
    if half_over:
        receiver_home = kicked_first == row["homeTeamId"]
    elif is_try:
        receiver_home = not row["start.is_home"]
    else:
        receiver_home = scorer_home if abs(points) == 2 else not scorer_home  # a safety is kicked to its scorer
    receiver = row["homeTeamId"] if receiver_home else row["awayTeamId"]
    timeouts = (3, 3) if half_over else (row["end.homeTeamTimeouts"], row["end.awayTeamTimeouts"])
    if not receiver_home:
        timeouts = timeouts[::-1]
    flip = 1 if receiver_home == end_home else -1
    view = live.select(pl.all().repeat_by(len(tries)).explode(empty_as_null=True)).with_columns(
        _receives=pl.lit(row["period"] <= 2 and not half_over and kicked_first == receiver),
        _home=pl.lit(receiver_home),
        _spread=pl.col("end.spread_time") * flip,
        _half=pl.lit(1800 if half_over else seconds, dtype=pl.Float64),
        _game=pl.lit(1800 if half_over else row["end.adj_TimeSecsRem"], dtype=pl.Float64),
        _diff=pl.Series([(lead + (k if scorer_home else -k)) * (1 if receiver_home else -1) for _, k in tries]),
        _down=pl.lit(1),
        _distance=pl.lit(10),
        _spot=touchback_yardline_expr(pl.col("season")),
        _own_timeouts=pl.lit(timeouts[0]),
        _their_timeouts=pl.lit(timeouts[1]),
    )
    features = _espn_wp_features(
        view,
        receive_ko_col="_receives",
        spread_time_col="_spread",
        home_col="_home",
        half_sec_col="_half",
        game_sec_col="_game",
        score_diff_col="_diff",
        down_col="_down",
        ydstogo_col="_distance",
        yardline_col="_spot",
        pos_timeouts_col="_own_timeouts",
        def_timeouts_col="_their_timeouts",
    )
    received = model.predict(DMatrix(features, feature_names=WP_SPREAD_FEATURES))
    value = float(np.dot(received, [odds for odds, _ in tries]))
    wp_end[row["_i"]] = value if receiver_home == end_home else 1 - value


def _espn_try_view(tds: pl.DataFrame, game_id: int | str, ot_exprs: list[pl.Expr]) -> pl.DataFrame:
    """Project bundled touchdown tries into the scorer's post-touchdown model state."""
    # Fumble recoveries and kicks can be credited to either side regardless
    # of ESPN's play label. Keep the flag fallback for incomplete scoreboards.
    label_is_pos = (
        pl.col("offense_score_play") == True  # noqa: E712
        if "offense_score_play" in tds.columns
        else (pl.col("pass_td") == True) | (pl.col("rush_td") == True)  # noqa: E712
    )
    scorer_is_pos = pl.coalesce(_td_by_start_team(tds), label_is_pos)
    scorer = pl.when(scorer_is_pos).then(pl.col("start.pos_team.id")).otherwise(pl.col("start.def_pos_team.id"))
    other = pl.when(scorer_is_pos).then(pl.col("start.def_pos_team.id")).otherwise(pl.col("start.pos_team.id"))
    lead_after_td = (
        pl.when(scorer_is_pos).then(pl.col("pos_score_diff_start")).otherwise(-pl.col("pos_score_diff_start"))
    ).cast(pl.Float64) + 6.0
    qsr = (60 * pl.col("clock.minutes") + pl.col("clock.seconds")).cast(pl.Float64)
    # nflverse home_opening_kickoff: the home team received the opening kickoff
    home_opening_kickoff = pl.col("firstHalfKickoffTeamId") != pl.col("homeTeamId")
    scorer_timeouts = (
        pl.when(scorer_is_pos).then(pl.col("start.posTeamTimeouts")).otherwise(pl.col("start.defPosTeamTimeouts"))
    )
    other_timeouts = (
        pl.when(scorer_is_pos).then(pl.col("start.defPosTeamTimeouts")).otherwise(pl.col("start.posTeamTimeouts"))
    )
    return tds.select(
        pl.col("id").alias("play_id"),
        pl.lit(int(game_id)).alias("game_id"),
        pl.col("season"),
        scorer.cast(pl.Utf8).alias("posteam"),
        other.cast(pl.Utf8).alias("defteam"),
        pl.col("homeTeamId").cast(pl.Utf8).alias("home_team"),
        pl.col("awayTeamId").cast(pl.Utf8).alias("away_team"),
        pl.col("roof"),
        pl.col("period").alias("qtr"),
        qsr.alias("quarter_seconds_remaining"),
        pl.lit(10.0).alias("ydstogo"),
        pl.lit(0.0).alias("yardline_100"),
        lead_after_td.alias("score_differential"),
        scorer_timeouts.cast(pl.Int64).alias("posteam_timeouts_remaining"),
        other_timeouts.cast(pl.Int64).alias("defteam_timeouts_remaining"),
        home_opening_kickoff.cast(pl.Int64).alias("home_opening_kickoff"),
        pl.col("homeTeamSpread").cast(pl.Float64).alias("spread_line"),
        pl.col("overUnder").cast(pl.Float64).alias("total_line"),
        *ot_exprs,
    ).with_row_index("go_index")


def _nfl_rushing_tables(play_df: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Aggregate credited carries separately from designed-rush efficiency."""
    rush_box = play_df.filter((pl.col("rush") == True) & (pl.col("scrimmage_play") == True))
    # The counting columns (Car / Yds / YPC / Rush_TD here, rushing_attempts / rushing_yards
    # on the team row) follow nflverse and ESPN's box: a kneel-down is the kneeler's carry.
    # The EPA / WPA / SR / Fum columns, and the team `rushes` / `rush_yards` the rush rates
    # divide by, stay on designed rushes (`rush_box`); a sack stays a pass play.
    rush_count_box = (
        play_df.select(
            "pos_team", "rusher_player_name", "yds_rushed", "rush_td", "rush", "scrimmage_play", "kneel_down"
        )
        .filter(((pl.col("rush") == True) & (pl.col("scrimmage_play") == True)) | (pl.col("kneel_down") == True))
        .pipe(_fill_numbers)
    )
    rusher_count_box = (
        _group_totals(
            rush_count_box,
            ["pos_team", "rusher_player_name"],
            Car=pl.len(),
            Yds=pl.col("yds_rushed").sum(),
            Rush_TD=pl.col("rush_td").sum(),
            YPC=pl.col("yds_rushed").mean(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )
    rusher_box = (
        _group_totals(
            rush_box,
            ["pos_team", "rusher_player_name"],
            fill=_fill_numbers,
            EPA=pl.col("EPA").sum(),
            EPA_per_Play=pl.col("EPA").mean(),
            WPA=pl.col("wpa").sum(),
            SR=pl.col("EPA_success").mean(),
            Fum=pl.col("fumble_vec").sum(),
            Fum_Lost=pl.col("fumble_lost").sum(),
        )
        .with_columns(pl.col(pl.Float32).round(2))
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )
    # a kneel-only line has no designed rush: its sums are 0, its rates null
    rusher_box = rusher_count_box.join(
        rusher_box, on=["pos_team", "rusher_player_name"], how="full", coalesce=True, nulls_equal=True
    ).with_columns(pl.col("Car", "Yds", "Rush_TD", "EPA", "WPA", "Fum", "Fum_Lost").fill_null(0))
    return rusher_box, rush_count_box


def _nfl_receiver_box(pass_box: pl.DataFrame) -> pl.DataFrame:
    """Credit NFL lateral recipients separately and exclude returners' fumbles."""
    yards = pl.col("yds_receiving")
    if "yds_lateral" in pass_box.columns:
        yards = yards - pl.col("yds_lateral").fill_null(0)
    receiver_box = _receiver_box(
        pass_box,
        yards=yards,
        fill=_fill_numbers,
        fumble_credit=pl.col("int").fill_null(False) == False,
    )
    if "lateral_player_name" in pass_box.columns and pass_box["lateral_player_name"].is_not_null().any():
        # credit the lateral recipient under the name form the rest of the
        # frame uses for him (the full name after the participants join)
        def _key(n: str) -> str:
            n = _NFL_NAME_SUFFIX_RE.sub("", str(n)).strip()
            if "." in n.split(" ")[0]:
                return (n[0] + "." + n.split(".", 1)[1].strip()).lower()
            parts = n.split(" ")
            return (parts[0][0] + "." + " ".join(parts[1:])).lower() if len(parts) > 1 else n.lower()

        known = {_key(n): n for n in receiver_box["receiver_player_name"].drop_nulls().to_list()}
        laterals = (
            _group_totals(
                pass_box,
                ["pos_team", "lateral_player_name"],
                where=pl.col("lateral_player_name").is_not_null(),
                Yds_lateral=pl.col("yds_lateral").fill_null(0).sum(),
            )
            .with_columns(
                pos_team=pl.col("pos_team").cast(pl.Int32),
                receiver_player_name=pl.col("lateral_player_name").map_elements(
                    lambda n: known.get(_key(n), n), return_dtype=pl.Utf8
                ),
            )
            .drop("lateral_player_name")
        )
        receiver_box = (
            receiver_box.join(laterals, on=["pos_team", "receiver_player_name"], how="full", coalesce=True)
            .with_columns(Yds=pl.col("Yds").fill_null(0) + pl.col("Yds_lateral").fill_null(0))
            .drop("Yds_lateral")
            .with_columns(pl.col("Rec").fill_null(0), pl.col("Tar").fill_null(0))
        )
    return receiver_box


def _materialize_play_fields(plays: pl.DataFrame) -> pl.DataFrame:
    # A play's whole ``start`` / ``end`` block, its clock or its scores can be absent from every
    # play: json_normalize then emits no such column and the chain below raised ColumnNotFoundError
    # (C-NF-10(a)). Materialize them null, as the CFB processor does; strings as String-null for
    # the ``.str`` ops, the scores Int64-null (their published dtype), the rest untyped for the casts.
    _required_play_cols = {
        "clock.displayValue": pl.String,
        "type.text": pl.String,
        "text": pl.String,
        "homeScore": pl.Int64,
        "awayScore": pl.Int64,
        "start.downDistanceText": pl.String,
        **dict.fromkeys(
            [
                f"{side}.{f}"
                for side in ("start", "end")
                for f in ("team.id", "down", "distance", "yardsToEndzone", "yardLine")
            ],
            pl.Null,
        ),
    }
    _missing = [c for c in _required_play_cols if c not in plays.columns]
    if _missing:
        plays = plays.with_columns(pl.lit(None, dtype=_required_play_cols[c]).alias(c) for c in _missing)
    return plays


def _stamp_game_context(plays: pl.DataFrame, init: dict, game_id: int | str, header: _SummaryHeader) -> pl.DataFrame:
    """Attach team and betting inputs before calculating clock and possession features."""
    return (
        plays.with_columns(
            game_id=pl.lit(int(game_id)),
            season=header.get("season").get("year"),
            seasonType=header.get("season").get("type"),
            # Int32 either way: a bare None would make the column dtype Null for a charted game with no header week
            week=pl.lit(header.get("week"), dtype=pl.Int32),
            status_type_completed=header.get("competitions")[0].get("status").get("type").get("completed"),
            homeTeamId=pl.lit(init["homeTeamId"]),
            awayTeamId=pl.lit(init["awayTeamId"]),
            homeTeamName=pl.lit(str(init["homeTeamName"])),
            awayTeamName=pl.lit(str(init["awayTeamName"])),
            homeTeamMascot=pl.lit(str(init["homeTeamMascot"])),
            awayTeamMascot=pl.lit(str(init["awayTeamMascot"])),
            homeTeamAbbrev=pl.lit(str(init["homeTeamAbbrev"])),
            awayTeamAbbrev=pl.lit(str(init["awayTeamAbbrev"])),
            homeTeamNameAlt=pl.lit(str(init["homeTeamNameAlt"])),
            awayTeamNameAlt=pl.lit(str(init["awayTeamNameAlt"])),
            # Defensive cast: ESPN sometimes returns this as a python float (no .astype()), sometimes as numpy. Same shape fix as the cfb_pbp version.
            gameSpread=pl.lit(float(np.asarray(init["gameSpread"]).reshape(-1)[0])).abs().first(),
            homeFavorite=pl.lit(bool(np.asarray(init["homeFavorite"]).reshape(-1)[0])).first(),
            gameSpreadAvailable=pl.lit(init["gameSpreadAvailable"]),
            # Defensive cast: ESPN sometimes returns this as a python float (no .astype()), sometimes as numpy. Same shape fix as the cfb_pbp version.
            overUnder=pl.lit(float(np.asarray(init["overUnder"]).reshape(-1)[0])).first(),
            roof=pl.lit(init["roof"]),
        )
        # the nflverse game id, so espn_nfl_pbp_nflverse needs no schedule on the live path
        .with_columns(nflverse_game_id=_espn_nflverse_game_id())
    )


def _order_by_game_clock(plays: pl.DataFrame, order: dict[int, int]) -> pl.DataFrame:
    """Repair ESPN period labels and historical NFL two-minute warnings before sorting."""
    plays = (
        plays.with_columns(
            homeTeamSpread=pl.when(pl.col("homeFavorite") == True)
            .then(pl.col("gameSpread"))
            .otherwise(-1 * pl.col("gameSpread")),
        )
        .with_columns(
            pl.col("period.number").cast(pl.Int32),
            # Clock is always "MM:SS" → exactly 2 fields. Polars 1.x deprecated
            # `n_field_strategy` (it has no effect when `upper_bound` is set);
            # `upper_bound=2` alone is the modern, warning-free signature.
            pl.col("clock.displayValue")
            .str.split(":")
            .list.to_struct(fields=["clock.minutes", "clock.seconds"])
            .alias("clock.mm"),
        )
        .with_columns(pl.col("clock.mm").struct.rename_fields(["clock.minutes", "clock.seconds"]))
        .unnest("clock.mm")
        .with_columns(_order=pl.col("id").cast(pl.Int64).replace(order))
        .pipe(_repair_espn_period)
        .with_columns(
            pl.col("clock.minutes").cast(pl.Int32),
            pl.col("clock.seconds").cast(pl.Int32),
            half=pl.when(pl.col("period.number") <= 2).then(1).otherwise(2),
        )
        .with_columns(lag_half=pl.col("half").shift(1), lead_half=pl.col("half").shift(-1))
        .with_columns(
            pl.when(pl.col("period.number").is_in([1, 3]))
            .then(900 + 60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .otherwise(60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .alias("start.TimeSecsRem"),
            pl.when(pl.col("period.number") == 1)
            .then(2700 + 60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .when(pl.col("period.number") == 2)
            .then(1800 + 60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .when(pl.col("period.number") == 3)
            .then(900 + 60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .otherwise(60 * pl.col("clock.minutes") + pl.col("clock.seconds"))
            .alias("start.adj_TimeSecsRem"),
            pl.col("id").cast(pl.Int64),
            pl.col("sequenceNumber").cast(pl.Int32),
        )
        .with_columns(
            # ESPN mistypes the 2002-2004 two-minute-warning rows: 473 of them
            # (2002) arrive as "Missed Field Goal Return" and 1,010 (2003-04) with
            # no type at all, against 6,765 correctly labeled "Two-minute warning"
            # 2005-2026. A row typed as the play it precedes is not an admin row to
            # anything downstream -- it booked fg_attempt with no kicker (221013007
            # rows 2210130071207 / 2210130073201) and fed the EP/WP models a phantom
            # play. The text is the only reliable signal, so retype it to the
            # canonical clock_stoppage_vec label; a row already carrying a
            # clock-stoppage type keeps it.
            pl.when(
                pl.col("text")
                .str.strip_chars()
                .str.contains(r"(?i)^(?:\(\d{1,2}:\d{2}\) )?(?:two|2)[- ]minute warning\.?$")
                .and_(pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False) == False),
            )
            .then(pl.lit("Two-minute warning"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
    )
    # maintain_order: a play repeated under drives.current sorts after its
    # drives.previous copy, so keeping the last copy keeps the fresher one
    return plays.sort(by=["_order", "start.adj_TimeSecsRem"], maintain_order=True)


# ESPN sometimes omits the leading zero minutes ("(:49)"). Reject malformed feed
# times before comparing them to the play above, even if they normalize to a plausible time.
_CLOCK_RE = r"^([0-9]{0,2}):([0-5][0-9])$"


def _clock_secs(clock: pl.Expr) -> pl.Expr:
    """Seconds in a ``"MM:SS"`` or ``":SS"`` clock, null for anything else."""
    part = clock.str.extract_groups(_CLOCK_RE).struct
    return part[0].replace("", "0").cast(pl.Int32) * 60 + part[1].cast(pl.Int32)


def _feed_clock_entry(play_id: int, value: tuple[int, str]) -> tuple[int, int, str] | None:
    """Parse one provider record so a malformed sibling cannot discard a valid clock."""
    try:
        pid, (qtr, clock) = float(play_id), value  # nflverse's play_id and qtr are floats
        if pid.is_integer() and 0 < pid < 1_000_000 and 0 < int(qtr) < 10 and re.fullmatch(_CLOCK_RE, clock):
            return int(pid), int(qtr), clock
    except (TypeError, ValueError, OverflowError):
        return None
    return None


def _feed_clocks(game_id: int, snap_clocks: dict[int, tuple[int, str]] | None) -> pl.DataFrame:
    """``snap_clocks`` as one row per ESPN play id; an entry that isn't a play, a quarter and a clock is skipped."""
    feed: dict[int, tuple[int, str]] = {}
    for play_id, value in (snap_clocks or {}).items():
        if entry := _feed_clock_entry(play_id, value):
            pid, quarter, clock = entry
            feed[int(f"{game_id}{pid}")] = (quarter, clock)
    rows = [(play, qtr, clock) for play, (qtr, clock) in feed.items()]
    return pl.DataFrame(rows, schema={"id": pl.Int64, "_feed_qtr": pl.Int32, "_feed": pl.String}, orient="row")


def _scoring_snap_clock(
    plays: pl.DataFrame, game_id: int, snap_clocks: dict[int, tuple[int, str]] | None
) -> pl.DataFrame:
    """Start each scoring play at its snap, where the snap clock is known.

    From 2014 on ESPN stamps a scoring play with the clock at its END (touchdowns 5-12 s late, made
    field goals 4, against nflverse) and most other plays with the clock at the snap. Prefer the NFL feed's
    snap for the same play id and quarter. ESPN text can repeat the preceding play's time, so use its
    leading timestamp only without a valid feed clock. With neither, or where it would start the play before the row
    above it, ESPN's clock stays. ``clock.displayValue`` always keeps ESPN's. An end-of-period row between
    a play and a score that moved goes to the end of its period: the play ends at that snap and not at 0:00 (so its
    end spot and EPA can change), and the score ends where the row after it starts. No other row changes place.
    """
    if (plays["season"].cast(pl.Int64)[0] or 0) < 2014:  # right before then, and 2002-04 ids are not the NFL's
        return plays
    own = 60 * pl.col("clock.minutes") + pl.col("clock.seconds")
    # the end-of-period row can sort above the play that ended the period; a timeout above one is in place
    ends = pl.col("type.text").is_in(["End Period", "End of Half", "End of Regulation", "End of Game"])
    real = pl.when(~ends.fill_null(False)).then(own).forward_fill()
    above = real.shift(1).over("period.number").fill_null(900)
    nfl = _clock_secs(pl.col("_feed"))
    in_text = _clock_secs(pl.col("text").str.extract(r"^\((\d{0,2}:\d\d)\)"))
    # the next real row's snap if that row is a moved score, else -1: 401873004 has a second "END QUARTER 1" before the
    # first snap of the 2nd quarter, and it stays. ESPN also types a real play "End Period" (401772919), before that snap
    moved = pl.when(pl.col("_late") > 0).then(own + pl.col("_late")).otherwise(-1)
    snap = pl.when(~ends.fill_null(False)).then(moved).backward_fill().over("period.number")
    last = pl.col("_row").max().over("period.number")  # not right below the score: a kickoff can follow it
    return (
        plays.join(_feed_clocks(game_id, snap_clocks), on="id", how="left", maintain_order="left")
        .with_columns(
            _snap=pl.when(pl.col("_feed_qtr") == pl.col("period.number"), nfl >= own, nfl <= above)
            .then(nfl)
            .otherwise(in_text),
            _above=above,
        )
        .with_columns(
            _late=pl.when(pl.col("scoringPlay") == True, pl.col("_snap") > own, pl.col("_snap") <= pl.col("_above"))
            .then(pl.col("_snap") - own)
            .otherwise(0),
            _row=pl.int_range(pl.len()),
        )
        .sort(
            pl.when(ends, own < snap, real.over("period.number").is_not_null())
            .then(last + 0.5)
            .otherwise(pl.col("_row")),
            maintain_order=True,
        )
        .with_columns(
            ((own + pl.col("_late")) // 60).cast(pl.Int32).alias("clock.minutes"),
            ((own + pl.col("_late")) % 60).cast(pl.Int32).alias("clock.seconds"),
            pl.col("start.TimeSecsRem") + pl.col("_late"),
            pl.col("start.adj_TimeSecsRem") + pl.col("_late"),
        )
        .drop("_feed_qtr", "_feed", "_snap", "_above", "_late", "_row")
    )


def _deduplicate_drive_plays(plays: pl.DataFrame) -> pl.DataFrame:
    # drop true duplicates only: the same play id again, or an identical copy
    # (same text and start state) on the next row
    plays = (
        plays.with_columns(
            # the 2008-10 feed HTML-escapes apostrophes ("D.O&apos;Neal", "didn&apos;t"),
            # which every name and clause pattern below would otherwise miss;
            # unescaped once here, before the duplicate test compares a row with the next
            pl.col("text")
            .cast(str)
            .str.replace_all("&apos;", "'", literal=True)
            .str.replace_all("&quot;", '"', literal=True)
            .str.replace_all("&amp;", "&", literal=True),
        )
        .with_columns(
            orig_play_type=pl.col("type.text"),
        )
        .with_columns(
            penalty_no_play=_nfl_no_play(),
            lead_text=pl.col("text").shift(-1),
            lead_start_team=pl.col("start.team.id").shift(-1),
            lead_start_yardsToEndzone=pl.col("start.yardsToEndzone").shift(-1),
            lead_start_down=pl.col("start.down").shift(-1),
            lead_start_distance=pl.col("start.distance").shift(-1),
            lead_scoringPlay=pl.col("scoringPlay").shift(-1),
            text_dupe=pl.lit(False),
        )
        .with_columns(
            text_dupe=pl.when(pl.col("id") == pl.col("id").shift(-1))
            .then(pl.lit(True))
            .when(
                (pl.col("start.team.id") == pl.col("lead_start_team"))
                .and_(pl.col("start.down") == pl.col("lead_start_down"))
                .and_(pl.col("start.yardsToEndzone") == pl.col("lead_start_yardsToEndzone"))
                .and_(pl.col("start.distance") == pl.col("lead_start_distance"))
                .and_(pl.col("text") == pl.col("lead_text"))
                .and_(pl.col("type.text").is_in(clock_stoppage_vec) == False),
            )
            .then(pl.lit(True))
            .otherwise(pl.lit(False)),
        )
    )
    plays = plays.filter(pl.col("text_dupe") == False)
    plays = plays.drop("_order").with_row_index("game_play_number", 1)
    return _repair_stat_yardage(plays)


def _resolve_possession(plays: pl.DataFrame, init: dict) -> pl.DataFrame:
    """Retain NFL feed possession on kickoffs and repair the next-play end state."""
    home_names = tuple(init[f"homeTeam{k}"] for k in ("Abbrev", "Name", "Mascot", "NameAlt"))
    away_names = tuple(init[f"awayTeam{k}"] for k in ("Abbrev", "Name", "Mascot", "NameAlt"))
    timeout_side = pl.col("text").map_elements(
        lambda t: _nfl_timeout_side(t, home_names, away_names),
        return_dtype=pl.Utf8,
    )
    return (
        plays.with_columns(
            pl.col("start.team.id").fill_null(strategy="forward").fill_null(strategy="backward").cast(pl.Int32),
        )
        .with_columns(pl.col("end.team.id").fill_null(value=pl.col("start.team.id")).cast(pl.Int32))
        .with_columns(
            pl.col("start.team.id").cast(pl.Int32),
            pl.col("end.team.id").cast(pl.Int32),
            pl.col("homeTeamId").cast(pl.Int32),
            pl.col("awayTeamId").cast(pl.Int32),
            pl.when(pl.col("type.text").is_in(kickoff_vec).and_(pl.col("start.team.id") == init["homeTeamId"]))
            .then(pl.col("awayTeamId"))
            .when(pl.col("type.text").is_in(kickoff_vec).and_(pl.col("start.team.id") == init["awayTeamId"]))
            .then(pl.col("homeTeamId"))
            .otherwise(pl.col("start.team.id"))
            .alias("start.pos_team.id"),
        )
        .pipe(_end_state_from_next_play)
        .with_columns(
            pl.when(pl.col("start.pos_team.id") == init["homeTeamId"])
            .then(init["awayTeamId"])
            .otherwise(init["homeTeamId"])
            .alias("start.def_pos_team.id"),
            pl.when(pl.col("end.team.id") == init["homeTeamId"])
            .then(init["awayTeamId"])
            .otherwise(init["homeTeamId"])
            .alias("end.def_pos_team.id"),
            pl.col("end.team.id").alias("end.pos_team.id"),
        )
        .with_columns(
            pl.when(pl.col("start.pos_team.id") == init["homeTeamId"])
            .then(pl.col("homeTeamName"))
            .otherwise(pl.col("awayTeamName"))
            .alias("start.pos_team.name"),
            pl.when(pl.col("start.pos_team.id") == init["homeTeamId"])
            .then(pl.col("awayTeamName"))
            .otherwise(pl.col("homeTeamName"))
            .alias("start.def_pos_team.name"),
            pl.when(pl.col("end.pos_team.id") == init["homeTeamId"])
            .then(pl.col("homeTeamName"))
            .otherwise(pl.col("awayTeamName"))
            .alias("end.pos_team.name"),
            pl.when(pl.col("end.pos_team.id") == init["homeTeamId"])
            .then(pl.col("awayTeamName"))
            .otherwise(pl.col("homeTeamName"))
            .alias("end.def_pos_team.name"),
            pl.when(pl.col("start.pos_team.id") == init["homeTeamId"])
            .then(True)
            .otherwise(False)
            .alias("start.is_home"),
            pl.when(pl.col("end.pos_team.id") == init["homeTeamId"]).then(True).otherwise(False).alias("end.is_home"),
            pl.when((pl.col("type.text") == "Timeout").and_(timeout_side == "home"))
            .then(True)
            .otherwise(False)
            .alias("homeTimeoutCalled"),
            pl.when((pl.col("type.text") == "Timeout").and_(timeout_side == "away"))
            .then(True)
            .otherwise(False)
            .alias("awayTimeoutCalled"),
        )
    )


def _opening_kicker(plays: pl.DataFrame) -> int | None:
    # The opening kicker receives the second-half kickoff: nflverse's first defteam of
    # the game, i.e. the kicking team on a kickoff row (onside or re-kicked alike) and the
    # defense on a scrimmage row when the feed lacks the opening kickoff.
    opening = (
        plays.filter(
            (pl.col("type.text").is_in(clock_stoppage_vec) == False).and_(
                pl.col("type.text").str.contains(r"(?i)end of|coin toss|end period|wins toss") == False,
            ),
        )
        .head(1)
        .select(
            pl.when(pl.col("type.text").is_in(kickoff_vec).or_(pl.col("text").str.contains(r"(?i)\bkicks\b")))
            .then(pl.col("start.team.id"))
            .otherwise(pl.col("start.def_pos_team.id"))
            .cast(pl.Int32),
        )
    )
    return opening.item() if opening.height else None


def _timeout_counts(plays: pl.DataFrame, init: dict, timeouts: dict) -> pl.DataFrame:
    """Record called timeout IDs and count down the NFL half and shared overtime pools."""
    # Timeouts are counted per nflverse game half (nfl-data native_pbp does the same):
    # Q1-Q2, Q3-Q4 and overtime each start with 3, every overtime period sharing one pool.
    plays = plays.with_columns(
        pl.when(pl.col("period.number") <= 2)
        .then(pl.lit("1"))
        .when(pl.col("period.number") <= 4)
        .then(pl.lit("2"))
        .otherwise(pl.lit("OT"))
        .alias("_timeout_pool"),
    )
    for team_id, called in ((init["homeTeamId"], "homeTimeoutCalled"), (init["awayTeamId"], "awayTimeoutCalled")):
        for pool in ("1", "2", "OT"):
            timeouts[team_id][pool] = (
                plays.filter((pl.col(called) == True).and_(pl.col("_timeout_pool") == pool)).get_column("id").to_list()
            )
    new_pool = pl.col("_timeout_pool") != pl.col("_timeout_pool").shift(1)
    return plays.with_columns(
        (3 - pl.col("homeTimeoutCalled").cast(pl.Int64).cum_sum().over("_timeout_pool"))
        .clip(lower_bound=0)
        .alias("end.homeTeamTimeouts"),
        (3 - pl.col("awayTimeoutCalled").cast(pl.Int64).cum_sum().over("_timeout_pool"))
        .clip(lower_bound=0)
        .alias("end.awayTeamTimeouts"),
    ).with_columns(
        # a new half (or overtime) starts with a full pool, not the last play's end count
        pl.when(new_pool)
        .then(3)
        .otherwise(pl.col("end.homeTeamTimeouts").shift(n=1, fill_value=3))
        .alias("start.homeTeamTimeouts"),
        pl.when(new_pool)
        .then(3)
        .otherwise(pl.col("end.awayTeamTimeouts").shift(n=1, fill_value=3))
        .alias("start.awayTeamTimeouts"),
        # ESPN's clock is the snap, so a play ends when the next one starts
        # (the lagged clock put the end before the start: 1800 vs 1792)
        pl.col("start.TimeSecsRem").shift(n=-1).alias("end.TimeSecsRem"),
        pl.col("start.adj_TimeSecsRem").shift(n=-1).alias("end.adj_TimeSecsRem"),
    )


def _end_clock_and_timeouts(plays: pl.DataFrame, opening_kicker: int | None) -> pl.DataFrame:
    """Apply clock boundaries and express timeout counts from each possession side."""
    # Q2 -> Q3, Q4 -> OT and OT -> OT end a clock; Q1 -> Q2 and Q3 -> Q4 carry it over
    period_over = (pl.col("period.number").shift(-1) != pl.col("period.number")).and_(
        pl.col("period.number").is_in([1, 3]) == False,
    )
    # what _scoring_snap_clock added: the last row of a live feed, when a score, still ends at ESPN's clock
    added = (
        60 * pl.col("clock.minutes") + pl.col("clock.seconds") - _clock_secs(pl.col("clock.displayValue"))
    ).fill_null(0)
    return plays.with_columns(
        # ...unless the half, regulation or an overtime period runs out first;
        # the last row of a live feed has no next snap and keeps its own clock
        pl.when(period_over)
        .then(pl.lit(0))
        .otherwise(pl.col("end.TimeSecsRem"))
        .fill_null(pl.col("start.TimeSecsRem") - added)
        .alias("end.TimeSecsRem"),
        pl.when(period_over)
        .then(pl.when(pl.col("period.number") == 2).then(pl.lit(1800)).otherwise(pl.lit(0)))
        .otherwise(pl.col("end.adj_TimeSecsRem"))
        .fill_null(pl.col("start.adj_TimeSecsRem") - added)
        .alias("end.adj_TimeSecsRem"),
        pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
        .then(pl.col("start.homeTeamTimeouts"))
        .otherwise(pl.col("start.awayTeamTimeouts"))
        .alias("start.posTeamTimeouts"),
        pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
        .then(pl.col("start.awayTeamTimeouts"))
        .otherwise(pl.col("start.homeTeamTimeouts"))
        .alias("start.defPosTeamTimeouts"),
        pl.when(pl.col("end.pos_team.id") == pl.col("homeTeamId"))
        .then(pl.col("end.homeTeamTimeouts"))
        .otherwise(pl.col("end.awayTeamTimeouts"))
        .alias("end.posTeamTimeouts"),
        pl.when(pl.col("end.pos_team.id") == pl.col("homeTeamId"))
        .then(pl.col("end.awayTeamTimeouts"))
        .otherwise(pl.col("end.homeTeamTimeouts"))
        .alias("end.defPosTeamTimeouts"),
        pl.lit(opening_kicker, dtype=pl.Int32).alias("firstHalfKickoffTeamId"),
        pl.col("period.number").alias("period"),
        pl.when(pl.col("start.team.id") == pl.col("homeTeamId"))
        .then(pl.lit(100) - pl.col("start.yardLine"))
        .otherwise(pl.col("start.yardLine"))
        .alias("start.yard"),
    )


#: Fouls that replay the down when the offense commits them (Rule 14); a dead-ball foul or a loss of down doesn't.
_NFL_REPLAY_FOUL = (
    r"(?i)offensive holding|offensive pass interference|illegal (?:block|crackback|use of hands|shift|motion|formation)"
    r"|ineligible downfield|chop block|clipping|tripping|low block"
)
#: Fouls on the defense that give no automatic first down.
_NFL_NO_FIRST_DOWN_FOUL = r"(?i)offside|encroachment|neutral zone|delay of game|illegal (?:substitution|formation)|too many|12 on|running into"


def _after_the_foul(row: dict[str, Any], team: str, yards: int) -> tuple[int, int, int]:
    """Down, distance and spot after a snap whose one enforced foul ``team`` committed; ESPN's where the text can't say.

    A foul that replays the down, and any foul on a snap it wiped out, is counted from the snap's own down and line.
    """
    ends = row["end.down"], row["end.distance"], row["end.yardsToEndzone"]
    offense = "home" if row["start.pos_team.id"] == row["homeTeamId"] else "away"
    side = _nfl_side_of_abbrev(team, row["homeTeamAbbrev"], row["awayTeamAbbrev"])
    if side is None:
        return ends
    foul = next(clause for _, clause in _NFL_FOUL_CLAUSE_RE.findall(row["text"]) if _NFL_WALKED_OFF_RE.search(clause))
    first_down = side != offense and not re.search(_NFL_NO_FIRST_DOWN_FOUL, foul)
    if not row["penalty_no_play"] and not (side == offense and re.search(_NFL_REPLAY_FOUL, foul)):
        return (1, 10, ends[2]) if first_down else ends
    spot, marked = row["start.yardsToEndzone"], _NFL_ENFORCED_AT_RE.search(foul)
    if marked:
        line = int(marked[2])  # midfield has no team: "enforced at 50"
        at = _nfl_side_of_abbrev(marked[1], row["homeTeamAbbrev"], row["awayTeamAbbrev"]) if line != 50 else offense
        spot = spot if at is None else 100 - line if at == offense else line
    spot += yards if side == offense else -yards
    distance = row["start.distance"] + spot - row["start.yardsToEndzone"]
    if not 1 <= spot <= 99:
        return ends
    return (1, 10, spot) if first_down or distance <= 0 else (row["start.down"], distance, spot)


def _end_state_of_newest_play(plays: pl.DataFrame) -> pl.DataFrame:
    """The down and distance after the newest play of a game in progress, where ESPN's own end is wrong.

    Every other play ends where the next one starts (:func:`_end_state_from_next_play`), which hides two habits of
    ESPN's ``end``: first and goal reads "1st & 10", and a play with a flag counts its down even when the foul
    replays it or gives a first down, or the fouls offset. The spot of a replayed down is the one the foul's text gives.
    """
    stop = pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False)
    live = plays.with_row_index("_i").filter(~stop)
    if live.is_empty() or live["status_type_completed"][-1] is True:
        return plays
    row = live.row(-1, named=True)
    down, distance, spot = row["end.down"], row["end.distance"], row["end.yardsToEndzone"]
    kept = row["start.pos_team.id"] == row["end.pos_team.id"] and not row["scoringPlay"]
    if not kept or down not in (1, 2, 3, 4) or spot is None or not 1 <= spot <= 99:
        return plays
    fouls = _nfl_fouls_in_text(row["text"] or "")
    snap = row["type.text"] in [*normalplay, "Penalty"] and row["start.down"] in (1, 2, 3, 4)
    if snap and row["penalty_no_play"] and not fouls and re.search(r"(?i)\boffsetting\b", row["text"]):
        down, distance, spot = row["start.down"], row["start.distance"], row["start.yardsToEndzone"]
    elif snap and len(fouls) == 1:
        down, distance, spot = _after_the_foul(row, *fouls[0])
    if down == 1 and distance is not None and distance >= 10:
        distance = min(distance, spot)
    here = pl.int_range(pl.len()) == row["_i"]
    return plays.with_columns(
        pl.when(here).then(down).otherwise(pl.col("end.down")).cast(plays.schema["end.down"]).alias("end.down"),
        pl.when(here)
        .then(distance)
        .otherwise(pl.col("end.distance"))
        .cast(plays.schema["end.distance"])
        .alias("end.distance"),
        pl.when(here)
        .then(spot)
        .otherwise(pl.col("end.yardsToEndzone"))
        .cast(plays.schema["end.yardsToEndzone"])
        .alias("end.yardsToEndzone"),
    )


def _repair_legacy_drive_starts(plays: pl.DataFrame) -> pl.DataFrame:
    """Recover the 2012 drive openers filed at the opponent's zero (not midfield).

    After a touchback the next snap corroborates the spot. Where ESPN omits the kickoff after
    a made field goal, require the catch's written gain to take the offense from its 20 to that
    next snap. The Washington run says "32 yards to the WASHINGTON32" but from its own 20 it
    gained 12, as in nflverse. A timeout between those snaps is at the new spot.
    """
    if plays["season"][0] != 2012 or not {"drive.id", "start.possessionText"} <= set(plays.columns):
        return plays

    team = pl.col("start.team.id")
    spot = pl.col("start.yardsToEndzone")
    kind = pl.col("type.text")
    text = pl.col("text")
    blank = (spot == 0) & pl.col("start.possessionText").cast(pl.String).str.ends_with(" 0")
    timeout = (kind == "Timeout") & blank
    # Skip only the corroborated timeout. Backfilling a struct and reusing
    # its spot in with_columns panics on Polars 2.0 (Python 3.10 floor).
    drive = pl.col("drive.id")
    same = (drive == drive.shift(-1)) & (team == team.shift(-1))
    skip = timeout.shift(-1).fill_null(False)
    end = pl.when(skip).then(spot.shift(-2)).otherwise(spot.shift(-1))
    written = text.str.extract(r"\bcomplete to .+ for (\d+) yards\b", 1).cast(pl.Int32, strict=False)
    after_fg = (kind.shift(1) == "Field Goal Good") & (written == 80 - end)
    after_tb = (
        (kind.shift(1) == "Kickoff")
        & text.shift(1).str.contains(r"(?i)\btouchback\b")
        & (
            (text.str.contains(r"\bpass .+ incomplete to\b") & (end == 80))
            | (
                (kind == "Rush")
                & (text.str.extract(r"to the [A-Z]+(\d+)\b", 1).cast(pl.Int32, strict=False) == 100 - end)
            )
        )
    )
    repair = (
        blank
        & (pl.col("start.down") == 1)
        & (pl.col("start.distance") == 10)
        & (pl.col("drive.id") != pl.col("drive.id").shift(1))
        & same
        & (~skip | same.shift(-1))
        & end.is_between(51, 80)
        & (after_fg | after_tb)
    )
    plays = plays.with_columns(_repair=repair.fill_null(False))
    snap = pl.col("_repair")
    stop = timeout & snap.shift(1) & (team == team.shift(1)) & (pl.col("drive.id") == pl.col("drive.id").shift(1))
    home = team.cast(pl.Int32) == pl.col("homeTeamId").cast(pl.Int32)
    start = pl.when(snap).then(80).otherwise(end)
    return plays.with_columns(
        pl.when(snap | stop).then(start).otherwise(spot).alias("start.yardsToEndzone"),
        pl.when(snap | stop)
        .then(pl.when(home).then(100 - start).otherwise(start))
        .otherwise(pl.col("start.yardLine"))
        .alias("start.yardLine"),
        pl.when(snap | stop).then(end).otherwise(pl.col("end.yardsToEndzone")).alias("end.yardsToEndzone"),
        pl.when(snap | stop)
        .then(pl.when(home).then(100 - end).otherwise(end))
        .otherwise(pl.col("end.yardLine"))
        .alias("end.yardLine"),
        pl.when(snap).then(team).otherwise(pl.col("end.team.id")).alias("end.team.id"),
        pl.when(snap).then(80 - end).otherwise(pl.col("statYardage")).alias("statYardage"),
    ).drop("_repair")


def _fill_midfield_spot(plays: pl.DataFrame) -> pl.DataFrame:
    """Give a snap at the 50 its spot where ESPN sent 0 for it (2005).

    Midfield is on neither team's side, so ESPN leaves out the text naming one ("CHI 44"). In 2005 it also sent 0 for
    ``yardLine`` and ``yardsToEndzone``, on some 30 snaps in 20 games. Read as it stands, 0 is
    the goal line for the away offense and, turned round, 100 for the home one, and an incompletion there cost 7.5
    points of EPA (2509180262475). A snap at any other spot names its side.

    A play from such a snap that gained nothing ends at the 50 too. Any other end at 0 is a score or a period's end.
    """
    if "start.possessionText" not in plays.columns:  # another feed adapted to this shape
        return plays
    at_midfield = (
        pl.col("start.down").is_between(1, 4)
        & (pl.col("start.distance") > 0)
        & (pl.col("start.yardsToEndzone") == 0)
        & (pl.col("start.yardLine") == 0)
        & pl.col("start.possessionText").is_null()
    ).fill_null(False)
    stayed = (
        at_midfield
        & (pl.col("statYardage") == 0)
        & pl.col("end.down").is_between(1, 4)
        & (pl.col("end.yardsToEndzone") == 0)
        & (pl.col("end.yardLine") == 0)
        & ~pl.col("type.text").is_in(punt_vec)
        & ~pl.col("scoringPlay").fill_null(False)
    ).fill_null(False)
    return plays.with_columns(
        pl.when(there).then(50).otherwise(pl.col(f"{side}.{spot}")).alias(f"{side}.{spot}")
        for side, there in (("start", at_midfield), ("end", stayed))
        for spot in ("yardLine", "yardsToEndzone")
    )


def _fill_goal_line_spot(plays: pl.DataFrame) -> pl.DataFrame:
    """Give a snap ESPN placed on a goal line ("1st & Goal at PIT 0") the spot its own yardage implies.

    No snap starts there. Williams ran 3 yards to his own 27 on 3111060230003, from the 24, and Cobb's 3-yard catch for
    a touchdown on 4005542074237 began at the 3. Read as they stand they cost -6.1 and 6.7 points of EPA. A run or pass
    whose end is on the same team's side of the count starts that many yards back; an offensive touchdown starts as far
    out as it gained. ESPN's distance is 0 on such a "& Goal" row, so it is read back from the next down.
    """
    if "start.possessionText" not in plays.columns:  # another feed adapted to this shape
        return plays
    c = pl.col
    gained = c("statYardage")
    on_the_line = (
        c("start.down").is_between(1, 4)
        & (c("start.yardsToEndzone") == 0)
        & (c("start.yardLine") == 0)
        & c("start.possessionText").cast(pl.String).str.ends_with(" 0")
        & ~c("type.text").is_in([*kickoff_vec, *punt_vec, *clock_stoppage_vec])
        & ~c("type.text").str.contains("(?i)field goal")
    ).fill_null(False)
    touchdown = c("type.text").is_in(["Passing Touchdown", "Rushing Touchdown"]) & c("scoringPlay")
    stayed = ~c("scoringPlay") & (c("start.team.id") == c("end.team.id")) & c("end.yardsToEndzone").is_between(1, 99)
    spot = pl.when(touchdown).then(gained).when(stayed).then(c("end.yardsToEndzone") + gained)
    plays = plays.with_columns(_spot=pl.when(on_the_line).then(spot)).with_columns(
        _spot=pl.when(c("_spot").is_between(1, 99)).then(c("_spot"))
    )
    next_down = (c("start.down").shift(-1) > c("start.down")) & (c("start.team.id").shift(-1) == c("start.team.id"))
    to_go = (
        pl.when(c("_spot").is_not_null() & (c("start.distance") == 0) & next_down)
        .then(pl.min_horizontal(c("start.distance").shift(-1) + gained, "_spot"))
        .otherwise(c("start.distance"))
    )
    # filled as _resolve_possession fills it next, so the two name the same offense
    offense = c("start.team.id").fill_null(strategy="forward").cast(pl.Int64, strict=False)
    home_offense = offense == c("homeTeamId").cast(pl.Int64, strict=False)
    return plays.with_columns(
        to_go.alias("start.distance"),
        pl.coalesce("_spot", "start.yardsToEndzone").alias("start.yardsToEndzone"),
        pl.when(c("_spot").is_null())
        .then(c("start.yardLine"))
        .when(home_offense)
        .then(100 - c("_spot"))
        .otherwise(c("_spot"))
        .alias("start.yardLine"),
    ).drop("_spot")


def _punt_line_of_scrimmage(init: dict) -> pl.Expr:
    # a punt a penalty wiped out is one whatever ESPN typed it (4016718372494, its own 14 read as 14 from the goal)
    wiped_punt = pl.col("penalty_no_play") & pl.col("text").str.contains(r"(?i)\bpunts -?\d+ yards?")
    return (
        pl.when(pl.col("type.text").is_in(punt_vec) | wiped_punt.fill_null(False))
        .then(
            pl.struct("text", "start.team.id").map_elements(
                lambda r: _nfl_punt_los(
                    r["text"],
                    "home" if r["start.team.id"] == init["homeTeamId"] else "away",
                    init["homeTeamAbbrev"],
                    init["awayTeamAbbrev"],
                ),
                return_dtype=pl.Int64,
            )
        )
        .otherwise(None)
    )


def _field_position(plays: pl.DataFrame, init: dict) -> pl.DataFrame:
    """Recover punt and incompletion spots before consulting the next snap."""
    punt_los = _punt_line_of_scrimmage(init)
    plays = (
        plays.with_columns(
            pl.when(pl.col("start.yardLine").is_null() == False)
            .then(pl.col("start.yardLine"))
            .otherwise(pl.col("start.yard"))
            .alias("start.yardLine"),
        )
        .with_columns(
            pl.when(pl.col("start.yardLine").is_null() == False)
            .then(pl.col("start.yardsToEndzone"))
            .otherwise(pl.col("start.yardLine"))
            .alias("start.yardsToEndzone"),
        )
        .with_columns(
            # ESPN's start.yardsToEndzone disagrees with its own yardLine on punts
            # (2024+ home punts carry the yardLine itself: JAX 22 -> 22, not 78) and on
            # 2016-2024 incompletions (a stale value). A punt's line of scrimmage comes
            # from its own text; an incompletion cannot move the ball, so its yardLine stands.
            pl.when(punt_los.is_not_null())
            .then(punt_los)
            .when((pl.col("type.text") == "Pass Incompletion").and_(pl.col("start.yard").is_not_null()))
            .then(pl.col("start.yard"))
            .otherwise(pl.col("start.yardsToEndzone"))
            .alias("start.yardsToEndzone"),
        )
        .with_columns(
            pl.when(pl.col("start.yardsToEndzone") == 0)
            .then(pl.col("start.yard"))
            .otherwise(pl.col("start.yardsToEndzone"))
            .alias("start.yardsToEndzone"),
            pl.when(pl.col("end.team.id") == pl.col("homeTeamId"))
            .then(pl.lit(100) - pl.col("end.yardLine"))
            .otherwise(pl.col("end.yardLine"))
            .alias("end.yard"),
        )
        .with_columns(
            pl.when((pl.col("type.text") == "Penalty").and_(pl.col("text").str.contains(r"(?i)declined")))
            .then(pl.col("start.yard"))
            .otherwise(pl.col("end.yard"))
            .alias("end.yard"),
        )
        .with_columns(
            pl.when(pl.col("end.yardLine").is_null() == False)
            .then(pl.col("end.yardsToEndzone"))
            .otherwise(pl.col("end.yard"))
            .alias("end.yardsToEndzone"),
            pl.when(
                (pl.col("start.distance") == 0).and_(pl.col("start.downDistanceText").str.contains(r"(?i)goal")),
            )
            .then(pl.col("start.yardsToEndzone"))
            .otherwise(pl.col("start.distance"))
            .alias("start.distance"),
        )
        .with_columns(
            pl.when((pl.col("type.text") == "Penalty").and_(pl.col("text").str.contains(r"(?i)declined")))
            .then(pl.col("start.yardsToEndzone"))
            .otherwise(pl.col("end.yardsToEndzone"))
            .alias("end.yardsToEndzone"),
        )
        .with_columns(
            # ESPN's end spot on an incompletion is as stale as its start (N6); the pass
            # gains nothing, so it ends at the corrected start, moved by any enforced penalty
            # and flipped to the defense's frame when a 4th down hands the ball over
            pl.when(pl.col("type.text") == "Pass Incompletion")
            .then(
                pl.struct("text", "start.yardsToEndzone", "start.down", "start.team.id")
                .map_elements(
                    lambda r: _nfl_incompletion_end_y2e(
                        r["text"],
                        r["start.yardsToEndzone"],
                        r["start.down"],
                        "home" if r["start.team.id"] == init["homeTeamId"] else "away",
                        init["homeTeamAbbrev"],
                        init["awayTeamAbbrev"],
                    ),
                    return_dtype=pl.Int64,
                )
                .fill_null(pl.col("end.yardsToEndzone")),
            )
            .otherwise(pl.col("end.yardsToEndzone"))
            .alias("end.yardsToEndzone"),
        )
    )
    return plays.drop("_timeout_pool").pipe(_end_spot_from_next_snap).pipe(_end_state_of_newest_play)


def _scoring_play_types(plays: pl.DataFrame) -> pl.DataFrame:
    """Correct conversion labels and replayed kicks before normalizing other outcomes."""
    if "scoringType.displayName" in plays.columns:
        plays = plays.with_columns(
            # 4016716971348 is explicitly a Safety, and "Team Safety" in
            # the text, despite a field-goal scoringType. Keep the play type.
            pl.when(
                (pl.col("scoringType.displayName") == "Field Goal")
                & ~((pl.col("type.text") == "Safety") & (pl.col("text") == "Team Safety")).fill_null(False)
            )
            .then(pl.lit("Field Goal Good"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        ).with_columns(
            pl.when(pl.col("scoringType.displayName") == "Extra Point")
            .then(pl.lit("Extra Point Good"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
    # 4007917071455 is a scoring summary filed as an unscored reception.
    # The raw score increases by seven and holds through the ensuing kickoff.
    # Require both the touchdown wording and the PAT before trusting the delta.
    if {"start.pos_team.id", "homeTeamId", "awayTeamId", "homeScore", "awayScore", "scoringPlay", "text"} <= set(
        plays.columns
    ):
        home, away, offense = pl.col("homeScore"), pl.col("awayScore"), pl.col("start.pos_team.id")
        home_points = (offense == pl.col("homeTeamId")) & (home.diff() == 7) & (away.diff() == 0)
        away_points = (offense == pl.col("awayTeamId")) & (away.diff() == 7) & (home.diff() == 0)
        scored = (
            (pl.col("type.text") == "Pass Reception")
            & ~pl.col("scoringPlay")
            & pl.col("text").str.contains(r" Pass From .+ for \d+ Yrds? .+ extra point is GOOD\b")
            & (home_points | away_points)
            & (home == home.shift(-1))
            & (away == away.shift(-1))
            & pl.col("type.text").shift(-1).is_in(kickoff_vec)
        ).fill_null(False)
        plays = plays.with_columns(
            pl.when(scored).then(pl.lit("Passing Touchdown")).otherwise(pl.col("type.text")).alias("type.text"),
            scoringPlay=pl.col("scoringPlay") | scored,
        )
    return plays


def _normalize_nfl_outcomes(plays: pl.DataFrame) -> pl.DataFrame:
    """Reconcile successful conversions, sack fumbles and erased snaps before scoring."""
    return (
        plays.with_columns(
            # ESPN omitted the type on four standalone conversion rows.
            # Only fill a missing type on an explicit successful score.
            pl.when(
                pl.col("type.text").is_null()
                & pl.col("scoringPlay")
                & pl.col("text").str.strip_chars_end().str.ends_with("Defensive PAT Conversion")
            )
            .then(pl.lit("Defensive 2pt Conversion"))
            .when(
                pl.col("type.text").is_null()
                & pl.col("scoringPlay")
                & pl.col("text").str.contains(r"TWO-POINT CONVERSION ATTEMPT\. .* pass .* ATTEMPT SUCCEEDS\.$")
            )
            .then(pl.lit("Two-Point Conversion Good"))
            .when(pl.col("type.text").is_null())
            .then(pl.lit("Unknown"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                pl.col("type.text")
                .str.to_lowercase()
                .str.contains("(?i)extra point")
                .and_(pl.col("type.text").str.to_lowercase().str.contains("(?i)no good")),
            )
            .then(pl.lit("Extra Point Missed"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            pl.when(
                pl.col("type.text")
                .str.to_lowercase()
                .str.contains("(?i)extra point")
                .and_(pl.col("type.text").str.to_lowercase().str.contains("(?i)blocked")),
            )
            .then(pl.lit("Extra Point Missed"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # --- ESPN type 80, "Sack Opp Fumble Recovery" (N37) ----
            # New in 2025 (84 rows in 2025, 17 so far in 2026) and emitted by the
            # Shield adapter too. The string is in *none* of the play-type vectors
            # -- not turnover_vec, not end_change_vec, not the pass/rush/sack lists
            # -- so the row was neither a turnover nor a possession change: the end
            # state stayed with the offense that had just lost the ball and the EPA
            # sign flip never fired (3 of the first 5 gave the offense POSITIVE EPA,
            # e.g. +3.71 where nflfastR has -5.48). Fold it into the three types
            # ESPN already uses for the same three outcomes -- 9 / 39 / 29 -- so every
            # downstream branch is the one that is already exercised. Possession
            # comes from the feed (``end.team.id``), not from the type, so a type-80
            # row the offense recovers itself stays the offense's play.
            pl.when(pl.col("type.text") == "Sack Opp Fumble Recovery")
            .then(
                pl.when(pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
                .then(pl.lit("Fumble Recovery (Own)"))
                .when(pl.col("scoringPlay") == True)  # noqa: E712
                .then(pl.lit("Fumble Return Touchdown"))
                .otherwise(pl.lit("Fumble Recovery (Opponent)")),
            )
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(
            # ESPN typed 99% of the wiped-out snaps that were run "Penalty" in 2005-2013 but 12% in 2021-2024, so the rest counted
            # as carries, attempts, sacks and plays. ``orig_play_type`` keeps ESPN's type. A safety the foul gave
            # ("enforced in End Zone, SAFETY - No Play") keeps its type: it scored. One it took back doesn't.
            pl.when(
                pl.col("penalty_no_play")
                & ~pl.col("type.text").is_in(clock_stoppage_vec)
                & ~((pl.col("type.text") == "Safety") & pl.col("scoringPlay").fill_null(False))
            )
            .then(pl.lit("Penalty"))
            .otherwise(pl.col("type.text"))
            .alias("type.text"),
        )
        .with_columns(_type_of_flagged_play().alias("type.text"))
        # ESPN's "Blocked Field Goal" keeps its type: relabeled "Extra Point Missed"
        # it scored as a missed PAT (EPA -0.92) instead of the turnover it is, and
        # the "Blocked Field Goal Touchdown" relabel below never fired.
    )


def _credit_pass_and_rush(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            rush_player=_legacy_rush_name(),
            # --- QB Names -----
            pass_player=pl.when(
                (pl.col("pass") == True)
                .and_(pl.col("sack_vec") == False)
                .and_(pl.col("type.text") != "Passing Touchdown"),
            )
            .then(
                pl.col("text")
                .str.extract(
                    r"(?i)(.{0,30} )pass |(?i)(.{0,30} )sacked by|(?i)(.{0,30} )sacked for|(?i)(.{0,30} )incomplete|(?i)pass from (.{0,30} ) \( ",
                )
                .str.replace(r"(?i)pass |(?i) sacked by|(?i) sacked for|(?i) incomplete", ""),
            )
            .when(
                (pl.col("pass") == True)
                .and_(pl.col("sack_vec") == True)
                .and_(pl.col("type.text") != "Passing Touchdown"),
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)(.{0,30} )sacked by|(?i)(.{0,30} )sacked for")
                .str.replace(r"(?i)pass |(?i) sacked by|(?i) sacked for|(?i) incomplete", ""),
            )
            .when((pl.col("pass") == True).and_(pl.col("type.text") == "Passing Touchdown"))
            .then(
                pl.col("text")
                .str.extract(r"(?i)pass from(.+)")
                .str.replace(r"pass from", "")
                .str.replace(r" \((.+)\)", "")
                .str.replace(r" \,", ""),
            )
            .otherwise(None),
        )
        .pipe(_add_pass_names)
        .with_columns(
            receiver_player=pl.col("receiver_player")
            .str.replace(r"(?i) &", "")
            .str.replace(r"(?i)A&M", "")
            .str.replace(r"(?i) ST", "")
            .str.replace(r"(?i) GA", "")
            .str.replace(r"(?i) UL", "")
            .str.replace(r"(?i) FL", "")
            .str.replace(r"(?i) OH", "")
            .str.replace(r"(?i) NC", "")
            .str.replace(r'(?i) "', "")
            .str.replace(r"(?i) \\u00c9", "")
            .str.replace(r"(?i) fumbled,", "")
            .str.replace(r"(?i)\bthe (.+)", "")
            .str.replace(r"(?i)pass incomplete to", "")
            .str.replace(r"(?i)(.+)pass incomplete", "")
            .str.replace(r"(?i)pass incomplete", "")
            .str.replace(r"(?i) \((.+)\)", ""),
            # --- Sack Names -----
            sack_players=pl.when(
                (pl.col("sack") == True).or_((pl.col("fumble_vec") == True).and_(pl.col("pass") == True)),
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)sacked by(.+)")
                .str.replace(r"for (.+)", "")
                .str.replace(r"(.+) by ", "")
                .str.replace(r" at the (.+)", ""),
            )
            .otherwise(None),
        )
    )


def _credit_defenders_and_punts(play_df: pl.DataFrame) -> pl.DataFrame:
    return play_df.with_columns(
        sack_player1=pl.col("sack_players").str.replace(r"and (.+)", ""),
        sack_player2=pl.when(pl.col("sack_players").str.contains(r"and (.+)"))
        .then(pl.col("sack_players").str.replace(r"(.+) and", ""))
        .otherwise(None),
        # --- Interception Names -----
        interception_player=pl.when(pl.col("text").str.contains(r"Yd Interception Return"))
        .then(
            pl.col("text")
            .str.extract(
                r"(?i)(.{0,25} )\d{0,2} Yd Interception Return|(?i)(.{0,25} )\d{0,2} yd interception return",
            )
            .str.replace(r"return (.+)", "")
            .str.replace(r"(.+) intercepted", "")
            .str.replace(r"intercepted", "")
            .str.replace(r"Yd Interception Return", "")
            .str.replace(r"for a 1st down", "")
            .str.replace(r"(\d{1,2})", "")
            .str.replace(r"for a TD", "")
            .str.replace(r"at the (.+)", "")
            .str.replace(r" by ", ""),
        )
        .when(
            (
                (pl.col("type.text") == "Interception Return").or_(
                    pl.col("type.text") == "Interception Return Touchdown",
                )
            ).and_(pl.col("pass") == True),
        )
        .then(pl.col("text").str.extract(r"(?i)intercepted (.+)"))
        .otherwise(None),
        # --- Pass Breakup Players ----
        pass_breakup_player=pl.when(pl.col("pass") == True)
        .then(
            pl.col("text")
            .str.extract(r"(?i)broken up by (.+)")
            .str.replace(r"(.+) broken up by", "")
            .str.replace(r"broken up by", "")
            .str.replace(r"Penalty(.+)", "")
            .str.replace(r"SOUTH FLORIDA", "")
            .str.replace(r"WEST VIRGINIA", "")
            .str.replace(r"MISSISSIPPI ST", "")
            .str.replace(r"CAMPBELL", "")
            .str.replace(r"COASTL CAROLINA", ""),
        )
        .otherwise(None),
        # --- Punter Names ----
        punter_player=pl.when(pl.col("type.text").str.contains("Punt"))
        .then(
            pl.col("text")
            .str.extract(r"(?i)(.{0,30}) punt|(?i)Punt by (.{0,30})")
            .str.replace(r"(?i) punt", "")
            .str.replace(r"(?i) for\b(.+)", "")
            .str.replace(r"(?i)Punt by ", "")
            .str.replace(r"(?i)\((.+)\)", "")
            .str.replace(r"(?i) returned \d+", "")
            .str.replace(r"(?i) returned", "")
            .str.replace(r"(?i) no return", ""),
        )
        .otherwise(None),
        # --- Punt Returner Names ----
        punt_return_player=pl.when(pl.col("type.text").str.contains("Punt"))
        .then(
            pl.col("text")
            .str.extract(
                r"(?i), (.{0,25}) returns|(?i)fair catch by (.{0,25})|(?i), returned by (.{0,25})|(?i)yards by (.{0,30})|(?i) return by (.{0,25})",
            )
            .str.replace(r"(?i), ", "")
            .str.replace(r"(?i) returns", "")
            .str.replace(r"(?i) returned", "")
            .str.replace(r"(?i) return", "")
            .str.replace(r"(?i)fair catch by", "")
            .str.replace(r"(?i) at (.+)", "")
            .str.replace(r"(?i) for (.+)", "")
            .str.replace(r"(?i)(.+) by ", "")
            .str.replace(r"(?i) to (.+)", "")
            .str.replace(r"(?i)\((.+)\)", ""),
        )
        .otherwise(None),
        # --- Punt Blocker Names ----
        punt_block_player=pl.when(pl.col("type.text").str.contains("Punt"))
        .then(
            pl.col("text")
            .str.extract(r"(?i)punt blocked by (.{0,25})|(?i)blocked by(.+)")
            .str.replace(r"punt blocked by |for a(.+)", "")
            .str.replace(r"blocked by(.+)", "")
            .str.replace(r"blocked(.+)", "")
            .str.replace(r" for\b(.+)", "")
            .str.replace(r",(.+)", "")
            .str.replace(r"punt blocked by |for a(.+)", ""),
        )
        .otherwise(None),
    )


def _credit_kick_returns(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            punt_block_player=pl.when(pl.col("type.text").str.contains(r"(?i)yd return of blocked punt"))
            .then(
                pl.col("text")
                .str.extract(r"(?i)(.+) yd return of blocked")
                .str.replace(r"(?i)blocked|(?i)Blocked", "")
                .str.replace(r"(?i)\d+", "")
                .str.replace(r"(?i)yd return of", ""),
            )
            .otherwise(pl.col("punt_block_player")),
            # --- Punt Block Returner Names ----
            punt_block_return_player=pl.when(
                (pl.col("type.text").str.contains(r"Punt"))
                .and_(pl.col("text").str.contains(r"(?i)blocked"))
                .and_(pl.col("text").str.contains(r"(?i)return")),
            )
            .then(pl.col("text").str.extract(r"(?i)(.+) return"))
            .otherwise(None),
        )
        .with_columns(
            punt_block_return_player=pl.struct("punt_block_player", "punt_block_return_player").map_elements(
                lambda cols: (
                    cols["punt_block_return_player"]
                    .replace(r"(?i)(.+)blocked by", "")
                    .replace(str(pl.format(r"(?i)blocked by {}", cols["punt_block_player"])), "")
                    if cols["punt_block_return_player"] is not None
                    else None
                ),
                return_dtype=pl.Utf8,
            ),
        )
        .with_columns(
            punt_block_return_player=pl.col("punt_block_return_player")
            .str.replace(r"(?i)return(.+)", "")
            .str.replace(r"(?i)return", "")
            .str.replace(r"for a TD(.+)|for a SAFETY(.+)", "")
            .str.replace(r"(?i)blocked by ", "")
            .str.replace(r", ", ""),
            # --- Kickoff Names ----
            kickoff_player=pl.when(pl.col("type.text").str.contains(r"(?i)kickoff"))
            .then(
                pl.col("text")
                .str.extract(r"(?i)(.{0,25}) kickoff|(.{0,25}) on-side")
                .str.replace(r"(?i) on-side| kickoff", ""),
            )
            .otherwise(None),
            # --- Kickoff Returner Names ----
            kickoff_return_player=pl.when(pl.col("type.text").str.contains(r"(?i)ickoff"))
            .then(
                pl.col("text")
                .str.extract(
                    r"(?i), (.{0,25}) return|(?i), (.{0,25}) fumble|(?i)returned by (.{0,25})|(?i)touchback by (.{0,25})",
                )
                .str.replace(r", ", "")
                .str.replace(r"(?i) return|(?i) fumble|(?i) returned by|(?i) for |(?i)touchback by ", "")
                .str.replace(r"\((.+)\)(.+)", ""),
            )
            .otherwise(None),
            # --- Field Goal Kicker Names ----
            fg_kicker_player=pl.when(pl.col("type.text").str.contains(r"(?i)Field Goal"))
            .then(
                pl.col("text")
                .str.extract(
                    r"(?i)(.{0,25} )\d{0,2} yd field goal|(?i)(.{0,25} )\d{0,2} yd fg|(?i)(.{0,25} )\d{0,2} yard field goal",
                )
                .str.replace(r"(?i) Yd Field Goal|(?i)Yd FG |(?i)yd FG|(?i) yd FG", "")
                .str.replace(r"(\d{1,2})", ""),
            )
            .otherwise(None),
            # --- Field Goal Blocker Names ----
            fg_block_player=pl.when(pl.col("type.text").str.contains(r"(?i)Field Goal"))
            .then(
                pl.col("text")
                .str.extract(r"(?i)blocked by (.{0,25})")
                .str.replace(r",(.+)", "")
                .str.replace(r"blocked by ", "")
                .str.replace(r"  (.)+", ""),
            )
            .otherwise(None),
            # --- Field Goal Returner Names ----
            fg_return_player=pl.when(
                (pl.col("type.text").str.contains(r"(?i)Field Goal"))
                .and_(pl.col("text").str.contains(r"(?i)blocked by|missed"))
                .and_(pl.col("text").str.contains(r"(?i)return")),
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)  (.+)")
                .str.replace(r"(?i),(.+)", "")
                .str.replace(r"(?i)return ", "")
                .str.replace(r"(?i)returned ", "")
                .str.replace(r"(?i) for (.+)", "")
                .str.replace(r"(?i) for (.+)", ""),
            )
            .otherwise(None),
        )
    )


def _credit_fumbles(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        play_df.with_columns(
            fg_return_player=pl.when(
                (pl.col("type.text").is_in(["Missed Field Goal Return", "Missed Field Goal Return Touchdown"])),
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)(.+)return")
                .str.replace(r"(?i) return", "")
                .str.replace(r"(?i)(.+),", ""),
            )
            .otherwise(pl.col("fg_return_player")),
            # --- Fumble Recovery Names ----
            fumble_player=pl.when(pl.col("text").str.contains(r"(?i)fumble"))
            .then(
                pl.col("text")
                .str.extract(r"(?i)(.{0,25} )fumble|(?i)(.{0,25} )fumble")
                .str.replace(r"(?i) fumble(.+)", "")
                .str.replace(r"(?i)fumble", "")
                .str.replace(r"(?i) yds", "")
                .str.replace(r"(?i) yd", "")
                .str.replace(r"(?i)yardline", "")
                .str.replace(r"(?i) yards|(?i) yard|(?i)for a TD|(?i)or a safety", "")
                .str.replace(r"(?i) for ", "")
                .str.replace(r"(?i) a safety", "")
                .str.replace(r"(?i)r no gain", "")
                .str.replace(r"(?i)(.+)(\d{1,2})", "")
                .str.replace(r"(?i)(\d{1,2})", "")
                .str.replace(r", ", ""),
            )
            .otherwise(None),
        )
        .with_columns(
            fumble_player=pl.when(pl.col("type.text") == "Penalty").then(None).otherwise(pl.col("fumble_player")),
            # --- Forced Fumble Names ----
            fumble_forced_player=pl.when(
                (pl.col("text").str.contains(r"(?i)fumble")).and_(pl.col("text").str.contains(r"(?i)forced by")),
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)forced by(.{0,25})")
                .str.replace(r"(?i)(.+)forced by", "")
                .str.replace(r"(?i)forced by", "")
                .str.replace(r"(?i), recove(.+)", "")
                .str.replace(r"(?i), re(.+)", "")
                .str.replace(r"(?i), fo(.+)", "")
                .str.replace(r"(?i), r", "")
                .str.replace(r"(?i), ", ""),
            )
            .otherwise(None),
        )
        .with_columns(
            fumble_forced_player=pl.when(pl.col("type.text") == "Penalty")
            .then(None)
            .otherwise(pl.col("fumble_forced_player")),
            # --- Fumble Recovered Names ----
            fumble_recovered_player=pl.when(
                (pl.col("text").str.contains(r"(?i)fumble")).and_(pl.col("text").str.contains(r"(?i)recovered by")),
            )
            .then(
                pl.col("text")
                .str.extract(r"(?i)recovered by(.{0,30})")
                .str.replace(r"(?i)for a 1ST down", "")
                .str.replace(r"(?i)for a 1st down", "")
                .str.replace(r"(?i)(.+)recovered", "")
                .str.replace(r"(?i)(.+) by", "")
                .str.replace(r"(?i), recove(.+)", "")
                .str.replace(r"(?i), re(.+)", "")
                .str.replace(r"(?i)a 1st down", "")
                .str.replace(r"(?i) a 1st down", "")
                .str.replace(r"(?i), for(.+)", "")
                .str.replace(r"(?i) for a", "")
                .str.replace(r"(?i) fo", "")
                .str.replace(r"(?i) , r", "")
                .str.replace(r"(?i), r", "")
                .str.replace(r"(?i)  (.+)", "")
                .str.replace(r"(?i) ,", "")
                .str.replace(r"(?i)penalty(.+)", "")
                .str.replace(r"(?i)for a 1ST down", ""),
            )
            .otherwise(None),
        )
        .with_columns(
            fumble_recovered_player=pl.when(pl.col("type.text") == "Penalty")
            .then(None)
            .otherwise(pl.col("fumble_recovered_player")),
        )
    )


def _credit_offense(play_df: pl.DataFrame) -> pl.DataFrame:
    return play_df.with_columns(
        # ESPN's NFL play text is nflfastR-style -- "(Shotgun) J.Goff pass
        # short left to A.St. Brown to DET 27 for 5 yards", "J.Gibbs up the
        # middle to DET 22 for 4 yards", "J.Hurts sacked at PHI 28 for -9
        # yards" -- so the CFB extractors above ("run for", ".{0,30} pass ")
        # return null for every rusher, and a formation-prefixed or
        # sentence-tail string for passers and receivers. Where the NFL
        # grammar matches it wins; the CFB/legacy value is the fallback.
        rush_player=_nfl_rush_name(),
        pass_player=pl.when(pl.col("pass") == True)
        .then(
            pl.coalesce(
                # the scoring-summary "X Pass From Y for N Yrds" names the
                # touchdown's passer; a two-point clause after it may name
                # another "Q pass to", so the anchored shape is read first
                _abbreviated_name(_NFL_LEGACY_PASSER_RE3),
                pl.col("text").str.replace(_NFL_MIDDLE_INITIAL_RE, "$1 ").str.extract(_NFL_PASSER_RE, 1),
                _abbreviated_name(_NFL_LEGACY_PASSER_RE),
                # "X Pass From Y": X caught it, so he is never read as the passer
                pl.when(~pl.col("text").str.contains(" Pass From ", literal=True)).then(
                    _abbreviated_name(_NFL_LEGACY_PASSER_RE2)
                ),
                _abbreviated_name(_NFL_TAGGED_PASSER_RE),
                pl.col("pass_player"),
            ),
        )
        .otherwise(pl.col("pass_player")),
        # The legacy receiver chain leaves the "X Yd pass from Y" touchdown
        # form null (its first branch matches and extracts nothing), so a
        # null receiver on a non-sack, non-interception pass is retried;
        # the deliberate nulls on sacks stay null. An interception's intended
        # receiver ("intended for X INTERCEPTED") is the play's receiver, as in
        # nflverse: he is charged the target.
        receiver_player=pl.when(
            (pl.col("pass") == True).and_(pl.col("text").str.contains(_NFL_INTENDED_RE)),
        )
        .then(pl.col("text").str.extract(_NFL_INTENDED_RE, 1))
        .when(
            (pl.col("pass") == True).and_(
                pl.col("receiver_player").is_not_null()
                # "... for 3 yards, TOUCHDOWN. TWO-POINT CONVERSION ATTEMPT. M.Ryan is sacked." is no sack
                | (
                    (pl.col("type.text") == "Passing Touchdown")
                    & pl.col("text").str.contains(r"(?s)TWO-POINT CONVERSION ATTEMPT.*sacked")
                )
            ),
        )
        .then(
            pl.coalesce(
                pl.col("text").str.extract(_NFL_REVERSED_RECEIVER_RE, 1),
                _abbreviated_name(_NFL_LEGACY_RECEIVER_RE3),
                pl.col("text").str.replace(_NFL_DIRECT_SNAP_RE, "").str.extract(_NFL_RECEIVER_RE, 1),
                _abbreviated_name(_NFL_LEGACY_RECEIVER_RE2),
                _abbreviated_name(_NFL_TAGGED_RECEIVER_RE),
                # the chain's value still carries its trailing space here
                pl.when(pl.col("receiver_player").str.strip_chars().str.contains(_NFL_NAME_SHAPED)).then(
                    pl.col("receiver_player")
                ),
            ),
        )
        .when(
            (pl.col("pass") == True)
            .and_(pl.col("sack_vec") == False)
            .and_(pl.col("int") == False)
            .and_(pl.col("text").str.contains(_NFL_YARDS_WORD + r" (?:TD )?[Pp]ass [Ff]rom ")),
        )
        .then(_abbreviated_name(_NFL_LEGACY_RECEIVER_RE))
        .when((pl.col("pass") == True).and_(pl.col("text").str.contains(r" Pass From ")))
        .then(_abbreviated_name(_NFL_LEGACY_RECEIVER_RE3))
        .otherwise(pl.col("receiver_player")),
    )


def _fumbler_from_text() -> pl.Expr:
    return (
        pl.when((pl.col("fumble_vec") == True) | _muffed_punt())
        .then(
            pl.coalesce(
                pl.col("text").str.extract(_NFL_FUMBLER_RE, 1),
                _abbreviated_name(_NFL_TAGGED_FUMBLER_RE),
                pl.when(pl.col("sack") == True).then(pl.col("pass_player")).otherwise(None),
                # an interception's "T.Lewis to TEN 44 for 8 yards. FUMBLES" is the
                # returner's fumble, not the intended receiver's
                pl.when(pl.col("int").fill_null(False) == True)
                .then(pl.col("text").str.extract(_NFL_INTERCEPTOR_RE, 1))
                .when(pl.col("pass") == True)
                .then(pl.col("receiver_player"))
                .otherwise(None),
                pl.when(pl.col("rush") == True).then(pl.col("rush_player")).otherwise(None),
                pl.when(pl.col("fumble_vec") == True).then(_pre_fumble_carrier()),
                # the first pass's 25-character window, only when it reads as a name (a return's
                # "... (C.Griffin). FUMBLES (C.Griffin)" leaves "(C.Griffin).", the forcer)
                pl.when(pl.col("fumble_player").str.strip_chars().str.contains("^" + _NFL_NAME))
                .then(pl.col("fumble_player"))
                .otherwise(None),
            ),
        )
        # no fumble in the ruling that stands (a reversed one): no fumbler either
        .otherwise(None)
    )


def _credit_defense(play_df: pl.DataFrame) -> pl.DataFrame:
    return play_df.with_columns(
        # Defense / special teams, NFL grammar first, CFB extractor as fallback.
        sack_player1=pl.when(pl.col("sack") == True)
        .then(
            pl.coalesce(
                pl.col("text").str.extract(_NFL_SACK_SPLIT_1_RE, 1),
                pl.col("text").str.extract(_NFL_SACK_SOLO_RE, 1),
                pl.col("sack_player1"),
            ),
        )
        .otherwise(pl.col("sack_player1")),
        sack_player2=pl.when(pl.col("sack") == True)
        .then(pl.coalesce(pl.col("text").str.extract(_NFL_SACK_SPLIT_2_RE, 1), pl.col("sack_player2")))
        .otherwise(pl.col("sack_player2")),
        interception_player=pl.coalesce(
            pl.col("text").str.extract(_NFL_INTERCEPTOR_RE, 1),
            _abbreviated_name(_NFL_LEGACY_INTERCEPTOR_RE),
            _abbreviated_name(_NFL_TAGGED_INTERCEPTOR_RE),
            pl.col("interception_player"),
        ),
        pass_breakup_player=pl.when(pl.col("type.text") == "Pass Incompletion")
        .then(pl.coalesce(pl.col("text").str.extract(_NFL_PAREN_NAME_RE, 1), pl.col("pass_breakup_player")))
        .otherwise(pl.col("pass_breakup_player")),
        fumble_forced_player=pl.coalesce(
            pl.col("text").str.extract(_NFL_FUMBLE_FORCED_RE, 1),
            pl.col("fumble_forced_player"),
        ),
        fumble_recovered_player=pl.coalesce(
            pl.col("text").str.extract(_NFL_RECOVERED_BY_RE, 1),
            # "FUMBLES (X), and recovers at DAL 29": the carrier kept it
            pl.when(pl.col("text").str.contains(r"(?:FUMBLES|MUFFS catch)[^.]*, and recovers"))
            .then(pl.col("text").str.extract(_NFL_FUMBLER_RE, 1))
            .otherwise(None),
            _abbreviated_name(_NFL_TAGGED_RECOVERER_RE),
            pl.col("fumble_recovered_player"),
        ),
        # a muffed punt is nflverse's fumble (its fumbled_1 is the muffer); a muffed kickoff is not, and
        # fumble_vec counts neither (on a punt, a muff the receivers keep would read as a lost fumble)
        fumble_player=_fumbler_from_text(),
        # the short return-touchdown text names the returner only: the first pass's "(.+) punt" window reads
        # him as the punter or kicker, so the name is left to the participants
        punter_player=pl.when(pl.col("text").str.contains(_NFL_LEGACY_PUNT_RETURN_YDS_RE))
        .then(None)
        .otherwise(
            pl.coalesce(
                pl.col("text").str.extract(_NFL_PUNTER_RE, 1),
                _abbreviated_name(_NFL_TAGGED_PUNTER_RE),
                pl.col("punter_player"),
            )
        ),
        punt_block_player=pl.coalesce(
            pl.col("text").str.extract(_NFL_PUNT_BLOCK_RE, 1),
            pl.col("punt_block_player"),
        ),
        punt_return_player=pl.when(pl.col("punt") == True)
        .then(
            pl.coalesce(
                pl.col("text").str.extract(_NFL_PUNT_RETURNER_RE, 1),
                pl.col("text").str.extract(_NFL_FAIR_CATCH_RE, 1),
                _abbreviated_name(_NFL_TAGGED_PUNT_RETURNER_RE),
                _abbreviated_name(_NFL_LEGACY_PUNT_RETURNER_RE),
                pl.col("punt_return_player"),
            ),
        )
        .otherwise(pl.col("punt_return_player")),
        kickoff_player=pl.when(pl.col("text").str.contains(_NFL_LEGACY_KICK_RETURN_YDS_RE))
        .then(None)
        .otherwise(pl.coalesce(pl.col("text").str.extract(_NFL_KICKER_RE, 1), pl.col("kickoff_player"))),
        kickoff_return_player=pl.when(pl.col("kickoff_play") == True)
        .then(
            pl.coalesce(
                pl.col("text").str.extract(_NFL_KICK_RETURNER_RE, 1),
                _abbreviated_name(_NFL_TAGGED_KICK_RETURNER_RE),
                _abbreviated_name(_NFL_LEGACY_KICK_RETURNER_RE),
                pl.col("kickoff_return_player"),
            ),
        )
        .otherwise(pl.col("kickoff_return_player")),
        fg_kicker_player=pl.coalesce(
            pl.col("text").str.extract(_NFL_FG_KICKER_RE, 1),
            _abbreviated_name(_NFL_LEGACY_FG_KICKER_RE),
            _abbreviated_name(_NFL_TAGGED_FG_KICKER_RE),
            pl.col("fg_kicker_player"),
        ),
        fg_block_player=pl.coalesce(pl.col("text").str.extract(_NFL_FG_BLOCK_RE, 1), pl.col("fg_block_player")),
        xp_kicker_player_name=pl.coalesce(
            pl.col("text").str.extract(_NFL_XP_KICKER_RE, 1),
            _abbreviated_name(_NFL_LEGACY_XP_KICKER_RE),
            _abbreviated_name(_NFL_TAGGED_XP_KICKER_RE),
        ),
    )


def _credit_pass_breakups(play_df: pl.DataFrame) -> pl.DataFrame:
    return play_df.with_columns(
        # An incompletion with a named defender is a pass defensed (nflfastR's
        # pass_defense_1); the CFB feed spells it "broken up by", the NFL feed
        # does not.
        pass_breakup=(pl.col("pass_breakup") == True).or_(
            (pl.col("type.text") == "Pass Incompletion").and_(pl.col("pass_breakup_player").is_not_null()),
        ),
    )


def _publish_player_names(play_df: pl.DataFrame) -> pl.DataFrame:
    play_df = play_df.with_columns(
        ## Extract player names
        passer_player_name=pl.col("pass_player").str.strip_chars(),
        rusher_player_name=_aborted_snap_carrier().str.strip_chars(),
        # "Aborted. D.Brees FUMBLES at NO 23 ... pass incomplete left" (400874717109) leaves a club's code
        receiver_player_name=pl.when(~pl.col("receiver_player").str.contains(r"^\s*[A-Z]{2,3}\s*$")).then(
            pl.col("receiver_player").str.strip_chars()
        ),
        sack_player_name=pl.col("sack_player1").str.strip_chars(),
        sack_player_name2=pl.col("sack_player2").str.strip_chars(),
        pass_breakup_player_name=pl.col("pass_breakup_player").str.strip_chars(),
        interception_player_name=pl.col("interception_player").str.strip_chars(),
        fg_kicker_player_name=pl.col("fg_kicker_player").str.strip_chars(),
        fg_block_player_name=pl.col("fg_block_player").str.strip_chars(),
        fg_return_player_name=pl.col("fg_return_player").str.strip_chars(),
        kickoff_player_name=pl.col("kickoff_player").str.strip_chars(),
        kickoff_return_player_name=pl.col("kickoff_return_player").str.strip_chars(),
        punter_player_name=pl.col("punter_player").str.strip_chars(),
        punt_block_player_name=pl.col("punt_block_player").str.strip_chars(),
        punt_return_player_name=pl.col("punt_return_player").str.strip_chars(),
        punt_block_return_player_name=pl.col("punt_block_return_player").str.strip_chars(),
        # a return's fumbler is its returner: "B.Witherspoon to JAX 28 for 20 yards (C.Griffin). FUMBLES"
        fumble_player_name=pl.coalesce(
            pl.col("fumble_player"),
            pl.when(pl.col("fumble_vec") == True).then(pl.coalesce("kickoff_return_player", "punt_return_player")),
        ).str.strip_chars(),
        fumble_forced_player_name=pl.col("fumble_forced_player").str.strip_chars(),
        fumble_recovered_player_name=pl.col("fumble_recovered_player").str.strip_chars(),
    ).drop(
        [
            "rush_player",
            "receiver_player",
            "pass_player",
            "sack_player1",
            "sack_player2",
            "pass_breakup_player",
            "interception_player",
            "punter_player",
            "fg_kicker_player",
            "fg_block_player",
            "fg_return_player",
            "kickoff_player",
            "kickoff_return_player",
            "punt_return_player",
            "punt_block_player",
            "punt_block_return_player",
            "fumble_player",
            "fumble_forced_player",
            "fumble_recovered_player",
        ],
    )
    # "C. Garner" (2001-03) is the C.Garner of the same game's tackles
    names = pl.col("^.+_player_name2?$").str.replace(r"^([A-Z])\. ([A-Z])", "${1}.${2}")
    return play_df.with_columns(names)


def _nfl_join_qbr(play_df: pl.DataFrame, passer_box: pl.DataFrame) -> pl.DataFrame:
    qbs_list = passer_box["passer_player_name"].to_list()

    pass_qbr_box = play_df.filter(
        (pl.col("athlete_name").is_not_null() == True)
        & (pl.col("scrimmage_play") == True)
        & (pl.col("athlete_name").is_in(qbs_list)),
    )

    def wmean(x: str, w: str) -> pl.Expr:
        # A QB with no play of a type has no weight: 0/0 would be NaN, which the booster reads as missing. The
        # trainer replaced that empty group with 0 (cfb_qbr@9ef6010 qbr_xgb.R:81-85, replace_na); any other NaN
        # still propagates.
        return pl.when(pl.col(w).sum() > 0).then((pl.col(x) * pl.col(w)).sum() / pl.col(w).sum()).otherwise(0.0)

    pass_qbr = (
        _group_totals(
            pass_qbr_box,
            ["pos_team", "athlete_name"],
            qbr_epa=wmean("qbr_epa", "weight"),
            sack_epa=wmean("sack_epa", "sack_weight"),
            pass_epa=wmean("pass_epa", "pass_weight"),
            rush_epa=wmean("rush_epa", "rush_weight"),
            pen_epa=wmean("pen_epa", "pen_weight"),
            spread=(pl.col("start.pos_team_spread").first()),
        )
        .fill_null(0.0)
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )

    dtest_qbr = DMatrix(pass_qbr[qbr_vars], feature_names=list(qbr_vars))
    qbr_result = qbr_model.predict(dtest_qbr)
    pass_qbr = pass_qbr.with_columns(exp_qbr=pl.lit(qbr_result))
    return passer_box.join(
        pass_qbr,
        left_on=["passer_player_name", "pos_team"],
        right_on=["athlete_name", "pos_team"],
    )


def _nfl_team_penalized_box(play_df: pl.DataFrame) -> pl.DataFrame:
    return (
        _nfl_enforced_fouls(play_df)
        .filter(pl.col("penalized_team").is_not_null())
        .group_by(["penalized_team"])
        .agg(
            penalties=pl.len(),
            penalty_yards=pl.col("penalty_yards_signed").abs().sum(),  # the 2002-2004 signs are arbitrary
        )
        .rename({"penalized_team": "pos_team"})
        .with_columns(pos_team=pl.col("pos_team").cast(pl.Int32))
    )


class NFLPlayProcess:
    """Process ESPN NFL play-by-play feeds into a tidy game-level dictionary.

    Wraps the ESPN ``summary`` endpoint (or a local JSON dump) and pipes the
    result through a chain of feature-engineering steps -- down/distance,
    play-type flags, EPA, WPA, QBR, drive aggregation, and an advanced
    box score. Use ``run_processing_pipeline()`` for the full feature set
    or ``run_cleaning_pipeline()`` for a lighter clean.

    Args:
        gameId (int): ESPN ``event`` id (e.g. ``401671801``).
        raw (bool): If ``True``, ``espn_nfl_pbp()`` returns the ESPN payload
            untouched. If ``False`` (default), it normalizes keys.
        path_to_json (str): Directory containing ``{gameId}.json`` for the
            ``nfl_pbp_disk()`` flow (offline replay).
        return_keys (list[str] | None): If supplied, ``run_processing_pipeline``
            returns only the listed keys from the result dict.
        snap_clocks (dict[int, tuple[int, str]] | None): The NFL feed's clock at the snap,
            ``{play_id: (qtr, "MM:SS")}`` (nflverse ``play_id``, ``qtr`` and ``time``). From 2014 on
            ESPN stamps a scoring play with the clock at its end; this gives its start columns the
            snap clock. Without it, only plays whose own text leads with the clock are corrected.

    Example:
        End-to-end pipeline against the live ESPN endpoint::

            from sportsdataverse.nfl import NFLPlayProcess
            proc = NFLPlayProcess(gameId=401671801)
            proc.espn_nfl_pbp()
            result = proc.run_processing_pipeline()
            len(result["plays"])

        Offline replay from a JSON dump::

            proc = NFLPlayProcess(gameId=401671801, path_to_json="./pbp_dump")
            proc.nfl_pbp_disk()
            cleaned = proc.run_cleaning_pipeline()

        Subset the return payload::

            proc = NFLPlayProcess(gameId=401671801, return_keys=["plays", "boxscore"])
            proc.espn_nfl_pbp()
            slim = proc.run_processing_pipeline()
            sorted(slim.keys())  # ['boxscore', 'plays']

        See Also:
            * `nflverse`_ -- full data ecosystem (R + Python)
            * `nflfastR`_ -- R sister package for NFL PBP

        .. _nflverse: https://nflverse.nflverse.com
        .. _nflfastR: https://www.nflfastr.com
    """

    gameId = 0
    # logger = None
    ran_pipeline = False
    ran_cleaning_pipeline = False
    raw = False
    path_to_json: str | os.PathLike[str] = "/"
    return_keys = None

    source: str

    def __init__(
        self,
        gameId: str | int = 0,
        raw: bool = False,
        path_to_json: str | os.PathLike[str] = "/",
        return_keys: list[str] | None = None,
        **kwargs: object,
    ) -> None:
        self.gameId = int(gameId)
        # self.logger = logger
        self.ran_pipeline = False
        self.ran_cleaning_pipeline = False
        # The enriched polars frame the pipeline produced, kept alongside the
        # list-of-dicts ``plays_json`` for consumers that re-aggregate windows
        # (Game on Paper's ?span= boxes filter it and re-run create_box_score).
        self.plays_frame = None
        # ESPN's per-play participants (``espn_nfl_play_participants``): the live
        # path fetches them to overwrite the text-extracted names and ids; pass
        # ``participants=`` (a frame) to inject, or ``join_participants=False`` to
        # skip the network fetch (offline reprocessing, the offline test suite).
        self.participants = kwargs.get("participants")
        self.join_participants = bool(kwargs.get("join_participants", True))
        # ``odds_override=`` (the CFB twin's contract): a dict with gameSpread,
        # overUnder, homeFavorite, gameSpreadAvailable that replaces the
        # pickcenter / core-odds cascade -- the offline path's way to supply a
        # closing line (nflverse spread_line / total_line) for a stored game.
        odds_override = kwargs.get("odds_override")
        if odds_override is not None:
            if not isinstance(odds_override, dict):
                raise ValueError(
                    "odds_override must be a dict with keys {gameSpread, overUnder, homeFavorite, gameSpreadAvailable}",
                )
            required = {"gameSpread", "overUnder", "homeFavorite", "gameSpreadAvailable"}
            missing = required.difference(odds_override)
            if missing:
                raise ValueError(f"odds_override is missing required keys: {sorted(missing)}")
            odds_override = {
                "gameSpread": float(odds_override["gameSpread"]),
                "overUnder": float(odds_override["overUnder"]),
                "homeFavorite": bool(odds_override["homeFavorite"]),
                "gameSpreadAvailable": bool(odds_override["gameSpreadAvailable"]),
            }
        self.odds_override = odds_override
        self.odds_source: str | None = None
        self.snap_clocks: dict[int, tuple[int, str]] | None = kwargs.get("snap_clocks")  # type: ignore[assignment]
        self.raw = raw
        self.path_to_json = path_to_json
        self.return_keys = return_keys

    def espn_nfl_pbp(self, summary: dict | None = None, **kwargs: object) -> dict:
        """espn_nfl_pbp() - Pull the game by id. Data from API endpoints: `nfl/playbyplay`, `nfl/summary`

        Args:
            summary (dict, optional): A previously fetched ESPN summary payload. When given, no
                request is made -- the offline path for committed raw libraries -- and the
                pipeline joins participants only if ``participants=`` was passed at
                construction (it never fetches them, nor a roster, for a supplied summary).
            game_id (int): Unique game_id, can be obtained from nfl_schedule().

        Returns:
            Dict: Dictionary of game data with keys - "gameId", "plays", "boxscore", "header", "broadcasts",
             "videos", "playByPlaySource", "standings", "leaders", "timeouts", "homeTeamSpread", "overUnder",
             "pickcenter", "againstTheSpread", "odds", "predictor", "winprobability", "espnWP",
             "gameInfo", "season"

        Example:
            Standard normalized payload::

                from sportsdataverse.nfl import NFLPlayProcess
                proc = NFLPlayProcess(gameId=401220403)
                payload = proc.espn_nfl_pbp()
                sorted(payload.keys())[:5]

            Raw ESPN passthrough (no key normalization)::

                proc_raw = NFLPlayProcess(gameId=401220403, raw=True)
                espn_dump = proc_raw.espn_nfl_pbp()

            Chain into the full processing pipeline::

                proc = NFLPlayProcess(gameId=401220403)
                proc.espn_nfl_pbp()
                result = proc.run_processing_pipeline()
        """
        pbp_txt: dict = {"timeouts": {}}
        self._offline = summary is not None
        # the pipeline writes into the payload (header home/away, ...): never the caller's dict
        summary = copy.deepcopy(summary)
        if summary is not None and self.participants is None:
            # a supplied summary is the offline path: the pipeline must not reach
            # the network for participants (or a roster) unless they were passed in
            self.join_participants = False
        if summary is None:
            cache_buster = int(time.time() * 1000)
            # summary endpoint for pickcenter array
            summary_url = (
                f"https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event={self.gameId}&{cache_buster}"
            )
            summary = _download_json(download, summary_url, **kwargs)
        incoming_keys_expected = _NFL_SUMMARY_KEYS
        dict_keys_expected = _NFL_SUMMARY_DICT_KEYS
        # array_keys_expected = [
        #     "leaders",
        #     "broadcasts",
        #     "pickcenter",
        #     "againstTheSpread",
        #     "odds",
        #     "winprobability",
        #     "scoringPlays",
        #     "videos",
        # ]
        if self.raw == True:
            logging.debug(f"{self.gameId}: raw nfl_pbp data requested, returning keys: {summary.keys()}")
            # reorder keys in raw format, appending empty keys which are defined later to the end
            pbp_json = {}
            for k in incoming_keys_expected:
                if k in summary.keys():
                    pbp_json[k] = summary[k]
                else:
                    pbp_json[k] = {} if k in dict_keys_expected else []
            return pbp_json

        logging.debug(f"{self.gameId}: full nfl_pbp data requested, returning keys: {summary.keys()}")
        for k in incoming_keys_expected:
            if k in summary.keys():
                pbp_txt[k] = summary[k]
            else:
                pbp_txt[k] = {} if k in dict_keys_expected else []
        for k in [
            "scoringPlays",
            "standings",
            "videos",
            "broadcasts",
            "pickcenter",
            "againstTheSpread",
            "odds",
            "predictor",
            "winprobability",
            "gameInfo",
            "leaders",
            "drives",
        ]:
            if k in summary.keys():
                pbp_txt[k] = summary[k]
            else:
                pbp_txt[k] = {} if k in dict_keys_expected else []
        for k in ["news", "shop"]:
            pbp_txt.pop(f"{k}", None)
        self.json = pbp_txt

        return self.json

    def nfl_pbp_disk(self) -> dict:
        """Load a previously-saved ESPN payload from ``{path_to_json}/{gameId}.json``.

        Use this to replay an old game offline without hitting the ESPN
        endpoint -- handy for snapshot-driven tests and reproducible
        feature engineering. Sections a verbatim ESPN summary leaves out (``videos``, ...) get the defaults
        :meth:`espn_nfl_pbp` gives them. As with ``CFBPlayProcess.cfb_pbp_disk``, the run is fully offline only
        with ``join_participants=False`` and ``odds_override``: a summary with fewer than two pickcenter
        providers otherwise asks the odds endpoint (``espn_nfl_pbp(summary=)`` implies both).

        Returns:
            Dict: The parsed JSON content with the default sections; also stored on ``self.json``.

        Example:
            Replay a dump on disk::

                from sportsdataverse.nfl import NFLPlayProcess
                proc = NFLPlayProcess(gameId=401220403, path_to_json="./pbp_dump")
                proc.nfl_pbp_disk()
                result = proc.run_processing_pipeline()
        """
        with open(os.path.join(self.path_to_json, f"{self.gameId}.json"), encoding="utf-8") as json_file:
            pbp_txt = json.load(json_file)
        # every key the file has is kept; a verbatim ESPN summary's absent sections get the defaults
        # espn_nfl_pbp() gives them, as CFBPlayProcess.cfb_pbp_disk does
        defaults: dict = {k: {} if k in _NFL_SUMMARY_DICT_KEYS else [] for k in _NFL_SUMMARY_KEYS}
        self.json = {**defaults, **pbp_txt}
        return self.json

    def nfl_pbp_json(self, **kwargs: object) -> dict | None:
        """Return the JSON payload currently attached to this :class:`NFLPlayProcess` instance.

        ``espn_nfl_pbp()`` (live, or ``summary=`` offline) and ``nfl_pbp_disk()``
        attach the payload; this returns it unchanged.

        Returns:
            dict | None: The attached payload (``self.json``); ``None`` before one is attached.

        Example:
            Read back the payload a fetch attached::

                from sportsdataverse.nfl import NFLPlayProcess
                proc = NFLPlayProcess(gameId=401220403)
                proc.espn_nfl_pbp()
                payload = proc.nfl_pbp_json()
        """
        return getattr(self, "json", None)

    def __helper_nfl_pbp_drives(self, pbp_txt: dict) -> dict:
        pbp_txt, init = self.__helper_nfl_pbp(pbp_txt)

        pbp_txt["plays"] = pl.DataFrame()
        # negotiating the drive meta keys into columns after unnesting drive plays
        # concatenating the previous and current drives categories when necessary
        if (
            "drives" in pbp_txt.keys()
            and _summary_header(pbp_txt).get("competitions")[0].get("playByPlaySource") != "none"
        ):
            pbp_txt = self.__helper_nfl_pbp_features(pbp_txt, init)
        else:
            pbp_txt["drives"] = {}
        return pbp_txt

    def __helper_nfl_pbp_features(self, pbp_txt: dict, init: dict) -> dict:
        order: dict[int, int] = {}
        if getattr(self, "source", "espn") == "espn":  # another feed adapted to this shape numbers its own plays
            pbp_txt["drives"], order = _drop_refiled_plays(pbp_txt["drives"], self.gameId)
        pbp_txt["plays"] = _flatten_drives(pbp_txt["drives"], current_last=False)
        # pandas stores an int column with any missing cell as float64 (a Fox-adapted or sparse game);
        # down/distance are Int64 in the published schema, and polars 2.0's is_in([3, 4]) raises on
        # Float64 instead of coercing.
        pbp_txt["plays"] = pbp_txt["plays"].with_columns(
            pl.col(c).cast(pl.Int64)
            for c in ("start.down", "start.distance", "end.down", "end.distance")
            if pbp_txt["plays"].schema.get(c, pl.Null).is_float()
        )
        pbp_txt["timeouts"] = {
            init["homeTeamId"]: {"1": [], "2": [], "OT": []},
            init["awayTeamId"]: {"1": [], "2": [], "OT": []},
        }

        logging.debug(f"{self.gameId}: plays_df length - {len(pbp_txt['plays'])}")
        if len(pbp_txt["plays"]) == 0:
            return pbp_txt
        if (len(pbp_txt["plays"]) < 50) and (
            _summary_header(pbp_txt).get("competitions")[0].get("status").get("type").get("completed") == True
        ):
            logging.debug(f"{self.gameId}: appear to be too few plays ({len(pbp_txt['plays'])}) for a completed game")
            return pbp_txt
        if (len(pbp_txt["plays"]) > 500) and (
            _summary_header(pbp_txt).get("competitions")[0].get("status").get("type").get("completed") == True
        ):
            logging.debug(f"{self.gameId}: appear to be too many plays ({len(pbp_txt['plays'])}) for a completed game")
            return pbp_txt
        plays = _materialize_play_fields(pbp_txt["plays"])
        plays = _stamp_game_context(plays, init, self.gameId, _summary_header(pbp_txt))
        plays = _order_by_game_clock(plays, order)
        plays = _deduplicate_drive_plays(plays)
        if getattr(self, "source", "espn") == "espn":
            plays = _scoring_snap_clock(plays, self.gameId, self.snap_clocks)
            plays = _repair_legacy_drive_starts(plays)
        pbp_txt["drives"] = _repair_drive_payload(pbp_txt["drives"], plays)

        plays = _fill_goal_line_spot(_fill_midfield_spot(plays))
        plays = _resolve_possession(plays, init)
        opening_kicker = _opening_kicker(plays)
        plays = _timeout_counts(plays, init, pbp_txt["timeouts"])
        plays = _end_clock_and_timeouts(plays, opening_kicker)
        plays = _field_position(plays, init)
        pbp_txt["firstHalfKickoffTeamId"] = opening_kicker
        pbp_txt["plays"] = _normalize_nfl_outcomes(_scoring_play_types(plays))
        return pbp_txt

    def __helper_nfl_pbp(self, pbp_txt: dict) -> tuple[dict, dict]:
        # ESPN's summary endpoint intermittently returns a payload with no
        # `header.competitions` (transient gap / a game not yet ingested).
        # Short-circuit with a clear, catchable NoDataError *before* pickcenter
        # resolution (which would otherwise make a fallback odds network hop) and
        # before the deep `KeyError: 'competitions'` in __helper_nfl_game_data.
        # Local import so the error class doesn't leak into the package namespace
        # (it is not a public wrapper) and trip the codegen autodoc/parsed gates.
        from sportsdataverse.errors import NoDataError

        if not ((pbp_txt.get("header") or {}).get("competitions") or []):
            raise NoDataError(
                f"ESPN summary for game {self.gameId} has no header.competitions; cannot build play-by-play.",
            )
        init = self.__helper_nfl_pickcenter(pbp_txt)
        return self.__helper_nfl_game_data(pbp_txt, init)

    def __helper__nflverse_odds_information__(
        self, season: int | None = None
    ) -> tuple[float, float, bool, bool] | None:
        """nflverse's line for this game, ``(gameSpread, overUnder, homeFavorite, True)``, or ``None``.

        ESPN carries no line for most games before 2012 (none of 28 sampled 2009 and 2011 games), and the
        default it leaves -- home by 2.5 -- then drives the spread-aware WP. nflverse's schedule
        (``load_nfl_schedule``, keyed by ESPN game id) has the line for every game since 1999. Its
        ``spread_line`` is the home margin, positive when home is favored, the convention ``homeTeamSpread``
        uses. A failed fetch, an unknown ``season``, or a game nflverse lacks, keeps the default. The
        season's schedule is read once per process (``_nflverse_schedule``), not once per game.
        """
        if season is None:
            return None
        try:
            from sportsdataverse.nfl.shield_pbp.to_espn_summary import _nflverse_schedule

            schedule = _nflverse_schedule((int(season),))
            if schedule is None:
                return None
            row = schedule.filter(pl.col("espn").cast(pl.Utf8) == str(self.gameId))
        except Exception as e:  # noqa: BLE001 -- no line is the documented default, as before this fallback
            logger.warning("%s: nflverse schedule fetch failed (%r); keeping the default line", self.gameId, e)
            return None
        if row.height == 0 or row["spread_line"][0] is None:
            return None
        spread = float(row["spread_line"][0])
        total = row["total_line"][0]
        return (abs(spread), float(total) if total is not None else 55.5, spread >= 0, True)

    def __helper__espn_nfl_odds_information__(self) -> tuple[float, float, bool, bool]:
        """Fetch pre-game spread/total from ESPN's modern core odds endpoint.

        Returns ``(gameSpread, overUnder, homeFavorite, gameSpreadAvailable)``.
        Mirrors the CFB equivalent — the legacy ``pickcenter`` array on the
        summary endpoint trends toward empty for recent games, so this
        restores the data path via the ``sports.core.api.espn.com`` v2 odds
        collection. Falls back to defaults ``(2.5, 55.5, True, False)`` on
        empty / error / decode failure to preserve pre-existing
        caller-visible behavior.
        """
        cache_buster = int(time.time() * 1000)
        odds_url = (
            f"https://sports.core.api.espn.com/v2/sports/football/leagues/"
            f"nfl/events/{self.gameId}/competitions/{self.gameId}/"
            f"odds?limit=100&{cache_buster}"
        )
        try:
            odds = _download_json(download, odds_url)
        except Exception as e:
            logger.warning(
                "%s: odds fetch failed (%r); falling back to defaults",
                self.gameId,
                e,
            )
            return (2.5, 55.5, True, False)

        items = odds.get("items", []) if isinstance(odds, dict) else []
        if not items:
            return (2.5, 55.5, True, False)

        # Prefer ESPN BET when present; the items array is sorted by
        # provider.id, so the first index is provider-dependent. Falling
        # back to items[0] preserves the legacy ordering when no explicit
        # match is found.
        espn_bet = next(
            (
                it
                for it in items
                if isinstance(it, dict) and (it.get("provider") or {}).get("name", "").lower() == "espn bet"
            ),
            items[0],
        )

        spread_raw = espn_bet.get("spread") if isinstance(espn_bet, dict) else None
        ou_raw = espn_bet.get("overUnder") if isinstance(espn_bet, dict) else None
        home_odds = (espn_bet.get("homeTeamOdds") or {}) if isinstance(espn_bet, dict) else {}
        home_fav_raw = home_odds.get("favorite")

        gameSpreadAvailable = spread_raw is not None
        gameSpread = float(spread_raw) if spread_raw is not None else 2.5
        overUnder = float(ou_raw) if ou_raw is not None else 55.5
        homeFavorite = bool(home_fav_raw) if home_fav_raw is not None else True
        return (gameSpread, overUnder, homeFavorite, gameSpreadAvailable)

    def __helper_nfl_pickcenter(self, pbp_txt: dict) -> dict:
        # Spread definition
        if (o := getattr(self, "odds_override", None)) is not None:
            self.gameSpread = o["gameSpread"]
            self.overUnder = o["overUnder"]
            self.homeFavorite = o["homeFavorite"]
            self.gameSpreadAvailable = o["gameSpreadAvailable"]
            self.odds_source = "injected"
            return {
                "gameSpread": self.gameSpread,
                "overUnder": self.overUnder,
                "homeFavorite": self.homeFavorite,
                "gameSpreadAvailable": self.gameSpreadAvailable,
            }
        offline = getattr(self, "_offline", False)
        n_pick = len(pbp_txt.get("pickcenter", []))
        # offline (a supplied summary): the summary's own pickcenter is the only
        # odds source, so one provider is enough and an empty array means the
        # documented defaults, never a request
        pickcenter = None
        if n_pick > 1 or (offline and n_pick >= 1):
            pickcenter = pd.json_normalize(data=pbp_txt, record_path="pickcenter")
            pickcenter = pickcenter.sort_values(by=["provider.id"])

        @_overload
        def _first(column: str, default: float) -> float: ...

        @_overload
        def _first(column: str, default: None) -> float | None: ...

        def _first(column: str, default: float | None) -> float | None:
            """The first provider's non-null ``column`` (``provider.id`` order), else ``default``.

            One value, not the shape-(1,) ndarray ``.values[0]`` gave: the callers cast it to a Python scalar so
            the payload's odds are a valid (JSON-safe) ``odds_override`` (the CFB twin's C-M19). An all-null
            column no longer raises IndexError (C-NF-10(b)).
            """
            if pickcenter is None or column not in pickcenter.columns:
                return default
            values = pickcenter[column].dropna()
            return values.iloc[0] if len(values) else default

        # a pickcenter whose providers carry no spread is no spread: it takes the path below
        if pickcenter is not None and _first("spread", None) is not None:
            homeFavorite = bool(_first("homeTeamOdds.favorite", True))
            gameSpread = float(_first("spread", 2.5))
            overUnder = float(_first("overUnder", 55.0))
            gameSpreadAvailable = True
            self.odds_source = "summary_pickcenter"
            # self.logger.info(f"Spread: {gameSpread}, home Favorite: {homeFavorite}, ou: {overUnder}")
        else:
            # Cascade: legacy `pickcenter` array empty (true for many recent
            # NFL games on ESPN's summary endpoint). Try the modern core
            # odds endpoint before silently defaulting — otherwise every
            # play inherits `(2.5, 55.0, True)` and corrupts downstream
            # WPA/EP signals.
            (
                gameSpread,
                overUnder,
                homeFavorite,
                gameSpreadAvailable,
            ) = (2.5, 55.5, True, False) if offline else self.__helper__espn_nfl_odds_information__()
            self.odds_source = "core_odds_api" if gameSpreadAvailable else "default"
            if not gameSpreadAvailable and not offline:
                nflverse_odds = self.__helper__nflverse_odds_information__(
                    (pbp_txt.get("header") or {}).get("season", {}).get("year")
                )
                if nflverse_odds is not None:
                    gameSpread, overUnder, homeFavorite, gameSpreadAvailable = nflverse_odds
                    self.odds_source = "nflverse_schedule"
        self.gameSpread = gameSpread
        self.overUnder = overUnder
        self.homeFavorite = homeFavorite
        self.gameSpreadAvailable = gameSpreadAvailable
        return {
            "gameSpread": gameSpread,
            "overUnder": overUnder,
            "homeFavorite": homeFavorite,
            "gameSpreadAvailable": gameSpreadAvailable,
        }

    def __helper_nfl_game_data(self, pbp_txt: dict, init: dict) -> tuple[dict, dict]:
        pbp_txt["timeouts"] = {}
        pbp_txt["teamInfo"] = pbp_txt["header"]["competitions"][0]
        pbp_txt["season"] = pbp_txt["header"]["season"]
        pbp_txt["playByPlaySource"] = pbp_txt["header"]["competitions"][0]["playByPlaySource"]
        pbp_txt["boxscoreSource"] = pbp_txt["header"]["competitions"][0]["boxscoreSource"]
        pbp_txt["gameSpreadAvailable"] = init["gameSpreadAvailable"]
        pbp_txt["gameSpread"] = init["gameSpread"]
        pbp_txt["homeFavorite"] = init["homeFavorite"]
        pbp_txt["homeTeamSpread"] = np.where(
            init["homeFavorite"] == True,
            abs(init["gameSpread"]),
            -1 * abs(init["gameSpread"]),
        )
        pbp_txt["overUnder"] = init["overUnder"]
        # Home and Away identification variables
        if pbp_txt["header"]["competitions"][0]["competitors"][0]["homeAway"] == "home":
            pbp_txt["header"]["competitions"][0]["home"] = pbp_txt["header"]["competitions"][0]["competitors"][0][
                "team"
            ]
            homeTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["id"])
            homeTeamMascot = _team_mascot(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"])
            homeTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["location"])
            homeTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["abbreviation"])
            homeTeamNameAlt = re.sub("Stat(.+)", "St", homeTeamName)
            pbp_txt["header"]["competitions"][0]["away"] = pbp_txt["header"]["competitions"][0]["competitors"][1][
                "team"
            ]
            awayTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["id"])
            awayTeamMascot = _team_mascot(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"])
            awayTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["location"])
            awayTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["abbreviation"])
            awayTeamNameAlt = re.sub("Stat(.+)", "St", awayTeamName)
        else:
            pbp_txt["header"]["competitions"][0]["away"] = pbp_txt["header"]["competitions"][0]["competitors"][0][
                "team"
            ]
            awayTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["id"])
            awayTeamMascot = _team_mascot(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"])
            awayTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["location"])
            awayTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][0]["team"]["abbreviation"])
            awayTeamNameAlt = re.sub("Stat(.+)", "St", awayTeamName)
            pbp_txt["header"]["competitions"][0]["home"] = pbp_txt["header"]["competitions"][0]["competitors"][1][
                "team"
            ]
            homeTeamId = int(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["id"])
            homeTeamMascot = _team_mascot(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"])
            homeTeamName = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["location"])
            homeTeamAbbrev = str(pbp_txt["header"]["competitions"][0]["competitors"][1]["team"]["abbreviation"])
            homeTeamNameAlt = re.sub("Stat(.+)", "St", homeTeamName)
        # The header's final score (null while the game is live): the only statement of the end
        # state that does not come from a play row, used to anchor the last row's score repair.
        for side in ("home", "away"):
            comp: dict = next(
                (c for c in pbp_txt["header"]["competitions"][0]["competitors"] if c.get("homeAway") == side), {}
            )
            score = str(comp.get("score") or "")
            completed = (pbp_txt["header"]["competitions"][0].get("status") or {}).get("type", {}).get(
                "completed"
            ) is True
            setattr(self, f"{side}FinalScore", int(score) if completed and score.isdigit() else None)
        init["homeTeamId"] = homeTeamId
        init["homeTeamMascot"] = homeTeamMascot
        init["homeTeamName"] = homeTeamName
        init["homeTeamAbbrev"] = homeTeamAbbrev
        init["homeTeamNameAlt"] = homeTeamNameAlt
        init["awayTeamId"] = awayTeamId
        init["awayTeamMascot"] = awayTeamMascot
        init["awayTeamName"] = awayTeamName
        init["awayTeamAbbrev"] = awayTeamAbbrev
        init["awayTeamNameAlt"] = awayTeamNameAlt
        init["roof"] = self.roof = _nfl_roof(
            pbp_txt.get("gameInfo"),
            homeTeamAbbrev,
            (pbp_txt["header"].get("season") or {}).get("year"),
            pbp_txt["header"]["competitions"][0].get("neutralSite"),
        )
        self.homeTeamId = homeTeamId
        self.homeTeamMascot = homeTeamMascot
        self.homeTeamName = homeTeamName
        self.homeTeamAbbrev = homeTeamAbbrev
        self.homeTeamNameAlt = homeTeamNameAlt
        self.awayTeamId = awayTeamId
        self.awayTeamMascot = awayTeamMascot
        self.awayTeamName = awayTeamName
        self.awayTeamAbbrev = awayTeamAbbrev
        self.awayTeamNameAlt = awayTeamNameAlt
        return pbp_txt, init

    def __add_downs_data(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * id, drive_id, game_id
            * down, ydstogo (distance), game_half, period
        """
        play_df = play_df.sort(by="game_play_number")

        play_df = play_df.unique(
            subset=["text", "id", "type.text", "start.down", "sequenceNumber"],
            keep="last",
            maintain_order=True,
        )
        play_df = play_df.filter(
            (
                pl.col("type.text").str.contains("(?i)end of|(?i)coin toss|(?i)end period|(?i)wins toss")
                | _end_of_game_row()
            )
            == False,
        )
        # ESPN ends a returned kickoff (2014 on) and a missed field goal (before 2014) at down -1,
        # and the EP and WP models read that as no down at all: 401282817's return to the 17 scored
        # 0.79 where the 1st & 10 snapped there scores 1.83. An unscored play at -1 starts the next
        # possession at a first down (the CFB rewrite in cfb_pbp.py __add_downs_data; C-H5,
        # EX-1.1-c). A score keeps its -1 (a try or a kickoff follows, and the series and touchdown
        # logic read it), and so does a timeout: nflverse carries no media timeout and gives a team
        # timeout no down.
        stop = pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False)
        unscored = ~(pl.col("scoringPlay") == True).fill_null(False)
        no_down = (pl.col("end.down") == -1) & ~stop & unscored
        kickoff, punt, nxt, next_snap, kicker_recovers = _kickoff_next_snap(stop)
        # A missed field goal starts the other team's possession at a first down (the owner's
        # missed-field-goal model); its spot is set in __add_play_category_flags, once the kick's
        # line of scrimmage is final.
        missed_fg = _missed_fg_unblocked()
        first_down = no_down | (kickoff & unscored) | missed_fg
        # The first snap is 1st & 10, or 1st & goal inside the 10; ESPN's end distance on a return is
        # often stale (R810-1). A missed field goal's spot (set later) is never inside the 10.
        goal_to_go = pl.col("end.yardsToEndzone").is_between(1, 9) & ~missed_fg
        n = pl.col("_nxt").struct
        play_df = (
            play_df.with_columns(
                period=pl.col("period.number"),
                half=pl.when(pl.col("period.number") <= 2).then(1).otherwise(2),
            )
            .with_columns(_nxt=nxt)
            .with_columns(
                _first_down=first_down.fill_null(False),
                # ESPN's scoringPlay, not td_play (R963-5): a return touchdown ESPN left unscored ends at its
                # try, nflfastR's next play (261022011/1629, 271209034/1856). With td_play right on pre-2009
                # plain returns (task 2.28) the two gates differ only on such touchdowns and their tries (4 in
                # 950 games): summed |wpa - nflverse| 0.44 here, 0.58 on td_play; EPA is the same.
                _kick_spot=((kickoff | punt) & unscored & next_snap).fill_null(False),
                # read by calculate_epa (EP_end is the kicker's), dropped after it
                _kicker_recovers=kicker_recovers,
            )
            .with_columns(
                pl.when(pl.col("_kick_spot"))
                .then(pl.col("_nxt").struct.field("y2e"))
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
                pl.when(pl.col("_first_down")).then(1).otherwise(pl.col("end.down")).alias("end.down"),
                # the punt ends at the snap's clocks too (R963-3, R971-2); its down and distance already are
                # the snap's (_end_state_from_next_play, or the first down a -1 end down takes here)
                *(
                    pl.when(pl.col("_kick_spot") & punt).then(n.field(f)).otherwise(pl.col(c)).alias(c)
                    for f, c in (("clock", "end.TimeSecsRem"), ("adj", "end.adj_TimeSecsRem"))
                ),
            )
            .with_columns(
                pl.when(pl.col("_first_down"))
                .then(pl.when(goal_to_go).then(pl.col("end.yardsToEndzone")).otherwise(10))
                .otherwise(pl.col("end.distance"))
                .alias("end.distance"),
            )
            # _kick_spot is kept for the kickoff_tb re-spot in the EP block, which drops it.
            .drop("_nxt", "_first_down")
            .with_columns(
                lead_half=pl.col("half").shift(-1),
                lag_scoringPlay=pl.col("scoringPlay").shift(1),
            )
            .with_columns(
                pl.when(pl.col("lead_half").is_null()).then(2).otherwise(pl.col("lead_half")).alias("lead_half"),
                end_of_half=_ends_a_half(~stop),
                down_1=pl.col("start.down") == 1,
                down_2=pl.col("start.down") == 2,
                down_3=pl.col("start.down") == 3,
                down_4=pl.col("start.down") == 4,
                down_1_end=pl.col("end.down") == 1,
                down_2_end=pl.col("end.down") == 2,
                down_3_end=pl.col("end.down") == 3,
                down_4_end=pl.col("end.down") == 4,
            )
        )

        return play_df

    def __add_play_type_flags(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * Flags for fumbles, scores, kickoffs, punts, field goals
        """
        # --- Touchdown, Fumble, Special Teams flags -----------------
        play_df = (
            play_df.with_columns(_td_did_not_stand=_touchdown_did_not_stand(), _untyped_safety=_untyped_safety())
            .with_columns(
                scoring_play=pl.when(pl.col("type.text").is_in(scores_vec)).then(True).otherwise(False),
                td_play=(
                    pl.col("text").str.contains("(?i)touchdown|(?i)for a TD")
                    | pl.col("type.text").str.contains("Touchdown")
                )
                & ~pl.col("_td_did_not_stand"),
                touchdown=pl.col("type.text").str.contains("(?i)touchdown"),
                ## Portion of touchdown check for plays where touchdown is not listed in the play_type--
                td_check=pl.col("text").str.contains("(?i)touchdown"),
                # before 2009 a scored "Safety" row's text is often blank; ESPN also types a free kick
                # "Safety" (271223008/764, unscored), so the type counts only where ESPN scored it (task 2.28)
                # "SAFETY NULLIFIED by Penalty" is none, unless the foul gave one too (401872944609, 4011278942532)
                safety=pl.col("text").str.replace_all("(?i)safety nullified", "").str.contains("(?i)safety")
                | ((pl.col("type.text") == "Safety") & (pl.col("scoringPlay") == True))
                | pl.col("_untyped_safety"),
                # the ruling that stands: a fumble the replay reversed is no fumble (14 of 100 fumble texts, 2025-26)
                fumble_vec=_standing_ruling(pl.col("text")).str.contains("(?i)fumble"),
                # --- Kicks----
                kickoff_play=pl.col("type.text").is_in(kickoff_vec),
            )
            .with_columns(
                kickoff_tb=pl.when((pl.col("text").str.contains("(?i)touchback")).and_(pl.col("kickoff_play") == True))
                .then(True)
                .when((pl.col("text").str.contains("(?i)kickoff$")).and_(pl.col("kickoff_play") == True))
                .then(True)
                .otherwise(False),
                kickoff_onside=pl.when(
                    (pl.col("text").str.contains("(?i)on-side|(?i)onside|(?i)on side")).and_(
                        pl.col("kickoff_play") == True,
                    ),
                )
                .then(True)
                .otherwise(False),
                kickoff_oob=pl.when(
                    (pl.col("text").str.contains("(?i)out-of-bounds|(?i)out of bounds")).and_(
                        pl.col("kickoff_play") == True,
                    ),
                )
                .then(True)
                .otherwise(False),
                kickoff_fair_catch=pl.when(
                    (pl.col("text").str.contains("(?i)fair catch|(?i)fair caught")).and_(
                        pl.col("kickoff_play") == True,
                    ),
                )
                .then(True)
                .otherwise(False),
                kickoff_downed=pl.when((pl.col("text").str.contains("(?i)downed")).and_(pl.col("kickoff_play") == True))
                .then(True)
                .otherwise(False),
                kick_play=pl.col("text").str.contains("(?i)kick|(?i)kickoff"),
                kickoff_safety=pl.when(
                    (pl.col("text").str.contains("(?i)kickoff")).and_(
                        pl.col("safety") == True,
                        pl.col("type.text").is_in(["Blocked Punt", "Penalty"]) == False,
                    ),
                )
                .then(True)
                .otherwise(False),
                # --- Punts----
                punt=pl.col("type.text").is_in(punt_vec),
                punt_play=pl.col("text").str.contains("(?i)punt"),
            )
            .with_columns(
                punt_tb=pl.when((pl.col("text").str.contains("(?i)touchback")).and_(pl.col("punt") == True))
                .then(True)
                .otherwise(False),
                punt_oob=pl.when(
                    (pl.col("text").str.contains("(?i)out-of-bounds|(?i)out of bounds")).and_(pl.col("punt") == True),
                )
                .then(True)
                .otherwise(False),
                punt_fair_catch=pl.when(
                    (pl.col("text").str.contains("(?i)fair catch|(?i)fair caught")).and_(pl.col("punt") == True),
                )
                .then(True)
                .otherwise(False),
                punt_downed=pl.when((pl.col("text").str.contains("(?i)downed")).and_(pl.col("punt") == True))
                .then(True)
                .otherwise(False),
                punt_safety=pl.when((pl.col("text").str.contains("(?i)punt")).and_(pl.col("safety") == True))
                .then(True)
                .otherwise(False),
                punt_blocked=pl.when(
                    (pl.col("text").str.contains("(?i)blocked"))
                    .and_(pl.col("punt") == True)
                    # "Andre Roberts 55 Yrd Punt Return M.Prater extra point is Blocked": the try was, not the punt
                    .and_(~pl.col("text").str.contains(_NFL_LEGACY_PUNT_RETURN_YDS_RE)),
                )
                .then(True)
                .otherwise(False),
                penalty_safety=pl.when((pl.col("type.text").is_in(["Penalty"])).and_(pl.col("safety") == True))
                .then(True)
                .otherwise(False),
            )
        )

        return play_df

    def __add_rush_pass_flags(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * Rush, Pass, Sacks
        """
        # The ruling that stands says what the play was ("C.Wentz pass incomplete ... REVERSED. C.Wentz FUMBLES (Aborted)"
        # is a run).
        play_text = _play_text(pl.col("text"))
        play_df = (
            play_df.with_columns(
                # --- Pass/Rush----
                pl.when(
                    (pl.col("type.text") == "Rush")
                    .or_(pl.col("type.text") == "Rushing Touchdown")
                    .or_(
                        (
                            pl.col("type.text").is_in(
                                [
                                    "Safety",
                                    "Fumble Recovery (Opponent)",
                                    "Fumble Recovery (Opponent) Touchdown",
                                    "Fumble Recovery (Own)",
                                    "Fumble Recovery (Own) Touchdown",
                                    "Fumble Return Touchdown",
                                ],
                            )
                        ).and_(play_text.str.contains("run for")),
                    )
                    .or_(
                        (
                            pl.col("type.text").is_in(
                                [
                                    "Fumble Recovery (Opponent)",
                                    "Fumble Recovery (Opponent) Touchdown",
                                    "Fumble Recovery (Own)",
                                    "Fumble Recovery (Own) Touchdown",
                                    "Fumble Return Touchdown",
                                ],
                            )
                        )
                        .and_(play_text.str.contains(_NFL_FUMBLE_ROW_RUSH_RE))
                        .and_(play_text.str.contains(r" pass ") == False),
                    )
                    .or_(
                        (
                            pl.col("type.text").is_in(
                                [
                                    "Fumble",
                                    "Safety",
                                    "Fumble Recovery (Opponent)",
                                    "Fumble Recovery (Opponent) Touchdown",
                                    "Fumble Recovery (Own)",
                                    "Fumble Recovery (Own) Touchdown",
                                    "Fumble Return Touchdown",
                                ],
                            )
                        )
                        .and_(play_text.str.contains(_NFL_FUMBLE_ROW_RUN_RE))
                        .and_(play_text.str.replace(_NFL_AFTER_TD_RE, "").str.contains(_NFL_NOT_A_RUN_RE) == False),
                    ),
                )
                .then(True)
                .otherwise(False)
                .alias("rush"),
                pl.when(
                    (
                        pl.col("type.text").is_in(
                            [
                                "Pass Reception",
                                "Pass Completion",
                                "Passing Touchdown",
                                "Sack",
                                "Pass",
                                "Interception",
                                "Pass Interception",  # ESPN's type through 2014
                                "Pass Interception Return",
                                "Interception Return Touchdown",
                                "Pass Incompletion",
                                "Sack Touchdown",
                                "Interception Return",
                            ],
                        )
                    )
                    .or_((pl.col("type.text") == "Safety").and_(play_text.str.contains("(?i)sacked")))
                    # intentional grounding in the end zone: the throw counts as an attempt
                    .or_((pl.col("type.text") == "Safety").and_(play_text.str.contains(_NFL_SAFETY_PASS_RE)))
                    .or_((pl.col("type.text") == "Safety").and_(play_text.str.contains("pass complete")))
                    .or_(
                        (pl.col("type.text") == "Fumble Recovery (Own)").and_(
                            play_text.str.contains(r"pass complete|pass incomplete|pass intercepted"),
                        ),
                    )
                    .or_((pl.col("type.text") == "Fumble Recovery (Own)").and_(play_text.str.contains("(?i)sacked")))
                    .or_(
                        (pl.col("type.text") == "Fumble Recovery (Own) Touchdown").and_(
                            play_text.str.contains(r"pass complete|pass incomplete|pass intercepted"),
                        ),
                    )
                    .or_(
                        (pl.col("type.text") == "Fumble Recovery (Own) Touchdown").and_(
                            play_text.str.contains("(?i)sacked"),
                        ),
                    )
                    .or_(
                        (pl.col("type.text") == "Fumble Recovery (Opponent)").and_(
                            play_text.str.contains(r"pass complete|pass incomplete|pass intercepted"),
                        ),
                    )
                    .or_(
                        (pl.col("type.text") == "Fumble Recovery (Opponent)").and_(
                            play_text.str.contains("(?i)sacked"),
                        ),
                    )
                    .or_(
                        (
                            pl.col("type.text").is_in(
                                [
                                    "Fumble",
                                    "Fumble Recovery (Opponent)",
                                    "Fumble Recovery (Opponent) Touchdown",
                                    "Fumble Recovery (Own)",
                                    "Fumble Recovery (Own) Touchdown",
                                    "Fumble Return Touchdown",
                                ],
                            )
                        ).and_(
                            # the try after the score can be a pass too, and is not this play
                            play_text.str.replace(r"(?s)TWO-POINT CONVERSION ATTEMPT.*", "").str.contains(
                                _NFL_FUMBLE_ROW_PASS_RE
                            )
                        ),
                    )
                    .or_(
                        (pl.col("type.text") == "Fumble Recovery (Opponent) Touchdown").and_(
                            play_text.str.contains(r"pass complete|pass incomplete"),
                        ),
                    )
                    .or_(
                        (pl.col("type.text") == "Fumble Return Touchdown").and_(
                            play_text.str.contains(r"pass complete|pass incomplete"),
                        ),
                    )
                    .or_(
                        (pl.col("type.text") == "Fumble Return Touchdown").and_(play_text.str.contains("(?i)sacked")),
                    ),
                )
                .then(True)
                .otherwise(False)
                .alias("pass"),
            )
            .with_columns(
                # --- Sacks----
                sack_vec=pl.when(
                    (pl.col("type.text").is_in(["Sack", "Sack Touchdown"])).or_(
                        (
                            pl.col("type.text").is_in(
                                [
                                    "Fumble",
                                    "Fumble Recovery (Own)",
                                    "Fumble Recovery (Own) Touchdown",
                                    "Fumble Recovery (Opponent)",
                                    "Fumble Recovery (Opponent) Touchdown",
                                    "Fumble Return Touchdown",
                                ],
                            )
                        ).and_(play_text.str.contains("(?i)sacked"), pl.col("pass") == True),
                    ),
                )
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                pl.when(pl.col("sack_vec") == True).then(True).otherwise(pl.col("pass")).alias("pass"),
            )
        )

        return play_df

    def __add_team_score_variables(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * Team Score variables
            * Fix change of poss variables
        """
        # an untyped safety's 2 points are a score, not a feed error (task 2.28)
        scored = (play_df["scoringPlay"].fill_null(False) | play_df["_untyped_safety"]).to_list()
        texts = play_df["text"].to_list()
        # Reserve two for a safety that ESPN typed as a blocked punt or sack
        # before considering a later two-point try (2710210192661).
        kinds = (
            play_df.select(
                pl.when(pl.col("_untyped_safety"))
                .then(pl.lit("Safety"))
                # A touchdown erased by a penalty may still have scoringPlay
                # set (2712090092931). It cannot reserve six earlier points.
                .when(pl.col("_td_did_not_stand") & pl.col("type.text").str.contains("Touchdown"))
                .then(pl.lit(None))
                .otherwise(pl.col("type.text"))
            )
            .to_series()
            .to_list()
        )
        teams = play_df["start.pos_team.id"].to_list()
        periods = play_df["period.number"].to_list()
        clocks = play_df["start.TimeSecsRem"].to_list()

        def _repaired(side: str) -> pl.Series:
            column = play_df[f"{side}Score"]
            final = getattr(self, f"{side}FinalScore", None)
            team = play_df[f"{side}TeamId"][0] if play_df.height else None
            scores = _nfl_repair_scores(column.to_list(), scored, texts, final)
            scores = _defer_early_points(scores, kinds, teams, scored, texts, team, final, periods, clocks)
            return pl.Series(scores, dtype=column.dtype)

        play_df = (
            play_df.with_columns(
                pos_team=pl.col("start.pos_team.id"),
                def_pos_team=pl.col("start.def_pos_team.id"),
                # Install before the lags so every model sees the repaired margin.
                homeScore=_repaired("home"),
                awayScore=_repaired("away"),
            )
            .with_columns(
                is_home=pl.col("pos_team") == pl.col("homeTeamId"),
                # --- Team Score variables ------
                lag_homeScore=pl.col("homeScore").shift(1),
                lag_awayScore=pl.col("awayScore").shift(1),
            )
            .with_columns(
                lag_HA_score_diff=pl.col("lag_homeScore") - pl.col("lag_awayScore"),
                HA_score_diff=pl.col("homeScore") - pl.col("awayScore"),
            )
            .with_columns(
                net_HA_score_pts=pl.col("HA_score_diff") - pl.col("lag_HA_score_diff"),
                H_score_diff=pl.col("homeScore") - pl.col("lag_homeScore"),
                A_score_diff=pl.col("awayScore") - pl.col("lag_awayScore"),
            )
            .drop(["lag_homeScore", "lag_awayScore"])
            .with_columns(
                lag_homeScore=pl.col("homeScore").shift(1),
                lag_awayScore=pl.col("awayScore").shift(1),
            )
            .with_columns(
                lag_homeScore=pl.when(pl.col("lag_homeScore").is_null()).then(0).otherwise(pl.col("lag_homeScore")),
                lag_awayScore=pl.when(pl.col("lag_awayScore").is_null()).then(0).otherwise(pl.col("lag_awayScore")),
            )
            .with_columns(
                pl.when(pl.col("game_play_number") == 1)
                .then(0)
                .otherwise(pl.col("lag_homeScore"))
                .alias("start.homeScore"),
                pl.when(pl.col("game_play_number") == 1)
                .then(0)
                .otherwise(pl.col("lag_awayScore"))
                .alias("start.awayScore"),
                pl.col("homeScore").alias("end.homeScore"),
                pl.col("awayScore").alias("end.awayScore"),
                pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
                .then(pl.col("homeScore"))
                .otherwise(pl.col("awayScore"))
                .alias("pos_team_score"),
                pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
                .then(pl.col("awayScore"))
                .otherwise(pl.col("homeScore"))
                .alias("def_pos_team_score"),
            )
            .with_columns(
                pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("start.homeScore"))
                .otherwise(pl.col("start.awayScore"))
                .alias("start.pos_team_score"),
                pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("start.awayScore"))
                .otherwise(pl.col("start.homeScore"))
                .alias("start.def_pos_team_score"),
            )
            .with_columns(
                (pl.col("start.pos_team_score") - pl.col("start.def_pos_team_score")).alias("start.pos_score_diff"),
                pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
                .then(pl.col("end.homeScore"))
                .otherwise(pl.col("end.awayScore"))
                .alias("end.pos_team_score"),
                pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
                .then(pl.col("end.awayScore"))
                .otherwise(pl.col("end.homeScore"))
                .alias("end.def_pos_team_score"),
            )
            .with_columns(
                (pl.col("end.pos_team_score") - pl.col("end.def_pos_team_score")).alias("end.pos_score_diff"),
                pl.col("pos_team").shift(1).alias("lag_pos_team"),
            )
            .with_columns(
                pl.when(pl.col("lag_pos_team").is_null())
                .then(pl.col("pos_team"))
                .otherwise(pl.col("lag_pos_team"))
                .alias("lag_pos_team"),
                pl.col("pos_team").shift(-1).alias("lead_pos_team"),
                pl.col("pos_team").shift(-2).alias("lead_pos_team2"),
                (pl.col("pos_team_score") - pl.col("def_pos_team_score")).alias("pos_score_diff"),
            )
            .with_columns(
                pl.col("pos_score_diff").shift(1).alias("lag_pos_score_diff"),
            )
            .with_columns(
                pl.when(pl.col("lag_pos_score_diff").is_null())
                .then(0)
                .otherwise(pl.col("lag_pos_score_diff"))
                .alias("lag_pos_score_diff"),
            )
            .with_columns(
                pl.when(pl.col("lag_pos_team") == pl.col("pos_team"))
                .then(pl.col("pos_score_diff") - pl.col("lag_pos_score_diff"))
                .otherwise(pl.col("pos_score_diff") + pl.col("lag_pos_score_diff"))
                .alias("pos_score_pts"),
                pl.when((pl.col("kickoff_play") == True).and_(pl.col("lag_pos_team") == pl.col("pos_team")))
                .then(pl.col("lag_pos_score_diff"))
                .when((pl.col("kickoff_play") == True).or_(pl.col("lag_pos_team") != pl.col("pos_team")))
                .then(-1 * pl.col("lag_pos_score_diff"))
                .otherwise(pl.col("lag_pos_score_diff"))
                .alias("pos_score_diff_start"),
            )
            .with_columns(
                pl.when(pl.col("pos_score_diff_start").is_null() == True)
                .then(pl.col("pos_score_diff"))
                .otherwise(pl.col("pos_score_diff_start"))
                .alias("pos_score_diff_start"),
                # nflverse receive_2h_ko: a first-half play whose offense kicked the opening kickoff
                pl.when((pl.col("period") <= 2).and_(pl.col("start.pos_team.id") == pl.col("firstHalfKickoffTeamId")))
                .then(True)
                .otherwise(False)
                .alias("start.pos_team_receives_2H_kickoff"),
                pl.when((pl.col("period") <= 2).and_(pl.col("end.pos_team.id") == pl.col("firstHalfKickoffTeamId")))
                .then(True)
                .otherwise(False)
                .alias("end.pos_team_receives_2H_kickoff"),
                pl.when(pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
                .then(False)
                .otherwise(True)
                .alias("change_of_poss"),
            )
            .with_columns(
                pl.when(pl.col("change_of_poss").is_null() == True)
                .then(False)
                .otherwise(pl.col("change_of_poss"))
                .alias("change_of_poss"),
            )
        )

        return play_df

    def __add_new_play_types(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * Fix play types
        """
        # --------------------------------------------------
        ruling = _play_text(pl.col("text"))
        untold_pick = pl.col("type.text").is_in(["Pass Interception", "Interception Return"]) & ~pl.col(
            "text"
        ).str.contains(r"(?i)intercept|two-point")
        play_df = (
            play_df.with_columns(
                # --- Fix Strip Sacks to Fumbles ----
                pl.when(
                    (pl.col("fumble_vec") == True)
                    .and_(pl.col("pass") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == False)
                    .and_(pl.col("start.down") != 4)
                    .and_(pl.col("type.text").is_in(defense_score_vec) == False),
                )
                .then(pl.lit("Fumble Recovery (Opponent)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("fumble_vec") == True)
                    .and_(pl.col("pass") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == True),
                )
                .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # --- Fix rushes with fumbles and a change of possession to fumbles----
                pl.when(
                    (pl.col("fumble_vec") == True)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == False)
                    .and_(pl.col("start.down") != 4)
                    .and_(pl.col("type.text").is_in(defense_score_vec) == False),
                )
                .then(pl.lit("Fumble Recovery (Opponent)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("fumble_vec") == True)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == True),
                )
                .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix kickoff fumble return TDs ----
                pl.when(
                    (pl.col("kickoff_play") == True)
                    .and_(pl.col("change_of_poss") == 1)
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("td_check") == True),
                )
                .then(pl.lit("Kickoff Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix punt return TDs ----
                pl.when((pl.col("punt_play") == True).and_(pl.col("td_play") == True).and_(pl.col("td_check") == True))
                .then(pl.lit("Punt Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix kick return TDs ----
                pl.when(
                    (pl.col("kickoff_play") == True)
                    .and_(pl.col("fumble_vec") == False)
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("td_check") == True),
                )
                .then(pl.lit("Kickoff Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix rush/pass tds that aren't explicit----
                pl.when(
                    (pl.col("td_play") == True)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("fumble_vec") == False)
                    .and_(pl.col("td_check") == True),
                )
                .then(pl.lit("Rushing Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("td_play") == True)
                    .and_(pl.col("pass") == True)
                    .and_(pl.col("fumble_vec") == False)
                    .and_(pl.col("td_check") == True)
                    .and_(pl.col("type.text").is_in(int_vec) == False),
                )
                .then(pl.lit("Passing Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("pass") == True)
                    .and_(pl.col("type.text").is_in(["Pass Reception", "Pass Completion", "Pass"]))
                    .and_(pl.col("statYardage") == pl.col("start.yardsToEndzone"))
                    .and_(pl.col("statYardage") > 0)  # ESPN leaves both at 0 on a play it lost (3209200290119)
                    .and_(pl.col("fumble_vec") == False)
                    .and_(pl.col("type.text").is_in(int_vec) == False),
                )
                .then(pl.lit("Passing Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text").is_in(["Blocked Field Goal"])).and_(
                        pl.col("text").str.contains("(?i)for a TD"),
                    ),
                )
                .then(pl.lit("Blocked Field Goal Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when((pl.col("type.text").is_in(["Blocked Punt"])).and_(pl.col("text").str.contains("(?i)for a TD")))
                .then(pl.lit("Blocked Punt Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix duplicated TD play_type labels----
                pl.col("type.text").str.replace(r"(?i)Touchdown Touchdown", "Touchdown").alias("type.text"),
            )
            .with_columns(
                # -- Fix Pass Interception Return TD play_type labels----
                pl.when(pl.col("text").str.contains("(?i)pass intercepted for a TD"))
                .then(pl.lit("Interception Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix Sack/Fumbles Touchdown play_type labels----
                pl.when(
                    (pl.col("text").str.contains("(?i)sacked"))
                    .and_(pl.col("text").str.contains("(?i)fumbled"))
                    .and_(pl.col("text").str.contains("(?i)TD")),
                )
                .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # -- Fix generic pass plays ----
                # Replay turned 69 incompletions into catches and two catches into incompletions, 2005-13: the ruling
                # that stands says which it was (2811130170131, 3110020063094)
                ##-- first one looks for complete pass
                pl.when(
                    (pl.col("type.text") == "Pass")
                    & (ruling.str.contains("(?i)pass complete") | ruling.str.contains(_NFL_CATCH_AT_SIDELINE_RE))
                )
                .then(pl.lit("Pass Completion"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                ##-- second one looks for incomplete pass
                pl.when((pl.col("type.text") == "Pass").and_(ruling.str.contains("(?i)pass incomplete")))
                .then(pl.lit("Pass Incompletion"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                ##-- third one looks for interceptions
                pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)pass intercepted")))
                .then(pl.lit("Pass Interception"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                ##-- fourth one looks for sacked
                pl.when((pl.col("type.text") == "Pass").and_(pl.col("text").str.contains("(?i)sacked")))
                .then(pl.lit("Sack"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                ##-- fifth one play type is Passing Touchdown, but its intercepted
                pl.when(
                    (pl.col("type.text") == "Passing Touchdown").and_(
                        pl.col("text").str.contains("(?i)pass intercepted for a TD"),
                    ),
                )
                .then(pl.lit("Interception Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # --- Moving non-Touchdown pass interceptions to one play_type: "Interception Return" -----
                # ESPN's label is wrong on a handful of rows whose text tells an incompletion, or a sack and a lost
                # fumble (3111060230188, 3312220122278).
                pl.when(untold_pick & pl.col("text").str.contains(r"\bpass incomplete\b"))
                .then(pl.lit("Pass Incompletion"))
                .when(untold_pick & pl.col("text").str.contains(r"\bsacked\b.*\bRECOVERED by\b"))
                .then(pl.lit("Fumble Recovery (Opponent)"))
                .when(pl.col("type.text").is_in(["Interception", "Pass Interception", "Pass Interception Return"]))
                .then(pl.lit("Interception Return"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # --- Moving Kickoff/Punt Touchdowns without fumbles to Kickoff/Punt Return Touchdown
                pl.when((pl.col("type.text") == "Kickoff Touchdown").and_(pl.col("fumble_vec") == False))
                .then(pl.lit("Kickoff Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text") == "Kickoff")
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("fumble_vec") == False),
                )
                .then(pl.lit("Kickoff Return Touchdown"))
                .when(
                    (pl.col("type.text") == "Kickoff")
                    .and_(pl.col("text").str.contains("(?i)for a TD"))
                    .and_(pl.col("fumble_vec") == False),
                )
                .then(pl.lit("Kickoff Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text").is_in(["Kickoff", "Kickoff Return (Offense)"]))
                    .and_(pl.col("fumble_vec") == True)
                    .and_(pl.col("change_of_poss") == 1),
                )
                .then(pl.lit("Kickoff Team Fumble Recovery"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text") == "Punt Touchdown")
                    .and_(pl.col("fumble_vec") == False)
                    .and_(pl.col("change_of_poss") == 1),
                )
                .then(pl.lit("Punt Return Touchdown"))
                .when(
                    (pl.col("type.text") == "Punt")
                    .and_(pl.col("text").str.contains("(?i)for a TD"))
                    .and_(pl.col("change_of_poss") == 1),
                )
                .then(pl.lit("Punt Return Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text") == "Punt")
                    .and_(pl.col("fumble_vec") == True)
                    .and_(pl.col("change_of_poss") == 0),
                )
                .then(pl.lit("Punt Team Fumble Recovery"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("type.text").is_in(["Punt Touchdown"]))
                .then(pl.lit("Punt Team Fumble Recovery Touchdown"))
                .when(
                    (pl.col("scoringPlay") == True)
                    .and_(pl.col("punt_play") == True)
                    .and_(pl.col("change_of_poss") == 0),
                )
                .then(pl.lit("Punt Team Fumble Recovery Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("type.text").is_in(["Kickoff Touchdown"]))
                .then(pl.lit("Kickoff Team Fumble Recovery Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text").is_in(["Fumble Return Touchdown"])).and_(
                        (pl.col("pass") == True).or_(pl.col("rush") == True),
                    ),
                )
                .then(pl.lit("Fumble Recovery (Opponent) Touchdown"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                # --- Safeties (kickoff, punt, penalty) ----
                pl.when(
                    (pl.col("type.text").is_in(["Pass Reception", "Rush", "Rushing Touchdown"]))
                    .and_((pl.col("pass") == True).or_(pl.col("rush") == True))
                    .and_(pl.col("safety") == True),
                )
                .then(pl.lit("Safety"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("kickoff_safety") == True)
                .then(pl.lit("Kickoff (Safety)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("punt_safety") == True)
                .then(pl.lit("Punt (Safety)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(pl.col("penalty_safety") == True)
                .then(pl.lit("Penalty (Safety)"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when((pl.col("type.text") == "Extra Point Good").and_(pl.col("text").str.contains("(?i)Two-Point")))
                .then(pl.lit("Two-Point Conversion Good"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
            .with_columns(
                pl.when(
                    (pl.col("type.text") == "Extra Point Missed").and_(pl.col("text").str.contains("(?i)Two-Point")),
                )
                .then(pl.lit("Two-Point Conversion Missed"))
                .otherwise(pl.col("type.text"))
                .alias("type.text"),
            )
        )

        return play_df

    def __setup_penalty_data(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """
        Creates the following columns in play_df:
            * Penalty flag
            * Penalty declined
            * Penalty off-set
            * Penalty 1st down conversion
            * Penalty in text
            * Yds Penalty
        """
        ##-- 'Penalty' in play text ----
        play_df = (
            play_df.with_columns(
                # -- T/F flag conditions penalty_flag
                penalty_flag=pl.when(
                    (pl.col("type.text") == "Penalty").or_(pl.col("text").str.contains(r"(?i)penalty on\b"))
                )
                .then(True)
                .otherwise(False),
                # -- T/F flag conditions penalty_declined
                # a declined penalty usually rides a normally-labeled play
                # ("Pass Incompletion", "Rush") -- gating only on the play label
                # missed 576 of 894 declined texts in the CFB twin's 2025 sweep
                penalty_declined=pl.when(
                    (pl.col("type.text") == "Penalty").and_(pl.col("text").str.contains("(?i)declined")),
                )
                .then(True)
                .when((pl.col("text").str.contains("(?i)penalty")).and_(pl.col("text").str.contains("(?i)declined")))
                .then(True)
                .otherwise(False),
                # -- T/F flag conditions penalty_offset
                # off-?set: the unhyphenated "offsetting" dominates 44:1; Fox and CBS write "15 yards, offset"
                penalty_offset=pl.when(
                    (pl.col("type.text") == "Penalty").and_(pl.col("text").str.contains("(?i)off-?set")),
                )
                .then(True)
                .when(
                    (pl.col("text").str.contains("(?i)penalty")).and_(pl.col("text").str.contains("(?i)off-?set")),
                )
                .then(True)
                .otherwise(False),
                # -- T/F flag conditions penalty_1st_conv
                penalty_1st_conv=pl.when(
                    (pl.col("type.text") == "Penalty").and_(pl.col("text").str.contains("(?i)1st down")),
                )
                .then(True)
                .when((pl.col("text").str.contains("(?i)penalty")).and_(pl.col("text").str.contains("(?i)1st down")))
                .then(True)
                .otherwise(False),
                # -- T/F flag for penalty text but not penalty play type --
                penalty_in_text=pl.when(
                    (pl.col("text").str.contains("(?i)penalty")).and_(
                        pl.col("type.text") != "Penalty",
                        pl.col("text").str.contains("(?i)declined") == False,
                        pl.col("text").str.contains("(?i)off-?set") == False,
                        pl.col("text").str.contains(r"(?i)\bno play\b") == False,
                    ),
                )
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                # Foul-name branches FIRST: a declined/offset penalty keeps its
                # foul name (the disposition already lives in penalty_declined /
                # penalty_offset). Same fix as the CFB twin, where the 2025
                # taxonomy measured the disposition-first ordering swallowing
                # 318 foul names.
                penalty_detail=pl.when(pl.col("text").str.contains("(?i)roughing (?:the )?passer"))
                .then(pl.lit("Roughing the Passer"))
                .when(pl.col("text").str.contains("(?i)offensive holding"))
                .then(pl.lit("Offensive Holding"))
                # inter?ference: vendor texts ship a literal "Inteference" typo
                .when(pl.col("text").str.contains("(?i)pass inter?ference"))
                .then(pl.lit("Pass Interference"))
                .when(pl.col("text").str.contains("(?i)encroachment"))
                .then(pl.lit("Encroachment"))
                .when(pl.col("text").str.contains("(?i)defensive pass inter?ference"))
                .then(pl.lit("Defensive Pass Interference"))
                .when(pl.col("text").str.contains("(?i)offensive pass inter?ference"))
                .then(pl.lit("Offensive Pass Interference"))
                .when(pl.col("text").str.contains("(?i)illegal procedure"))
                .then(pl.lit("Illegal Procedure"))
                .when(pl.col("text").str.contains("(?i)defensive holding"))
                .then(pl.lit("Defensive Holding"))
                .when(pl.col("text").str.contains("(?i)holding"))
                .then(pl.lit("Holding"))
                .when(pl.col("text").str.contains("(?i)offensive off-?side|(?i)off-?side offense"))
                .then(pl.lit("Offensive Offside"))
                .when(pl.col("text").str.contains("(?i)defensive off-?side|(?i)off-?side defense"))
                .then(pl.lit("Defensive Offside"))
                # off-?side: hyphenated vendor spelling, same as the CFB twin
                .when(pl.col("text").str.contains("(?i)off-?side"))
                .then(pl.lit("Offside"))
                .when(pl.col("text").str.contains("(?i)(?:illegal|invalid) fair catch signal"))
                .then(pl.lit("Illegal Fair Catch Signal"))
                .when(pl.col("text").str.contains(r"(?i)illegal bat(?:ting)?\b"))
                .then(pl.lit("Illegal Batting"))
                .when(pl.col("text").str.contains("(?i)neutral zone infraction"))
                .then(pl.lit("Neutral Zone Infraction"))
                # inelgible: literal vendor typo
                .when(pl.col("text").str.contains("(?i)inel[ei]gible downfield|(?i)inelgible downfield"))
                .then(pl.lit("Ineligible Downfield"))
                .when(pl.col("text").str.contains("(?i)illegal use of hands"))
                .then(pl.lit("Illegal Use of Hands"))
                .when(pl.col("text").str.contains("(?i)kickoff out of bounds|(?i)kickoff out-of-bounds"))
                .then(pl.lit("Kickoff Out of Bounds"))
                .when(pl.col("text").str.contains("(?i)12 men on the field"))
                .then(pl.lit("12 Men on the Field"))
                .when(pl.col("text").str.contains("(?i)block(?:ing)? below (?:the )?waist"))
                .then(pl.lit("Block Below the Waist"))
                .when(pl.col("text").str.contains("(?i)chop block"))
                .then(pl.lit("Chop Block"))
                .when(pl.col("text").str.contains("(?i)illegal block|(?i)low block"))
                .then(pl.lit("Illegal Block"))
                .when(pl.col("text").str.contains("(?i)personal foul"))
                .then(pl.lit("Personal Foul"))
                .when(pl.col("text").str.contains("(?i)false start"))
                .then(pl.lit("False Start"))
                .when(pl.col("text").str.contains("(?i)substitution infraction|(?i)illegal substitution"))
                .then(pl.lit("Substitution Infraction"))
                .when(pl.col("text").str.contains("(?i)illegal formation"))
                .then(pl.lit("Illegal Formation"))
                # prefix covers "Illegal Touching" / "Illegal Touch Pass" / "Illegal Touch-Pass"
                .when(pl.col("text").str.contains("(?i)illegal touch"))
                .then(pl.lit("Illegal Touching"))
                .when(pl.col("text").str.contains("(?i)sideline inter?ference"))
                .then(pl.lit("Sideline Interference"))
                .when(pl.col("text").str.contains("(?i)clipping"))
                .then(pl.lit("Clipping"))
                .when(pl.col("text").str.contains("(?i)sideline infraction"))
                .then(pl.lit("Sideline Infraction"))
                .when(pl.col("text").str.contains("(?i)crackback"))
                .then(pl.lit("Crackback"))
                .when(pl.col("text").str.contains("(?i)illegal snap"))
                .then(pl.lit("Illegal Snap"))
                .when(pl.col("text").str.contains("(?i)illegal helmet contact"))
                .then(pl.lit("Illegal Helmet Contact"))
                .when(pl.col("text").str.contains("(?i)roughing holder"))
                .then(pl.lit("Roughing the Holder"))
                .when(pl.col("text").str.contains("(?i)horse collar tackle"))
                .then(pl.lit("Horse Collar Tackle"))
                .when(pl.col("text").str.contains("(?i)illegal participation"))
                .then(pl.lit("Illegal Participation"))
                .when(pl.col("text").str.contains("(?i)tripping"))
                .then(pl.lit("Tripping"))
                .when(pl.col("text").str.contains("(?i)illegal shift"))
                .then(pl.lit("Illegal Shift"))
                .when(pl.col("text").str.contains("(?i)illegal motion"))
                .then(pl.lit("Illegal Motion"))
                .when(pl.col("text").str.contains("(?i)roughing (?:the )?kicker"))
                .then(pl.lit("Roughing the Kicker"))
                .when(pl.col("text").str.contains("(?i)delay of game"))
                .then(pl.lit("Delay of Game"))
                .when(pl.col("text").str.contains("(?i)targeting"))
                .then(pl.lit("Targeting"))
                .when(pl.col("text").str.contains("(?i)face mask"))
                .then(pl.lit("Face Mask"))
                .when(pl.col("text").str.contains("(?i)illegal forward pass"))
                .then(pl.lit("Illegal Forward Pass"))
                .when(pl.col("text").str.contains("(?i)intentional grounding"))
                .then(pl.lit("Intentional Grounding"))
                .when(pl.col("text").str.contains("(?i)illegal kicking"))
                .then(pl.lit("Illegal Kicking"))
                .when(pl.col("text").str.contains("(?i)illegal conduct"))
                .then(pl.lit("Illegal Conduct"))
                .when(pl.col("text").str.contains("(?i)kick catching interference"))
                .then(pl.lit("Kick Catch Interference"))
                .when(pl.col("text").str.contains("(?i)kick catch interference"))
                .then(pl.lit("Kick Catch Interference"))
                .when(pl.col("text").str.contains("(?i)unnecessary roughness"))
                .then(pl.lit("Unnecessary Roughness"))
                .when(pl.col("text").str.contains("(?i)Penalty, UR"))
                .then(pl.lit("Unnecessary Roughness"))
                .when(pl.col("text").str.contains("(?i)roughing the snapper"))
                .then(pl.lit("Roughing the Snapper"))
                .when(pl.col("text").str.contains("(?i)illegal blindside block"))
                .then(pl.lit("Illegal Blindside Block"))
                .when(pl.col("text").str.contains("(?i)unsportsmanlike conduct"))
                .then(pl.lit("Unsportsmanlike Conduct"))
                .when(pl.col("text").str.contains("(?i)running into (?:the )?kicker"))
                .then(pl.lit("Running Into Kicker"))
                .when(pl.col("text").str.contains("(?i)failure to wear required equipment"))
                .then(pl.lit("Failure to Wear Required Equipment"))
                .when(pl.col("text").str.contains("(?i)player disqualification"))
                .then(pl.lit("Player Disqualification"))
                .when(pl.col("text").str.contains("(?i)disconcerting"))
                .then(pl.lit("Disconcerting Signals"))
                .when(pl.col("text").str.contains(r"(?i)\bleaping\b"))
                .then(pl.lit("Leaping"))
                # disposition-only labels LAST: they fire only when no foul name
                # was recognizable in the text
                .when(pl.col("penalty_offset") == 1)
                .then(pl.lit("Offsetting"))
                .when(pl.col("penalty_declined") == 1)
                .then(pl.lit("Declined"))
                .when(pl.col("penalty_flag") == True)
                .then(pl.lit("Missing")),
            )
            .with_columns(
                penalty_text=pl.when(pl.col("penalty_flag") == True)
                .then(pl.col("text").str.extract(r"(?i)Penalty(.+)", 1))
                .otherwise(None),
            )
            .with_columns(
                yds_penalty=pl.when(pl.col("penalty_flag") == True)
                .then(
                    pl.col("penalty_text")
                    .str.extract(r"(?i)(.{0,3}) yards|(?i)yds|(?i)yd to the", 1)
                    .str.replace(" yards to the | yds to the | yd to the ", ""),
                )
                .otherwise(None),
            )
            .with_columns(
                yds_penalty=pl.when(
                    (pl.col("penalty_flag") == True).and_(
                        pl.col("yds_penalty").is_null(),
                        pl.col("text").str.contains(r"(?i)ards\)"),
                    ),
                )
                .then(
                    pl.col("text")
                    .str.extract(r"(.{0,4})yards\)|Yards\)|yds\)|Yds\)", 1)
                    .str.replace("yards\\)|Yards\\)|yds\\)|Yds\\)", "")
                    .str.replace("\\(", ""),
                )
                .otherwise(pl.col("yds_penalty")),
            )
            .with_columns(
                # ESPN's NFL penalty text reads "..., Neutral Zone Infraction, 5 yards,
                # enforced at JAX 42", so the CFB-shaped ".{0,3} yards" capture above
                # comes back as ", 5". Keep the digits only (the column stays text --
                # every branch below compares against it as text), falling back to
                # ESPN's own ``penalty.yards`` field when the text carries no number.
                yds_penalty=pl.when(pl.col("penalty_flag") == True)
                .then(
                    pl.coalesce(
                        # Fox states yards on a declined foul too: its accepted one ("..., 15 yards, accepted") first
                        pl.col("text").str.extract(r"(?i)penalty on [^,]+, [^,]+, (\d+) yards?, accepted", 1),
                        pl.col("text").str.extract(r"(?i)penalty on [^,]+, [^,]+, (\d+) yards?", 1),
                        pl.col("yds_penalty").str.extract(r"(\d+)", 1),
                        *(
                            [pl.col("penalty.yards").cast(pl.Int32, strict=False).cast(pl.Utf8)]
                            if "penalty.yards" in play_df.columns
                            else []
                        ),
                    ),
                )
                .otherwise(pl.col("yds_penalty")),
            )
        )

        # ESPN's NFL rows carry the foul name structurally (``penalty.type.text``,
        # e.g. "Neutral Zone Infraction"); it is authoritative over the text-derived
        # CFB-shaped label whenever the row is flagged.
        if "penalty.type.text" in play_df.columns:
            play_df = play_df.with_columns(
                penalty_detail=pl.when((pl.col("penalty_flag") == True).and_(pl.col("penalty.type.text").is_not_null()))  # noqa: E712
                .then(pl.col("penalty.type.text"))
                .otherwise(pl.col("penalty_detail")),
            )
        play_df = _add_penalty_enforcement_cols(play_df)
        return play_df

    def __add_play_category_flags(self, play_df: pl.DataFrame) -> pl.DataFrame:
        # a field goal, kicked or wiped out by a penalty
        kicked_fg = (pl.col("fg_attempt") == True) | (  # noqa: E712
            pl.col("penalty_no_play") & pl.col("text").str.contains(r"(?i)\d+ yard field goal is").fill_null(False)
        )
        # A pass ESPN typed by the fumble that ended it, and the ruling that stands
        ruling = _play_text(pl.col("text"))
        fumble_typed_pass = (
            pl.col("type.text").is_in(
                [
                    "Fumble",
                    "Fumble Recovery (Opponent)",
                    "Fumble Recovery (Opponent) Touchdown",
                    "Fumble Recovery (Own)",
                    "Fumble Recovery (Own) Touchdown",
                    "Fumble Return Touchdown",
                ],
            )
            & (pl.col("pass") == True)
            & (ruling.str.contains("(?i)sacked") == False)
        ).fill_null(False)
        play_df = (
            play_df.with_columns(
                # --- Sacks -----
                # Computed first: the pass-attempt / target flags below exclude sacks
                # by this flag as well as by the word "sacked" -- the 2006-era feed
                # writes a sack's whole text as "Sack" (32% of 2002-09 sacks counted
                # as pass attempts).
                sack=pl.when(pl.col("type.text").is_in(["Sack"]))
                .then(True)
                .when(
                    (
                        pl.col("type.text").is_in(
                            [
                                "Fumble Recovery (Opponent)",
                                "Fumble Recovery (Opponent) Touchdown",
                                "Fumble Recovery (Own)",
                                "Fumble Recovery (Own) Touchdown",
                            ],
                        )
                    )
                    .and_(pl.col("pass") == True)
                    .and_(pl.col("text").str.contains("(?i)sacked")),
                )
                .then(True)
                .when((pl.col("type.text").is_in(["Safety"])).and_(pl.col("text").str.contains("(?i)sacked")))
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                # --- Interceptions ------
                # ESPN types an interception whose return is fumbled by the fumble (401772938402)
                int=pl.col("type.text").is_in(["Interception Return", "Interception Return Touchdown"])
                | (fumble_typed_pass & ruling.str.contains(r"\bINTERCEPTED\b")),
                int_td=pl.col("type.text").is_in(["Interception Return Touchdown"]),
                # --- Pass Completions, Attempts and Targets -------
                completion=pl.when(pl.col("penalty_no_play").fill_null(False) == True)
                .then(False)
                .when(
                    pl.col("type.text").is_in(["Pass Reception", "Pass Completion", "Passing Touchdown"]),
                )
                .then(True)
                # The passer can fumble, pick the ball up and throw it away: "J.Love to CHI 33 for -5 yards. FUMBLES,
                # and recovers at CHI 33. J.Love pass incomplete deep left." (4017729814853)
                .when(fumble_typed_pass & (ruling.str.contains(r"\bINTERCEPTED\b|\bpass incomplete\b") == False))
                .then(True)
                # a catch whose last lateral or fumble ends in the passer's own end zone (401220162, 2020)
                .when(
                    (pl.col("type.text") == "Safety")
                    & (pl.col("pass") == True)
                    & ruling.str.contains(_NFL_SAFETY_CATCH_RE)
                    & (ruling.str.contains("(?i)sacked|intercepted") == False),
                )
                .then(True)
                .when(
                    (pl.col("type.text") == "Pass")
                    .and_(ruling.str.contains(_NFL_PASS_TYPE_COMPLETE_RE))
                    .and_(ruling.str.contains(_NFL_PASS_TYPE_NOT_COMPLETE_RE) == False),
                )
                .then(True)
                .otherwise(False),
                pass_attempt=pl.when(pl.col("penalty_no_play").fill_null(False) == True)
                .then(False)
                .when(
                    pl.col("type.text").is_in(
                        ["Pass Reception", "Pass Completion", "Passing Touchdown", "Pass Incompletion"],
                    ),
                )
                .then(True)
                .when(fumble_typed_pass)
                .then(True)
                .when(
                    (pl.col("pass") == True)
                    .and_(pl.col("sack") == False)
                    .and_(pl.col("text").str.contains("(?i)sacked") == False),
                )
                .then(True)
                .otherwise(False),
                target=pl.when(pl.col("penalty_no_play").fill_null(False) == True)
                .then(False)
                .when(
                    pl.col("type.text").is_in(
                        ["Pass Reception", "Pass Completion", "Passing Touchdown", "Pass Incompletion"],
                    ),
                )
                .then(True)
                .when(fumble_typed_pass)
                .then(True)
                .when(
                    (pl.col("pass") == True)
                    .and_(pl.col("sack") == False)
                    .and_(pl.col("text").str.contains("(?i)sacked") == False),
                )
                .then(True)
                .otherwise(False),
                pass_breakup=pl.when(pl.col("text").str.contains("(?i)broken up by")).then(True).otherwise(False),
                # --- Pass/Rush TDs ------
                # the offense's touchdowns only: an interception or fumble returned for a
                # score is a pass / rush play with td_play set, but the defense scored it.
                # ``type.text`` alone does not catch every one: ESPN labels some pick-sixes
                # "Passing Touchdown" and some "Interception Return", so the text -- which
                # says the ball was intercepted or lost and THEN scored -- gates first (O3).
                pass_td=pl.when(pl.col("_td_did_not_stand"))
                .then(False)
                .when(_returned_for_touchdown("text"))
                .then(False)
                .when(pl.col("type.text").is_in(["Passing Touchdown"]))
                .then(True)
                .when(
                    (pl.col("pass") == True)
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("type.text").is_in(defense_score_vec) == False),
                )
                .then(True)
                .otherwise(False),
                rush_td=pl.when(pl.col("_td_did_not_stand"))
                .then(False)
                .when(_returned_for_touchdown("text"))
                .then(False)
                .when(pl.col("type.text").is_in(["Rushing Touchdown"]))
                .then(True)
                .when(
                    (pl.col("rush") == True)
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("type.text").is_in(defense_score_vec) == False),
                )
                .then(True)
                .otherwise(False),
                # --- Pass depth/direction + rush direction (Game on Paper matrix fields) ---
                # Read from the phrase ESPN writes for a charted pass, "pass [incomplete]
                # short|deep left|middle|right" (football/espn_text.py PASS_DEPTH_RE /
                # PASS_DIRECTION_RE); null when the phrase is absent (sacks, scrambles, and the
                # few plays written without it).
                # Depth: ESPN's "short" | "deep" -- deep is 16+ air yards, short anything under
                # Direction: "left" | "middle" | "right"
                pass_depth=pl.when(pl.col("pass") == True)
                .then(pl.col("text").str.extract(_PASS_DEPTH_RE, 1))
                .otherwise(None),
                pass_direction=pl.when(pl.col("pass") == True)
                .then(pl.col("text").str.extract(_PASS_DIRECTION_RE, 1))
                .otherwise(None),
                # Rush direction from the rush clause's gap phrase ("left end", "up the
                # middle", 2003-04's "rushed right side"), not from a later clause: a two-point
                # try's "rushes right guard" or an illegal forward pass's "pass incomplete
                # short left" (football/espn_text.py RUSH_DIRECTION_RE / rush_direction).
                rush_direction=pl.when(pl.col("rush") == True).then(_rush_direction("text")).otherwise(None),
                # --- Change of possession via turnover
                turnover_vec=pl.col("type.text").is_in(turnover_vec),
                offense_score_play=pl.col("type.text").is_in(offense_score_vec),
                defense_score_play=pl.col("type.text").is_in(defense_score_vec),
                downs_turnover=pl.when(
                    (pl.col("type.text").is_in(normalplay))
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4)
                    .and_(pl.col("penalty_1st_conv") == False),
                )
                .then(True)
                .otherwise(False),
                # --- Touchdowns ----
                scoring_play=pl.col("type.text").is_in(scores_vec),
                yds_punted=pl.col("text").str.extract(r"(?i)(punt for \d+)").str.extract(r"(\d+)").cast(pl.Int32),
                yds_punt_gained=pl.when(pl.col("punt") == True).then(pl.col("statYardage")).otherwise(None),
                # "(Field Goal formation)" is ESPN's pre-snap formation annotation, not
                # an attempt: 405 rows 2002-2026 (303 of them penalties enforced "- No
                # Play", the rest fakes and aborted snaps) carry the annotation and no
                # other mention of a kick, and every one of them booked fg_attempt True
                # with no kicker. Drop the annotation before the text fallback reads it;
                # a real kick in that formation still says "field goal" further along.
                # ``punt`` needs no equivalent guard -- it reads type.text only, so the
                # 1,365 "(Punt formation)" rows with no other "punt" mention are already
                # False.
                # a kick a penalty wiped out (No Play) is no attempt, as nflverse's field_goal_attempt
                fg_attempt=pl.when(
                    (pl.col("type.text").str.contains(r"(?i)Field Goal")).or_(
                        pl.col("text")
                        .str.replace_all(r"(?i)\(Field Goal formation\)", "")
                        .str.contains(r"(?i)Field Goal"),
                    )
                    & (pl.col("penalty_no_play") == False).fill_null(True),
                )
                .then(True)
                .otherwise(False),
                # ESPN types some blocks "Field Goal Good" ("Joshua Shene 45 yard field goal BLOCKED, returned by
                # Patrick Peterson for 52 yards ... TOUCHDOWN", CFB 293250145): the ruling's block wins
                fg_made=(pl.col("type.text") == "Field Goal Good")
                & (pl.col("penalty_no_play") == False).fill_null(True)
                & (_standing_ruling(pl.col("text")).str.contains(_FG_BLOCKED_TEXT).fill_null(False) == False),
                yds_fg=pl.col("text")
                .str.extract(
                    r"(?i)(\d+)\s?Yd Field|(?i)(\d+)\s?YD FG|(?i)(\d+)\s?Yard FG|(?i)(\d+)\s?Field|(?i)(\d+)\s?Yard Field",
                    0,
                )
                .str.extract(r"(\d+)")
                .cast(pl.Int32),
            )
            .drop("_td_did_not_stand")
            .with_columns(
                # A field goal snaps from ESPN's own yard line; the kick distance is a
                # fallback for the oldest feeds, and it is 18 yards longer than the
                # line of scrimmage (7-8 yards to the hold plus the 10-yard end zone):
                # ESPN's yard line sits at yds_fg - 18 on 525 of 582 sampled kicks
                # 2002-2026, at yds_fg - 17 on 22.
                pl.when(kicked_fg.and_(pl.col("start.yard") > 0))
                .then(pl.col("start.yard"))
                .when(kicked_fg)
                .then(pl.col("yds_fg") - 18)
                .otherwise(pl.col("start.yardsToEndzone"))
                .alias("start.yardsToEndzone"),
            )
            .with_columns(_categories.fill_start_distance(kickoff_vec))
            .with_columns(
                # Missed field goal EPA (the owner's model) = EP(the other team, 1st & 10 at the spot
                # of the kick) - EP_start, every season, whatever end ESPN ships. The kick is 7 yards
                # behind the line of scrimmage, and since 1994 a kick from inside the 20 gives the
                # ball at the 20: the receiver's yards to go = min(100 - start.yardsToEndzone - 7, 80).
                # Down 1 / distance 10 and the possession change are set in __add_downs_data.
                pl.when(_missed_fg_unblocked() & pl.col("start.yardsToEndzone").is_not_null())
                .then(pl.min_horizontal(100 - pl.col("start.yardsToEndzone") - 7, pl.lit(80)))
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
            )
            .with_columns(
                **_categories.units_and_special_teams(),
                play=pl.when(pl.col("type.text").is_in([*clock_stoppage_vec, "Penalty"]) == False)
                .then(True)
                .otherwise(False),
                # NFL text: "J.Dart kneels to DAL 25 for -1 yards". A kneel is not a scrimmage
                # play (the CFB processor's rule and nflverse's qb_kneel), so it stays out of
                # every box rate: all are 0-or-worse rushes that read as stuffs and TFL havoc.
                kneel_down=(pl.col("rush") == True)
                .and_(pl.col("text").str.contains(r"(?i)\bkneels?\b"))
                .fill_null(False),  # noqa: E712
            )
            .with_columns(
                scrimmage_play=pl.when(
                    (pl.col("sp") == False)
                    .and_(pl.col("kneel_down") == False)
                    .and_(
                        pl.col("type.text").is_in(
                            [
                                *clock_stoppage_vec,
                                "Extra Point Good",
                                "Extra Point Missed",
                                "Two-Point Pass",
                                "Two-Point Rush",
                                "Penalty",
                            ],
                        )
                        == False,
                    )
                    # a play a penalty wiped out (No Play) is no snap, even one typed "Safety"
                    .and_(pl.col("penalty_no_play") == False),
                )
                .then(True)
                .otherwise(False),
                # --- Change of pos_team by lead('pos_team', 1)----
                # the newest play of a live game has no next one: ESPN's end team says who has the ball
                change_of_pos_team=pl.when(_newest_live_play(play_df))
                .then((pl.col("start.pos_team.id") != pl.col("end.pos_team.id")).fill_null(False))
                .when(
                    (pl.col("pos_team") == pl.col("lead_pos_team")).and_(
                        ((pl.col("lead_play_type").is_in(["End Period", "End of Half"])) == False).or_(
                            pl.col("lead_play_type").is_null(),
                        ),
                    ),
                )
                .then(False)
                .when(
                    (pl.col("pos_team") == pl.col("lead_pos_team2")).and_(
                        (pl.col("lead_play_type").is_in(["End Period", "End of Half"])).or_(
                            pl.col("lead_play_type").is_null(),
                        ),
                    ),
                )
                .then(False)
                .otherwise(True),
            )
            .with_columns(**_categories.possession_margin(end_change_vec))
            .with_columns(
                pos_score_diff_end=pl.when(
                    (pl.col("pos_score_pts").abs() >= 8)
                    .and_(pl.col("scoring_play") == False)
                    .and_(pl.col("change_of_pos_team") == False),
                )
                .then(pl.col("pos_score_diff_start"))
                .when(
                    (pl.col("pos_score_pts").abs() >= 8)
                    .and_(pl.col("scoring_play") == False)
                    .and_(pl.col("change_of_pos_team") == True),
                )
                .then(-1 * pl.col("pos_score_diff_start"))
                .otherwise(pl.col("pos_score_diff_end")),
                **_categories.fumble_outcomes(),
            )
        )

        return self.__scoring_results(play_df)

    @staticmethod
    def __scoring_results(play_df: pl.DataFrame) -> pl.DataFrame:
        """Resolve kicks and tries using this league's ruling and scoring conventions."""
        # field_goal_result is always derivable; extra_point_result and
        # two_point_conv_result require pointAfterAttempt.* from the ESPN API
        # (present on TD plays in modern data; absent for very old seasons).
        scoring_exprs: list = [
            # a kick a penalty wiped out (NO PLAY) has no result, as in nflverse
            pl.when((pl.col("fg_attempt") == True) & (pl.col("penalty_no_play") == False).fill_null(True))
            .then(
                pl.when(pl.col("fg_made") == True)
                .then(pl.lit("made"))
                .when(
                    pl.col("type.text").str.contains(r"(?i)blocked")
                    # ESPN types some blocks "Field Goal Missed" ("... field goal BLOCKED.")
                    | (
                        # the ruling that stood: a reversed review reprints the call it overturned
                        _standing_ruling(pl.col("text")).str.contains(_FG_BLOCKED_TEXT).fill_null(False)
                    )
                )
                .then(pl.lit("blocked"))
                .otherwise(pl.lit("missed"))
            )
            .otherwise(None)
            .alias("field_goal_result"),
        ]
        if "pointAfterAttempt.abbreviation" in play_df.columns and "pointAfterAttempt.value" in play_df.columns:
            scoring_exprs += [
                # extra_point_result: "good" | "blocked" | "failed" | null (non-TD plays)
                pl.when(pl.col("pointAfterAttempt.abbreviation").str.contains(r"(?i)extra point"))
                .then(
                    pl.when(pl.col("pointAfterAttempt.value") == 1.0)
                    .then(pl.lit("good"))
                    .when(pl.col("pointAfterAttempt.abbreviation").str.contains(r"(?i)block"))
                    .then(pl.lit("blocked"))
                    .otherwise(pl.lit("failed"))
                )
                .otherwise(None)
                .alias("extra_point_result"),
                # two_point_conv_result: "success" | "failure" | null (non-TD plays)
                pl.when(pl.col("pointAfterAttempt.abbreviation").str.contains(r"(?i)two.?point"))
                .then(
                    pl.when(pl.col("pointAfterAttempt.value") == 2.0)
                    .then(pl.lit("success"))
                    .otherwise(pl.lit("failure"))
                )
                .otherwise(None)
                .alias("two_point_conv_result"),
            ]
        play_df = play_df.with_columns(scoring_exprs)

        play_df = play_df.with_columns(
            # ESPN never writes "hurried by" in the NFL feed, so qb_hurry is a parity column
            # that stays False.
            qb_hurry=pl.col("text").str.contains(r"(?i)\shurried by\s").fill_null(False),
            # ESPN folds the try into the touchdown row ("... TOUCHDOWN. J.Elliott
            # extra point is GOOD, ..."), so the XP flags ride on that row.
            # "(Dustin Hopkins PAT failed)", "(Adam Vinatieri PAT MISSED)" and the 2005-era
            # "Extra Point Missed" stub are tries too, all failed
            # 2001-04 give the try its own row, "Extra point by John Hall (NYJ) is good.", 2009-13 "Ryan Longwell
            # extra point GOOD.", and 2007-08 nothing but the type
            xp_attempt=(
                pl.col("text").str.contains(r"(?i)extra point (?:is |by |(?:no )?good\b)")
                | pl.col("type.text").is_in(["Extra Point Good", "Extra Point Missed"])
                | pl.col("text").str.contains(r"\([A-Za-z' .-]+ (?:Kick|PAT)(?: [A-Za-z]+)?\)")
                | (pl.col("type.text").str.contains("Touchdown") & (pl.col("text") == "Extra Point Missed"))
            ).fill_null(False)
            & ~pl.col("penalty_no_play"),  # a kick a flag wiped out is kicked again (4017728830079)
            xp_made=(
                pl.col("text").str.contains(r"(?i)extra point (?:by .{3,40}? is |is )?good\b")
                | (
                    (pl.col("type.text") == "Extra Point Good")
                    & ~pl.col("text").str.contains(r"(?i)no good|missed|failed|blocked").fill_null(False)
                )
                | pl.col("text").str.contains(r"\([A-Za-z' .-]+ Kick\)")
                | pl.col("text").str.contains(r"(?i)\([A-Za-z' .-]+ PAT good\)")
            ).fill_null(False)
            & ~pl.col("penalty_no_play"),
            # ... and so is the two-point try: "TOUCHDOWN. TWO-POINT CONVERSION
            # ATTEMPT. C.Wentz pass to J.Jefferson is complete. ATTEMPT SUCCEEDS."
            two_point_attempt=pl.col("text").str.contains("TWO-POINT CONVERSION ATTEMPT").fill_null(False),
        )
        # pointAfterAttempt.* (and so two_point_conv_result) is absent on the oldest payloads
        _existing_2pt_result = (
            pl.col("two_point_conv_result")
            if "two_point_conv_result" in play_df.columns
            else pl.lit(None, dtype=pl.Utf8)
        )
        # two_point_conv_result is the OFFENSE's try (nflverse keeps it "failure" and flags
        # defensive_two_point_conv when the defense returns it). A returned try reads "...
        # ATTEMPT FAILS. DEFENSIVE TWO-POINT ATTEMPT. C.Hayward intercepted the try attempt.
        # ATTEMPT SUCCEEDS." -- that SUCCEEDS is the defense's, and reading it booked the
        # offense a made two (TD EP_end 8 instead of 6; 401030824, 401030967, 401772892).
        # A try replay reversed is told twice, and the last telling stands (4011280321645, "SUCCEEDS" then "FAILS").
        _try_text = _standing_ruling(pl.col("text"))
        _offence_try = _try_text.str.replace(r"DEFENSIVE TWO-POINT.*$", "")
        _defence_try = _try_text.str.extract(r"(DEFENSIVE TWO-POINT.*)$")
        play_df = play_df.with_columns(
            two_point_conv_result=pl.when(
                (pl.col("two_point_attempt") == True).and_(_offence_try.str.contains("ATTEMPT SUCCEEDS")),  # noqa: E712
            )
            .then(pl.lit("success"))
            .when((pl.col("two_point_attempt") == True).and_(_offence_try.str.contains("ATTEMPT FAILS")))  # noqa: E712
            .then(pl.lit("failure"))
            .otherwise(_existing_2pt_result),
            # The defense's return of the try, flagged (as nflverse does) on the one row that
            # carries its -2: the standalone "Defensive 2pt Conversion" row when ESPN emits
            # one, else the touchdown row whose text folds it in (401128067, 401671740).
            defensive_two_point_attempt=(
                (pl.col("type.text") == "Defensive 2pt Conversion")
                | (_defence_try.is_not_null() & pl.col("lead_play_type").ne_missing("Defensive 2pt Conversion"))
            ).fill_null(False),
            defensive_two_point_conv=(
                (pl.col("type.text") == "Defensive 2pt Conversion")
                | (
                    _defence_try.str.contains("ATTEMPT SUCCEEDS")
                    & pl.col("lead_play_type").ne_missing("Defensive 2pt Conversion")
                )
            ).fill_null(False),
            two_point_pass=(pl.col("two_point_attempt") == True).and_(  # noqa: E712
                pl.col("text").str.contains(r"CONVERSION ATTEMPT\. [^.]* pass "),
            ),
            two_point_rush=(pl.col("two_point_attempt") == True).and_(  # noqa: E712
                pl.col("text").str.contains(r"CONVERSION ATTEMPT\. [^.]* pass ") == False,  # noqa: E712
            ),
        )
        return play_df

    def __add_yardage_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        # The offense's gain ends at the turnover: every "for N yards" after an
        # interception or a lost fumble is the defender's return, and reading past
        # the clause booked it as receiving / rushing yards (O3).
        # Read in the ruling that stands, where a passer's own fumble before the throw is not the receiver's.
        # A restatement ESPN cut short leaves the gain to its own yardage, which is 0 on a fumble row.
        play_df = play_df.with_columns(
            _ruling=pl.when(pl.col("type.text").str.contains("Fumble"))
            .then(_play_text(pl.col("text")))
            .otherwise(_standing_ruling(pl.col("text")))
        ).with_columns(_catch=_from_the_throw(pl.col("_ruling")))
        _gain_text = _before_turnover("_ruling")
        _catch_text = _before_turnover("_catch")
        play_df = play_df.with_columns(
            yds_rushed=pl.when((pl.col("rush") == True).and_(_gain_text.str.contains("(?i)run for no gain")))
            .then(0)
            .when((pl.col("rush") == True).and_(_gain_text.str.contains("(?i)for no gain")))
            .then(0)
            .when((pl.col("rush") == True).and_(pl.col("text").str.contains("(?i)run for a loss of")))
            .then(-1 * _gain_text.str.extract(r"(?i)run for a loss of (\d+)").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("text").str.contains("(?i)rush for a loss of")))
            .then(-1 * _gain_text.str.extract(r"(?i)rush for a loss of (\d+)").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("text").str.contains("(?i)run for")))
            .then(_gain_text.str.extract(r"(?i)run for (\d+)").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("text").str.contains("(?i)rush for")))
            .then(_gain_text.str.extract(r"(?i)rush for (\d+)").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("text").str.contains("(?i)Yd Run")))
            .then(_gain_text.str.extract(r"(?i)(\d+) Yd Run").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("text").str.contains("(?i)Yd Rush")))
            .then(_gain_text.str.extract(r"(?i)(\d+) Yd Rush").cast(pl.Int32))
            .when((pl.col("rush") == True).and_(pl.col("text").str.contains("(?i)Yard Rush")))
            .then(_gain_text.str.extract(r"(?i)(\d+) Yard Rush").cast(pl.Int32))
            .when(
                (pl.col("rush") == True)
                .and_(pl.col("text").str.contains("(?i)rushed"))
                .and_(pl.col("text").str.contains("(?i)touchdown") == False),
            )
            .then(_gain_text.str.extract(r"(?i)for (\d+) yards").cast(pl.Int32))
            .when(
                (pl.col("rush") == True)
                .and_(pl.col("text").str.contains("(?i)rushed"))
                .and_(pl.col("text").str.contains("(?i)touchdown") == True),
            )
            .then(_gain_text.str.extract(r"(?i)for a (\d+) yard").cast(pl.Int32))
            .otherwise(None),
            yds_receiving=pl.when(
                (pl.col("pass") == True)
                .and_(pl.col("text").str.contains(r"(?i)complete to"))
                .and_(_catch_text.str.contains(r"(?i)for no gain")),
            )
            .then(0)
            .when(
                (pl.col("pass") == True)
                .and_(pl.col("text").str.contains(r"(?i)complete to"))
                .and_(pl.col("text").str.contains(r"(?i)for a loss of")),
            )
            .then(-1 * _catch_text.str.extract(r"(?i)for a loss of (\d+)").cast(pl.Int32))
            .when((pl.col("pass") == True).and_(pl.col("text").str.contains(r"(?i)complete to")))
            .then(_catch_text.str.extract(r"(?i)for (\d+)").cast(pl.Int32))
            .when(
                (pl.col("pass") == True).and_(
                    # a failed two-point pass written after the touchdown is not this throw, and one replay made a
                    # catch gained its yards (2912060290837, 40)
                    _play_text(pl.col("text"))
                    .str.replace(r"(?s)TWO-POINT CONVERSION ATTEMPT.*$", "")
                    .str.contains(r"(?i)incomplete|(?i) sacked|(?i)intercepted|(?i)pass defensed"),
                ),
            )
            .then(0)
            .when((pl.col("pass") == True).and_(pl.col("text").str.contains(r"(?i)incompletion")))
            .then(0)
            .when((pl.col("pass") == True).and_(pl.col("text").str.contains(r"(?i)Yd pass")))
            .then(_catch_text.str.extract(r"(?i)(\d+) Yd pass").cast(pl.Int32))
            .otherwise(None),
            yds_int_return=pl.when(
                (pl.col("pass") == True)
                .and_(pl.col("int_td") == True)
                .and_(pl.col("text").str.contains(r"(?i)Yd Interception Return")),
            )
            .then(pl.col("text").str.extract(r"(?i)(.+)Yd Interception Return").str.extract(r"(\d+)").cast(pl.Int32))
            .when(
                (pl.col("pass") == True)
                .and_(pl.col("int") == True)
                .and_(pl.col("text").str.contains(r"(?i)for no gain")),
            )
            .then(0)
            .when(
                (pl.col("pass") == True)
                .and_(pl.col("int") == True)
                .and_(pl.col("text").str.contains(r"(?i)for a loss of")),
            )
            .then(-1 * pl.col("text").str.extract(r"(?i)for a loss of (\d+)").cast(pl.Int32))
            .when(
                (pl.col("pass") == True).and_(pl.col("int") == True).and_(pl.col("text").str.contains(r"(?i)for a TD")),
            )
            .then(pl.col("text").str.extract(r"(?i)return for (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .when((pl.col("pass") == True).and_(pl.col("int") == True))
            .then(
                pl.col("text")
                .str.replace("for a 1st", "")
                .str.extract(r"(?i)for (.+)")
                .str.extract(r"(-?\d+)")
                .cast(pl.Int32),
            )
            .otherwise(None),
            yds_kickoff=pl.when(pl.col("kickoff_play") == True)
            .then(pl.col("text").str.extract(r"(?i)kickoff for (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .otherwise(None),
            # Touchback spot by season (rules/nfl.yaml nfl-2016-kickoff-touchback-to-25,
            # nfl-2024-dynamic-kickoff, nfl-2025-kickoff-touchback-to-35): the 20 through 2015,
            # the 25 from 2016, the 30 in 2024, the 35 from 2025.  Shares
            # model_vars.touchback_yardline_expr with ep_wp.
            yds_kickoff_return=pl.when((pl.col("kickoff_play") == True).and_(pl.col("kickoff_tb") == True))  # noqa: E712
            .then(100 - touchback_yardline_expr(pl.col("season")))
            .when(
                (pl.col("kickoff_play") == True)
                .and_(pl.col("fumble_vec") == False)
                .and_(pl.col("text").str.contains(r"(?i)for no gain|fair catch|fair caught")),
            )
            .then(0)
            .when(
                (pl.col("kickoff_play") == True)
                .and_(pl.col("fumble_vec") == False)
                .and_(pl.col("text").str.contains(r"(?i)out-of-bounds|out of bounds")),
            )
            .then(40)
            .when((pl.col("kickoff_downed") == True).or_(pl.col("kickoff_fair_catch") == True))
            .then(0)
            .when((pl.col("kickoff_play") == True).and_(pl.col("text").str.contains(r"(?i)returned by")))
            .then(pl.col("text").str.extract(r"(?i)returned by (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .when((pl.col("kickoff_play") == True).and_(pl.col("text").str.contains(r"(?i)return for")))
            .then(pl.col("text").str.extract(r"(?i)return for (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .otherwise(None),
            yds_punted=pl.when((pl.col("punt") == True).and_(pl.col("punt_blocked") == True))
            .then(0)
            .when(pl.col("punt") == True)
            .then(pl.col("text").str.extract(r"(?i)punt for (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .otherwise(None),
            yds_punt_return=pl.when((pl.col("punt") == True).and_(pl.col("punt_tb") == True))
            .then(20)
            .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)fair catch|fair caught")))
            .then(0)
            .when(
                (pl.col("punt") == True).and_(
                    (pl.col("punt_downed") == True)
                    .or_(pl.col("punt_oob") == True)
                    .or_(pl.col("punt_fair_catch") == True),
                ),
            )
            .then(0)
            .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)no return|no gain")))
            .then(0)
            .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)returned \d+ yards")))
            .then(pl.col("text").str.extract(r"(?i)returned (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .when((pl.col("punt") == True).and_(pl.col("punt_blocked") == False))
            .then(pl.col("text").str.extract(r"(?i)returns for (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .when((pl.col("punt") == True).and_(pl.col("punt_blocked") == True))
            .then(pl.col("text").str.extract(r"(?i)return for (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .otherwise(None),
            yds_fumble_return=pl.when((pl.col("fumble_vec") == True).and_(pl.col("kickoff_play") == False))
            .then(pl.col("text").str.extract(r"(?i)return for (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .otherwise(None),
            yds_sacked=pl.when(pl.col("sack") == True)
            .then(-1 * pl.col("text").str.extract(r"(?i)sacked (.+)").str.extract(r"(\d+)").cast(pl.Int32))
            .otherwise(None),
        )
        # the sack's own words, up to the fumble it caused: "sacked by C.Jordan. J.Freeman fumbled. ... for 10 yards"
        _sack_text = pl.col("text").str.extract(r"(?is)\b(sacked .*)", 1).str.replace(r"(?is)\bfumble.*", "")
        play_df = play_df.with_columns(
            # ESPN's NFL grammar ("J.Gibbs up the middle to DET 22 for 4 yards",
            # "J.Goff pass short left to A.St. Brown to DET 27 for 5 yards",
            # "J.Hurts sacked at PHI 28 for -9 yards") never matches the CFB
            # phrasing above ("run for", "pass complete to", "sacked for a loss
            # of"), so those branches come back null -- and the CFB sack branch
            # reads the *yard line* out of "sacked at PHI 42". The first
            # "for N yards" after the ball-carrier is the play's gain; ESPN's
            # own ``statYardage`` is the fallback.
            yds_rushed=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed").is_null()))
            .then(
                pl.coalesce(
                    _gain_text.str.extract(r"for (-?\d+) [Yy](?:ar)?ds?", 1).cast(pl.Int32, strict=False),
                    pl.col("statYardage").cast(pl.Int32, strict=False),
                ),
            )
            .otherwise(pl.col("yds_rushed")),
            yds_receiving=pl.when(
                (pl.col("pass") == True)
                .and_(pl.col("yds_receiving").is_null())
                .and_(
                    (pl.col("int") == True)
                    .or_(
                        pl.col("_ruling")
                        .str.replace(r"(?s)TWO-POINT CONVERSION ATTEMPT.*$", "")
                        .str.contains(r"(?i)incomplete|sacked|intercepted")
                    )
                    .or_(_catch_text.str.contains(r"(?i)for no gain")),
                ),
            )
            .then(0)
            .when((pl.col("pass") == True).and_(pl.col("yds_receiving").is_null()))
            .then(
                pl.coalesce(
                    _catch_text.str.extract(r"for (-?\d+) [Yy](?:ar)?ds?", 1).cast(pl.Int32, strict=False),
                    pl.col("statYardage").cast(pl.Int32, strict=False),
                ),
            )
            .otherwise(pl.col("yds_receiving")),
            yds_sacked=pl.when((pl.col("sack") == True).and_(_sack_text.str.contains(_NFL_SACK_YARDS_RE)))
            .then(
                _sack_text.str.extract(_NFL_SACK_YARDS_RE, 1)
                .str.replace("(?i)no gain", "0")
                .str.extract(r"(-?\d+)", 1)
                .cast(pl.Int32, strict=False)
            )
            # the only yards are the fumble return's: the feed's own, if it has the loss
            .when((pl.col("sack") == True).and_(pl.col("text").str.contains(_NFL_SACK_YARDS_RE)))
            .then(pl.when(pl.col("statYardage") < 0).then(pl.col("statYardage").cast(pl.Int32, strict=False)))
            .otherwise(pl.col("yds_sacked")),
        )
        # Special teams and returns in the NFL grammar ("punts 46 yards", "kicks 65
        # yards", "34 yard field goal", "INTERCEPTED by X at DET 35. X to DET 36 for
        # 1 yard"). The CFB extractors read "for (.+)" off the whole text, which on
        # NFL text is a yard line, not a return.
        _first_gain = pl.col("text").str.extract(r"for (-?\d+) yards?", 1).cast(pl.Int32, strict=False)
        _no_gain_or_dead = pl.col("text").str.contains(
            r"(?i)for no gain|fair catch|touchback|out of bounds|downed by|\(didn't try to advance\)",
        )
        # a short-text punt return touchdown gives no punt length, but the return ran from the catch to the end zone:
        # length = the punt's spot minus (100 - return). Where ESPN's start only repeats the return length (22 of 68
        # such rows, 2014-2026) the spot is the previous row's end. 64 of the 68 match nflverse's kick_distance
        _td_return = pl.col("text").str.extract(_NFL_LEGACY_PUNT_RETURN_YDS_RE, 1).cast(pl.Int32, strict=False)
        _punt_spot = (
            pl.when(pl.col("start.yardsToEndzone") == _td_return)
            .then(pl.col("end.yardsToEndzone").shift(1))
            .otherwise(pl.col("start.yardsToEndzone"))
        )
        _td_return_punt = (_punt_spot - (100 - _td_return)).cast(pl.Int32, strict=False)
        play_df = play_df.with_columns(
            # ESPN types a muffed or fumbled punt by the recovery, so the kick is read off the sentence too
            yds_punted=pl.when(
                (pl.col("punt") == True)
                | (_play_text(pl.col("text")).str.contains(r"\bpunts \d+ yards?\b") & ~pl.col("penalty_no_play"))
            )
            .then(
                pl.coalesce(
                    # the punt told again after a reversal is the one that stands
                    pl.col("text").str.extract(r"(?s)REVERSED.*punts (\d+) yards?\b", 1).cast(pl.Int32, strict=False),
                    pl.col("text").str.extract(r"punts (\d+) yards?\b", 1).cast(pl.Int32, strict=False),
                    pl.col("yds_punted"),
                    pl.when(_td_return_punt.is_between(1, 75)).then(_td_return_punt),
                )
            )
            .otherwise(pl.col("yds_punted")),
            yds_kickoff=pl.when(pl.col("kickoff_play") == True)
            .then(
                pl.coalesce(
                    pl.col("text").str.extract(r"kicks (?:onside )?(\d+) yards", 1).cast(pl.Int32, strict=False),
                    pl.col("yds_kickoff"),
                ),
            )
            .otherwise(pl.col("yds_kickoff")),
            yds_fg=pl.coalesce(
                pl.col("text").str.extract(r"(\d{1,2}) yard field goal", 1).cast(pl.Int32, strict=False),
                pl.col("yds_fg"),
            ),
            yds_punt_return=pl.when(
                (pl.col("punt") == True).and_(pl.col("text").str.contains(_NFL_LEGACY_PUNT_RETURN_YDS_RE))
            )
            .then(pl.col("text").str.extract(_NFL_LEGACY_PUNT_RETURN_YDS_RE, 1).cast(pl.Int32, strict=False))
            .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"for -?\d+ yards?")))
            .then(_first_gain)
            .when((pl.col("punt") == True).and_(_no_gain_or_dead))
            .then(0)
            .otherwise(pl.col("yds_punt_return")),
            yds_kickoff_return=pl.when(
                (pl.col("kickoff_play") == True).and_(pl.col("text").str.contains(_NFL_LEGACY_KICK_RETURN_YDS_RE))
            )
            .then(pl.col("text").str.extract(_NFL_LEGACY_KICK_RETURN_YDS_RE, 1).cast(pl.Int32, strict=False))
            .when(
                (pl.col("kickoff_play") == True)
                .and_(pl.col("kickoff_tb") == False)
                .and_(pl.col("text").str.contains(r"for -?\d+ yards?")),
            )
            .then(_first_gain)
            .when((pl.col("kickoff_play") == True).and_(pl.col("kickoff_tb") == False).and_(_no_gain_or_dead))
            .then(0)
            .otherwise(pl.col("yds_kickoff_return")),
            yds_int_return=pl.when((pl.col("int") == True).and_(pl.col("text").str.contains("INTERCEPTED")))
            .then(pl.col("text").str.extract(_NFL_INT_RETURN_YDS_RE, 1).cast(pl.Int32, strict=False).fill_null(0))
            .otherwise(pl.col("yds_int_return")),
            yds_fumble_return=pl.when(
                (pl.col("fumble_vec") == True).and_(pl.col("text").str.contains(r"(?:RECOVERED|recovered) by")),
            )
            .then(pl.col("text").str.extract(_NFL_FUMBLE_RETURN_YDS_RE, 1).cast(pl.Int32, strict=False).fill_null(0))
            .otherwise(pl.col("yds_fumble_return")),
        )
        # Official-scoring conventions the text alone gets wrong: a run or catch
        # wiped out by a foul ("PENALTY on SEA-A.Lucas, False Start, 5 yards,
        # enforced at SEA 38 - No Play.") gains nothing -- the NFL feed marks
        # nullification explicitly with "No Play", while a holding call enforced
        # from the end of the run leaves the run standing -- and a carrier who
        # fumbles and recovers his own ball is credited with the whole advance
        # (ESPN's statYardage), not the pre-fumble segment.
        play_df = play_df.with_columns(
            yds_rushed=pl.when((pl.col("rush") == True).and_(pl.col("penalty_no_play") == True))  # noqa: E712
            .then(0)
            .when((pl.col("rush") == True).and_(pl.col("text").str.contains("and recovers")))  # noqa: E712
            .then(pl.col("statYardage").cast(pl.Int32, strict=False))
            .otherwise(pl.col("yds_rushed")),
            yds_receiving=pl.when(
                (pl.col("pass") == True).and_(pl.col("penalty_no_play") == True),  # noqa: E712
            )
            .then(0)
            .otherwise(pl.col("yds_receiving")),
        )
        play_df = play_df.with_columns(
            # a declined / offsetting foul moves no yards unless another foul on the play is enforced ("Face Mask (15
            # Yards), declined." is 0; "... declined. PENALTY on ARZ-K.Beachum, Offensive Holding, 10 yards, enforced
            # at BUF 22 - No Play." is 10). The old test read penalty_detail labels it is never given (the foul's name).
            yds_penalty=pl.when(
                ((pl.col("penalty_declined") == True) | (pl.col("penalty_offset") == True)).fill_null(False)
                & (pl.col("text").str.contains(r"(?i)\b\d+ yards?, (?:enforced|accepted)").fill_null(False) == False)
            )
            .then(0)
            .when(pl.col("yds_penalty").is_not_null())
            .then(pl.col("yds_penalty"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("rush") == True),
            )
            .then(pl.col("statYardage") - pl.col("yds_rushed"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("int") == True),
            )
            .then(pl.col("statYardage") - pl.col("yds_int_return"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("pass") == True)
                .and_(pl.col("sack") == False)
                .and_(pl.col("type.text") != "Pass Incompletion"),
            )
            .then(pl.col("statYardage") - pl.col("yds_receiving"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("pass") == True)
                .and_(pl.col("sack") == False)
                .and_(pl.col("type.text") == "Pass Incompletion"),
            )
            .then(pl.col("statYardage"))
            .when(
                (pl.col("penalty_detail").is_not_null())
                .and_(pl.col("yds_penalty").is_null())
                .and_(pl.col("pass") == True)
                .and_(pl.col("sack") == True),
            )
            .then(pl.col("statYardage") - pl.col("yds_sacked"))
            .when(pl.col("type.text") == "Penalty")
            .then(pl.col("statYardage"))
            .otherwise(None),
        )
        return play_df.drop("_ruling", "_catch")

    def __add_player_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        return (
            play_df.pipe(_credit_pass_and_rush)
            .pipe(_credit_defenders_and_punts)
            .pipe(_credit_kick_returns)
            .pipe(_credit_fumbles)
            .pipe(_credit_offense)
            .pipe(_credit_defense)
            .pipe(_credit_pass_breakups)
            .pipe(_publish_player_names)
        )

    def __add_two_pt_probs(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Append the PAT-vs-2pt decision columns to touchdown rows (CFB parity).

        ESPN folds the try into the touchdown row, so the decision state is the
        scoring team's lead **after** the six points on that row; the columns
        (``two_pt_wp`` / ``xp_wp`` / ``prob_2pt`` / ``two_pt_recommendation`` /
        ``two_pt_wp_diff``) come from
        :func:`sportsdataverse.nfl.nfl_fourth_down.get_2pt_probs`. Every other row
        is null, and when the download-on-demand WP model is unavailable the
        columns are emitted null with a ``RuntimeWarning`` rather than failing the
        pipeline. Idempotent.
        """
        import sportsdataverse.nfl.nfl_fourth_down as _fd

        decision_cols = ["two_pt_wp", "xp_wp", "prob_2pt", "two_pt_recommendation", "two_pt_wp_diff"]
        if "two_pt_recommendation" in play_df.columns:
            return play_df

        def _with_null_decisions(frame: pl.DataFrame) -> pl.DataFrame:
            return frame.with_columns(
                [
                    (
                        pl.lit(None, dtype=pl.Utf8).alias(c)
                        if c == "two_pt_recommendation"
                        else pl.lit(None, dtype=pl.Float64).alias(c)
                    )
                    for c in decision_cols
                    if c not in frame.columns
                ],
            )

        required = ("id", "td_play", "pos_score_diff_start", "period", "clock.minutes", "clock.seconds")
        if any(c not in play_df.columns for c in required):
            return _with_null_decisions(play_df)
        tried = pl.lit(False)
        for c in ("xp_attempt", "two_point_attempt"):
            if c in play_df.columns:
                tried = tried | (pl.col(c) == True)  # noqa: E712
        # an overtime try is valued by its possession number and the game's season type, like a fourth down
        src, ot_exprs = _espn_ot_context(play_df, self.gameId)
        tds = src.filter((pl.col("td_play") == True).and_(tried))  # noqa: E712
        if tds.height == 0:
            return _with_null_decisions(play_df)
        view = _espn_try_view(tds, self.gameId, ot_exprs)
        try:
            scored = _fd.get_2pt_probs(view)
        except Exception as exc:  # the try decision must never cost the pipeline
            warnings.warn(
                f"two-point decision columns unavailable for {self.gameId}: {exc}", RuntimeWarning, stacklevel=2
            )
            return _with_null_decisions(play_df)
        scored_pl = pl.from_pandas(scored).with_columns(pl.col("go_index").cast(pl.UInt32))
        keyed = view.select("go_index", "play_id").join(scored_pl, on="go_index", how="left").drop("go_index")
        keyed = keyed.with_columns(pl.col("play_id").cast(play_df.schema["id"]))
        return play_df.join(keyed, left_on="id", right_on="play_id", how="left")

    def __add_naive_wp_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """CFB-named aliases of the spread-free win probability.

        The NFL frame already carries both views nflfastR-style -- ``wp`` (no
        Vegas line) and ``vegas_wp`` -- while ``wp_before`` / ``wp_after`` are the
        spread-adjusted series the page reads. The CFB processor publishes the
        spread-free series under ``*_naive`` names; this emits the same names
        from ``wp`` so a consumer can read either league identically.
        """
        if "wp" not in play_df.columns:
            return play_df
        # Late timeout and warning rows can follow the final snap (400791625,
        # 401326436). They keep zero WPA while the last real play settles.
        stoppage = pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False)
        number = pl.col("game_play_number")
        last_play = number == number.filter(~stoppage).max().over("game_id")
        completed = pl.col("status_type_completed") == True  # noqa: E712
        # nflfastR home_wpa = lead(home_wp) - home_wp, marker rows filled up from the next play: every
        # real play hands over to the next real play past any clock stoppage, flipped when that play is
        # the other team's (calculate_wpa's half-end rule, 2.26). Read from the next ROW through this
        # play's own possession change, a half-ending kneel took the other team's kickoff unflipped, and
        # a play before a Timeout read the Timeout's own wp, flipped when ESPN filed it to the other
        # team (2.27). Where no Timeout follows, change_of_pos_team is exactly "the next play is the
        # other team's", so those rows do not move.
        team = pl.col("start.pos_team.id")
        naive_next_team, naive_next_wb = _next_play(team, stoppage), _next_play(pl.col("wp_before_naive"), stoppage)
        return (
            play_df.with_columns(wp_before_naive=pl.col("wp").cast(pl.Float64))
            .with_columns(
                wp_after_naive=pl.when(pl.col("type.text").is_in(clock_stoppage_vec))
                .then(pl.col("wp_before_naive"))
                .when(completed.and_(last_play).and_(pl.col("pos_score_diff_end") > 0))
                .then(1.0)
                .when(completed.and_(last_play).and_(pl.col("pos_score_diff_end") < 0))
                .then(0.0)
                .when(team != naive_next_team)
                .then(1.0 - naive_next_wb)
                .otherwise(naive_next_wb)
                .fill_null(pl.col("wp_before_naive")),
            )
            .with_columns(
                wpa_naive=pl.col("wp_after_naive") - pl.col("wp_before_naive"),
                def_wp_before_naive=1.0 - pl.col("wp_before_naive"),
                def_wp_after_naive=1.0 - pl.col("wp_after_naive"),
                home_wp_before_naive=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("wp_before_naive"))
                .otherwise(1.0 - pl.col("wp_before_naive")),
                # START team, as calculate_wpa: every wp_after_naive branch is in that team's frame
                # (keyed on the end team, a turnover or punt flipped home WP twice, 2.27)
                home_wp_after_naive=pl.when(team == pl.col("homeTeamId"))
                .then(pl.col("wp_after_naive"))
                .otherwise(1.0 - pl.col("wp_after_naive")),
                lead_wp_before_naive=pl.col("wp_before_naive").shift(-1),
                lead_wp_before2_naive=pl.col("wp_before_naive").shift(-2),
                wp_touchback_naive=pl.when(pl.col("type.text").is_in(kickoff_vec))
                .then(pl.col("wp_before_naive"))
                .otherwise(None),
            )
            .with_columns(
                away_wp_before_naive=1.0 - pl.col("home_wp_before_naive"),
                away_wp_after_naive=1.0 - pl.col("home_wp_after_naive"),
            )
        )

    # (name column, credited-team column) for every extracted player name; the
    # id column is the name column with ``_name`` -> ``_id`` (``sack_player_name2``
    # -> ``sack_player_id2``), matching the CFB processor's columns.
    _PLAYER_ID_TEAM_MAP = (
        ("passer_player_name", "pos_team"),
        ("rusher_player_name", "pos_team"),
        ("receiver_player_name", "pos_team"),
        ("sack_player_name", "def_pos_team"),
        ("sack_player_name2", "def_pos_team"),
        ("interception_player_name", "def_pos_team"),
        ("pass_breakup_player_name", "def_pos_team"),
        ("fumble_forced_player_name", "forced_fumble_team"),
        ("fumble_recovered_player_name", "fumble_recovery_team"),
        ("fumble_player_name", "fumbling_team"),
        ("punter_player_name", "kicking_team"),
        ("punt_return_player_name", "return_team"),
        ("punt_block_player_name", "return_team"),
        ("punt_block_return_player_name", "return_team"),
        ("kickoff_player_name", "kicking_team"),
        ("kickoff_return_player_name", "return_team"),
        ("fg_kicker_player_name", "kicking_team"),
        ("fg_block_player_name", "return_team"),
        ("fg_return_player_name", "return_team"),
        ("xp_kicker_player_name", "__xp_kick_team"),
    )

    def __join_participants(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Overwrite text-extracted names and ids with ESPN's per-play participants.

        Mirrors the CFB processor's step: the same ``sports.core.api.espn.com``
        plays endpoint and ``cdn.espn.com`` playbyplay sidecar
        (:func:`sportsdataverse.nfl.nfl_play_participants.espn_nfl_play_participants`),
        coalesced by :func:`sportsdataverse.football.play_participants.coalesce_participants`
        with the participant athlete ids taking precedence. Falls back to the
        unchanged frame on any failure so offline paths are unaffected.
        """
        self._participant_names_joined = False  # read by __attach_player_ids (lateral full names)
        passed = getattr(self, "participants", None)
        if passed is None and not getattr(self, "join_participants", True):
            return play_df
        try:
            if passed is not None:
                parts = passed if hasattr(passed, "height") else pl.DataFrame(passed)
            else:
                from sportsdataverse.nfl.nfl_play_participants import espn_nfl_play_participants

                parts = espn_nfl_play_participants(self.gameId)
                self.participants = parts  # the usage box reads it from the instance
            if parts is None or parts.height == 0 or "id" not in play_df.columns:
                return play_df
            joined = _coalesce_participants(play_df, parts, prefer_ids=True)
            if "athlete_name" in joined.columns:
                # the QBR box joins on athlete_name, derived from the pre-join names
                joined = joined.with_columns(
                    athlete_name=pl.when(pl.col("passer_player_name").is_not_null())
                    .then(pl.col("passer_player_name"))
                    .when(pl.col("rusher_player_name").is_not_null())
                    .then(pl.col("rusher_player_name"))
                    .otherwise(pl.col("athlete_name")),
                )
            joined = _add_forced_fumbles(joined)
            self._participant_names_joined = True
            return joined
        except Exception as exc:
            logging.debug(f"{self.gameId}: __join_participants fallback -- {exc}")
            return play_df

    def __add_participant_slots(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """nflverse-named tackle, penalty, touchdown, block, holder and snapper slots from ESPN's participants.

        See :func:`sportsdataverse.nfl.nfl_participant_slots.add_participant_slots`; it also fills
        ``fumble_player_*`` from ESPN's ``fumbler``. The columns are always added, null when the
        participants are unavailable. It reads the participants even when the name join fell back: it
        takes the release's JSON-text ids, which ``coalesce_participants`` does not. Participants it
        cannot read (float ids, a malformed frame) leave the slots null with a warning, as the join falls back.
        """
        parts = getattr(self, "participants", None)
        try:
            if parts is not None and not hasattr(parts, "height"):
                parts = pl.DataFrame(parts)
            return _add_participant_slots(play_df, parts)
        except (ValueError, TypeError, pl.exceptions.PolarsError) as exc:
            logger.warning(f"{self.gameId}: participant slots left null -- {exc}")
            return _add_participant_slots(play_df, None)

    def __attach_player_ids(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Attach ESPN athlete ids to every extracted ``*_player_name``.

        ESPN's NFL summary ships no per-play ``participants`` array (the CFB
        feed does), so the ids come from the game's own ``boxscore.players``:
        every athlete with a stat line, keyed by team and by the text form of
        the name -- first-initial prefixes of one to five letters
        (``D.Watson``, ``Bri.Thomas``, ``Josh.Brown``) plus the surname with any
        Jr./Sr./numeral suffix dropped. A key that maps to two athletes on the same team is
        left unresolved rather than guessed. Team-aware: each name column is
        matched against the team that fielded it.
        """
        box = self.json.get("boxscore") if isinstance(self.json, dict) else None
        rows = _parse_espn_player_box(box) if box else []
        mapping: dict[str, str | None] = {}
        for r in rows:
            tid, aid, name = r.get("team_id"), r.get("athlete_id"), r.get("athlete")
            if tid is None or not aid or not name:
                continue
            tokens = _NFL_NAME_SUFFIX_RE.sub("", str(name)).strip().split()
            if len(tokens) < 2:
                continue
            first, rest = tokens[0], " ".join(tokens[1:]).lower()
            # ESPN's initials run one to five letters ("D.Watson", "Bri.Thomas", "Josh.Brown")
            keys = [f"{tid}|{first[:k].lower()}.{rest}" for k in range(1, min(len(first), 5) + 1)]
            keys.append(f"{tid}|{first.lower()} {rest}")  # the participants' full display name
            for key in keys:
                mapping[key] = None if key in mapping and mapping[key] != str(aid) else str(aid)
        mapping = {k: v for k, v in mapping.items() if v is not None}
        if not mapping:
            return play_df
        play_df = play_df.with_columns(__xp_kick_team=_xp_kick_team())
        exprs = []
        for name_col, team_col in self._PLAYER_ID_TEAM_MAP:
            if name_col not in play_df.columns or team_col not in play_df.columns:
                continue
            id_col = name_col.replace("_name", "_id")
            key = pl.concat_str(
                [
                    pl.col(team_col).cast(pl.Int64).cast(pl.Utf8),
                    pl.lit("|"),
                    pl.col(name_col).str.replace(_NFL_NAME_SUFFIX_RE.pattern, "").str.strip_chars().str.to_lowercase(),
                ],
            )
            resolved = (
                pl.when(pl.col(name_col).is_not_null().and_(pl.col(team_col).is_not_null()))
                .then(key.replace_strict(mapping, default=None, return_dtype=pl.Utf8))
                .otherwise(None)
            )
            # an id the participants join already supplied wins
            if id_col in play_df.columns:
                resolved = pl.coalesce(pl.col(id_col).cast(pl.Utf8), resolved)
            exprs.append(resolved.alias(id_col))
        out = (play_df.with_columns(exprs) if exprs else play_df).drop("__xp_kick_team")
        full_names = {str(r["athlete_id"]): str(r["athlete"]) for r in rows if r.get("athlete_id") and r.get("athlete")}
        if not getattr(self, "_participant_names_joined", False):
            # without the participants join every play keeps the text name: a lateral must too, or one id
            # would carry two names in a game (the box score groups by name)
            return out
        return _lateral_full_names(out, full_names)

    def __add_air_yards_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Air yards / yards after catch for completions.

        ESPN's NFL play text carries no catch spot (the CFB feed's ``"caught at
        OU35"``), but every NFL play row ships ``yardsAfterCatch``; for a completed
        pass ``air_yards = yds_receiving - yardsAfterCatch``. Incompletions have
        no air-yards signal in the feed and stay null, so the box's ``aDOT`` is
        over completions only.
        """
        if "yardsAfterCatch" in play_df.columns:
            yac = pl.col("yardsAfterCatch").cast(pl.Int64, strict=False)
        else:
            yac = pl.lit(None, dtype=pl.Int64)
        comp = (pl.col("pass") == True).and_(pl.col("completion") == True).and_(pl.col("sack") == False)  # noqa: E712
        return (
            play_df.with_columns(yards_after_catch=pl.when(comp).then(yac).otherwise(None))
            .with_columns(
                air_yards=pl.when(comp.and_(pl.col("yards_after_catch").is_not_null()))
                .then(pl.col("yds_receiving").cast(pl.Int64, strict=False) - pl.col("yards_after_catch"))
                .otherwise(None),
            )
            .with_columns(
                air_yardsToEndzone=pl.when(pl.col("air_yards").is_not_null())
                .then(pl.col("start.yardsToEndzone").cast(pl.Int64, strict=False) - pl.col("air_yards"))
                .otherwise(None),
            )
        )

    def __add_attribution_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Resolve the credited team per play (shared football attribution, NFL text parsers)."""
        return _add_attribution_cols(
            play_df,
            parse_recovery_abbrevs=_nfl_parse_recovery_abbrevs,
            parse_recovery_sides=_nfl_parse_recovery_sides,
            parse_penalty_team_side=_nfl_parse_penalty_team_side,
            parse_penalty_spot=_nfl_parse_penalty_spot,
            trust_text_side=True,
            max_penalty_yards=99,
            ruled_text=_standing_ruling(pl.col("text")),
            parse_fumbles=_nfl_parse_fumbles,
            void_fumble=_nfl_void_fumble(),
        )

    def __add_penalty_first_down(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """``penalty_1st_conv`` from the NFL grammar, once ``penalized_team`` is known (C-H3).

        The value set in ``__setup_penalty_data`` (the CFB phrase "1st down") feeds attribution's
        side vote only; everything after reads this one (the refine step's ``downs_turnover``, both
        series counters).
        """
        return play_df.with_columns(penalty_1st_conv=_nfl_penalty_first_down())

    def __refine_play_types_post_attribution(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Correct two play-type labels that need the post-attribution turnover signal."""
        return _refine_play_types_post_attribution(play_df, normalplay=normalplay, end_change_vec=end_change_vec)

    def __add_series_data(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """cfbfastR's series / first-down decomposition (shared football series module).

        ``first_down_penalty`` is nflfastR's (GSIS stat 5): the play's penalty first down, also
        where the play's yards reached the line (11% of nflverse's, 2010 and 2023). The shared
        module's CFB bucket drops those and only knows the NCAA automatic fouls (C-H3).
        """
        return (
            _add_series_data(play_df, penalty=penalty, normalplay=normalplay, wiped_can_convert=False)
            .with_columns(first_down_penalty=pl.col("penalty_1st_conv").fill_null(False))
            .with_columns(first_down_earned=pl.col("first_down_yards") | pl.col("first_down_penalty"))
        )

    def __credit_to_spot_of_foul(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Official-scoring credit for a run or catch that drew an offensive foul.

        When the offense is flagged during a run or after a catch and the
        penalty is enforced from a spot BEHIND where the play ended
        ("D.Swift right tackle to CHI 37 for 17 yards (Ja.Horn).PENALTY on
        CHI-R.Odunze, Offensive Holding, 10 yards, enforced at CHI 29"), the
        official rushing / receiving yardage is the gain up to the spot of the
        foul -- 9 here, not 17 and not 0. ESPN's box scores it that way on every
        such play in 2026 week 1 (Swift 132 -> 124, Brooks 24 -> 14, Henry 150
        -> 144, Barkley 87 -> 83 once credited to the spot). A foul enforced at
        or beyond the end of the play (dead-ball) leaves the yardage standing;
        "No Play" rows are already zeroed upstream.
        """
        # the play's own gains, kept for the penalty counterfactual (__process_epa), which prices a flag as the play
        # it took away: "22 yards plus the 10", not the gain to the spot (dropped there, and by the cleaning run)
        play_df = play_df.with_columns(
            _yds_rushed_play=pl.col("yds_rushed") if "yds_rushed" in play_df.columns else pl.lit(None, dtype=pl.Int32),
            _yds_receiving_play=(
                pl.col("yds_receiving") if "yds_receiving" in play_df.columns else pl.lit(None, dtype=pl.Int32)
            ),
        )
        needed = {
            "penalty_flag",
            "penalty_side",
            "penalty_declined",
            "penalty_offset",
            "penalty_no_play",
            "start.yardsToEndzone",
            "homeTeamAbbrev",
            "awayTeamAbbrev",
            "homeTeamId",
            "pos_team",
        }
        if not needed.issubset(play_df.columns):
            return play_df
        enf_abbr = (
            pl.col("text")
            .str.extract(r"enforced at ([A-Z]{2,3}) \d{1,2}", 1)
            .replace_strict(
                _NFL_TEXT_TEAM_ALIASES, default=pl.col("text").str.extract(r"enforced at ([A-Z]{2,3}) \d{1,2}", 1)
            )
        )
        enf_yl = pl.col("text").str.extract(r"enforced at (?:[A-Z]{2,3} )?(\d{1,2})", 1).cast(pl.Int32, strict=False)
        off_abbr = (
            pl.when(pl.col("pos_team") == pl.col("homeTeamId"))
            .then(pl.col("homeTeamAbbrev"))
            .otherwise(pl.col("awayTeamAbbrev"))
            .str.to_uppercase()
        )
        on_offense_side = _nfl_same_club(enf_abbr, off_abbr)
        enf_y100 = (
            pl.when(enf_abbr.is_null() & (enf_yl == 50))
            .then(pl.lit(50))
            .when(on_offense_side)
            .then(100 - enf_yl)
            .otherwise(enf_yl)
        )
        offensive_foul = (
            (pl.col("penalty_flag") == True)  # noqa: E712
            .and_(pl.col("penalty_side") == "off")
            .and_(pl.col("penalty_declined") == False)  # noqa: E712
            .and_(pl.col("penalty_offset") == False)  # noqa: E712
            # the text, not penalty_no_play: a play that stands can tell another snap's foul, the try's or an overturned
            # one, and the spot is that foul's (3209160194017, 4005542932688, 4011280791968)
            .and_(~pl.col("text").str.contains(r"(?i)\bno play\b"))
            .and_(enf_y100.is_not_null())
        )
        credited = (pl.col("start.yardsToEndzone") - enf_y100).cast(pl.Int32)
        rush_end = pl.col("start.yardsToEndzone") - pl.col("yds_rushed")
        recv_end = pl.col("start.yardsToEndzone") - pl.col("yds_receiving")
        # On a plain run or catch (no flag, no fumble) ESPN's per-play
        # statYardage is the official spot-to-spot gain and the text is not
        # always: "C.Heyward up the middle to MIA 34 for no gain" is scored as
        # 1 yard in ESPN's box. Text stays the source only where statYardage
        # bundles something else (penalties, fumbles).
        plain = (
            (pl.col("penalty_flag") == False)
            .and_(pl.col("fumble_vec") == False)
            .and_(pl.col("statYardage").is_not_null())
        )  # noqa: E712
        plain_rush = plain.and_(pl.col("type.text").is_in(["Rush", "Rushing Touchdown"]))
        plain_catch = plain.and_(
            pl.col("type.text").is_in(["Pass Reception", "Pass Completion", "Passing Touchdown"])
        ).and_(
            pl.col("completion") == True  # noqa: E712
        )  # noqa: E712
        play_df = play_df.with_columns(
            yds_rushed=pl.when((pl.col("rush") == True).and_(plain_rush))  # noqa: E712
            .then(pl.col("statYardage").cast(pl.Int32, strict=False))
            .otherwise(pl.col("yds_rushed")),
            yds_receiving=pl.when((pl.col("pass") == True).and_(plain_catch))  # noqa: E712
            .then(pl.col("statYardage").cast(pl.Int32, strict=False))
            .otherwise(pl.col("yds_receiving")),
        )
        play_df = play_df.with_columns(
            yds_rushed=pl.when(offensive_foul.and_(pl.col("rush") == True).and_(enf_y100 > rush_end))  # noqa: E712
            .then(credited)
            .otherwise(pl.col("yds_rushed")),
            yds_receiving=pl.when(
                offensive_foul.and_(pl.col("pass") == True)
                .and_(pl.col("completion") == True)
                .and_(enf_y100 > recv_end),  # noqa: E712
            )
            .then(credited)
            .otherwise(pl.col("yds_receiving")),
        )
        # A fumble someone else recovers credits the carrier up to where it was touched or recovered when the ball went
        # backwards ("to CLV 36 for 17 yards ... recovered by JAX-B.Tuten at CLV 41" -> 12), and never with a teammate's
        # advance. A loss is made good up to the line when the ball is recovered farther on ("to MIN 49 for -3 yards ...
        # RECOVERED by DET-E.Sims at DET 48" -> 0), as in ESPN's box. His own recovery is read below. Only the ruling
        # that stands counts: an overturned fumble ("... ball out of bounds at BLT 44. ... REVERSED. W.McGahee right end
        # to IND 32 for 16 yards") moves nothing.
        ruling = _play_text(pl.col("text"))
        ruling = pl.when(pl.col("completion") == True).then(_from_the_throw(ruling)).otherwise(ruling)
        # The same yard number on the other half of the field is a slip of ESPN's, not a ball that went that far.
        down_abbr = ruling.str.extract(_NFL_TACKLE_SPOT_RE, 1)
        down_line = ruling.str.extract(_NFL_TACKLE_SPOT_RE, 2).cast(pl.Int32, strict=False)

        def _spot_y100(pattern: str) -> pl.Expr:
            raw = ruling.str.extract(pattern, 1)
            abbr = raw.replace_strict(_NFL_TEXT_TEAM_ALIASES, default=raw)
            line = ruling.str.extract(pattern, 2).cast(pl.Int32, strict=False)
            wrong_half = ((raw != down_abbr) & (line == down_line) & (line < 45)).fill_null(False)
            return (
                pl.when(wrong_half)
                .then(None)
                .when(line == 50)
                .then(line)
                .when(abbr.is_not_null())
                .then(pl.when(_nfl_same_club(abbr, off_abbr)).then(100 - line).otherwise(line))
            )

        rec_y100 = _spot_y100(_NFL_RECOVERY_SPOT_RE)
        rec_credit = (pl.col("start.yardsToEndzone") - rec_y100).cast(pl.Int32)
        lost_or_teammate = (
            (pl.col("fumble_vec") == True)
            .and_(ruling.str.contains(r"(?s)and recovers|(?:Lateral|Pass back) to .*FUMBLES") == False)
            .and_(rec_y100.is_not_null())
        )

        # The fumbler's own recovery ends his gain where he fell on it or was then stopped, ahead of the tackle or
        # behind it ("to SF 14 for 4 yards ... and recovers at SF 15" -> 5); a ball that rolls out of bounds only ever
        # costs him yards.
        def _end_credit(pattern: str) -> pl.Expr:
            return (pl.col("start.yardsToEndzone") - _spot_y100(pattern)).cast(pl.Int32)

        # a declined foul, or the defense's marked off after the play, leaves the gain as it was
        flag_moves_nothing = (pl.col("penalty_flag") == False).or_(
            ((pl.col("penalty_declined") == True) | (pl.col("penalty_side") == "def"))
            .and_(ruling.str.contains(r"(?i)\bno play\b") == False)
            .fill_null(False)
        )
        one_fumble = (
            (pl.col("fumble_vec") == True)
            .and_(ruling.str.count_matches("FUMBLES") == 1)
            .and_(flag_moves_nothing)
            .and_(ruling.str.contains(r"Lateral to|Pass back to|Handoff to|Aborted") == False)
        )
        picked_up_his_snap = ruling.str.contains("and recovers") | (
            ruling.str.extract(_NFL_CENTER_FUMBLE_RE, 1)
            == ruling.str.extract(r"FUMBLES[^.]*?, recovered by [A-Z]{2,3}-(" + _NFL_NAME + r")", 1)
        ).fill_null(False)
        own_credit = pl.when(one_fumble).then(
            pl.coalesce(_end_credit(_NFL_OWN_ADVANCE_END_RE), _end_credit(_NFL_OWN_RECOVERY_END_RE))
        )
        snap_gain = pl.coalesce(_end_credit(_NFL_SNAP_END_RE), pl.col("yds_rushed"))
        out_credit = pl.when(one_fumble).then(_end_credit(_NFL_FUMBLE_OUT_RE))
        return play_df.with_columns(
            # A fumbled snap is a carry for no yards: the loss is the fumble's. On 63 of the 75 in 2025 ESPN's box
            # leaves the loss out of the rusher's yards and on 9 it agrees either way. On the other 3 he picks the ball
            # up and runs past the line ("and recovers at MIA 14. T.Tagovailoa to MIA 22"): he keeps the net gain.
            # The box treats a snap the center is charged with the same way (277 of the 300 it can settle, 2008-26, and
            # many of the rest differ on another of his runs).
            yds_rushed=pl.when((pl.col("rush") == True) & ruling.str.contains(_NFL_ABORTED_SNAP_RE))
            .then(
                pl.when(picked_up_his_snap & (snap_gain > 0) & (ruling.str.contains("SAFETY") == False))
                .then(snap_gain)
                .otherwise(pl.lit(0, pl.Int32))
            )
            .when(lost_or_teammate.and_(pl.col("rush") == True).and_(pl.col("yds_rushed").is_not_null()))
            .then(pl.min_horizontal(rec_credit, pl.col("yds_rushed").clip(lower_bound=0)))
            .when((pl.col("rush") == True).and_(own_credit.is_not_null()))
            .then(own_credit)
            .when((pl.col("rush") == True).and_(out_credit < pl.col("yds_rushed")))
            .then(out_credit)
            .otherwise(pl.col("yds_rushed")),
            yds_receiving=pl.when(
                lost_or_teammate.and_(pl.col("completion") == True).and_(pl.col("yds_receiving").is_not_null()),
            )
            .then(pl.min_horizontal(rec_credit, pl.col("yds_receiving").clip(lower_bound=0)))
            .when((pl.col("completion") == True).and_(own_credit.is_not_null()))
            .then(own_credit)
            .when((pl.col("completion") == True).and_(out_credit < pl.col("yds_receiving")))
            .then(out_credit)
            .otherwise(pl.col("yds_receiving")),
            # lateral after a catch: the row's yds_receiving stays the passer's
            # credit (statYardage); the receiver box moves the lateral yards to
            # the lateral recipient. Only after a catch: a lateral on an interception
            # return is the defense's and moves none of the intended receiver's yards.
            lateral_player_name=pl.when(pl.col("completion").fill_null(False) == True).then(
                pl.col("text").str.extract(_NFL_LATERAL_NAME_RE, 1)
            ),
            yds_lateral=pl.when(pl.col("completion").fill_null(False) == True).then(
                pl.col("text").str.extract(_NFL_LATERAL_YDS_RE, 1).cast(pl.Int32, strict=False)
            ),
        )

    def __after_cols(self, play_df: pl.DataFrame) -> pl.DataFrame:
        play_df = (
            play_df.with_columns(
                new_down=pl.when(pl.col("type.text").is_in(clock_stoppage_vec))
                .then(pl.col("start.down"))
                .when((pl.col("type.text").is_in(penalty)).and_(pl.col("penalty_1st_conv") == True))
                .then(1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == False),
                )
                .then(pl.col("start.down"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") <= 3),
                )
                .then(pl.col("start.down") + 1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4),
                )
                .then(1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") <= 3),
                )
                .then(pl.col("start.down") + 1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4),
                )
                .then(1)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(1)
                .otherwise(pl.col("start.down")),
                new_distance=pl.when(pl.col("type.text").is_in(clock_stoppage_vec))
                .then(pl.col("start.distance"))
                .when((pl.col("type.text").is_in(penalty)).and_(pl.col("penalty_1st_conv") == True))
                .then(10)
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == False),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") <= 3),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == True)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") <= 3),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance"))
                    .and_(pl.col("start.down") == 4),
                )
                .then(pl.col("start.distance"))
                .when(
                    (pl.col("type.text").is_in(penalty))
                    .and_(pl.col("penalty_1st_conv") == False)
                    .and_(pl.col("penalty_offset") == False)
                    .and_(pl.col("penalty_declined") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(pl.col("start.distance"))
                .otherwise(pl.col("start.distance")),
                middle_8=pl.when(
                    (pl.col("start.adj_TimeSecsRem") >= 1560).and_(pl.col("start.adj_TimeSecsRem") <= 2040),
                )
                .then(True)
                .otherwise(False),
                # ESPN's start.yardLine is home-relative (see the start.yard conversion), so it
                # only reads as field position for the away offense; yards to the end zone is
                # the offense's frame. Goal-to-go is the CFB equality: the line to gain is the goal.
                rz_play=pl.when(pl.col("start.yardsToEndzone") <= 20).then(True).otherwise(False),
                under_2=pl.when(pl.col("start.TimeSecsRem") <= 120).then(True).otherwise(False),
                goal_to_go=pl.when(pl.col("start.distance") == pl.col("start.yardsToEndzone"))
                .then(True)
                .otherwise(False),
                scoring_opp=pl.when(pl.col("start.yardsToEndzone") <= 40).then(True).otherwise(False),
                # Gate on `rush`, the stuff-rate denominator, not `type.text == "Rush"`: a carry the
                # feed types as a fumble recovery or a safety is a rush in the denominator, so with the
                # literal type it could never count as a stuff (about 110-230 carries a season since
                # 2008), and a 1- or 2-yard rushing touchdown was never a stopped run. Kneels stay out.
                stuffed_run=pl.when(
                    (pl.col("rush") == True)
                    .and_(pl.col("yds_rushed") <= 0)
                    .and_(pl.col("kneel_down").fill_null(False) == False)
                )
                .then(True)
                .otherwise(False),
                stopped_run=pl.when(
                    (pl.col("rush") == True)
                    .and_(pl.col("yds_rushed") <= 2)
                    .and_(pl.col("kneel_down").fill_null(False) == False)
                )
                .then(True)
                .otherwise(False),
                # An opportunity is a carry that REACHED 4 yards (`>= 4`; it read `<= 4`, so short
                # runs counted and the rate ran ~0.62 against the ladder's ~0.46). Gate on `rush`,
                # as the CFB processor does: `type.text == "Rush"` drops "Rushing Touchdown" and
                # fumbled rushes, so a 60-yard TD run was no highlight run and left
                # adj_rush_yardage null while line_yards below gates on `rush`.
                opportunity_run=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") >= 4))
                .then(True)
                .otherwise(False),
                highlight_run=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") >= 8))
                .then(True)
                .otherwise(False),
                # The standard per-yard adjusted-line-yards band (losses 120%, yards 0-4 100%, yards
                # 5-10 50%, beyond 10 0%; cap 7): the line takes half of yards 5-10, the carrier
                # (second level) the other half, open field everything past 10, so the three parts sum
                # to the carry. The old 0-3 / 4-8 / cap 5.5 band paired with `adj - 4` here came up
                # half a yard short on every carry of 4+ (C-H1, C-NF-3).
                adj_rush_yardage=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") > 10))
                .then(10)
                .when((pl.col("rush") == True).and_(pl.col("yds_rushed") <= 10))
                .then(pl.col("yds_rushed"))
                .otherwise(None),
            )
            .with_columns(
                line_yards=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") < 0))
                .then(1.2 * pl.col("adj_rush_yardage"))
                .when((pl.col("rush") == True).and_(pl.col("yds_rushed") <= 4))
                .then(pl.col("adj_rush_yardage"))
                .when((pl.col("rush") == True).and_(pl.col("yds_rushed") <= 10))
                .then(4 + 0.5 * (pl.col("adj_rush_yardage") - 4))
                .when((pl.col("rush") == True).and_(pl.col("yds_rushed") > 10))
                .then(7.0)
                .otherwise(None),
                second_level_yards=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") >= 4))
                .then(0.5 * (pl.col("adj_rush_yardage") - 4))
                .when(pl.col("rush") == True)
                .then(0)
                .otherwise(None),
                open_field_yards=pl.when((pl.col("rush") == True).and_(pl.col("yds_rushed") > 10))
                .then(pl.col("yds_rushed") - pl.col("adj_rush_yardage"))
                .when(pl.col("rush") == True)
                .then(0)
                .otherwise(None),
            )
            .with_columns(
                highlight_yards=pl.col("second_level_yards") + pl.col("open_field_yards"),
            )
            .with_columns(
                opp_highlight_yards=pl.when(pl.col("opportunity_run") == True)
                .then(pl.col("highlight_yards"))
                .when((pl.col("opportunity_run") == False).and_(pl.col("rush") == True))
                .then(0)
                .otherwise(None),
                short_rush_success=pl.when(
                    (pl.col("start.distance") < 2)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(True)
                .when(
                    (pl.col("start.distance") < 2)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("statYardage") < pl.col("start.distance")),
                )
                .then(False)
                .otherwise(None),
                short_rush_attempt=pl.when((pl.col("start.distance") < 2).and_(pl.col("rush") == True))
                .then(True)
                .when((pl.col("start.distance") >= 2).and_(pl.col("rush") == True))
                .then(False)
                .otherwise(None),
                power_rush_success=pl.when(
                    (pl.col("start.distance") < 2)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("start.down").is_in([3, 4]))
                    .and_(pl.col("statYardage") >= pl.col("start.distance")),
                )
                .then(True)
                .when(
                    (pl.col("start.distance") < 2)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("start.down").is_in([3, 4]))
                    .and_(pl.col("statYardage") < pl.col("start.distance")),
                )
                .then(False)
                .otherwise(None),
                power_rush_attempt=pl.when(
                    (pl.col("start.distance") < 2)
                    .and_(pl.col("rush") == True)
                    .and_(pl.col("start.down").is_in([3, 4])),
                )
                .then(True)
                # every other run, as short_rush_attempt: this branch repeated the one above, so the column was True or
                # null and its mean, the box's rushing_power_rate, was always 1.0 (NM-0544)
                .when(pl.col("rush") == True)
                .then(False)
                .otherwise(None),
                early_down=pl.when(
                    ((pl.col("down_1") == True).or_(pl.col("down_2") == True)).and_(pl.col("scrimmage_play") == True),
                )
                .then(True)
                .otherwise(False),
                late_down=pl.when(
                    ((pl.col("down_3") == True).or_(pl.col("down_4"))).and_(pl.col("scrimmage_play") == True),
                )
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                early_down_pass=pl.when((pl.col("pass") == True).and_(pl.col("early_down") == True))
                .then(True)
                .otherwise(False),
                early_down_rush=pl.when((pl.col("rush") == True).and_(pl.col("early_down") == True))
                .then(True)
                .otherwise(False),
                late_down_pass=pl.when((pl.col("pass") == True).and_(pl.col("late_down") == True))
                .then(True)
                .otherwise(False),
                late_down_rush=pl.when((pl.col("rush") == True).and_(pl.col("late_down") == True))
                .then(True)
                .otherwise(False),
                standard_down=pl.when((pl.col("scrimmage_play") == True).and_(pl.col("down_1") == True))
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_2") == True)
                    .and_(pl.col("start.distance") < 8),
                )
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_3") == True)
                    .and_(pl.col("start.distance") < 5),
                )
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_4") == True)
                    .and_(pl.col("start.distance") < 5),
                )
                .then(True)
                .otherwise(False),
                passing_down=pl.when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_2") == True)
                    .and_(pl.col("start.distance") >= 8),
                )
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_3") == True)
                    .and_(pl.col("start.distance") >= 5),
                )
                .then(True)
                .when(
                    (pl.col("scrimmage_play") == True)
                    .and_(pl.col("down_4") == True)
                    .and_(pl.col("start.distance") >= 5),
                )
                .then(True)
                .otherwise(False),
                TFL=pl.when(
                    (pl.col("type.text") != "Penalty").and_(pl.col("sp") == False).and_(pl.col("statYardage") < 0),
                )
                .then(True)
                .when(pl.col("sack_vec") == True)
                .then(True)
                .otherwise(False),
            )
            .with_columns(
                TFL_pass=pl.when((pl.col("TFL") == True).and_(pl.col("pass") == True)).then(True).otherwise(False),
                TFL_rush=pl.when((pl.col("TFL") == True).and_(pl.col("rush") == True)).then(True).otherwise(False),
                havoc=pl.when(pl.col("pass_breakup") == True)
                .then(True)
                .when(pl.col("TFL") == True)
                .then(True)
                .when(pl.col("int") == True)
                .then(True)
                .otherwise(False),
            )
        )
        return _add_forced_fumbles(play_df)

    def __add_spread_time(self, play_df: pl.DataFrame) -> pl.DataFrame:
        play_df = (
            play_df.with_columns(
                pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("homeTeamSpread"))
                .otherwise(-1 * pl.col("homeTeamSpread"))
                .alias("start.pos_team_spread"),
                ((3600 - pl.col("start.adj_TimeSecsRem")) / 3600).clip(0, 3600).alias("start.elapsed_share"),
            )
            .with_columns(
                (
                    pl.col("start.pos_team_spread") * np.exp(SPREAD_TIME_DECAY_EXPONENT * pl.col("start.elapsed_share"))
                ).alias(
                    "start.spread_time",
                ),
                pl.when(pl.col("end.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("homeTeamSpread"))
                .otherwise(-1 * pl.col("homeTeamSpread"))
                .alias("end.pos_team_spread"),
                ((3600 - pl.col("end.adj_TimeSecsRem")) / 3600).clip(0, 3600).alias("end.elapsed_share"),
            )
            .with_columns(
                (
                    pl.col("end.pos_team_spread") * np.exp(SPREAD_TIME_DECAY_EXPONENT * pl.col("end.elapsed_share"))
                ).alias("end.spread_time"),
            )
        )
        return play_df

    def __calculate_ep_exp_val(self, matrix: np.ndarray) -> np.ndarray:
        return (
            matrix[:, 0] * ep_class_to_score_mapping[0]
            + matrix[:, 1] * ep_class_to_score_mapping[1]
            + matrix[:, 2] * ep_class_to_score_mapping[2]
            + matrix[:, 3] * ep_class_to_score_mapping[3]
            + matrix[:, 4] * ep_class_to_score_mapping[4]
            + matrix[:, 5] * ep_class_to_score_mapping[5]
            + matrix[:, 6] * ep_class_to_score_mapping[6]
        )

    def __process_epa(self, play_df: pl.DataFrame) -> pl.DataFrame:
        play_df = (
            play_df.with_columns(
                down=pl.when(pl.col("type.text").is_in(kickoff_vec)).then(1).otherwise(pl.col("start.down")),
                down_1=pl.when(pl.col("type.text").is_in(kickoff_vec)).then(True).otherwise(pl.col("down_1")),
                down_2=pl.when(pl.col("type.text").is_in(kickoff_vec)).then(False).otherwise(pl.col("down_2")),
                down_3=pl.when(pl.col("type.text").is_in(kickoff_vec)).then(False).otherwise(pl.col("down_3")),
                down_4=pl.when(pl.col("type.text").is_in(kickoff_vec)).then(False).otherwise(pl.col("down_4")),
                distance=pl.when(pl.col("type.text").is_in(kickoff_vec)).then(10).otherwise(pl.col("start.distance")),
            )
            .with_columns(
                pl.when(pl.col("type.text").is_in(kickoff_vec))
                .then(1)
                .otherwise(pl.col("start.down"))
                .alias("start.down"),
                pl.when(pl.col("type.text").is_in(kickoff_vec))
                .then(10)
                .otherwise(pl.col("start.distance"))
                .alias("start.distance"),
                pl.lit(99).alias("start.yardsToEndzone.touchback"),
            )
            .with_columns(
                # Kickoff touchback spot by season (model_vars.touchback_yardline_expr): the 20
                # through 2015, the 25 from 2016, the 30 in 2024, the 35 from 2025 -- the rule
                # spots, not nflfastR's 80 / 75 pair (rules/nfl.yaml nfl-2024-dynamic-kickoff,
                # nfl-2025-kickoff-touchback-to-35).
                pl.when(pl.col("type.text").is_in(kickoff_vec))
                .then(touchback_yardline_expr(pl.col("season")))
                .otherwise(pl.col("start.yardsToEndzone"))
                .alias("start.yardsToEndzone.touchback"),
            )
        )

        _ep_model = _ep_wp_load_model("ep_model.ubj")

        X_ep_tb = _espn_ep_features(
            play_df,
            half_sec_col="start.TimeSecsRem",
            yardline_col="start.yardsToEndzone.touchback",
            home_col="start.is_home",
            ydstogo_col="distance",
            down1_col="down_1",
            down2_col="down_2",
            down3_col="down_3",
            down4_col="down_4",
            pos_timeouts_col="start.posTeamTimeouts",
            def_timeouts_col="start.defPosTeamTimeouts",
        )
        _probs_tb = _ep_model.predict(DMatrix(X_ep_tb, feature_names=EP_FEATURES)).reshape(-1, 7)
        EP_start_touchback = np.clip(_probs_tb @ _EP_POINT_VALUES, -10.0, 10.0)

        X_ep_start = _espn_ep_features(
            play_df,
            half_sec_col="start.TimeSecsRem",
            yardline_col="start.yardsToEndzone",
            home_col="start.is_home",
            ydstogo_col="start.distance",
            down1_col="down_1",
            down2_col="down_2",
            down3_col="down_3",
            down4_col="down_4",
            pos_timeouts_col="start.posTeamTimeouts",
            def_timeouts_col="start.defPosTeamTimeouts",
        )
        _probs_start = _ep_model.predict(DMatrix(X_ep_start, feature_names=EP_FEATURES)).reshape(-1, 7)
        EP_start = np.clip(_probs_start @ _EP_POINT_VALUES, -10.0, 10.0)

        tb_fallback = (pl.col("kickoff_tb") == True) & ~pl.col("_kick_spot")  # R831-1: next snap wins
        # live, no snap is there yet, but the text tells a landing-zone touchback: "Touchback to the SEA 20"
        told_spot = pl.when(_newest_live_play(play_df)).then(
            100 - pl.col("text").str.extract(r"(?i)touchback to the [a-z]{2,3} (\d{1,2})\b", 1).cast(pl.Int64)
        )
        # a play that ends at :00 ends its half, unless a penalty wiped it out and another snap follows (4013261274615)
        snap = ~pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False)
        snaps_left = snap.cast(pl.Int32).cum_sum(reverse=True).over((pl.col("period") + 1) // 2) - snap
        half_over = (
            (pl.col("end.TimeSecsRem") <= 0)
            & (pl.col("period") < 5)
            & ~(pl.col("penalty_no_play").fill_null(False) & (snaps_left > 0))
        )
        play_df = (
            play_df.with_columns(
                pl.when(pl.col("end.TimeSecsRem") <= 0)
                .then(0)
                .otherwise(pl.col("end.TimeSecsRem"))
                .alias("end.TimeSecsRem"),
            )
            .with_columns(
                pl.when(half_over).then(99).otherwise(pl.col("end.yardsToEndzone")).alias("end.yardsToEndzone"),
                pl.when(half_over).then(True).otherwise(pl.col("down_1_end")).alias("down_1_end"),
                pl.when(half_over).then(False).otherwise(pl.col("down_2_end")).alias("down_2_end"),
                pl.when(half_over).then(False).otherwise(pl.col("down_3_end")).alias("down_3_end"),
                pl.when(half_over).then(False).otherwise(pl.col("down_4_end")).alias("down_4_end"),
            )
            .with_columns(
                pl.when(pl.col("end.yardsToEndzone") >= 100)
                .then(99)
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
            )
            .with_columns(
                pl.when(pl.col("end.yardsToEndzone") <= 0)
                .then(99)
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
            )
            .with_columns(
                # A touchback kickoff with no receiver's next snap to read ends where EP_start_touchback
                # starts it: the season's rule spot, with the receiver's ball, timeouts and clock (a
                # touchback runs none), so its EPA is 0 (the owner's kickoff model; EX-2.3-a). ESPN's end
                # team / clock on such a row come from whatever row follows it (401326517/1442 is filed
                # inside the kicking team's drive). One the next snap places keeps that spot (_kick_spot,
                # set with the C-H5 rewrite): from 2024 a kick that lands in the landing zone and rolls
                # into the end zone is a touchback at the 20, not the 30 / 35 (R831-1). The punt
                # touchback below is the 20 in every season.
                pl.when(tb_fallback)
                .then(
                    pl.coalesce(told_spot, touchback_yardline_expr(pl.col("season")))
                )  # EX-2.3-a: EP_start_touchback's
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
                *(
                    pl.when(tb_fallback).then(pl.col(f"start.{c}")).otherwise(pl.col(f"end.{c}")).alias(f"end.{c}")
                    for c in ("is_home", "posTeamTimeouts", "defPosTeamTimeouts", "TimeSecsRem")
                ),
                pl.when(pl.col("kickoff_tb") == True).then(1).otherwise(pl.col("end.down")).alias("end.down"),
                pl.when(pl.col("kickoff_tb") == True).then(10).otherwise(pl.col("end.distance")).alias("end.distance"),
            )
            .with_columns(
                pl.when(pl.col("punt_tb") == True).then(1).otherwise(pl.col("end.down")).alias("end.down"),
                pl.when(pl.col("punt_tb") == True).then(10).otherwise(pl.col("end.distance")).alias("end.distance"),
                pl.when(pl.col("punt_tb") == True)
                .then(80)
                .otherwise(pl.col("end.yardsToEndzone"))
                .alias("end.yardsToEndzone"),
            )
            .drop("_kick_spot")
            # A touchback runs no clock, so a touchback kickoff's EP_end is scored at its START clock,
            # whatever ESPN's end clock says (owner ruling 2026-10-17, R856-2: 271223008/1912 takes
            # its 1:08 end clock from a misordered timeout row). EPA only: end.TimeSecsRem, which the
            # WP end view reads, keeps ESPN's clock. A touchback is a kickoff_tb row whose text says so
            # or whose receiver next snaps at the season's touchback spot: kickoff_tb also flags the
            # 2006-08 bare "KickOff" rows, most of them returns in nflverse (R831-2), and their return
            # does run the clock (on the 644 sample games the flag alone moved 1,865 such rows,
            # sum |EPA - nflverse| 111.9 -> 120.3). The next-snap half cannot tell a bare "KickOff" whose
            # return or penalty ends exactly at the spot from a touchback (260917021/4272, in overtime):
            # such a row takes the start clock too, a clock-only effect of at most ~0.005 EPA (R856-17).
            .with_columns(
                _ep_end_tb=(
                    (pl.col("kickoff_tb") == True)
                    & (
                        pl.col("text").str.contains("(?i)touchback")
                        | (pl.col("end.yardsToEndzone") == touchback_yardline_expr(pl.col("season")))
                    )
                ).fill_null(False)
            )
            .with_columns(
                _ep_end_secs=pl.when(pl.col("_ep_end_tb"))
                .then(pl.col("start.TimeSecsRem"))
                .otherwise(pl.col("end.TimeSecsRem")),
                # A touchback whose ESPN end clock is 0 took the period-end clamp above (end at the 99),
                # so at the start clock it would be scored as the receiver's ball on his own 1. It ends at
                # the season's touchback spot, 1st & 10 (R856-15: 400791544/2058, 401127996/1913). Every
                # other touchback keeps its end spot: the spot itself, a penalty enforced from it, or the
                # 2024+ landing-zone touchback at the 20 its next snap places (R831-1). EP view only.
                _ep_end_y2e=pl.when(pl.col("_ep_end_tb") & (pl.col("end.TimeSecsRem") <= 0) & (pl.col("period") < 5))
                .then(touchback_yardline_expr(pl.col("season")))
                .otherwise(pl.col("end.yardsToEndzone")),
            )
        )

        X_ep_end = _espn_ep_features(
            play_df,
            half_sec_col="_ep_end_secs",
            yardline_col="_ep_end_y2e",
            home_col="end.is_home",
            ydstogo_col="end.distance",
            down1_col="down_1_end",
            down2_col="down_2_end",
            down3_col="down_3_end",
            down4_col="down_4_end",
            pos_timeouts_col="end.posTeamTimeouts",
            def_timeouts_col="end.defPosTeamTimeouts",
        )
        _probs_end = _ep_model.predict(DMatrix(X_ep_end, feature_names=EP_FEATURES)).reshape(-1, 7)
        EP_end = np.clip(_probs_end @ _EP_POINT_VALUES, -10.0, 10.0)
        play_df = play_df.drop("_ep_end_tb", "_ep_end_secs", "_ep_end_y2e")

        # --- Accepted-penalty counterfactual (parity with the CFB processor) ---
        # What the play would have been worth had the foul not been enforced:
        # re-score the EP model at the state the play's own yardage produces
        # (the counterfactual next down / distance / spot), so
        # EPA_penalty_direct = EP_end - EP_penalty_cf isolates the flag's cost.
        _cf_scope = (
            (pl.col("penalty_flag") == True)  # noqa: E712
            .and_(pl.col("penalty_no_play") == False)  # noqa: E712
            .and_(pl.col("penalty_declined") == False)  # noqa: E712
            .and_(pl.col("penalty_offset") == False)  # noqa: E712
            .and_(pl.col("type.text").is_in(["Penalty", "Penalty (Kickoff)"]) == False)  # noqa: E712
            .and_((pl.col("rush") == True).or_(pl.col("pass") == True))  # noqa: E712
            .and_(pl.col("scoring_play") != True)  # noqa: E712
            .and_(pl.col("is_turnover") != True)  # noqa: E712
            .and_(pl.col("end_of_half") != True)  # noqa: E712
            .and_(pl.col("start.yardsToEndzone").is_not_null())
            .and_(pl.col("start.distance").is_not_null())
            .and_(pl.col("start.down").is_not_null())
        )

        def _own(c: str) -> pl.Expr:
            return pl.col(c) if c in play_df.columns else pl.lit(None, dtype=pl.Float64)

        _play_yards = (
            pl.when(pl.col("sack") == True)  # noqa: E712
            .then(pl.col("yds_sacked"))
            .when(pl.col("rush") == True)  # noqa: E712
            .then(pl.coalesce(_own("_yds_rushed_play"), pl.col("yds_rushed")))
            .when(pl.col("completion") == True)  # noqa: E712
            .then(pl.coalesce(_own("_yds_receiving_play"), pl.col("yds_receiving")))
            .when(pl.col("pass") == True)  # noqa: E712
            .then(pl.lit(0))
            .otherwise(None)
        )
        play_df = play_df.with_columns(_cf_play_yards=_play_yards.cast(pl.Float64))
        play_df = play_df.with_columns(
            _cf_converted=(pl.col("_cf_play_yards") >= pl.col("start.distance")),
            _cf_y2ez=(pl.col("start.yardsToEndzone") - pl.col("_cf_play_yards")).clip(1, 99),
        )
        play_df = play_df.with_columns(
            _cf_ok=_cf_scope.and_(pl.col("_cf_play_yards").is_not_null()).and_(
                (pl.col("_cf_converted") == True).or_(pl.col("start.down") < 4),  # noqa: E712
            ),
            _cf_down=pl.when(pl.col("_cf_converted") == True).then(1).otherwise(pl.col("start.down") + 1),  # noqa: E712
            _cf_distance=pl.when(pl.col("_cf_converted") == True)  # noqa: E712
            .then(pl.min_horizontal(pl.lit(10.0), pl.col("_cf_y2ez")))
            .otherwise(pl.col("start.distance") - pl.col("_cf_play_yards")),
        )
        play_df = play_df.with_columns(
            _cf_d1=pl.col("_cf_down") == 1,
            _cf_d2=pl.col("_cf_down") == 2,
            _cf_d3=pl.col("_cf_down") == 3,
            _cf_d4=pl.col("_cf_down") == 4,
            penalty_assessed_on_kickoff=(
                (pl.col("scoring_play").shift(1) == True)  # noqa: E712
                .and_(pl.col("kickoff_play").shift(-1) == True)  # noqa: E712
                .and_(pl.col("pos_score_diff_end") != pl.col("pos_score_diff_start"))
                .and_(pl.col("penalty_flag") == True)  # noqa: E712
                .and_(pl.col("type.text").is_in(kickoff_vec) == False)  # noqa: E712
            ).fill_null(False),
        )
        X_ep_cf = _espn_ep_features(
            play_df,
            half_sec_col="end.TimeSecsRem",
            yardline_col="_cf_y2ez",
            home_col="start.is_home",
            ydstogo_col="_cf_distance",
            down1_col="_cf_d1",
            down2_col="_cf_d2",
            down3_col="_cf_d3",
            down4_col="_cf_d4",
            pos_timeouts_col="start.posTeamTimeouts",
            def_timeouts_col="start.defPosTeamTimeouts",
        )
        _probs_cf = _ep_model.predict(DMatrix(X_ep_cf, feature_names=EP_FEATURES)).reshape(-1, 7)
        EP_penalty_cf = np.clip(_probs_cf @ _EP_POINT_VALUES, -10.0, 10.0)

        play_df = play_df.with_columns(
            pl.Series("EP_start_touchback", EP_start_touchback, dtype=pl.Float64),
            pl.Series("EP_start", EP_start, dtype=pl.Float64),
            pl.Series("EP_end", EP_end, dtype=pl.Float64),
            EP_penalty_cf=pl.when(pl.col("_cf_ok") == True)  # noqa: E712
            .then(pl.Series("EP_penalty_cf", EP_penalty_cf, dtype=pl.Float64))
            .otherwise(None),
            penalty_cf_yardsToEndzone=pl.when(pl.col("_cf_ok") == True)  # noqa: E712
            .then(pl.col("_cf_y2ez").cast(pl.Int32))
            .otherwise(None),
        ).drop(
            [
                "_cf_play_yards",
                "_cf_converted",
                "_cf_y2ez",
                "_cf_ok",
                "_cf_down",
                "_cf_distance",
                "_cf_d1",
                "_cf_d2",
                "_cf_d3",
                "_cf_d4",
                "_yds_rushed_play",
                "_yds_receiving_play",
            ],
            strict=False,
        )

        # --- Derivation half delegated to the shared, model-free calculate_epa ---
        # The EP point estimates (EP_start / EP_end / EP_start_touchback) have been
        # scored above; calculate_epa is the verbatim lift of the scoring-overlay /
        # lead-lag / EP_between / kickoff-touchback / turnover-flip / EPA derivation
        # that used to live inline here. NFLPlayProcess always operates on a single
        # game, so calculate_epa's ``.over("game_id")`` window guards collapse to the
        # plain ``.shift`` semantics this method relied on, leaving output identical.
        # calculate_epa also emits lowercase nflverse aliases (ep / epa / ep_start /
        # ep_end) the legacy __process_epa output never carried, so drop them to keep
        # the plays schema byte-identical; the EPA_* summary flags below stay inline.
        play_df = calculate_epa(play_df.with_columns(_run_again_ep=_nfl_run_again_ep())).drop(
            "ep",
            "epa",
            "ep_start",
            "ep_end",
            "_kicker_recovers",
            "_untyped_safety",
            "_next_in_order",
            "_run_again_ep",
            strict=False,
        )

        play_df = play_df.with_columns(
            def_EPA=pl.col("EPA") * -1,
            # --- EPA Summary flags ----
            EPA_scrimmage=pl.when(pl.col("scrimmage_play") == True).then(pl.col("EPA")).otherwise(None),
            EPA_rush=pl.when((pl.col("rush") == True).and_(pl.col("penalty_in_text") == True))
            .then(pl.col("EPA"))
            .when((pl.col("rush") == True).and_(pl.col("penalty_in_text") == False))
            .then(pl.col("EPA"))
            .otherwise(None),
            EPA_pass=pl.when(pl.col("pass") == True).then(pl.col("EPA")).otherwise(None),
            EPA_explosive=pl.when((pl.col("pass") == True).and_(pl.col("EPA") >= 2.4))
            .then(True)
            .when((pl.col("rush") == True).and_(pl.col("EPA") >= 1.8))
            .then(True)
            .otherwise(False),
        ).with_columns(
            EPA_non_explosive=pl.when(pl.col("EPA_explosive") == False).then(pl.col("EPA")).otherwise(None),
            EPA_explosive_pass=pl.when((pl.col("pass") == True).and_(pl.col("EPA") >= 2.4)).then(True).otherwise(False),
            EPA_explosive_rush=pl.when((pl.col("rush") == True).and_(pl.col("EPA") >= 1.8)).then(True).otherwise(False),
            first_down_created=_nfl_first_down_created(),
            EPA_success=pl.when(pl.col("EPA") > 0).then(True).otherwise(False),
            EPA_success_early_down=pl.when((pl.col("EPA") > 0).and_(pl.col("early_down") == True))
            .then(True)
            .otherwise(False),
            EPA_success_early_down_pass=pl.when(
                (pl.col("pass") == True).and_(pl.col("EPA") > 0).and_(pl.col("early_down") == True),
            )
            .then(True)
            .otherwise(False),
            EPA_success_early_down_rush=pl.when(
                (pl.col("rush") == True).and_(pl.col("EPA") > 0).and_(pl.col("early_down") == True),
            )
            .then(True)
            .otherwise(False),
            EPA_success_late_down=pl.when((pl.col("EPA") > 0).and_(pl.col("late_down") == True))
            .then(True)
            .otherwise(False),
            EPA_success_late_down_pass=pl.when(
                (pl.col("pass") == True).and_(pl.col("EPA") > 0).and_(pl.col("late_down") == True),
            )
            .then(True)
            .otherwise(False),
            EPA_success_late_down_rush=pl.when(
                (pl.col("rush") == True).and_(pl.col("EPA") > 0).and_(pl.col("late_down") == True),
            )
            .then(True)
            .otherwise(False),
            EPA_success_standard_down=pl.when((pl.col("EPA") > 0).and_(pl.col("standard_down") == True))
            .then(True)
            .otherwise(False),
            EPA_success_passing_down=pl.when((pl.col("EPA") > 0).and_(pl.col("passing_down") == True))
            .then(True)
            .otherwise(False),
            EPA_success_pass=pl.when((pl.col("EPA") > 0).and_(pl.col("pass") == True)).then(True).otherwise(False),
            EPA_success_rush=pl.when((pl.col("EPA") > 0).and_(pl.col("rush") == True)).then(True).otherwise(False),
            EPA_success_EPA=pl.when(pl.col("EPA") > 0).then(pl.col("EPA")).otherwise(None),
            EPA_success_standard_down_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("standard_down") == True))
            .then(pl.col("EPA"))
            .otherwise(None),
            EPA_success_passing_down_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("passing_down") == True))
            .then(pl.col("EPA"))
            .otherwise(None),
            EPA_success_pass_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("pass") == True))
            .then(pl.col("EPA"))
            .otherwise(None),
            EPA_success_rush_EPA=pl.when((pl.col("EPA") > 0).and_(pl.col("rush") == True))
            .then(pl.col("EPA"))
            .otherwise(None),
            EPA_middle_8_success=pl.when((pl.col("EPA") > 0).and_(pl.col("middle_8") == True))
            .then(True)
            .otherwise(False),
            EPA_middle_8_success_pass=pl.when(
                (pl.col("pass") == True).and_(pl.col("EPA") > 0).and_(pl.col("middle_8") == True),
            )
            .then(True)
            .otherwise(False),
            EPA_middle_8_success_rush=pl.when(
                (pl.col("rush") == True).and_(pl.col("EPA") > 0).and_(pl.col("middle_8") == True),
            )
            .then(True)
            .otherwise(False),
            EPA_penalty=pl.when(pl.col("type.text").is_in(["Penalty", "Penalty (Kickoff)"]))
            .then(pl.col("EPA"))
            .when(pl.col("penalty_in_text") == True)
            .then(pl.col("EP_end") - pl.col("EP_start"))
            .otherwise(None),
            EPA_penalty_direct=pl.when(
                (pl.col("penalty_declined") == True).or_(pl.col("penalty_offset") == True),  # noqa: E712
            )
            .then(0.0)
            .when(pl.col("EP_penalty_cf").is_not_null())
            .then(pl.col("EP_end") - pl.col("EP_penalty_cf"))
            .when(
                (pl.col("penalty_flag") == True).and_(  # noqa: E712
                    (pl.col("penalty_no_play") == True).or_(  # noqa: E712
                        pl.col("type.text").is_in(["Penalty", "Penalty (Kickoff)"]),
                    ),
                ),
            )
            .then(pl.col("EP_end") - pl.col("EP_start"))
            .otherwise(None),
            EPA_sp=pl.when(
                (pl.col("fg_attempt") == True).or_(pl.col("punt") == True).or_(pl.col("kickoff_play") == True),
            )
            .then(pl.col("EPA"))
            .otherwise(False),
            EPA_fg=pl.when(pl.col("fg_attempt") == True).then(pl.col("EPA")).otherwise(None),
            EPA_punt=pl.when(pl.col("punt") == True).then(pl.col("EPA")).otherwise(None),
            EPA_kickoff=pl.when(pl.col("kickoff_play") == True).then(pl.col("EPA")).otherwise(None),
        )
        return play_df

    def __process_qb_epa(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Add ``qb_epa`` — EPA crediting the QB on completed-pass-then-fumble plays.

        ESPN-column port of :func:`sportsdataverse.nfl.ep_wp._derive_qb_epa`
        (nflfastR ``add_qb_epa``).  On every play ``qb_epa == EPA`` EXCEPT plays
        where the receiver caught the ball and *then* lost a fumble
        (``completion == True & fumble_lost == True``): those are RE-SPOTTED as if
        the receiver had simply been tackled at the fumble spot (no turnover),
        EP is re-scored with the bundled ``ep_model``, and
        ``qb_epa = ep_respotted - EP_start`` (negated when the re-spot is a
        turnover on downs).  The QB thereby keeps completion + YAC credit and is
        NOT penalized for the fumble turnover.

        Faithful no-op fallback: when the required columns are absent (or no
        completed-pass-fumble play exists in the game), ``qb_epa == EPA``
        exactly.  ``qb_epa`` is float64 and null wherever ``EPA`` is null.
        """
        # nflfastR's filter is fumble_lost: a fumble the offense recovers costs the quarterback nothing to undo
        required = ("completion", "fumble_lost", "statYardage", "EPA", "EP_start")
        if any(c not in play_df.columns for c in required):
            return play_df.with_columns(pl.col("EPA").cast(pl.Float64).alias("qb_epa"))

        play_df = play_df.with_row_index("_qbepa_idx")

        fumbles = play_df.filter(
            (pl.col("completion") == True)
            # fumble_lost reads the next play's possession, so a catch fumbled away as a half ends needs its type
            # (4015474182062: Goff to St. Brown, Seattle recovers as the half expires)
            .and_(
                (pl.col("fumble_lost") == True)
                | (pl.col("fumble_vec") == True) & pl.col("type.text").str.starts_with("Fumble Recovery (Opponent)")
            )
            .and_(pl.col("EPA").is_not_null())
            .and_(pl.col("start.down").is_not_null())
        )

        if fumbles.height == 0:
            return play_df.drop("_qbepa_idx").with_columns(pl.col("EPA").cast(pl.Float64).alias("qb_epa"))

        # Re-spot the play as if the receiver were tackled at the fumble spot.
        # ``statYardage`` is the ESPN gain; ``start.distance`` the yards to go and
        # ``start.yardsToEndzone`` the field position.  Mirrors _derive_qb_epa.
        respotted = (
            fumbles.with_columns(
                pl.when(pl.col("start.TimeSecsRem") <= 6)
                .then(pl.lit(0.0))
                .otherwise(pl.col("start.TimeSecsRem").cast(pl.Float64) - 6.0)
                .alias("start.TimeSecsRem"),
                pl.col("start.down").cast(pl.Float64).alias("_down"),
                pl.col("start.posTeamTimeouts").alias("_pos_to_pre"),
                pl.col("start.defPosTeamTimeouts").alias("_def_to_pre"),
                pl.col("start.is_home").alias("_is_home_pre"),
                pl.col("EP_start").alias("_ep_old"),
            )
            # New yard line from the play result.
            .with_columns((pl.col("start.yardsToEndzone") - pl.col("statYardage")).alias("_yl"))
            # New down: 1st down if the gain made the sticks, else down + 1.
            .with_columns(
                pl.when(pl.col("statYardage") >= pl.col("start.distance"))
                .then(pl.lit(1.0))
                .otherwise(pl.col("_down") + 1.0)
                .alias("_down")
            )
            # down == 5 -> turnover on downs at the fumble spot -> possession change.
            .with_columns(
                pl.when(pl.col("_down") == 5).then(pl.lit(1)).otherwise(pl.lit(0)).alias("_change"),
            )
            .with_columns(
                pl.when(pl.col("_down") == 5).then(pl.lit(1.0)).otherwise(pl.col("_down")).alias("_down"),
            )
            # ydstogo: 10 on a fresh first down, else what's left after the gain.
            .with_columns(
                pl.when(pl.col("_down") == 1)
                .then(pl.lit(10.0))
                .otherwise(pl.col("start.distance") - pl.col("statYardage"))
                .alias("_ydstogo"),
            )
            # Possession change -> 10 yards to go, flip field + timeouts + home.
            .with_columns(
                pl.when(pl.col("_change") == 1).then(pl.lit(10.0)).otherwise(pl.col("_ydstogo")).alias("_ydstogo"),
                pl.when(pl.col("_change") == 1).then(100 - pl.col("_yl")).otherwise(pl.col("_yl")).alias("_yl"),
                pl.when(pl.col("_change") == 1)
                .then(pl.col("_def_to_pre"))
                .otherwise(pl.col("_pos_to_pre"))
                .alias("_pos_to"),
                pl.when(pl.col("_change") == 1)
                .then(pl.col("_pos_to_pre"))
                .otherwise(pl.col("_def_to_pre"))
                .alias("_def_to"),
                pl.when(pl.col("_change") == 1)
                .then(~pl.col("_is_home_pre"))
                .otherwise(pl.col("_is_home_pre"))
                .alias("_is_home"),
            )
            # Goal-line clamp: can't have more yards to go than yards to the end zone.
            .with_columns(
                pl.when(pl.col("_yl") < pl.col("_ydstogo"))
                .then(pl.col("_yl"))
                .otherwise(pl.col("_ydstogo"))
                .alias("_ydstogo"),
            )
            .with_columns(pl.col("_down").cast(pl.Int64).alias("_down"))
            # Down one-hots for the re-spotted state.
            .with_columns(
                (pl.col("_down") == 1).alias("_down1"),
                (pl.col("_down") == 2).alias("_down2"),
                (pl.col("_down") == 3).alias("_down3"),
                (pl.col("_down") == 4).alias("_down4"),
            )
        )

        # Re-score EP on the re-spotted state with the bundled ep_model.
        _ep_model = _ep_wp_load_model("ep_model.ubj")
        X_ep_respot = _espn_ep_features(
            respotted,
            half_sec_col="start.TimeSecsRem",
            yardline_col="_yl",
            home_col="_is_home",
            ydstogo_col="_ydstogo",
            down1_col="_down1",
            down2_col="_down2",
            down3_col="_down3",
            down4_col="_down4",
            pos_timeouts_col="_pos_to",
            def_timeouts_col="_def_to",
        )
        _probs_respot = _ep_model.predict(DMatrix(X_ep_respot, feature_names=EP_FEATURES)).reshape(-1, 7)
        ep_respot = np.clip(_probs_respot @ _EP_POINT_VALUES, -10.0, 10.0)

        fixed = respotted.select(
            pl.col("_qbepa_idx"),
            pl.col("_change"),
            pl.col("_ep_old"),
            pl.Series("_ep_respot", ep_respot, dtype=pl.Float64),
        ).with_columns(
            (
                pl.when(pl.col("_change") == 1).then(-pl.col("_ep_respot")).otherwise(pl.col("_ep_respot"))
                - pl.col("_ep_old")
            ).alias("_fixed_epa")
        )

        play_df = play_df.join(fixed.select("_qbepa_idx", "_fixed_epa"), on="_qbepa_idx", how="left").with_columns(
            pl.coalesce(pl.col("_fixed_epa"), pl.col("EPA")).cast(pl.Float64).alias("qb_epa")
        )
        return play_df.drop([c for c in ("_qbepa_idx", "_fixed_epa") if c in play_df.columns])

    def __process_wp(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Score the start-of-play ``wp`` (naive) and ``vegas_wp`` (spread) columns.

        Emits the model ``wp`` / ``vegas_wp`` / ``def_wp`` / ``home_wp`` /
        ``away_wp`` columns consistent with
        :func:`sportsdataverse.nfl.ep_wp.enrich_nfl_pbp` so the ESPN construction
        path agrees with the nflverse path.  ``wp`` is scored from the bundled
        ``wp_naive.ubj`` model (11-feature) and ``vegas_wp`` from
        ``wp_spread.ubj`` (12-feature), both on the START feature view (the same
        view ``__process_wpa`` already builds for ``wp_before``).  The
        possession-team -> home perspective flip mirrors
        :func:`calculate_wpa` so ``home_wp`` is the home team's pre-snap WP.

        Must run BEFORE :meth:`__process_xpass` (xpass consumes ``wp`` /
        ``vegas_wp``).  All five columns are float64.
        """
        _wp_naive_model = _ep_wp_load_model("wp_naive.ubj")
        _wp_spread_model = _ep_wp_load_model("wp_spread.ubj")

        # Naive WP — START view, 11-feature (no spread_time).
        X_wp_naive = _espn_wp_features(
            play_df,
            receive_ko_col="start.pos_team_receives_2H_kickoff",
            spread_time_col="start.spread_time",
            home_col="start.is_home",
            half_sec_col="start.TimeSecsRem",
            game_sec_col="start.adj_TimeSecsRem",
            score_diff_col="pos_score_diff_start",
            down_col="start.down",
            ydstogo_col="start.distance",
            yardline_col="start.yardsToEndzone",
            pos_timeouts_col="start.posTeamTimeouts",
            def_timeouts_col="start.defPosTeamTimeouts",
            include_spread=False,
        )
        wp_naive = _wp_naive_model.predict(DMatrix(X_wp_naive, feature_names=WP_NAIVE_FEATURES))

        # Spread WP — START view, 12-feature (with spread_time).
        X_wp_spread = _espn_wp_features(
            play_df,
            receive_ko_col="start.pos_team_receives_2H_kickoff",
            spread_time_col="start.spread_time",
            home_col="start.is_home",
            half_sec_col="start.TimeSecsRem",
            game_sec_col="start.adj_TimeSecsRem",
            score_diff_col="pos_score_diff_start",
            down_col="start.down",
            ydstogo_col="start.distance",
            yardline_col="start.yardsToEndzone",
            pos_timeouts_col="start.posTeamTimeouts",
            def_timeouts_col="start.defPosTeamTimeouts",
            include_spread=True,
        )
        wp_spread = _wp_spread_model.predict(DMatrix(X_wp_spread, feature_names=WP_SPREAD_FEATURES))

        # Overtime has its own rules and its own model (nflfastR's helper_add_ot_wp.R).
        overtime = _espn_overtime(play_df, self.gameId)
        if overtime.rows.size:
            margin = play_df.select(_end_team_margin(play_df).cast(pl.Float64)).to_series().to_numpy()
            overtime.put(wp_naive, overtime.start(margin, use_spread=False))
            overtime.put(wp_spread, overtime.start(margin))

        play_df = play_df.with_columns(
            pl.Series("wp", wp_naive, dtype=pl.Float64),
            pl.Series("vegas_wp", wp_spread, dtype=pl.Float64),
        ).with_columns(
            def_wp=1.0 - pl.col("wp"),
        )
        # Possession-team -> home perspective flip (mirror calculate_wpa).
        play_df = play_df.with_columns(
            home_wp=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col("wp"))
            .otherwise(pl.col("def_wp")),
            away_wp=pl.when(pl.col("start.pos_team.id") != pl.col("homeTeamId"))
            .then(pl.col("wp"))
            .otherwise(pl.col("def_wp")),
        )
        return play_df

    def __process_xpass(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Add ``xpass`` (expected dropback probability) and ``pass_oe``.

        Delegates to :func:`sportsdataverse.nfl.ep_wp.calculate_xpass` — the same
        faithful nflfastR ``add_xpass`` scorer the nflverse path uses.  It scores
        only the ``valid_play`` subset (``season >= 2006``, dropback-eligible
        scrimmage plays with a valid down / score state) and nulls everywhere
        else (kicks, PATs, two-point tries).  ``calculate_xpass`` keys off
        nflverse column names, so this maps the ESPN frame to the minimal
        nflverse-shape inputs first, scores, and joins ``xpass`` / ``pass_oe``
        back onto the ESPN frame by a stable row index.

        Requires ``wp`` / ``vegas_wp`` (run after :meth:`__process_wp`).  If the
        ``xpass_model.ubj`` is unavailable offline the step degrades gracefully:
        ``xpass`` / ``pass_oe`` are emitted as all-null (with a ``RuntimeWarning``).
        """
        play_df = play_df.with_row_index("_xpass_join_idx")

        # Map ESPN play type text -> nflverse play_type for the valid_play filter.
        # rush==1 -> "run", pass==1 -> "pass"; penalties -> "no_play"; everything
        # else (kicks / PATs / 2pt) -> a non-eligible label so xpass nulls.
        nfl_play_type = (
            pl.when(pl.col("type.text") == "Penalty")
            .then(pl.lit("no_play"))
            .when(pl.col("pass") == True)
            .then(pl.lit("pass"))
            .when(pl.col("rush") == True)
            .then(pl.lit("run"))
            .otherwise(pl.lit("other"))
        )

        nflverse_view = play_df.select(
            pl.col("_xpass_join_idx"),
            pl.col("season"),
            nfl_play_type.alias("play_type"),
            pl.col("start.pos_team.id").cast(pl.Utf8).alias("posteam"),
            pl.col("start.is_home").alias("home_team_flag"),
            pl.col("start.down").alias("down"),
            pl.col("start.distance").alias("ydstogo"),
            pl.col("start.yardsToEndzone").alias("yardline_100"),
            pl.col("period").alias("qtr"),
            pl.col("wp"),
            pl.col("vegas_wp"),
            pl.col("pos_score_diff_start").alias("score_differential"),
            pl.col("start.TimeSecsRem").alias("half_seconds_remaining"),
            pl.col("start.posTeamTimeouts").alias("posteam_timeouts_remaining"),
            pl.col("start.defPosTeamTimeouts").alias("defteam_timeouts_remaining"),
            pl.col("pass").cast(pl.Int8).alias("pass"),
            pl.col("rush").cast(pl.Int8).alias("rush"),
            pl.col("roof"),
        ).with_columns(
            # _make_cp_mutations derives `home` from posteam == home_team; the
            # ESPN frame already knows home via start.is_home, so synthesize a
            # home_team string that makes `home` resolve correctly.
            home_team=pl.when(pl.col("home_team_flag") == True).then(pl.col("posteam")).otherwise(pl.lit("__away__")),
        )

        try:
            scored = calculate_xpass(nflverse_view)
        except FileNotFoundError as exc:
            if _models_strict():  # SDV_PY_MODELS_STRICT=1: a missing xpass model raises
                raise
            import warnings

            warnings.warn(
                f"NFLPlayProcess.__process_xpass: skipping xpass step — {type(exc).__name__}: {exc}.",
                RuntimeWarning,
                stacklevel=2,
            )
            return play_df.drop("_xpass_join_idx").with_columns(
                pl.lit(None, dtype=pl.Float64).alias("xpass"),
                pl.lit(None, dtype=pl.Float64).alias("pass_oe"),
            )

        xpass_frame = scored.select("_xpass_join_idx", "xpass", "pass_oe")
        play_df = play_df.join(xpass_frame, on="_xpass_join_idx", how="left").drop("_xpass_join_idx")
        return play_df

    def __process_fourth_down(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Attach the nfl4th 4th-down decision columns (default-on).

        The decision surface
        (:func:`sportsdataverse.nfl.nfl_fourth_down.get_4th_down_probs`) keys off
        nflverse column names, so this maps the ESPN frame to the minimal
        nflverse-shape 4th-down inputs, scores only the qualifying 4th-down rows
        (``start.down == 4`` with a non-null ``start.yardsToEndzone``), and joins
        the 14 decision columns back onto the full ESPN frame by play ``id``
        (non-4th-down rows receive null decision columns).

        The 4th-down models (``fd_model`` / ``wp_model``) are download-on-demand;
        when they are unavailable offline — or an incompatible cached booster
        raises — the columns are emitted as all-null (schema-stable) with a
        ``RuntimeWarning`` rather than failing the pipeline.
        """
        import sportsdataverse.nfl.nfl_fourth_down as _fd

        decision_cols = [
            "go_wp",
            "first_down_prob",
            "wp_succeed",
            "wp_fail",
            "fg_make_prob",
            "make_fg_wp",
            "miss_fg_wp",
            "fg_wp",
            "punt_wp",
            "go_boost",
            "go_wp_diff",
            "punt_wp_diff",
            "fg_wp_diff",
            "fourth_down_recommendation",
        ]

        def _with_null_decisions(frame: pl.DataFrame) -> pl.DataFrame:
            return frame.with_columns(
                [
                    (
                        pl.lit(None, dtype=pl.Utf8).alias(c)
                        if c == "fourth_down_recommendation"
                        else pl.lit(None, dtype=pl.Float64).alias(c)
                    )
                    for c in decision_cols
                    if c not in frame.columns
                ]
            )

        required = ("id", "start.down", "start.yardsToEndzone", "start.distance", "period")
        if any(c not in play_df.columns for c in required):
            return _with_null_decisions(play_df)

        # an overtime fourth down is valued by its possession number and the game's season type
        src, extra = _espn_ot_context(play_df, self.gameId)

        # a 4th-down decision is a snap: timeouts, two-minute warnings and period ends
        # carry the down but are not plays (nflverse has no such rows to score)
        fourth = src.filter(
            (pl.col("start.down") == 4)
            .and_(pl.col("start.yardsToEndzone").is_not_null())
            .and_(pl.col("type.text").is_in(clock_stoppage_vec) == False),
        )
        if fourth.height == 0:
            return _with_null_decisions(play_df)

        # quarter_seconds_remaining from the within-quarter clock (minutes/seconds).
        qsr = (60 * pl.col("clock.minutes") + pl.col("clock.seconds")).cast(pl.Float64)
        # home_opening_kickoff: the home team received the opening kickoff, i.e. the
        # opening kicker (firstHalfKickoffTeamId) is the away team
        home_opening_kickoff = pl.col("firstHalfKickoffTeamId") != pl.col("homeTeamId")

        nflverse_view = fourth.select(
            pl.col("id").alias("play_id"),
            pl.lit(int(self.gameId)).alias("game_id"),
            pl.col("season"),
            pl.col("start.pos_team.id").cast(pl.Utf8).alias("posteam"),
            pl.col("start.def_pos_team.id").cast(pl.Utf8).alias("defteam"),
            pl.col("homeTeamId").cast(pl.Utf8).alias("home_team"),
            pl.col("awayTeamId").cast(pl.Utf8).alias("away_team"),
            pl.col("roof"),
            pl.col("period").alias("qtr"),
            qsr.alias("quarter_seconds_remaining"),
            pl.col("start.distance").cast(pl.Float64).alias("ydstogo"),
            pl.col("start.yardsToEndzone").cast(pl.Float64).alias("yardline_100"),
            pl.col("pos_score_diff_start").cast(pl.Float64).alias("score_differential"),
            pl.col("start.posTeamTimeouts").cast(pl.Int64).alias("posteam_timeouts_remaining"),
            pl.col("start.defPosTeamTimeouts").cast(pl.Int64).alias("defteam_timeouts_remaining"),
            home_opening_kickoff.cast(pl.Int64).alias("home_opening_kickoff"),
            # nflverse spread_line is positive when the home team is favored, and so
            # is homeTeamSpread (+|spread| when homeFavorite): same sign, no flip.
            pl.col("homeTeamSpread").cast(pl.Float64).alias("spread_line"),
            pl.col("overUnder").cast(pl.Float64).alias("total_line"),
            *extra,
        )

        try:
            probs_pd = _fd.get_4th_down_probs(nflverse_view)
        except Exception as exc:  # noqa: BLE001 — degrade gracefully on any scoring failure
            if _models_strict():  # SDV_PY_MODELS_STRICT=1: a missing nfl4th model raises
                raise
            import warnings

            warnings.warn(
                f"NFLPlayProcess.__process_fourth_down: skipping 4th-down decision step — {type(exc).__name__}: {exc}.",
                RuntimeWarning,
                stacklevel=2,
            )
            return _with_null_decisions(play_df)

        probs = pl.from_pandas(probs_pd)
        keep = ["play_id", *[c for c in decision_cols if c in probs.columns]]
        probs = probs.select(keep).rename({"play_id": "id"})
        # Align the join-key dtype to the left frame.
        if probs.schema["id"] != play_df.schema["id"]:
            probs = probs.with_columns(pl.col("id").cast(play_df.schema["id"]))

        play_df = play_df.drop([c for c in decision_cols if c in play_df.columns])
        return play_df.join(probs, on="id", how="left")

    def __process_wpa(self, play_df: pl.DataFrame) -> pl.DataFrame:
        # ---- prepare variables for wp_before calculations ----
        play_df = (
            play_df.with_columns(
                pl.when(pl.col("type.text").is_in(kickoff_vec))
                .then(pl.col("pos_score_diff_start") + pl.col("EP_start_touchback"))
                .otherwise(0.000)
                .alias("start.ExpScoreDiff_touchback"),
                pl.when((pl.col("penalty_in_text") == True).and_(pl.col("type.text").is_in(["Penalty"]) == False))
                .then(pl.col("pos_score_diff_start") + pl.col("EP_start") - pl.col("EP_between"))
                .when((pl.col("type.text").is_in(clock_stoppage_vec)).and_(pl.col("lag_scoringPlay") == True))
                .then(pl.col("pos_score_diff_start") + 0.92)
                .otherwise(pl.col("pos_score_diff_start") + pl.col("EP_start"))
                .alias("start.ExpScoreDiff"),
            )
            .with_columns(
                (pl.col("start.ExpScoreDiff_touchback") / (pl.col("start.adj_TimeSecsRem") + 1)).alias(
                    "start.ExpScoreDiff_Time_Ratio_touchback",
                ),
                (pl.col("start.ExpScoreDiff") / (pl.col("start.adj_TimeSecsRem") + 1)).alias(
                    "start.ExpScoreDiff_Time_Ratio",
                ),
                # ---- prepare variables for wp_after calculations ----
                pl.when(
                    ((pl.col("type.text").is_in(end_change_vec)).or_(pl.col("downs_turnover") == True))
                    .and_(pl.col("kickoff_play") == False)
                    .and_(pl.col("scoringPlay") == False),
                )
                .then(pl.col("pos_score_diff_end") - pl.col("EP_end"))
                .when(pl.col("type.text").is_in(kickoff_turnovers).and_(pl.col("scoringPlay") == False))
                .then(pl.col("pos_score_diff_end") + pl.col("EP_end"))
                .when((pl.col("scoringPlay") == False).and_(pl.col("type.text").is_in(clock_stoppage_vec) == False))
                .then(pl.col("pos_score_diff_end") + pl.col("EP_end"))
                .when((pl.col("scoringPlay") == False).and_(pl.col("type.text").is_in(clock_stoppage_vec)))
                .then(pl.col("pos_score_diff_end") + pl.col("EP_end"))
                .when(
                    (pl.col("scoringPlay") == True)
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("type.text").is_in(defense_score_vec))
                    .and_(pl.col("season") <= 2013),
                )
                .then(pl.col("pos_score_diff_end") - 0.92)
                .when(
                    (pl.col("scoringPlay") == True)
                    .and_(pl.col("td_play") == True)
                    .and_(pl.col("type.text").is_in(offense_score_vec))
                    .and_(pl.col("season") <= 2013),
                )
                .then(pl.col("pos_score_diff_end") + 0.92)
                .when(
                    (pl.col("type.text").is_in(clock_stoppage_vec))
                    .and_(pl.col("lag_scoringPlay") == True)
                    .and_(pl.col("season") <= 2013),
                )
                .then(pl.col("pos_score_diff_end") + 0.92)
                .otherwise(pl.col("pos_score_diff_end"))
                .alias("end.ExpScoreDiff"),
            )
            .with_columns(
                (pl.col("end.ExpScoreDiff") / (pl.col("end.adj_TimeSecsRem") + 1)).alias("end.ExpScoreDiff_Time_Ratio"),
            )
        )

        # ---- wp_before ----
        _wp_model = _ep_wp_load_model("wp_spread.ubj")

        X_wp_tb = _espn_wp_features(
            play_df,
            receive_ko_col="start.pos_team_receives_2H_kickoff",
            spread_time_col="start.spread_time",
            home_col="start.is_home",
            half_sec_col="start.TimeSecsRem",
            game_sec_col="start.adj_TimeSecsRem",
            score_diff_col="pos_score_diff_start",
            down_col="start.down",
            ydstogo_col="start.distance",
            yardline_col="start.yardsToEndzone.touchback",
            pos_timeouts_col="start.posTeamTimeouts",
            def_timeouts_col="start.defPosTeamTimeouts",
        )
        WP_start_touchback = _wp_model.predict(DMatrix(X_wp_tb, feature_names=WP_SPREAD_FEATURES))

        X_wp_start = _espn_wp_features(
            play_df,
            receive_ko_col="start.pos_team_receives_2H_kickoff",
            spread_time_col="start.spread_time",
            home_col="start.is_home",
            half_sec_col="start.TimeSecsRem",
            game_sec_col="start.adj_TimeSecsRem",
            score_diff_col="pos_score_diff_start",
            down_col="start.down",
            ydstogo_col="start.distance",
            yardline_col="start.yardsToEndzone",
            pos_timeouts_col="start.posTeamTimeouts",
            def_timeouts_col="start.defPosTeamTimeouts",
        )
        WP_start = _wp_model.predict(DMatrix(X_wp_start, feature_names=WP_SPREAD_FEATURES))

        # ---- wp_after ----
        # The end view scores the play's end state for its END team (end.is_home, the end
        # team's timeouts and spread), but end.pos_score_diff is the START team's margin.
        # On a scoring play whose end.team ESPN flipped to the scorer -- a pick-six, a punt
        # or fumble return -- that read as the scorer at its own 1 trailing by the lead it
        # had just taken. State the margin for the end team there, so the touchdown ends
        # where every other touchdown does: the scorer's board with the TD counted, about
        # to try. calculate_wpa hands this value to the try row. The newest play of a game in
        # progress needs it too: no later play is there to hand it a board (see _newest_play_flipped).
        play_df = play_df.with_columns(_run_again_ep=_nfl_run_again_ep())
        end_view = play_df.with_columns(_end_team_score_diff=_end_team_margin(play_df))
        X_wp_end = _espn_wp_features(
            end_view,
            receive_ko_col="end.pos_team_receives_2H_kickoff",
            spread_time_col="end.spread_time",
            home_col="end.is_home",
            half_sec_col="end.TimeSecsRem",
            game_sec_col="end.adj_TimeSecsRem",
            score_diff_col="_end_team_score_diff",
            down_col="end.down",
            ydstogo_col="end.distance",
            yardline_col="end.yardsToEndzone",
            pos_timeouts_col="end.posTeamTimeouts",
            def_timeouts_col="end.defPosTeamTimeouts",
        )
        WP_end = _wp_model.predict(DMatrix(X_wp_end, feature_names=WP_SPREAD_FEATURES))
        _value_newest_score(play_df, end_view["_end_team_score_diff"], WP_end, _wp_model)
        overtime = _espn_overtime(play_df, self.gameId)
        overtime_start = np.full(play_df.height, np.nan)
        if overtime.rows.size:
            end_margin = end_view["_end_team_score_diff"].cast(pl.Float64).to_numpy()
            overtime.put(WP_end, overtime.end(end_margin))
            overtime_start[overtime.rows] = overtime.start(end_margin)
            for scored in (WP_start, WP_start_touchback):
                overtime.put(scored, overtime_start[overtime.rows])

        # Before a standalone try, the touchdown ends on the board the kickoff will start
        # from: the receiver's touchback view (the kickoff row's own start state, as
        # WP_start_touchback scores it) at each outcome of the try, weighted by the try's
        # odds -- a kick 92% for one, a two 46% for two -- and restated for the scorer.
        # ESPN's end state for the touchdown (down -1 at the scorer's own 1) read as the
        # scorer pinned at its goal line, so the try inherited a value below its board and
        # a made kick read as a small loss (306 of 12,394 in #577's sample). Touchdown, try
        # and kickoff now read one board, and the try's WPA is its result: the 8% a made
        # kick was not already expected to bring, the 92% a miss gives back. The frame is
        # the scorer's whether the row kept it or ESPN flipped it (_end_team_score_diff).
        _t = pl.col("type.text")
        _stop = _t.is_in(clock_stoppage_vec).fill_null(False) | _wp_placeholder(play_df)
        _stop = _stop | pl.col("_run_again_ep").is_not_null()  # read past a wiped-out try too
        _boards = play_df.with_columns(_wp_skip=_stop | _wp_dead_penalty(_stop, [*_TRY_TYPES, *kickoff_vec]))

        def _nxt(col: pl.Expr) -> pl.Expr:
            return pl.when(pl.col("_wp_skip")).then(None).otherwise(col).backward_fill().shift(-1)

        _bt = _boards.with_row_index("_i").with_columns(
            _n1=_nxt(pl.col("_i")),
            _n1_type=_nxt(_t),
            _n1_team=_nxt(pl.col("start.pos_team.id")),
            _n2_type=_nxt(_nxt(_t)),
            _n2=_nxt(_nxt(pl.col("_i"))),
            _n2_psd=_nxt(_nxt(pl.col("pos_score_diff_start"))),
            _scorer_receives=(_nxt(_nxt(pl.col("start.pos_team.id"))) == pl.col("end.pos_team.id")).fill_null(False),
        )
        # The scorer's lead before the try, read off the kickoff row the try hands to: the
        # receiver's margin there is -(lead + the try's points), or lead + the try's points when the
        # scorer itself receives (a try that ends the first half). Some feeds count the kick on
        # the touchdown row already, so end.pos_score_diff there can sit a point high; the
        # kickoff's margin is the one the try's wp_after is restated from.
        _realised = (
            pl.when(pl.col("_n1_type") == "Extra Point Good")
            .then(1.0)
            .when(pl.col("_n1_type") == "Two-Point Conversion Good")
            .then(2.0)
            .when(pl.col("_n1_type").is_in(["Extra Point Missed", "Two-Point Conversion Missed"]))
            .then(0.0)
            .otherwise(None)
        )
        _bt = _bt.with_columns(
            _lead=pl.when(_realised.is_not_null() & pl.col("_n2_psd").is_not_null())
            .then(
                pl.when(pl.col("_scorer_receives"))
                .then(pl.col("_n2_psd"))
                .otherwise(-pl.col("_n2_psd"))
                .cast(pl.Float64)
                - _realised
            )
            .otherwise(
                pl.when(pl.col("start.pos_team.id") == pl.col("end.pos_team.id"))
                .then(pl.col("end.pos_score_diff"))
                .otherwise(-pl.col("end.pos_score_diff"))
                .cast(pl.Float64)
            )
        )
        _is_td = (pl.col("td_play") == True) if "td_play" in _bt.columns else _t.str.contains("(?i)touchdown")  # noqa: E712
        _before_try = (
            (_is_td | _t.str.contains("(?i)touchdown"))
            & pl.col("_n1_type").is_in(
                ["Extra Point Good", "Extra Point Missed", "Two-Point Conversion Good", "Two-Point Conversion Missed"]
            )
            & (pl.col("_n1_team") == pl.col("end.pos_team.id"))
            & pl.col("_n2_type").is_in(kickoff_vec)
            & (pl.col("start.pos_team.id") == pl.col("end.pos_team.id")).or_(
                (pl.col("scoringPlay") == True) | _is_td  # noqa: E712
            )
        ).fill_null(False)
        _rows = _bt.filter(_before_try).select("_i", "_n1", "_n1_type", "_n2", "_lead", "_scorer_receives")
        if _rows.height:
            _kick = play_df[_rows["_n2"].to_list()]
            _two = _rows["_n1_type"].is_in(["Two-Point Conversion Good", "Two-Point Conversion Missed"]).to_numpy()
            _lead_arr = _rows["_lead"].cast(pl.Float64).to_numpy()
            _receives = _rows["_scorer_receives"].to_numpy()

            def _board_at(k: float) -> np.ndarray:
                # the receiver's touchback view with the scorer's lead plus k on the board, for the scorer
                margin = np.where(_receives, 1.0, -1.0) * (_lead_arr + k)
                view = _kick.with_columns(pl.Series("_o_sd", margin))
                X = _espn_wp_features(
                    view,
                    receive_ko_col="start.pos_team_receives_2H_kickoff",
                    spread_time_col="start.spread_time",
                    home_col="start.is_home",
                    half_sec_col="start.TimeSecsRem",
                    game_sec_col="start.adj_TimeSecsRem",
                    score_diff_col="_o_sd",
                    down_col="start.down",
                    ydstogo_col="start.distance",
                    yardline_col="start.yardsToEndzone.touchback",
                    pos_timeouts_col="start.posTeamTimeouts",
                    def_timeouts_col="start.defPosTeamTimeouts",
                )
                receiver = _wp_model.predict(DMatrix(X, feature_names=WP_SPREAD_FEATURES))
                return np.where(_receives, receiver, 1 - receiver)

            w0, w1, w2 = _board_at(0.0), _board_at(1.0), _board_at(2.0)
            board = np.where(_two, 0.46 * w2 + 0.54 * w0, 0.92 * w1 + 0.08 * w0)
            # in overtime a try can also win or lose the game, which its own value knows
            in_overtime = overtime_start[_rows["_n1"].to_numpy()]
            board = np.where(np.isnan(in_overtime), board, in_overtime).astype(WP_end.dtype)
            WP_end[_rows["_i"].to_numpy()] = board

        # Attach the scored WP point estimates, then delegate the derivation half to
        # the shared, model-free calculate_wpa. calculate_wpa is the verbatim lift of
        # the kickoff-touchback overlay / posteam->home flip / lead_wp / end-of-game /
        # OT derivation that used to live inline here. NFLPlayProcess always operates
        # on a single game, so calculate_wpa's ``.over("game_id")`` window guards
        # collapse to the plain ``.shift`` / ``.max()`` semantics this method relied
        # on, leaving output identical. calculate_wpa also emits lowercase nflverse
        # aliases (wp / def_wp / home_wp / away_wp) the legacy __process_wpa output
        # never carried, so drop them to keep the plays schema byte-identical.
        # NOTE: the XGBoost ``predict`` arrays are native float32 (unlike the EP
        # arrays, which are float64 after the ``np.clip(probs @ point_values)``
        # matmul). ``pl.Series`` is given the array's native float32 dtype here so
        # the downstream ``calculate_wpa`` arithmetic runs at the exact same
        # precision the prior ``pl.lit(<f32 array>)`` produced -- forcing Float64
        # would widen the inputs and shift the WP cascade by ~1e-8. This is an
        # explicitness change only, byte-identical to the prior ``pl.lit`` form.
        home_final = getattr(self, "homeFinalScore", None)
        tied = home_final is not None and home_final == getattr(self, "awayFinalScore", None)
        play_df = play_df.with_columns(
            pl.Series("wp_before", WP_start, dtype=pl.Float32),
            pl.Series("wp_touchback", WP_start_touchback, dtype=pl.Float32),
            pl.Series("wp_after", WP_end, dtype=pl.Float32),
            _wp_tied_final=pl.lit(tied),
        )
        play_df = calculate_wpa(play_df).drop("wp", "def_wp", "home_wp", "away_wp", "_run_again_ep", "_wp_tied_final")
        return play_df

    def __add_description_features(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Derive text-only model inputs from the ESPN play ``text`` column.

        nflverse's native pipeline extracts a handful of CP / context inputs
        straight from the play description (see
        ``native_pbp.description.add_description_features``).  The ESPN path
        lacks them, so this method mirrors the canonical regexes on the
        ``text`` column:

        * ``pass_length`` — ``"short"`` / ``"deep"`` (``pass (?:incomplete )?(short|deep)``).
        * ``pass_location`` — ``"left"`` / ``"middle"`` / ``"right"``
          (``(?:short|deep) (left|middle|right)``).
        * ``pass_middle`` — ``Int8`` 1 when ``pass_location == "middle"`` else 0
          (also 0 for non-pass / null text); wired into CP scoring so the model
          sees real middle-of-field info instead of the default 0.
        * ``shotgun`` — ``Int8`` 1 when the text contains ``"Shotgun"``.
        * ``no_huddle`` — ``Int8`` 1 when the text contains ``"No Huddle"``.
        * ``aborted_play`` — ``Int8`` 1 when the text contains the fixed, case-sensitive string
          ``"Aborted"`` (nflfastR ``clean_pbp``).
        * ``play_type_nfl`` — nflverse's NFL play type (:func:`_espn_play_type_nfl`).
        * ``out_of_bounds`` / ``replay_or_challenge`` — ``Int8`` 0/1, and ``replay_or_challenge_result``
          (``upheld`` / ``reversed`` / ``confirmed`` / ``denied`` on a reviewed play, else null): nflfastR's
          flags via ``shield_pbp.description._add_desc_flags`` (the nflverse view's helper). Out of bounds is
          nflfastR's "ran ob" / "pushed ob" / "sacked ob" (a ball carrier's), not a kick's "out of bounds".
        * ``touchback`` (``Int8``) / ``penalty_type`` from the same helper; ``qb_scramble`` / ``qb_spike``
          (``Int8``) and ``run_gap`` (``end`` / ``tackle`` / ``guard`` on a run) from nflfastR's patterns.
        * ``qb_hit`` (``Int8``) / ``qb_hit_1_player_name``: :func:`~sportsdataverse.nfl.nfl_text_flags.add_qb_hit`.

        Documented gap (NOT text-derivable on the ESPN path): ``air_yards``
        (a tracking/GSIS measure, absent here). ESPN's text carries the
        out-of-bounds and review wording from week 8 of 2008 (2008-10-26) on: before that it is a stub ("Rush")
        or prose without it, so these text flags read 0 / null because the text cannot show them, not because no
        play went out of bounds or was reviewed. From 2025 ESPN also records some reviews the text never mentions
        (an automatic touchdown review): those are in ``review.type`` / ``review.upheld``, not these flags.
        """
        text = pl.col("text").fill_null("")
        # nflverse's own patterns, kept verbatim for parity (shield_pbp/description.py has the
        # same); the Game on Paper columns pass_depth / pass_direction read espn_text's
        # PASS_DEPTH_RE / PASS_DIRECTION_RE, which also read the older college "pass up the
        # middle" and the 2002-04 NFL feed's "pass incomplete to the right side." / "pass across
        # the middle" these do not (pass_location stays null there); on the
        # 2006+ NFL texts in tests/test_play_matrix_fields.py they agree.
        play_df = play_df.with_columns(
            pass_length=text.str.extract(r"pass (?:incomplete )?(short|deep)", 1),
            pass_location=text.str.extract(r"(?:short|deep) (left|middle|right)", 1),
            shotgun=text.str.contains("Shotgun").cast(pl.Int8),
            no_huddle=text.str.contains("No Huddle").cast(pl.Int8),
            aborted_play=text.str.contains("Aborted", literal=True).cast(pl.Int8),
            play_type_nfl=_espn_play_type_nfl(),
        )
        # out_of_bounds / replay_or_challenge(_result): nflfastR's own flags, from the Shield helper the
        # nflverse view already runs on this text (the same height, so the columns line up row for row)
        flags = _add_desc_flags(
            play_df.select(pl.col("text").alias("desc"), penalty=pl.col("penalty_flag").fill_null(False).cast(pl.Int8))
        )
        play_df = play_df.with_columns(
            pass_middle=(pl.col("pass_location") == "middle").fill_null(False).cast(pl.Int8),
            out_of_bounds=flags["out_of_bounds"].cast(pl.Int8),
            replay_or_challenge=flags["replay_or_challenge"].cast(pl.Int8),
            replay_or_challenge_result=flags["replay_or_challenge_result"],
            touchback=flags["touchback"].cast(pl.Int8),
            penalty_type=flags["penalty_type"],
            # nflfastR's add_nflscrapr_mutations patterns (shield_pbp/description.py), the gap on runs only
            qb_scramble=text.str.contains(" scrambles", literal=True).cast(pl.Int8),
            qb_spike=text.str.contains(_NFL_SPIKE_RE).cast(pl.Int8),
            # the run's own clause: a touchdown row also carries its try ("... TWO-POINT CONVERSION ATTEMPT.
            # J.Gibbs rushes right end"), whose gap is not the run's
            run_gap=pl.when((pl.col("rush") == True) & (pl.col("penalty_no_play") == False)).then(
                text.str.split("TWO-POINT CONVERSION").list.first().str.extract(r" (guard|tackle|end)\b", 1)
            ),
        )
        return _add_qb_hit(play_df)

    def __process_cp(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Score completion probability and CPOE for pass plays.

        Requires an ``air_yards`` column (e.g. merged from NGS data).  When
        the column is absent all rows receive null ``cp`` / ``cpoe`` values so
        downstream steps always find those columns present.
        """
        if "air_yards" not in play_df.columns:
            return play_df.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("cp"),
                pl.lit(None, dtype=pl.Float64).alias("cpoe"),
            )

        _cp_model = _ep_wp_load_model("cp_model.ubj")

        play_df = play_df.with_row_index("_cp_row_idx")
        pass_df = play_df.filter(pl.col("air_yards").is_not_null())

        if len(pass_df) > 0:
            X_cp = _espn_cp_features(
                pass_df,
                air_yards_col="air_yards",
                yardline_col="start.yardsToEndzone",
                ydstogo_col="start.distance",
                down1_col="down_1",
                down2_col="down_2",
                down3_col="down_3",
                down4_col="down_4",
                pass_middle_col="pass_middle",
                home_col="start.is_home",
            )
            cp_preds = _cp_model.predict(DMatrix(X_cp, feature_names=CP_FEATURES))
            cp_frame = pass_df.select("_cp_row_idx").with_columns(pl.Series("cp", cp_preds.tolist(), dtype=pl.Float64))
        else:
            cp_frame = pl.DataFrame(
                {"_cp_row_idx": pl.Series([], dtype=pl.UInt32), "cp": pl.Series([], dtype=pl.Float64)}
            )

        play_df = play_df.join(cp_frame, on="_cp_row_idx", how="left").drop("_cp_row_idx")

        # nflfastR: cpoe = 100 * (complete_pass - cp), in percentage points (as ep_wp and the Shield pbp)
        if "completion" in play_df.columns:
            play_df = play_df.with_columns(
                (100.0 * (pl.col("completion").cast(pl.Float64) - pl.col("cp"))).alias("cpoe")
            )
        else:
            play_df = play_df.with_columns(pl.lit(None, dtype=pl.Float64).alias("cpoe"))

        return play_df

    def __process_xyac(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Add the five nflfastR xYAC columns (schema-stable; null on this path).

        nflfastR's xYAC is a single ``multi:softprob`` model whose five outputs
        (``xyac_epa``/``xyac_mean_yardage``/``xyac_median_yardage``/
        ``xyac_success``/``xyac_fd``) are *derived* by re-scoring expected points
        on each of 76 YAC outcomes — see
        :func:`sportsdataverse.nfl.ep_wp.calculate_xyac`.  The primary blocker
        on the ESPN path is ``air_yards`` itself — a tracking/GSIS measure ESPN
        never ships and that is not text-derivable (see
        ``__add_description_features``) — plus the nflverse-named model inputs
        (``yardline_100`` / ``ydstogo`` / ``down`` / ``receiver_player_name``
        / the ``complete_pass``-family flags).  ``air_epa`` is no longer a
        blocker in itself: on the nflverse path it is a real column
        (``ep_wp._derive_air_yac_epa``), and ``calculate_xyac`` consumes it
        verbatim when present or derives a catch-spot fallback when absent —
        but without ``air_yards`` neither the family nor xYAC can score here,
        so this in-pipeline ESPN path emits the five columns as nulls for
        schema stability.  Run ``calculate_xyac`` on a nflverse-format frame
        (or ``enrich_nfl_pbp``) to populate them.
        """
        return play_df.with_columns([pl.lit(None, dtype=pl.Float64).alias(c) for c in _XYAC_OUT_COLS])

    def __add_drive_data(self, play_df: pl.DataFrame) -> pl.DataFrame:
        play_df = (
            play_df.with_columns(
                (
                    pl.when(pl.col("drive.result").is_null())
                    .then(pl.lit("Not provided"))
                    .otherwise(pl.col("drive.result"))
                )
                .cast(pl.Utf8)
                .alias("drive.result"),
            )
            .with_columns(
                drive_start=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(100 - pl.col("drive.start.yardLine"))
                .otherwise(pl.col("drive.start.yardLine")),
                drive_stopped=pl.when(pl.col("drive.result").is_null())
                .then(False)
                .otherwise(
                    # ESPN writes an interception drive as "INT" / "INT TD", never "interception"
                    pl.col("drive.result")
                    .str.to_lowercase()
                    .str.contains(r"(?i)punt|fumble|interception|\bint\b|downs"),
                ),
            )
            .with_columns(
                drive_start=pl.col("drive_start").cast(pl.Float32),
            )
            .with_columns(
                drive_play_index=pl.col("scrimmage_play").cum_sum().over("drive.id"),
            )
            .with_columns(
                drive_offense_plays=pl.when((pl.col("sp") == False).and_(pl.col("scrimmage_play") == True))
                .then(pl.col("play").cast(pl.Int32))
                .otherwise(0),
                prog_drive_EPA=pl.col("EPA_scrimmage").cum_sum().over("drive.id"),
                prog_drive_WPA=pl.col("wpa").cum_sum().over("drive.id"),
                drive_offense_yards=pl.when((pl.col("sp") == False).and_(pl.col("scrimmage_play") == True))
                .then(pl.col("statYardage"))
                .otherwise(0),
            )
            .with_columns(
                drive_total_yards=pl.col("drive_offense_yards").cum_sum().over("drive.id"),
            )
        )
        return play_df

    def __add_fixed_drives_series(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """nflfastR's ``fixed_drive`` / ``series`` columns: :func:`sportsdataverse.football.fixed_drives.add_fixed_drives_series`."""
        return _add_fixed_drives_series(play_df, ot_own_half=True)

    def create_box_score(self, play_df: pl.DataFrame) -> dict:
        """Build the advanced box score (passer / rusher / receiver / team / situational / defensive / turnover / drives)
        from a feature-engineered plays DataFrame.

        This is normally called by ``run_processing_pipeline()`` -- it
        auto-runs the pipeline first if it hasn't been triggered yet, so
        callers can also invoke it directly on a freshly-instantiated
        processor.

        A play a penalty wiped out ("No Play") isn't a snap: it counts in no
        carries, attempts, sacks, play totals or per-play rates, as in ESPN's
        box. nflfastR keeps a run or pass a penalty wiped out in its pass and
        rush flags, so EPA per play over those flags counts it and ours
        doesn't. The penalty and its EPA still count, in the penalty columns
        and the EPA totals; a try or kickoff wiped out is run again, so its
        EPA is 0.

        The team's ``first_downs`` and its ``passing_`` / ``rushing_`` /
        ``penalty_`` parts count as ESPN's NFL box does: every rushing or
        passing touchdown is a first down, goal to go included (ESPN's college
        box leaves those out, and so does the college processor). Where a foul
        was added to a play that stood, the play's own yards decide, and the
        next snap tells whether a foul by the offense took the first down back.
        A play whose own yards gained the line and that also drew a penalty
        first down counts in both parts, so the total can exceed the sum of
        ``first_down_created``. It equals ESPN's in 83-97% of team-games since
        2005. ESPN's 2002-2004 text doesn't say which fouls gave a first down,
        so those are inferred from the next snap (56-64%).

        Args:
            play_df (pl.DataFrame): The plays frame produced after the full
                feature-engineering chain (downs, play-type flags, EPA,
                WPA, drive aggregation).
                A row subset is supported. Subsets and live games retain
                play-derived usage yards. For a completed game, keep the
                ``id`` column and all play IDs when projecting the frame
                to reconcile usage yards against the ESPN player lines.
                A projection without ``id`` uses play-derived yards.
                Keep the columns used by the
                aggregates and their original types. Missing required inputs
                raise a Polars column error. Unused columns may be omitted.

        Returns:
            Dict[str, list]: Box score keyed by ``"pass"``, ``"rush"``,
            ``"receiver"``, ``"team"``, ``"situational"``, ``"defensive"``,
            ``"turnover"``, ``"drives"`` -- each value a list of dicts
            ready to be serialized.

        Example:
            Run the pipeline and pull out the box score::

                from sportsdataverse.nfl import NFLPlayProcess
                proc = NFLPlayProcess(gameId=401671801)
                proc.espn_nfl_pbp()
                result = proc.run_processing_pipeline()
                box = result["advBoxScore"]
                sorted(box.keys())
        """
        # have to run the pipeline before pulling this in
        if self.ran_pipeline == False:
            self.run_processing_pipeline()
        # The box aggregates and rounds (``pl.col(pl.Float32).round(2)``) at the precision the
        # scorers emit, but plays_frame publishes those columns Float64 (__documented_dtypes).
        # Narrowing them back here lets a caller re-run the box on plays_frame (Game on Paper's
        # ?span= boxes) and get advBoxScore's values; they are widened float32, so this is exact.
        play_df = play_df.with_columns(
            pl.col(c).cast(pl.Float32) for c in getattr(self, "_widened_float32", ()) if c in play_df.columns
        )

        play_df = _box_split_lateral_tds(_one_name_per_player(play_df))

        pass_box = _box_tables.passing_plays(play_df)
        passer_box = _box_tables.passer_totals(play_df, pass_box)

        passer_box = _nfl_join_qbr(play_df, passer_box)

        rusher_box, rush_count_box = _nfl_rushing_tables(play_df)
        receiver_box = _nfl_receiver_box(pass_box)

        team_base_box = _box_tables.team_totals(play_df)

        team_pen_box = _box_tables.penalty_splits(play_df)

        team_scrimmage_box = _box_tables.scrimmage_totals(play_df)

        team_sp_box = _box_tables.special_teams(play_df)

        team_scrimmage_box_pass = _box_tables.passing_splits(play_df)

        team_scrimmage_box_rush = _box_tables.rushing_splits(play_df)

        # nflverse / ESPN box totals (kneel-downs included; see rush_count_box). `rushes` /
        # `rush_yards` above stay designed rushes: the rush rates and EPA divide by them.
        team_rush = _team_rush_tables(play_df, rush_count_box, yards=pl.col("yds_rushed"), fill=_fill_numbers)

        team_penalized_box = _nfl_team_penalized_box(play_df)

        team_data_frames = [
            team_penalized_box,
            _first_down_box(play_df, nfl=True),
            team_rush.opportunity,
            team_pen_box,
            team_sp_box,
            team_scrimmage_box_rush,
            team_rush.counts,
            team_scrimmage_box_pass,
            team_scrimmage_box,
            team_base_box,
            team_rush.scrimmage,
            team_rush.power,
            team_rush.rushing,
        ]
        team_box = reduce(
            lambda left, right: left.join(right, on=["pos_team"], how="full", coalesce=True),
            team_data_frames,
        )

        # NFL divides credited successes by the corresponding late-down count.
        def _late_rate(num: str, den: str) -> pl.Expr:
            return pl.when(pl.col(den).sum() > 0).then(pl.col(num).sum() / pl.col(den).sum())

        situation_box = _build_situation_box(
            play_df,
            late_pass_rate=_late_rate("EPA_success_late_down_pass", "late_down_pass"),
            late_rush_rate=_late_rate("EPA_success_late_down_rush", "late_down_rush"),
        )

        play_df = play_df.with_columns(
            drive_stopped=pl.col("drive_stopped").cast(pl.Float32),
            drive_start=pl.col("drive_start").cast(pl.Float32),
        )

        drive_rows = _box_tables.owned_drive_rows(play_df)

        def_box = _box_tables.defensive_box(play_df, drive_rows)
        def_box_json = json.loads(_home_first(def_box, "def_pos_team", int(self.homeTeamId)).write_json())

        to_lost, to_aux, to_fum = _box_tables.turnover_totals(play_df)
        team_ids = [int(self.homeTeamId), int(self.awayTeamId)]
        turnover_box = (
            pl.DataFrame({"pos_team": team_ids}, schema={"pos_team": pl.Int32})
            .join(to_lost, on="pos_team", how="left")
            .join(to_aux, on="pos_team", how="left")
            .join(to_fum, on="pos_team", how="left")
            .fill_null(0)
            .with_columns(team_id=pl.col("pos_team"))
        )
        turnover_box_json = json.loads(turnover_box.write_json())

        # identity-keyed margins / luck (never list index).
        # Int here is all-play (from to_lost); pass_breakups/total_fumbles are scrimmage-only (to_aux).
        # Gained-side fields are the opponent's lost-side fields (a 2-team game: every
        # turnover one team loses, the other gains).
        by_id = {int(r["pos_team"]): r for r in turnover_box_json}

        # Source the countable turnover totals DIRECTLY from ESPN's official box where it
        # is available (authoritative). The play-by-play derivation -- which we still
        # compute and validate against ESPN -- is retained under ``*_pbp`` keys and is the
        # fallback for games ESPN does not cover.
        espn_box = self.json.get("boxscore", {}) if isinstance(self.json, dict) else {}
        espn_team_box = _parse_espn_team_box(espn_box)
        for tid, r in by_id.items():
            r["turnovers_pbp"] = r.get("turnovers", 0)
            r["Int_pbp"] = int(r.get("Int", 0))
            r["fumbles_lost_pbp"] = r.get("fumbles_lost", 0)
            e = espn_team_box.get(tid)
            r["espn_sourced"] = bool(e)
            if not e:
                continue
            if isinstance(e.get("turnovers"), int):
                r["turnovers"] = e["turnovers"]
            if isinstance(e.get("interceptions"), int):
                r["Int"] = e["interceptions"]
            if isinstance(e.get("fumblesLost"), int):
                r["fumbles_lost"] = e["fumblesLost"]

        # Passes defended against each team's throws come from the opponent's ESPN box PD, which
        # in the NFL already counts interceptions (every interceptor's PD >= his INTs). None where
        # the box has no PD: the text formula stands.
        box_pd = _espn_passes_defended(espn_box)
        for tid, r in by_id.items():
            r["Int"] = int(r.get("Int", 0))
            r["passes_defended"] = box_pd.get(next((x for x in team_ids if x != tid), tid))
            pd = r["passes_defended"]
            defended = pd if pd is not None else r.get("pass_breakups", 0) + r["Int"]
            r["expected_turnovers"] = (0.5 * r.get("total_fumbles", 0)) + 0.22 * defended
        for tid, r in by_id.items():
            others = [x for x in team_ids if x != tid]
            opp = by_id[others[0]] if others else r  # degenerate (home==away id): self as opponent
            r["expected_turnover_margin"] = opp["expected_turnovers"] - r["expected_turnovers"]
            r["turnover_margin"] = opp["turnovers"] - r["turnovers"]
            r["turnover_luck"] = 5.0 * (r["turnover_margin"] - r["expected_turnover_margin"])
            # takeaways gained = turnovers the opponent lost
            r["takeaways"] = opp["turnovers"]
            r["st_turnovers_gained"] = opp["st_turnovers_lost"]
            r["fumble_recoveries_gained"] = opp["fumbles_lost"]
        turnover_box_json = [by_id[t] for t in team_ids]

        drives_data = _box_tables.drive_totals(drive_rows)
        # Drive starts in EP units on the league's field-position curve. On a window of the
        # game (Game on Paper's quarter / half boxes re-run this on a slice of plays_frame),
        # each drive is valued at its first snap of the whole game, not of the window.
        from sportsdataverse.nfl.nfl_field_position import load_nfl_fp_curve as _load_curve

        start_ep = _avg_start_ep(play_df, _load_curve(), getattr(self, "plays_frame", None))
        assert drives_data.schema["pos_team"] == start_ep.schema["pos_team"]
        drives_data = drives_data.join(start_ep, on="pos_team", how="left")

        box = {
            "pass": json.loads(_ordered_rows(passer_box, "pos_team", "passer_player_name", "Att").write_json()),
            "rush": json.loads(_ordered_rows(rusher_box, "pos_team", "rusher_player_name", "Car").write_json()),
            "receiver": json.loads(_ordered_rows(receiver_box, "pos_team", "receiver_player_name", "Tar").write_json()),
            "team": json.loads(_home_first(team_box, "pos_team", team_ids[0]).write_json()),
            "situational": json.loads(_home_first(situation_box, "pos_team", team_ids[0]).write_json()),
            "defensive": def_box_json,
            "turnover": turnover_box_json,
            "drives": json.loads(_home_first(drives_data, "pos_team", team_ids[0]).write_json()),
            "defensive_players": _build_defensive_players_box(play_df),
            "specialists": _build_specialists_box(play_df),
            # ESPN's official boxes, verbatim: the reference the play-by-play
            # derivation is validated against downstream.
            "espn_team": list(espn_team_box.values()),
            "espn_players": _parse_espn_player_box(espn_box),
        }
        # usage / situational splits (player, position group, tackles, team,
        # drive scripting) -- shared across the football processors; the box
        # must never cost the game, so a failure leaves the six sections empty
        try:
            # During processing plays_json is the authoritative frame.
            # After serialization plays_frame retains the complete game.
            full_game = _is_final_usage_game(getattr(self, "json", None)) and (
                _is_full_usage_game(play_df, getattr(self, "plays_json", None))
                or _is_full_usage_game(play_df, getattr(self, "plays_frame", None))
            )
            box.update(
                _create_usage_box(
                    play_df,
                    getattr(self, "participants", None),
                    league="nfl",
                    official_players=box["espn_players"] if full_game else None,
                )
            )
        except Exception as exc:  # noqa: BLE001
            logging.debug(f"{self.gameId}: usage box failed -- {exc}")
            box.update({k: [] for k in _USAGE_SECTIONS})
        return box

    # ESPN's teamParticipants entry fields, in one order: the payload's own key order (and the
    # optional statistics/playStatistics/timeout keys) varies by game, so the inferred List(Struct)
    # dtype did too (C-L10). Missing fields are null.
    _TEAM_PARTICIPANT_FIELDS = (
        ("id", pl.Utf8),
        ("order", pl.Int64),
        ("team", pl.Struct({"$ref": pl.Utf8})),
        ("type", pl.Utf8),
        ("statistics", pl.Struct({"$ref": pl.Utf8})),
        ("playStatistics", pl.Struct({"$ref": pl.Utf8})),
        ("timeout", pl.Boolean),
    )

    # The possession-team ids the processor builds as Int32 (CFB: Int64); every other team id keeps its dtype.
    _INT64_TEAM_IDS = ("pos_team", "lag_pos_team", "lead_pos_team", "lead_pos_team2", "start.pos_team.id")

    def __documented_dtypes(self, play_df: pl.DataFrame) -> pl.DataFrame:
        """Cast the processed plays to their documented dtypes, after every consumer has run.

        The XGBoost scorers emit float32, so the WP family (``wp_before`` ... ``wpa``), the
        fourth-down and two-point probabilities (``first_down_prob``, ``prob_2pt`` when the model
        scored) and ``drive_start`` left as Float32 while their all-null twins and the documented
        type are Float64 (C-M7). Widening here, not at the scorers, keeps the WP cascade and the
        box score computing at the precision they always did; float32 -> float64 is exact, so no
        value changes. The widened names are kept so :meth:`create_box_score` narrows them back when
        re-run on ``plays_frame``. ``teamParticipants`` gets one struct field order (C-L10). The
        player ids (String, from the text-name match) and the possession-team ids (Int32) leave as
        ``Int64``, the dtype the CFB processor emits for the same columns (task 5.2, C-M8).
        """
        widened = [c for c, dtype in play_df.schema.items() if dtype == pl.Float32]
        self._widened_float32 = tuple(dict.fromkeys((*getattr(self, "_widened_float32", ()), *widened)))
        play_df = play_df.with_columns(pl.col(pl.Float32).cast(pl.Float64))
        ids = [c for c in play_df.columns if c in self._INT64_TEAM_IDS or re.search(r"_player_id\d*$", c)]
        play_df = _cast_ids_int64(play_df, ids)
        # Columns ESPN ships only on some games and plays (_OPTIONAL_PLAY_COLS, C-L10) changed the column set
        # from game to game and season to season. Every consumer has already run, so pinning them here
        # (null when absent, one dtype when present) changes no value.
        play_df = play_df.with_columns(
            pl.col(c).cast(dtype) if c in play_df.columns else pl.lit(None, dtype=dtype).alias(c)
            for c, dtype in _OPTIONAL_PLAY_COLS.items()
        )
        if "teamParticipants" not in play_df.columns:
            return play_df
        fields = dict(self._TEAM_PARTICIPANT_FIELDS)
        dtype = play_df.schema["teamParticipants"]
        if isinstance(dtype, pl.List) and isinstance(dtype.inner, pl.Struct):
            # a field ESPN adds later is kept after the pinned ones, never dropped: top-level, or
            # nested inside a pinned struct (team / statistics / playStatistics)
            for f in dtype.inner.fields:
                pinned = fields.get(f.name)
                if isinstance(pinned, pl.Struct) and isinstance(f.dtype, pl.Struct):
                    nested = {g.name: g.dtype for g in pinned.fields}
                    fields[f.name] = pl.Struct({**nested, **{g.name: g.dtype for g in f.dtype.fields}})
                elif pinned is None:
                    fields[f.name] = f.dtype
        # rebuilt by field name: the Series constructor fills a missing key with null
        participants = pl.Series(
            "teamParticipants", play_df["teamParticipants"].to_list(), dtype=pl.List(pl.Struct(fields))
        )
        return play_df.with_columns(participants)

    def __pipeline_input(self) -> dict:
        """A pipeline replaces ``self.json`` with its result, so every run starts from a copy of
        the payload it was given (``espn_nfl_pbp`` / ``nfl_pbp_disk`` / the caller), never from
        the other pipeline's result."""
        results = getattr(self, "_pipeline_results", {})
        if not any(self.json is result for result in results.values()):
            self._pipeline_source = self.json
        return copy.deepcopy(self._pipeline_source)

    def __pipeline_done(self, kind: str) -> None:
        self._pipeline_results = {**getattr(self, "_pipeline_results", {}), kind: self.json}

    def run_processing_pipeline(self, validate: bool = False) -> dict:
        """Run the full feature-engineering pipeline against ``self.json``.

        Pipes the plays frame through the chain of helpers: downs,
        play-type flags, rush/pass flags, team-score variables, new play
        types, penalties, play-category flags, yardage cols, player cols,
        post-play cols, spread time, EPA, WPA, drive data, and QBR --
        followed by the advanced box score build.

        Args:
            validate: when True, score the processed frame with the packaged
                per-game gate (:mod:`sportsdataverse.validation`) and attach its
                report dict under the ``"validation"`` key of the processed game
                (``{}`` when the pipeline produced no plays). Name ``"validation"``
                in ``return_keys`` to get it back when a subset was requested. Off
                by default -- the gate costs a few milliseconds and most callers do
                not read it.

        Returns:
            Dict | None: The full processed game dict (or the subset
            specified by ``return_keys`` at construction). Returns the
            partial result when ``corrupt_pbp_check()`` short-circuits.

        Example:
            Standard end-to-end run::

                from sportsdataverse.nfl import NFLPlayProcess
                proc = NFLPlayProcess(gameId=401671801)
                proc.espn_nfl_pbp()
                result = proc.run_processing_pipeline()
                len(result["plays"]), len(result["drives"])

            Subset returned keys for downstream serialization::

                proc = NFLPlayProcess(
                    gameId=401671801,
                    return_keys=["plays", "advBoxScore", "winprobability"],
                )
                proc.espn_nfl_pbp()
                slim = proc.run_processing_pipeline()
                sorted(slim.keys())
        """
        if self.ran_pipeline == False:
            pbp_txt = self.__helper_nfl_pbp_drives(self.__pipeline_input())
            self.plays_json = pbp_txt["plays"]

            pbp_json = {
                "gameId": int(self.gameId),
                "plays": self.plays_json.to_dicts(),
                "season": pbp_txt["season"],
                "week": pbp_txt["header"].get("week"),
                "gameInfo": pbp_txt["gameInfo"],
                "teamInfo": pbp_txt["header"]["competitions"][0],
                "playByPlaySource": _summary_header(pbp_txt).get("competitions")[0].get("playByPlaySource"),
                "drives": pbp_txt["drives"],
                "boxscore": pbp_txt["boxscore"],
                "header": pbp_txt["header"],
                "standings": pbp_txt["standings"],
                "leaders": np.array(pbp_txt["leaders"]).tolist(),
                "timeouts": pbp_txt["timeouts"],
                "homeTeamSpread": np.array(pbp_txt["homeTeamSpread"]).tolist(),
                "gameSpread": pbp_txt["gameSpread"],
                "gameSpreadAvailable": pbp_txt["gameSpreadAvailable"],
                "overUnder": pbp_txt["overUnder"],
                "pickcenter": np.array(pbp_txt["pickcenter"]).tolist(),
                "scoringPlays": np.array(pbp_txt["scoringPlays"]).tolist(),
                "winprobability": np.array(pbp_txt["winprobability"]).tolist(),
                "broadcasts": np.array(pbp_txt["broadcasts"]).tolist(),
                "videos": np.array(pbp_txt["videos"]).tolist(),
            }
            self.json = pbp_json
            self.plays_json = pbp_txt["plays"]

            confirmed_corrupt = self.corrupt_pbp_check()

            if confirmed_corrupt:
                self.ran_pipeline = True
                self.__pipeline_done("processing")
                return self.json if self.return_keys is None else {k: self.json.get(f"{k}") for k in self.return_keys}

            if (_summary_header(pbp_json).get("competitions")[0].get("playByPlaySource") != "none") and (
                len(pbp_txt["drives"]) > 0
            ):
                self.plays_json = (
                    self.plays_json.pipe(self.__add_downs_data)
                    .pipe(_read_long_wording)
                    .pipe(self.__add_play_type_flags)
                    .pipe(self.__add_rush_pass_flags)
                    .pipe(self.__add_team_score_variables)
                    .pipe(self.__add_new_play_types)
                    .pipe(self.__setup_penalty_data)
                    .pipe(self.__add_play_category_flags)
                    .pipe(self.__add_yardage_cols)
                    .pipe(self.__add_player_cols)
                    .pipe(self.__add_attribution_cols)
                    .pipe(self.__add_penalty_first_down)
                    .pipe(self.__refine_play_types_post_attribution)
                    .pipe(self.__credit_to_spot_of_foul)
                    .pipe(self.__add_air_yards_cols)
                    .pipe(self.__after_cols)
                    .pipe(self.__add_series_data)
                    .pipe(self.__add_spread_time)
                    .pipe(self.__add_description_features)
                    .pipe(_restore_long_wording)
                    .pipe(self.__process_epa)
                    .pipe(self.__process_qb_epa)
                    .pipe(self.__process_wpa)
                    .pipe(self.__process_wp)
                    .pipe(self.__add_naive_wp_cols)
                    .pipe(self.__process_cp)
                    .pipe(self.__process_xpass)
                    .pipe(self.__process_xyac)
                    .pipe(self.__add_drive_data)
                    .pipe(_add_possession_flags, league="nfl")
                    .pipe(_add_play_flags)
                    .pipe(self.__add_fixed_drives_series)
                    .pipe(self.__process_fourth_down)
                    .pipe(self.__add_two_pt_probs)
                    .pipe(_add_qbr_features)
                    .pipe(self.__join_participants)
                    .pipe(self.__attach_player_ids)
                    .pipe(self.__add_participant_slots)
                    .pipe(_fill_crew_from_text)
                )
                self.ran_pipeline = True
                advBoxScore = self.plays_json.pipe(self.create_box_score)
                self.plays_json = self.plays_json.pipe(self.__documented_dtypes)
                # Keep the enriched polars frame (see __init__): plays_json becomes
                # a list of dicts below and callers mutate it.
                self.plays_frame = self.plays_json
                self.plays_json = self.plays_json.to_dicts()
                pbp_json = {
                    "gameId": int(self.gameId),
                    "plays": self.plays_json,
                    "season": pbp_txt["season"],
                    "week": pbp_txt["header"].get("week"),
                    "gameInfo": pbp_txt["gameInfo"],
                    "teamInfo": pbp_txt["header"]["competitions"][0],
                    "playByPlaySource": pbp_txt["playByPlaySource"],
                    "drives": pbp_txt["drives"],
                    "boxscore": pbp_txt["boxscore"],
                    "advBoxScore": advBoxScore,
                    "header": pbp_txt["header"],
                    "standings": pbp_txt["standings"],
                    "leaders": np.array(pbp_txt["leaders"]).tolist(),
                    "timeouts": pbp_txt["timeouts"],
                    "homeTeamSpread": np.array(pbp_txt["homeTeamSpread"]).tolist(),
                    "gameSpread": pbp_txt["gameSpread"],
                    "gameSpreadAvailable": pbp_txt["gameSpreadAvailable"],
                    "overUnder": pbp_txt["overUnder"],
                    "pickcenter": np.array(pbp_txt["pickcenter"]).tolist(),
                    "scoringPlays": np.array(pbp_txt["scoringPlays"]).tolist(),
                    "winprobability": np.array(pbp_txt["winprobability"]).tolist(),
                    "broadcasts": np.array(pbp_txt["broadcasts"]).tolist(),
                    "videos": np.array(pbp_txt["videos"]).tolist(),
                }
                self.json = pbp_json
            self.ran_pipeline = True
            self.__pipeline_done("processing")
        self.json = getattr(self, "_pipeline_results", {}).get("processing", self.json)
        if validate:
            self.json["validation"] = self._validation_report("nfl")
        return self.json if self.return_keys is None else {k: self.json.get(f"{k}") for k in self.return_keys}

    def _validation_report(self, league: str) -> dict:
        """Score ``self.plays_frame`` with the packaged per-game gate (``validate=True``).

        Returns an empty dict when the pipeline produced no frame (corrupt feed,
        ``playByPlaySource == "none"``), so the caller never has to guard.
        """
        from sportsdataverse.validation import validate_game

        frame = getattr(self, "plays_frame", None)
        if not isinstance(frame, pl.DataFrame) or frame.height == 0:
            return {}
        return validate_game(
            frame,
            league,
            header=self.json.get("header"),
            source=getattr(self, "source", "espn"),
            summary=self.json,
            box=self.json.get("advBoxScore"),
        ).to_dict()

    def run_cleaning_pipeline(self) -> dict:
        """Run the lighter cleaning pipeline against ``self.json``.

        Identical to ``run_processing_pipeline()`` up through the
        ``__add_spread_time`` step but stops short of EPA / WPA / QBR /
        drive aggregation and the advanced box score. Use this when you
        want clean play structure without the modeled features.

        Returns:
            Dict: The cleaned game dict (or the subset specified by
            ``return_keys`` at construction).

        Example:
            Lighter run -- drop the modeled features::

                from sportsdataverse.nfl import NFLPlayProcess
                proc = NFLPlayProcess(gameId=401671801)
                proc.espn_nfl_pbp()
                cleaned = proc.run_cleaning_pipeline()
                "plays" in cleaned and "advBoxScore" not in cleaned
        """
        if self.ran_cleaning_pipeline == False:
            pbp_txt = self.__helper_nfl_pbp_drives(self.__pipeline_input())
            self.plays_json = pbp_txt["plays"]

            pbp_json = {
                "gameId": int(self.gameId),
                "plays": self.plays_json.to_dicts(),
                "season": pbp_txt["season"],
                "week": pbp_txt["header"].get("week"),
                "gameInfo": pbp_txt["gameInfo"],
                "teamInfo": pbp_txt["header"]["competitions"][0],
                "playByPlaySource": _summary_header(pbp_txt).get("competitions")[0].get("playByPlaySource"),
                "drives": pbp_txt["drives"],
                "boxscore": pbp_txt["boxscore"],
                "header": pbp_txt["header"],
                "standings": pbp_txt["standings"],
                "leaders": np.array(pbp_txt["leaders"]).tolist(),
                "timeouts": pbp_txt["timeouts"],
                "homeTeamSpread": np.array(pbp_txt["homeTeamSpread"]).tolist(),
                "gameSpread": pbp_txt["gameSpread"],
                "gameSpreadAvailable": pbp_txt["gameSpreadAvailable"],
                "overUnder": pbp_txt["overUnder"],
                "pickcenter": np.array(pbp_txt["pickcenter"]).tolist(),
                "scoringPlays": np.array(pbp_txt["scoringPlays"]).tolist(),
                "winprobability": np.array(pbp_txt["winprobability"]).tolist(),
                "broadcasts": np.array(pbp_txt["broadcasts"]).tolist(),
                "videos": np.array(pbp_txt["videos"]).tolist(),
            }
            self.json = pbp_json
            self.plays_json = pbp_txt["plays"]

            confirmed_corrupt = self.corrupt_pbp_check()

            if confirmed_corrupt:
                self.ran_cleaning_pipeline = True
                self.__pipeline_done("cleaning")
                return self.json if self.return_keys is None else {k: self.json.get(f"{k}") for k in self.return_keys}

            if (
                _summary_header(pbp_json).get("competitions")[0].get("playByPlaySource") != "none"
                and len(pbp_txt["drives"]) > 0
            ):
                self.plays_json = (
                    self.plays_json.pipe(self.__add_downs_data)
                    .pipe(_read_long_wording)
                    .pipe(self.__add_play_type_flags)
                    .pipe(self.__add_rush_pass_flags)
                    .pipe(self.__add_team_score_variables)
                    .drop("_untyped_safety")  # read by the EP block, which this pipeline never reaches
                    .pipe(self.__add_new_play_types)
                    .pipe(self.__setup_penalty_data)
                    .pipe(self.__add_play_category_flags)
                    .pipe(self.__add_yardage_cols)
                    .pipe(self.__add_player_cols)
                    .pipe(self.__add_attribution_cols)
                    .pipe(self.__add_penalty_first_down)
                    .pipe(self.__refine_play_types_post_attribution)
                    .pipe(self.__credit_to_spot_of_foul)
                    .pipe(self.__add_air_yards_cols)
                    .pipe(self.__after_cols)
                    .pipe(self.__add_series_data)
                    .pipe(self.__add_spread_time)
                    .pipe(self.__add_description_features)
                    .pipe(_restore_long_wording)
                    # __process_epa drops it in the full pipeline; the cleaning run never reaches it.
                    .drop("_kick_spot", "_kicker_recovers", "_yds_rushed_play", "_yds_receiving_play", strict=False)
                )
                self.plays_json = self.plays_json.to_dicts()
                pbp_json = {
                    "gameId": int(self.gameId),
                    "plays": self.plays_json,
                    "season": pbp_txt["season"],
                    "week": pbp_txt["header"].get("week"),
                    "gameInfo": pbp_txt["gameInfo"],
                    "teamInfo": pbp_txt["header"]["competitions"][0],
                    "playByPlaySource": pbp_txt["playByPlaySource"],
                    "drives": pbp_txt["drives"],
                    "boxscore": pbp_txt["boxscore"],
                    "header": pbp_txt["header"],
                    "standings": pbp_txt["standings"],
                    "leaders": np.array(pbp_txt["leaders"]).tolist(),
                    "timeouts": pbp_txt["timeouts"],
                    "homeTeamSpread": np.array(pbp_txt["homeTeamSpread"]).tolist(),
                    "gameSpread": pbp_txt["gameSpread"],
                    "gameSpreadAvailable": pbp_txt["gameSpreadAvailable"],
                    "overUnder": pbp_txt["overUnder"],
                    "pickcenter": np.array(pbp_txt["pickcenter"]).tolist(),
                    "scoringPlays": np.array(pbp_txt["scoringPlays"]).tolist(),
                    "winprobability": np.array(pbp_txt["winprobability"]).tolist(),
                    "broadcasts": np.array(pbp_txt["broadcasts"]).tolist(),
                    "videos": np.array(pbp_txt["videos"]).tolist(),
                }
                self.json = pbp_json
            self.ran_cleaning_pipeline = True
            self.__pipeline_done("cleaning")
        self.json = getattr(self, "_pipeline_results", {}).get("cleaning", self.json)
        return self.json

    def corrupt_pbp_check(self) -> bool:
        """Detect ESPN payloads that look corrupt or partial.

        Returns ``True`` when one of three guard conditions trips:

        * No plays at all.
        * Fewer than 50 plays for a game ESPN reports as completed.
        * More than 500 plays for a game ESPN reports as completed.

        ``run_processing_pipeline()`` and ``run_cleaning_pipeline()`` use
        this to skip feature engineering on obviously broken payloads.

        Returns:
            bool: ``True`` if the payload looks corrupt; ``False`` otherwise.

        Example:
            Verify before running expensive feature engineering::

                from sportsdataverse.nfl import NFLPlayProcess
                proc = NFLPlayProcess(gameId=401671801)
                proc.espn_nfl_pbp()
                if not proc.corrupt_pbp_check():
                    result = proc.run_processing_pipeline()
        """
        if len(self.json["plays"]) == 0:
            logging.debug(
                f"{self.gameId}: appear to be too no plays available ({len(self.json['plays'])}). run_processing_pipeline did not run",
            )
            return True
        if (len(self.json["plays"]) < 50) and (
            _summary_header(self.json).get("competitions")[0].get("status").get("type").get("completed") == True
        ):
            logging.debug(
                f"{self.gameId}: appear to be too few plays ({len(self.json['plays'])}) for a completed game. run_processing_pipeline did not run",
            )
            return True
        if (len(self.json["plays"]) > 500) and (
            _summary_header(self.json).get("competitions")[0].get("status").get("type").get("completed") == True
        ):
            logging.debug(
                f"{self.gameId}: appear to be too many plays ({len(self.json['plays'])}) for a completed game. run_processing_pipeline did not run",
            )
            return True
        return False
