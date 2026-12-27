"""College football play-by-play cleaning, as cfbfastR does it.

:func:`clean_cfb_pbp` is the Python counterpart of cfbfastR's play cleaning step, the college football
sibling of :func:`sportsdataverse.nfl.nfl_clean.clean_nfl_pbp`. It takes a frame in cfbfastR's column names
(``play_type``, ``play_text``, ``yards_gained``, ...) and derives:

* a corrected ``play_type`` (strip-sacks and lost fumbles, unlabeled touchdowns, one name for every
  interception, safeties), with the label it started from kept in ``orig_play_type``;
* 0/1 flags for scoring, kicks, punts, runs, passes, sacks, interceptions, completions, attempts, targets
  and turnovers;
* ``yds_punted``, ``yds_punt_gained`` and ``yds_fg``, with ``yards_to_goal`` reset to the line of scrimmage on
  a field goal;
* zeroed flags on a snap ruled NO PLAY that the feed still typed as a play;
* ``pos_unit`` / ``def_pos_unit`` and the play types of the three plays before and after.

It ports the cleaner that cfbfastR's play-by-play engine runs (``.pbp_clean_pbp_dat()``, then
``.pbp_erase_no_play_snap()``), not the older exported ``clean_pbp_dat()``, which lacks its later fixes. R's missing
values are kept: a test on a missing value gives a missing flag, not 0, and a play with no text has no
``play_type`` (the original label stays in ``orig_play_type``).

:func:`sportsdataverse.cfb.load_cfb_pbp` (ESPN's column names) needs none of this:
:class:`~sportsdataverse.cfb.CFBPlayProcess` has already cleaned it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, Union, overload

import polars as pl

from sportsdataverse.football.espn_text import returned_for_touchdown

if TYPE_CHECKING:  # pragma: no cover -- annotation-only import
    import pandas as pd

__all__ = ["clean_cfb_pbp"]

#: What the cleaner reads. ``orig_play_type``, ``penalty_no_play`` and ``season`` are read when present.
REQUIRED_COLUMNS: tuple[str, ...] = (
    "game_id",
    "id_play",
    "play_type",
    "play_text",
    "down",
    "distance",
    "yards_gained",
    "yards_to_goal",
    "change_of_poss",
    "change_of_pos_team",
    "penalty_1st_conv",
)

# --- play types, from cfbfastR's .pbp_play_types() --------------------------------------------------------------
_KICKOFF = (
    "Kickoff",
    "Kickoff Return (Offense)",
    "Kickoff Return Touchdown",
    "Kickoff Touchdown",
    "Kickoff Team Fumble Recovery",
    "Kickoff Team Fumble Recovery Touchdown",
    "Kickoff (Safety)",
    "Penalty (Kickoff)",
)
_INTERCEPTION = (
    "Interception",
    "Interception Return",
    "Interception Return Touchdown",
    "Pass Interception",
    "Pass Interception Return",
    "Pass Interception Return Touchdown",
)
_TURNOVER = (
    "Blocked Field Goal",
    "Blocked Field Goal Touchdown",
    "Blocked Punt",
    "Blocked Punt Touchdown",
    "Field Goal Missed",
    "Missed Field Goal Return",
    "Missed Field Goal Return Touchdown",
    "Fumble Recovery (Opponent)",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
    "Defensive 2pt Conversion",
    *_INTERCEPTION,
    "Kickoff Team Fumble Recovery",
    "Kickoff Team Fumble Recovery Touchdown",
    "Punt Touchdown",
    "Punt Return Touchdown",
    "Sack Touchdown",
    "Uncategorized Touchdown",
)
_SCORES = (
    "Blocked Punt Touchdown",
    "Blocked Punt (Safety)",
    "Punt (Safety)",
    "Blocked Field Goal Touchdown",
    "Missed Field Goal Return Touchdown",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
    "Interception Return Touchdown",
    "Pass Interception Return Touchdown",
    "Punt Touchdown",
    "Punt Return Touchdown",
    "Penalty (Safety)",
    "Punt Team Fumble Recovery Touchdown",
    "Sack Touchdown",
    "Uncategorized Touchdown",
    "Defensive 2pt Conversion",
    "Safety",
    "Kickoff Team Fumble Recovery Touchdown",
    "Kickoff (Safety)",
    "Passing Touchdown",
    "Rushing Touchdown",
    "Field Goal Good",
    "Pass Reception Touchdown",
    "Fumble Recovery (Own) Touchdown",
)
_OFFENSE_SCORE = (
    "Passing Touchdown",
    "Rushing Touchdown",
    "Field Goal Good",
    "Pass Reception Touchdown",
    "Fumble Recovery (Own) Touchdown",
    "Punt Touchdown",
    "Punt Team Fumble Recovery Touchdown",
    "Kickoff Return Touchdown",
)
_DEFENSE_SCORE = (
    "Blocked Punt Touchdown",
    "Blocked Field Goal Touchdown",
    "Missed Field Goal Return Touchdown",
    "Punt Return Touchdown",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
    "Defensive 2pt Conversion",
    "Safety",
    "Kickoff (Safety)",
    "Blocked Punt (Safety)",
    "Punt (Safety)",
    "Penalty (Safety)",
    "Sack Touchdown",
    "Interception Return Touchdown",
    "Pass Interception Return Touchdown",
    "Uncategorized Touchdown",
    "Kickoff Touchdown",
    "Kickoff Team Fumble Recovery Touchdown",
)
_NORMAL_PLAY = (
    "Rush",
    "Pass",
    "Pass Reception",
    "Pass Incompletion",
    "Pass Completion",
    "Sack",
    "Fumble Recovery (Own)",
)
_PUNT = (
    "Blocked Punt",
    "Blocked Punt Touchdown",
    "Blocked Punt (Safety)",
    "Punt (Safety)",
    "Punt",
    "Punt Touchdown",
    "Punt Team Fumble Recovery",
    "Punt Team Fumble Recovery Touchdown",
    "Punt Return Touchdown",
)
_FUMBLE_RECOVERY = (
    "Fumble Recovery (Own)",
    "Fumble Recovery (Own) Touchdown",
    "Fumble Recovery (Opponent)",
    "Fumble Recovery (Opponent) Touchdown",
)

# --- text patterns ----------------------------------------------------------------------------------------------
# Restated from cfb_pbp.py, whose import loads every model; tests hold the copies equal.
_REVIEW_TAIL_RE = r"(?i)\s*(?:The previous play is under|\(\s*(?:original|overturned) play\s*:).*$"
_REVIEW_NOTE_RE = (
    r"(?i)\s*\(?\s*(?:originally ruled|initially ruled|ruled [a-z0-9 ]{1,25} on (?:the )?field"
    r"|ruling on (?:the )?field of).*$"
)
_PRE_SNAP_FOUL_RE = r"(?i)PENALTY \S+ (?:Offside|Encroachment|Neutral Zone|False Start|Delay of Game)"
_PENALTY_TYPED_RUN_RE = r"\brush (?:(?:left|right|middle) )?for -?\d+ yards?(?: gain| loss)? \(-?\d+\)"
#: A run in the text of a fumble or safety. Case-sensitive: "(X Run for Two-Point Conversion)" is a try.
_RUN_TEXT_RE = r"run for|\brush (?:(?:left|right|middle) )?(?:for\b|,)"
_PASS_RESULT = "pass (?:complete|incomplete|intercepted)"
#: A touchdown's clock and everything after it, where the 2025 feed appends the try and the try's own "NO PLAY".
_TRY_TAIL_RE = r"(?i)(touchdown, clock \d{1,2}:\d{2}).*$"
_NO_PLAY_RE = r"(?i)\bno play\b"
#: What a snap ruled NO PLAY loses: these flags go to 0 and these yards to null.
_NO_PLAY_FLAGS = ("rush", "pass", "completion", "pass_attempt", "target", "sack", "sack_vec", "fumble_vec")
_NO_PLAY_YARDS = ("yds_rushed", "yds_receiving", "yds_sacked", "yards_after_catch")
#: The first season a fair-caught kickoff is a touchback.
_FAIR_CATCH_TOUCHBACK_FROM = 2018
#: Two 2019 field goals whose spot cfbfastR sets by hand: ``id_play`` to yards from the goal line.
_FIELD_GOAL_SPOTS = {"401112476101977728": 16, "401112476104999424": 36}


def _type_is(*types: str) -> pl.Expr:
    """R's ``play_type %in% types``: a missing play type is ``False``."""
    return pl.col("play_type").is_in(types).fill_null(False)


def _text_has(pattern: str) -> pl.Expr:
    """R's ``str_detect(play_text, regex(pattern, ignore_case = TRUE))``: null on missing text."""
    return pl.col("play_text").str.contains(f"(?i){pattern}")


def _has_text() -> pl.Expr:
    return pl.col("play_text").is_not_null()


def _on(*flags: str) -> pl.Expr:
    """Every one of the 0/1 ``flags`` is 1; null as in R's ``&``."""
    return pl.all_horizontal([pl.col(flag) == 1 for flag in flags])


def _flag(condition: pl.Expr) -> pl.Expr:
    """R's ``ifelse(condition, 1, 0)``: null where the condition is."""
    return condition.cast(pl.Int32)


def _retype(df: pl.DataFrame, condition: pl.Expr, label: str | pl.Expr) -> pl.DataFrame:
    """R's ``play_type = ifelse(condition, label, play_type)``: null where the condition is."""
    value = pl.lit(label) if isinstance(label, str) else label
    return df.with_columns(
        play_type=pl.when(condition.is_null()).then(None).when(condition).then(value).otherwise(pl.col("play_type"))
    )


def _ruling() -> pl.Expr:
    """The play text without a replay review's account of the call it reversed."""
    return pl.col("play_text").str.replace(_REVIEW_TAIL_RE, "").str.replace(_REVIEW_NOTE_RE, "")


def _fair_catch_rule(df: pl.DataFrame, season: int | None) -> pl.Expr:
    """Whether a fair-caught kickoff is a touchback on each row; an unknown season says yes, as in R."""
    if season is not None:
        return pl.lit(season >= _FAIR_CATCH_TOUCHBACK_FROM)
    if "season" not in df.columns:
        return pl.lit(True)
    return (pl.col("season").cast(pl.Float64) >= _FAIR_CATCH_TOUCHBACK_FROM).fill_null(True)


def _score_and_kick_flags(df: pl.DataFrame, fair_catch_touchback: pl.Expr) -> pl.DataFrame:
    """Touchdown, safety, fumble, kickoff and punt flags, read from the feed's own play type."""
    kick, punt = _on("kickoff_play") & _has_text(), _on("punt") & _has_text()
    fair_catch, out_of_bounds = _text_has("fair catch|fair caught"), _text_has("out-of-bounds|out of bounds")
    touchback = _text_has("touchback") | _text_has(r"kickoff\n?$")
    touchback = touchback | (fair_catch & fair_catch_touchback)
    return df.with_columns(
        scoring_play=_flag(_type_is(*_SCORES)),
        td_play=_flag(_text_has("touchdown|for a TD") & _has_text()),
        touchdown=_flag(pl.col("play_type").str.contains("(?i)touchdown")),
        safety=_flag(_text_has("safety")),
        fumble_vec=_flag(_text_has("fumble") & _has_text()),
        kickoff_play=_flag(_type_is(*_KICKOFF)),
        punt=_flag(_type_is(*_PUNT)),
        kick_play=_flag(_text_has("kick") & _has_text()),
        punt_play=_flag(_text_has("punt") & _has_text()),
    ).with_columns(
        kickoff_tb=_flag(touchback & kick),
        kickoff_onside=_flag(_text_has("on-side|onside|on side") & kick),
        kickoff_oob=_flag(out_of_bounds & kick),
        kickoff_fair_catch=_flag(fair_catch & kick),
        kickoff_downed=_flag(_text_has("downed") & kick),
        kickoff_safety=_flag(~_type_is("Blocked Punt", "Penalty") & _on("safety") & _text_has("kickoff")),
        punt_tb=_flag(_text_has("touchback") & punt),
        punt_oob=_flag(out_of_bounds & punt),
        punt_fair_catch=_flag(fair_catch & punt),
        punt_downed=_flag(_text_has("downed") & punt),
        punt_safety=_flag(_type_is("Blocked Punt", "Punt") & _on("safety") & _text_has("punt")),
        penalty_safety=_flag(_type_is("Penalty") & _on("safety")),
        punt_blocked=_flag(_on("punt") & _text_has("blocked")),
    )


def _is_run() -> pl.Expr:
    """A run, or a fumble or safety whose text has one, or one typed "Penalty" that was credited."""
    play_type = pl.col("play_type")
    ran = pl.col("play_text").str.contains(_RUN_TEXT_RE).fill_null(False)
    credited = (
        _type_is("Penalty")
        & pl.col("play_text").str.contains(_PENALTY_TYPED_RUN_RE)
        & ~pl.col("play_text").str.contains("NO PLAY")
        & ~pl.col("play_text").str.contains(_PRE_SNAP_FOUL_RE)
    ).fill_null(False)
    return (
        ((play_type == "Rush") & _has_text())
        | (play_type == "Rushing Touchdown")
        | (_type_is("Safety", "Fumble Return Touchdown", "Fumble", *_FUMBLE_RECOVERY) & ran)
        | credited
    )


def _is_pass() -> pl.Expr:
    """A dropback: a pass, a sack, or a fumble, safety or pick whose text has one."""
    play_type = pl.col("play_type")
    always = (
        "Pass Reception",
        "Pass Completion",
        "Passing Touchdown",
        "Sack",
        "Pass",
        "Interception",
        "Pass Interception Return",
        "Interception Return Touchdown",
        "Sack Touchdown",
    )
    thrown = _text_has(_PASS_RESULT)
    return (
        play_type.is_in(always)
        | ((play_type == "Pass Incompletion") & _has_text())
        | (_type_is("Fumble", *_FUMBLE_RECOVERY) & thrown & _has_text())
        | (_type_is("Safety") & _text_has("sacked|pass complete") & _has_text())
        | (_type_is("Fumble Return Touchdown") & _text_has("sacked|pass complete|pass incomplete") & _has_text())
        # not on "Fumble Recovery (Own) Touchdown", as in R
        | (
            _type_is("Fumble Recovery (Own)", "Fumble Recovery (Opponent)", "Fumble Recovery (Opponent) Touchdown")
            & _text_has("sacked")
            & _has_text()
        )
        | (_type_is("Interception Return", "Pass Interception") & _text_has("intercept") & _has_text())
    )


def _pass_ruling() -> pl.Expr:
    """Whether a row whose text holds both a run and a pass is the pass.

    Without a review it is the play the text names first. With one, the ruling that stood decides: a pass
    only when it names a pass and no run.
    """
    ruling = _ruling()
    result = f"(?i){_PASS_RESULT}"
    first = pl.col("play_text").str.find(result) < pl.col("play_text").str.find(_RUN_TEXT_RE)
    reviewed = ruling.str.contains(result) & ~ruling.str.contains(
        r"(?i)\b(?:rush(?:es|ed)?|runs?|scrambles?|kneels?)\b"
    )
    return pl.when(ruling == pl.col("play_text")).then(first).otherwise(reviewed).fill_null(False)


def _rush_pass_sack_flags(df: pl.DataFrame) -> pl.DataFrame:
    """``rush``, ``pass`` and ``sack_vec``; a row that reads as both a run and a pass keeps one."""
    sacked = _text_has("sacked")
    sack = (
        _type_is("Sack", "Sack Touchdown")
        | (_type_is("Fumble Return Touchdown", *_FUMBLE_RECOVERY) & _on("pass") & sacked)
        | ((pl.col("play_type") == "Safety") & sacked)
    ) & _has_text()
    both = _on("rush", "pass") & (pl.col("sack_vec") == 0)
    zero = pl.lit(0, pl.Int32)
    return (
        df.with_columns(rush=_flag(_is_run()), **{"pass": _flag(_is_pass())})
        .with_columns(sack_vec=_flag(sack))
        .with_columns(
            rush=pl.when(both & _pass_ruling()).then(zero).otherwise(pl.col("rush")),
            **{"pass": pl.when(both & ~_pass_ruling()).then(zero).otherwise(pl.col("pass"))},
        )
    )


def _retype_fumbles_and_touchdowns(df: pl.DataFrame) -> pl.DataFrame:
    """Lost fumbles become "Fumble Recovery (Opponent)" and unlabeled touchdowns get their label."""
    df = _retype(df, _text_has(" coin toss "), "Coin Toss")
    df = _retype(df, _type_is("Fumble") & _text_has("pass intercepted") & _has_text(), "Interception Return")
    # On fourth down a fumble short of the line is a turnover on downs, not a lost fumble.
    no_score = (pl.col("td_play") == 0) & (pl.col("down") != 4).fill_null(False) & ~_type_is(*_DEFENSE_SCORE)
    picked = _type_is(*_INTERCEPTION)
    for play, intercepted in (("pass", picked), ("rush", pl.lit(False))):
        lost = _on("fumble_vec", play, "change_of_poss") & ~intercepted
        df = _retype(df, lost & no_score, "Fumble Recovery (Opponent)")
        df = _retype(df, lost & _on("td_play"), "Fumble Recovery (Opponent) Touchdown")

    df = df.with_columns(td_check=_flag(~pl.col("play_type").str.contains("Touchdown")))
    unlabeled = _on("td_play", "td_check")
    add_touchdown = pl.col("play_type") + " Touchdown"
    df = _retype(df, _on("kickoff_play", "fumble_vec") & unlabeled, add_touchdown)
    df = _retype(df, _on("punt_play") & unlabeled, add_touchdown)
    held = pl.col("fumble_vec") == 0
    df = _retype(df, _on("kickoff_play") & held & unlabeled, "Kickoff Return Touchdown")
    df = _retype(df, _on("rush") & held & unlabeled & ~_type_is("Penalty"), "Rushing Touchdown")
    df = _retype(df, _on("pass") & held & unlabeled & ~picked, "Passing Touchdown")
    to_the_goal = pl.col("yards_gained") == pl.col("yards_to_goal")
    df = _retype(df, _on("pass") & (pl.col("play_type") == "Pass Reception") & to_the_goal & held, "Passing Touchdown")
    df = _retype(
        df, (pl.col("play_type") == "Blocked Field Goal") & _text_has("for a TD"), "Blocked Field Goal Touchdown"
    )
    df = df.with_columns(pl.col("play_type").str.replace(r"^(.* Touchdown) Touchdown$", "$1"))
    df = _retype(df, _text_has("pass intercepted for a TD") & _has_text(), "Interception Return Touchdown")
    strip_sack = _text_has("sacked") & _text_has("fumbled") & _text_has("TD") & _has_text()
    return _retype(df, strip_sack, "Fumble Recovery (Opponent) Touchdown")


def _retype_passes_and_kicks(df: pl.DataFrame) -> pl.DataFrame:
    """Name generic passes, fold interceptions into one label, and settle kick, punt and safety labels."""
    play_type = pl.col("play_type")
    for text, label in (
        ("pass complete", "Pass Completion"),
        ("pass incomplete", "Pass Incompletion"),
        ("pass intercepted", "Pass Interception"),
        ("sacked", "Sack"),
    ):
        df = _retype(df, (play_type == "Pass") & _text_has(text), label)
    # Picks the 2005 and 2012 feeds typed "Passing Touchdown"; a try picked after a touchdown pass stays.
    ruling = _ruling()
    pick = (
        _type_is("Passing Touchdown")
        & ruling.str.contains(r"(?i)\bintercepted by\b")
        & ~ruling.str.contains(r"(?i)\bpass complete|(?:pass from|touchdown|\btd\b).*\bintercepted by")
    ).fill_null(False)
    returned = pl.when(returned_for_touchdown("play_text")).then(pl.lit("Interception Return Touchdown"))
    df = _retype(df, pick, returned.otherwise(pl.lit("Interception Return")))
    one_name = play_type.is_in(["Interception", "Pass Interception", "Pass Interception Return"])
    df = _retype(df, one_name, "Interception Return")

    held, fumbled = pl.col("fumble_vec") == 0, _on("fumble_vec")
    df = _retype(df, (play_type == "Kickoff Touchdown") & held, "Kickoff Return Touchdown")
    kicked = _type_is("Kickoff", "Kickoff Return (Offense)")
    df = _retype(df, kicked & fumbled & _on("change_of_pos_team"), "Kickoff Team Fumble Recovery")
    # 401112100: a return touchdown whose text also has a fumble
    returned_punt = held | (fumbled & (pl.col("game_id").cast(pl.Int64) == 401112100))
    df = _retype(df, (play_type == "Punt Touchdown") & returned_punt, "Punt Return Touchdown")
    kept_punt = (play_type == "Punt") & fumbled & (pl.col("change_of_poss") == 0)
    df = _retype(df, kept_punt, "Punt Team Fumble Recovery")
    df = _retype(df, play_type == "Punt Touchdown", "Punt Team Fumble Recovery Touchdown")
    df = _retype(df, play_type == "Kickoff Touchdown", "Kickoff Team Fumble Recovery Touchdown")
    snapped = _on("pass") | _on("rush")
    df = _retype(df, (play_type == "Fumble Return Touchdown") & snapped, "Fumble Recovery (Opponent) Touchdown")

    df = _retype(df, _type_is("Pass Reception", "Rush", "Rushing Touchdown") & snapped & _on("safety"), "Safety")
    df = _retype(df, _on("kickoff_safety"), "Kickoff (Safety)")
    df = _retype(df, _on("punt_safety"), play_type + " (Safety)")
    return _retype(df, _on("penalty_safety"), play_type + " (Safety)")


def _play_id(df: pl.DataFrame) -> pl.Expr:
    """``id_play`` as text; a float id goes through an integer, so it never reads "4.01e17"."""
    column = pl.col("id_play")
    return (column.cast(pl.Int64) if df.schema["id_play"].is_float() else column).cast(pl.String)


def _repair_play_ids(df: pl.DataFrame) -> pl.DataFrame:
    """Swap the ids of the two plays ESPN filed the wrong way round in game 400852742."""
    dtype = df.schema["id_play"]
    if not (dtype == pl.String or dtype.is_integer()):  # a float cannot tell the two ids apart
        return df
    for label, wrong, right in (
        ("Kickoff", "400852742102997104", "400852742102997106"),
        ("Defensive 2pt Conversion", "400852742102997106", "400852742102997104"),
    ):
        swap = (pl.col("id_play").cast(pl.String) == wrong) & (pl.col("play_type") == label)
        df = df.with_columns(
            id_play=pl.when(swap).then(pl.lit(right).cast(dtype)).otherwise(pl.col("id_play")),
        )
    return df


def _pass_outcome_flags(df: pl.DataFrame) -> pl.DataFrame:
    """Sacks, interceptions, completions, attempts, targets and pass or rush touchdowns."""
    # A completion typed "Penalty", or "Safety" (caught and downed in his own end zone), counts if no penalty wiped it out.
    stood = pl.col("penalty_no_play") == False if "penalty_no_play" in df.columns else pl.lit(False)
    caught = _type_is("Penalty") & _text_has("pass complete")
    caught = caught | (_type_is("Safety") & _ruling().str.contains("(?i)pass complete"))
    completed = caught & stood & (pl.col("rush") == 0)
    df = df.with_columns(_stood=completed.fill_null(False)).with_columns(
        **{"pass": pl.when(pl.col("_stood")).then(pl.lit(1, pl.Int32)).otherwise(pl.col("pass"))}
    )
    recovery, sacked = _type_is(*_FUMBLE_RECOVERY), _text_has("sacked")
    # A pick whose returner fumbled is an interception, not a completion.
    pick = recovery & _on("pass") & _has_text() & _text_has("pass intercepted")
    thrown = (recovery | _type_is("Fumble")) & _on("pass") & _has_text() & ~sacked
    caught = ("Pass Reception", "Pass Completion", "Passing Touchdown")
    picked = ("Interception Return", "Interception Return Touchdown")
    attempt = pl.col("_stood") | _type_is(*caught, "Pass Incompletion", *picked) | thrown
    sack = _type_is("Sack") | (recovery & _on("pass") & sacked) | ((pl.col("play_type") == "Safety") & sacked)
    return df.with_columns(
        sack=_flag(sack & _has_text()),
        int=_flag(_type_is(*picked) | pick),
        int_td=_flag(_type_is("Interception Return Touchdown")),
        completion=_flag(
            pl.col("_stood")
            | _type_is(*caught)
            | (recovery & thrown & ~pick)
            | (_type_is("Fumble") & _on("pass") & _has_text() & _text_has("pass complete"))
        ),
        pass_attempt=_flag(attempt),
        target=_flag(attempt),
        pass_td=_flag(_type_is("Passing Touchdown")),
        rush_td=_flag(_type_is("Rushing Touchdown")),
    ).drop("_stood")


def _hand_set_spot(yards_to_goal: pl.Expr, play_id: pl.Expr) -> pl.Expr:
    for wanted, spot in _FIELD_GOAL_SPOTS.items():
        yards_to_goal = pl.when(play_id == wanted).then(pl.lit(spot)).otherwise(yards_to_goal)
    return yards_to_goal


def _score_turnover_and_kick_columns(df: pl.DataFrame) -> pl.DataFrame:
    """Scoring and turnover flags on the settled play type, kick distances and the units on the field."""
    clause = pl.col("play_text").str.extract(r"(?i)\bpunt for ([^,]*)", 1)
    distance = clause.str.extract(r"(?i)^(?:a loss of )?(-?\d+)", 1).cast(pl.Float64)
    punted = pl.when(clause.str.contains(r"(?i)^a loss of -?\d")).then(-distance).otherwise(distance)
    # R takes the first of these phrases, whose digits may be missing (then the distance is too)
    kicked = pl.col("play_text").str.extract(r"(?i)(\d{0,2}) (?:Yd FG|Yd Field|Yard Field)", 1)
    unconverted = ~pl.col("penalty_1st_conv").cast(pl.Boolean)
    short = pl.col("yards_gained") < pl.col("distance")
    is_punt, is_kickoff, is_field_goal = _on("punt"), _on("kickoff_play"), _on("fg_inds")
    return (
        df.with_columns(
            turnover_vec=_flag(_type_is(*_TURNOVER)),
            offense_score_play=_flag(_type_is(*_OFFENSE_SCORE)),
            defense_score_play=_flag(_type_is(*_DEFENSE_SCORE)),
            downs_turnover=_flag(_type_is(*_NORMAL_PLAY) & short & (pl.col("down") == 4) & unconverted),
            scoring_play=_flag(_type_is(*_SCORES)),
            yds_punted=pl.when(is_punt).then(punted),
            yds_punt_gained=pl.when(is_punt).then(pl.col("yards_gained")),
            fg_inds=_flag(pl.col("play_type").str.contains("Field Goal")),
            fg_made=pl.col("play_type") == "Field Goal Good",
        )
        .with_columns(yds_fg=pl.when(is_field_goal).then(kicked.cast(pl.Float64, strict=False)))
        .with_columns(
            yards_to_goal=pl.when(is_field_goal & pl.col("yds_fg").is_not_null())
            .then(pl.col("yds_fg") - 17)
            .otherwise(pl.col("yards_to_goal"))
            .pipe(_hand_set_spot, _play_id(df)),
            pos_unit=pl.when(is_punt)
            .then(pl.lit("Punt Offense"))
            .when(is_kickoff)
            .then(pl.lit("Kickoff Return"))
            .when(is_field_goal)
            .then(pl.lit("Field Goal Offense"))
            .otherwise(pl.lit("Offense")),
            def_pos_unit=pl.when(is_punt)
            .then(pl.lit("Punt Return"))
            .when(is_kickoff)
            .then(pl.lit("Kickoff Defense"))
            .when(is_field_goal)
            .then(pl.lit("Field Goal Defense"))
            .otherwise(pl.lit("Defense")),
        )
    )


def _neighboring_play_types(df: pl.DataFrame) -> pl.DataFrame:
    """The play types of the three rows before and the three plays after, within a game.

    The plays after skip a timeout; the rows before do not, as in R.
    """
    suffix = {1: "", 2: "2", 3: "3"}
    df = df.with_columns(
        **{f"lag_play_type{s}": pl.col("play_type").shift(n).over("game_id") for n, s in suffix.items()},
        _play=~_type_is("Timeout"),
    ).with_columns(_nth=pl.col("_play").cum_sum().over("game_id").cast(pl.Int64))
    plays = df.filter(pl.col("_play")).select("game_id", "_nth", "play_type")
    for n in suffix:
        ahead = plays.select("game_id", pl.col("_nth") - n, pl.col("play_type").alias(f"_lead{n}"))
        df = df.join(ahead, on=["game_id", "_nth"], how="left", maintain_order="left", nulls_equal=True)
    return df.with_columns(**{f"lead_play_type{s}": pl.col(f"_lead{n}") for n, s in suffix.items()}).drop(
        "_play", "_nth", *[f"_lead{n}" for n in suffix]
    )


def _erase_no_play_snaps(df: pl.DataFrame) -> pl.DataFrame:
    """Clear the flags and yards of a snap ruled NO PLAY that the feed still typed as a play.

    The feed types almost every such snap "Penalty". The rest keep a type like "Pass Reception", so a catch that
    a penalty wiped out would count.
    """
    ruling = _ruling()
    own_play = pl.when(pl.col("scoring_play") == 1).then(ruling.str.replace(_TRY_TAIL_RE, "$1")).otherwise(ruling)
    erased = ((pl.col("play_type") != "Penalty") & own_play.str.contains(_NO_PLAY_RE)).fill_null(False)
    flags = [pl.when(erased).then(pl.lit(0, pl.Int32)).otherwise(pl.col(c)).alias(c) for c in _NO_PLAY_FLAGS]
    yards = [pl.when(~erased).then(pl.col(c)).alias(c) for c in _NO_PLAY_YARDS if c in df.columns]
    return df.with_columns(flags + yards)


@overload
def clean_cfb_pbp(
    df: pl.DataFrame, *, season: int | None = ..., return_as_pandas: Literal[False] = ...
) -> pl.DataFrame: ...
@overload
def clean_cfb_pbp(df: pl.DataFrame, *, season: int | None = ..., return_as_pandas: Literal[True]) -> "pd.DataFrame": ...


def clean_cfb_pbp(
    df: pl.DataFrame, *, season: int | None = None, return_as_pandas: bool = False
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Clean cfbfastR-shaped college football plays: settle each play type and add the play flags.

    A port of the cleaning step in cfbfastR's play-by-play engine. Use it on plays in cfbfastR's column names:
    :func:`sportsdataverse.cfb.load_cfb_pbp_r`, whose older seasons were built by earlier cfbfastR versions, or
    your own CollegeFootballData pull. Plays from :func:`sportsdataverse.cfb.load_cfb_pbp` are already cleaned.

    When the frame has ``orig_play_type`` (the feed's own label), cleaning starts from it, so cleaning a frame
    twice gives the same play types. Rows must be in play order within a game.

    Args:
        df: Plays with ``game_id``, ``id_play``, ``play_type``, ``play_text``, ``down``, ``distance``,
            ``yards_gained``, ``yards_to_goal``, ``change_of_poss``, ``change_of_pos_team`` and
            ``penalty_1st_conv``. ``orig_play_type`` and ``penalty_no_play`` are used when present.
        season: The season, for the 2018 rule that makes a fair-caught kickoff a touchback. Defaults to each
            row's ``season`` column; with neither, the rule applies to every play, as in R.
        return_as_pandas: Return a pandas DataFrame instead of polars. Defaults to ``False``.

    Returns:
        The input rows in their input order, with ``play_type`` settled, ``orig_play_type`` kept, and the flag,
        kick-distance, unit and ``lag_play_type*`` / ``lead_play_type*`` columns added or replaced.

    Raises:
        ValueError: If a required column is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb import clean_cfb_pbp, load_cfb_pbp_r
            plays = clean_cfb_pbp(load_cfb_pbp_r([2023]))
            print(plays.group_by("play_type").len().sort("len", descending=True))

        Completion rate by offense (one line)::

            plays.group_by("pos_team").agg(pl.col("completion").sum() / pl.col("pass_attempt").sum())

        See Also:
            * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- the R package this ports
    """
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"clean_cfb_pbp() needs cfbfastR's play-by-play columns; missing: {', '.join(missing)}")
    if "orig_play_type" in df.columns:
        start = pl.coalesce("orig_play_type", "play_type")
    else:
        start = pl.col("play_type")
    text = pl.col("play_text").cast(pl.String)
    out = df.with_columns(text, play_type=start.cast(pl.String), orig_play_type=start.cast(pl.String))
    out = _score_and_kick_flags(out, _fair_catch_rule(df, season))
    out = _retype_fumbles_and_touchdowns(_rush_pass_sack_flags(out))
    out = _repair_play_ids(_retype_passes_and_kicks(out))
    out = _score_turnover_and_kick_columns(_pass_outcome_flags(out))
    out = _erase_no_play_snaps(_neighboring_play_types(out))
    return out.to_pandas() if return_as_pandas else out
