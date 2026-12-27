"""Offensive gains, returns and enforcement in the order recorded by CFB play data."""

from __future__ import annotations

from collections.abc import Iterable

import polars as pl

from sportsdataverse.cfb.model_vars import cfb_kickoff_out_of_bounds_spot_expr, cfb_touchback_yardline_expr
from sportsdataverse.football import espn_text as _espn_text


#: A stated yardage: "no gain", "12 yds", "a loss of 9 yards", "-2 yards", "a 25 yard touchdown".
#: The unit is required, so a spot ("to the Bayl 24") is never read as yardage, and a spot that
#: does carry one ("to the 50 yard line") is recognized and refused.
_STATED_YARDS_RE = r"(?i)(no gain)|(loss of )?(-)?(\d+)[\s-]*(?:yds?|yards?)\b(\s+line)?"

#: A loss stated after the number -- ESPN's 2021+ vendor text, "rush middle for 3 yards loss", "caught
#: at ARK23, for 1 yard loss", "for a 2 yard loss" -- which the "for N" readers take as a gain.
_FOR_N_YARDS_LOSS_RE = r"(?i)for (?:a )?(\d+) y(?:ar)?ds? loss"
# How Yahoo, Fox and CBS word a run: "rushed up the middle for 7 yard gain", "rushed to ARKS End Zone for 75 yards",
# "scrambles to CC 14 for 3 yards". ESPN writes "run for" / "rush for". Group 1 is the distance (signed on Fox).
_VENDOR_RUN_RE = r"\b(?:rushed|scrambles) (?:[^.(]*? )?for (-?\d+) yards?\b"
# Their catches: "pass complete. Catch made by D.Wells for 15 yards" and "passed to Derrick Dillon for 7 yard touchdown".
_VENDOR_CATCH_RE = r"(?:\bpass complete\b.*?\bCatch made by\b|\bpassed to\b).*?\bfor (-?\d+) yards?\b"
# A completion's text up to a lateral that follows the catch (group 1); the lateral's own
# yards belong to the ball carrier it reached, not the receiver. ESPN also writes "lat. to"
# (2014+: "for 7 yds to the ND 40 lat. to Jordan Faison for a loss of 1 yard"); the word forms
# follow ``football.espn_text``'s rush-clause cut.
_LATERAL_AFTER_CATCH_RE = r"(?is)(complete\b.*?)\s*,?\s*\b(?:lateral(?:s|l?ed)?\b|lat\.).*"
#: The returner clause with no "for": "Shaun Carney return -2 yards to the AFA10" (2005-2007) and
#: the vendor template's "#16 M.Beltran, Jr. return 18 yards", whatever the name's shape.
_RETURN_N_YARDS_RE = r"(?i)\breturn (-?\d+ yards?)\b"
#: A return clause before the out-of-bounds token: the returner went out, the kick did not.
_RETURNER_STEPPED_OUT_RE = r"(?i)\breturn\w*\b.*out[- ]of[- ]bounds"
#: The vendor template's fumble return, whose two spots state its length: "recovered by MOST #7 D.Wesolak at LU36
#: #7 D.Wesolak return for loss of 64 yards to the LU06".
_FUMBLE_RETURN_SPOTS_RE = (
    r"recovered by ([A-Z&.]+) +#\S+ [^()#]*?at ([A-Z&.]+) ?(\d{2}) #\S+ [^()#]*?return (for loss of )?(\d+) yards? "
    r"to the ([A-Z&.]+) ?(\d{2})"
)


#: ESPN's short scoring line names the player who RETURNED the ball: "Barion Brown 99 Yd Kickoff Return (Alex Raynor
#: Kick)", "Ian Garcia punt for 31 yds, Jordan Watkins 70 Yd Punt Return (Caden Costa Kick)", "Keye Thompson 71 Yd
#: Fumble Return (Gianni Spetic Kick)". ``{}`` is the kind of return; group 1 is the name, group 2 the yards.
_SHORT_RETURN = r"(?:^|[,)]\s*|\byds\s+)((?-i:\p{Lu})[^,()\d]{1,39}?(?:, (?:Jr|Sr)\.?)?) (-?\d+) (?:yd|yard)s? (?:{})"
_SHORT_KICKOFF_RETURN_RE = "(?i)" + _SHORT_RETURN.replace("{}", "kickoff return")
_SHORT_PUNT_RETURN_RE = "(?i)" + _SHORT_RETURN.replace("{}", "punt return")
_SHORT_BLOCKED_PUNT_RE = "(?i)" + _SHORT_RETURN.replace("{}", "return of blocked punt")
_SHORT_BLOCKED_FG_RE = "(?i)" + _SHORT_RETURN.replace("{}", "return of blocked field goal|missed field goal return")
_SHORT_FUMBLE_RE = "(?i)" + _SHORT_RETURN.replace("{}", "fumble return|fumble recovery")


def _short_return_yards(pattern: str) -> pl.Expr:
    """The yards of a short scoring line, null when the text is not one."""
    return pl.col("text").str.extract(pattern, 2).cast(pl.Int32)


def _is_fair_catch() -> pl.Expr:
    """The text says the kick was fair-caught. "Illegal fair catch signal" names a foul, not a catch:
    401012318103849901 ("return for no gain to the Tenn 35 ... Illegal Fair Catch Signal ... to the Tenn 3")
    snaps at 97, and none of the five such 2018+ kickoffs snaps at the 25."""
    return pl.col("text").str.replace_all(r"(?i)fair catch signal", "").str.contains(r"(?i)fair catch|fair caught")


def _signed_yards(tail: pl.Expr, *, before_fumble: bool = False) -> pl.Expr:
    """The first stated yardage in *tail*, before any penalty clause; 0 for "no gain", negative for "-N" / "a loss of N".

    The return-yardage chains used to read "the first number after the clause", unsigned: "return
    for -55 yds" stored 55, and a return with no stated yardage stored its spot -- "return for no gain
    to the Bayl 24" stored 24. ``before_fumble`` also stops at a fumble, for kick, punt and interception
    returns: in "returned by Montel Harris, fumbled, recovered by BC Montel Harris at the BC 7, Montel
    Harris for 18 yards" the 18 yards is the recovery's advance, not the return.
    """
    if before_fumble:
        tail = tail.str.replace(r"(?i)\bfumble.*$", "")
    g = tail.str.replace(r"(?i)\bpenalty\b.*$", "").str.extract_groups(_STATED_YARDS_RE)
    n = g.struct.field("4").cast(pl.Int32)
    return (
        pl.when(g.struct.field("1").is_not_null())
        .then(pl.lit(0, dtype=pl.Int32))
        .when(g.struct.field("5").is_not_null())
        .then(pl.lit(None, dtype=pl.Int32))
        .when(g.struct.field("2").is_not_null() | g.struct.field("3").is_not_null())
        .then(-n)
        .otherwise(n)
    )


def _punt_for_yards() -> pl.Expr:
    """The punt's distance as the "punt for" clause states it, null when the clause states none.

    The number is read only where it is followed by "yards"/"yds": "punt for 43 yards", "punt for -20 yds for a
    SAFETY" (401032076). "punt for no gain" is 0 and "punt for a loss of 12 yards" is -12. Taking the first number
    anywhere after "punt for" read 32 from "Team punt for no gain to the Alab 32" (282992633) and 1 from
    "punt for a 1ST down" (a fake); 64 distinct corpus texts (70 plays) changed, every one a "no gain", a signed
    distance or a clause with no distance.
    """
    text = pl.col("text")
    return (
        # Yahoo "punted for 53 yards. Isaiah Spencer returned punt for 4 yards", Fox and CBS "punts 49 yards to WIS 25"
        pl.when(text.str.contains(r"(?i)\b(?:punted for|punts) -?\d+ yards?\b"))
        .then(text.str.extract(r"(?i)\b(?:punted for|punts) (-?\d+) yards?\b", 1).cast(pl.Int32))
        .when(text.str.contains(r"(?i)punt for no gain"))
        .then(pl.lit(0, pl.Int32))
        .when(text.str.contains(r"(?i)punt for a loss of \d+"))
        .then(-1 * text.str.extract(r"(?i)punt for a loss of (\d+)", 1).cast(pl.Int32))
        .otherwise(text.str.extract(r"(?i)punt for (-?\d+) (?:yds?|yards?)\b", 1).cast(pl.Int32))
    )


def _fumble_return_by_spots() -> pl.Expr:
    """The fumble return between two spots on one side of the field, when the stated length contradicts them.

    Three of the 77 vendor fumble returns on one side in the 2025-26 release do: "recovered by MOST ... at LU36
    ... return for loss of 64 yards to the LU06" (401757299) gained 30, "recovered by UTEP ... at NIU47 ... return
    for loss of 3 yards to the NIU31" (401864550) gained 16, and 401858264's GT 22 to GT 22 is no gain. Null on
    every other text. Moving toward the goal line of the side's own team is a loss for that team only, so the
    recoverer must be named by an abbreviation; one that only extends the side's ("GSU" at "GS 09") names neither.
    """
    g = pl.col("text").str.extract_groups(_FUMBLE_RETURN_SPOTS_RE)
    team, side = g.struct.field("1"), g.struct.field("2")
    toward_goal = g.struct.field("3").cast(pl.Int32) - g.struct.field("7").cast(pl.Int32)
    gain = (
        pl.when(team == side)
        .then(-toward_goal)
        .when(~team.str.starts_with(side) & ~side.str.starts_with(team))
        .then(toward_goal)
    )
    stated = g.struct.field("5").cast(pl.Int32) * pl.when(g.struct.field("4").is_null()).then(1).otherwise(-1)
    return pl.when((side == g.struct.field("6")) & (gain != stated)).then(gain)


def _repair_completion_distance(play_df: pl.DataFrame) -> pl.DataFrame:
    # A5 (0.36-live): some ESPN feeds (the 2024 Week 1 batch) report
    # statYardage==0 on completions that actually gained yards (the text carries
    # no "for N yards"). Rebuild the yardage from the yardline delta -- on RAW
    # yardlines, since this runs before __process_epa clamps end-of-half to 99 --
    # using ``start - (100 - end)`` when the play flipped possession (cross-team)
    # and ``start - end`` otherwise. Gated on the ``completion`` flag (NOT a
    # "complete to" text match -- that substring also matches "incomplete to" and
    # would wrongly rebuild incompletions), and on non-penalty plays
    # (penalty_detail null) so the penalty-residual chain below -- which only fires
    # when penalty_detail is set -- is untouched. Completions are never
    # interceptions, so A3's interception handling is also unaffected. A catch that ends in a
    # safety keeps its 0: CBS and Fox end that play at the free kick's spot.
    rebuild = (pl.col("completion") == True).and_(pl.col("type.text") != "Safety")  # noqa: E712
    return play_df.with_columns(
        statYardage=pl.when(
            rebuild.and_(pl.col("statYardage") == 0)
            .and_(pl.col("penalty_detail").is_null())
            .and_(pl.col("start.team.id") != pl.col("end.team.id")),
        )
        .then((pl.col("start.yardsToEndzone") - (100 - pl.col("end.yardsToEndzone"))).cast(pl.Int64))
        .when(
            rebuild.and_(pl.col("statYardage") == 0).and_(pl.col("penalty_detail").is_null()),
        )
        .then((pl.col("start.yardsToEndzone") - pl.col("end.yardsToEndzone")).cast(pl.Int64))
        .otherwise(pl.col("statYardage")),
    )


def _rushing(_gain_text: pl.Expr) -> pl.Expr:
    # A run's stated loss is read up to the turnover first, and past it only when the text
    # carries it nowhere else: 2023 files some fumbled runs twice ("run for 7 yds ... fumbled,
    # ... rush middle for 7 yards loss ..."), the loss only in the second copy (43 rows).
    _rush_loss_yards = pl.coalesce(
        _gain_text.str.extract(_FOR_N_YARDS_LOSS_RE), pl.col("cleaned_text").str.extract(_FOR_N_YARDS_LOSS_RE)
    ).cast(pl.Int32)
    return (
        # Rush yardage reads cleaned_text (direction word stripped) so
        # "rush middle for 5 yards" -> "rush for 5 yards" matches; raw `text`
        # silently missed every direction-carrying rush on modern ESPN feeds.
        # The run's own "no gain" only: in "run for a loss of 4 yards ... fumbled, recovered by Delaw Joe Walker,
        # return for no gain" it is the recovery's (last branch below when the run states no yards at all).
        pl.when((pl.col("rush") == True).and_(_gain_text.str.contains("(?i)for no gain")))
        .then(0)
        # "a" is optional: 2005 writes "rush for loss of 1 yard to the Wyom32" (EX-1.2-a).
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains("(?i)run for (?:a )?loss of")))
        .then(-1 * _gain_text.str.extract(r"(?i)run for (?:a )?loss of (\d+)").cast(pl.Int32))
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains("(?i)rush for (?:a )?loss of")))
        .then(-1 * _gain_text.str.extract(r"(?i)rush for (?:a )?loss of (\d+)").cast(pl.Int32))
        # ESPN "for N yds loss" (0.36-live port) -- ahead of "rush for", which reads it as a gain.
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(_FOR_N_YARDS_LOSS_RE)))
        .then(-1 * _rush_loss_yards)
        # The five guards below (run for / rush for / Yd Run / Yd Rush / Yard Rush) name the number
        # their reader extracts, so a text the reader cannot parse falls through instead of stopping
        # on a null (EX-1.2-a): "1 Yd Run (X Run for Two-Point Conversion)" is not a "run for N", and
        # "Joseph Banyard rush ..." is not a "N Yard Rush". The "rushed" and kneel branches are not
        # guarded that way, and the guards read cleaned_text while the readers stop at the turnover.
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)run for -?\d")))
        .then(_gain_text.str.extract(r"(?i)run for (-?\d+)").cast(pl.Int32))
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)rush for -?\d")))
        .then(_gain_text.str.extract(r"(?i)rush for (-?\d+)").cast(pl.Int32))
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)\d+ Yd Run")))
        .then(_gain_text.str.extract(r"(?i)(\d+) Yd Run").cast(pl.Int32))
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)\d+ Yd Rush")))
        .then(_gain_text.str.extract(r"(?i)(\d+) Yd Rush").cast(pl.Int32))
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)\d+ Yard Rush")))
        .then(_gain_text.str.extract(r"(?i)(\d+) Yard Rush").cast(pl.Int32))
        # ESPN "N yds gain" phrasing (0.36-live port)
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)\d+ y\w*ds gain")))
        .then(_gain_text.str.extract(r"(?i)(\d+) y\w*ds gain").cast(pl.Int32))
        .when(
            (pl.col("rush") == True)
            .and_(pl.col("cleaned_text").str.contains("(?i)rushed"))
            .and_(pl.col("cleaned_text").str.contains("(?i)touchdown") == False),
        )
        # "yards?": 2004-05 writes "rushed up the middle for 1 yard." (EX-1.2-a)
        .then(_gain_text.str.extract(r"(?i)for (-?\d+) yards?\b").cast(pl.Int32))
        .when(
            (pl.col("rush") == True)
            .and_(pl.col("cleaned_text").str.contains("(?i)rushed"))
            .and_(pl.col("cleaned_text").str.contains("(?i)touchdown") == True),
        )
        .then(
            pl.coalesce(_gain_text.str.extract(r"(?i)for a (\d+) yard"), _gain_text.str.extract(_VENDOR_RUN_RE)).cast(
                pl.Int32
            )
        )
        .when((pl.col("rush") == True).and_(_gain_text.str.contains(_VENDOR_RUN_RE)))
        .then(_gain_text.str.extract(_VENDOR_RUN_RE).cast(pl.Int32))
        # Kneels: "Kneel down by TEAM at WVU48 (team loss of 2)", "... for loss of 2 yards",
        # or "D. Brown takes a knee" with no number. The text wins -- 2024 vendor kneels
        # often carry statYardage 0 beside "(team loss of 2)" -- then ESPN's statYardage.
        .when((pl.col("rush") == True).and_(pl.col("kneel_down") == True).and_(pl.col("penalty_detail").is_null()))
        .then(
            pl.coalesce(
                -1 * pl.col("cleaned_text").str.extract(r"(?i)loss of (\d+)").cast(pl.Int32),
                pl.col("statYardage").cast(pl.Int32),
            )
        )
        # Any other rush no reader matched: a vendor rush that states no yardage ("Wolff,Hayden
        # rush left (Murdock,Red)."), a jersey-numbered one, or the 2004-13 directional form
        # ("rush up the middle for 21 yards", the direction words between "rush" and "for").
        # statYardage equals the text-parsed yards on 99.98% of plain rushes (2008, 2011,
        # 2016, 2024, 2025), so it stands in. Not on fumbles or flags, where it can carry the
        # return or the enforcement (a foul named without "penalty" sets only penalty_detail).
        .when(
            (pl.col("rush") == True)
            .and_(pl.col("fumble_vec").fill_null(False) == False)
            .and_(pl.col("penalty_flag").fill_null(False) == False)
            .and_(pl.col("penalty_detail").is_null())
        )
        .then(pl.col("statYardage").cast(pl.Int32))
        # A fumbled or flagged rush whose verb and yardage are split by direction words ("rush
        # over left tackle for 3 yards, ... SMU penalty 15 yard personal foul", "rush over right
        # guard for 11 yards, fumbled, ... recovered by Cal"): the text states the carry, read
        # up to the turnover. After the statYardage stand-in, so only these rows move.
        .when(
            (pl.col("rush") == True).and_(_gain_text.str.contains(r"(?i)\b(?:rush|run)\b[^,]*? for (?:a )?loss of \d"))
        )
        .then(-1 * _gain_text.str.extract(r"(?i)\b(?:rush|run)\b[^,]*? for (?:a )?loss of (\d+)").cast(pl.Int32))
        .when((pl.col("rush") == True).and_(_gain_text.str.contains(r"(?i)\b(?:rush|run)\b[^,]*? for -?\d+ yards?\b")))
        .then(_gain_text.str.extract(r"(?i)\b(?:rush|run)\b[^,]*? for (-?\d+) yards?\b").cast(pl.Int32))
        .when((pl.col("rush") == True).and_(pl.col("cleaned_text").str.contains("(?i)for no gain")))
        .then(0)
        .otherwise(None)
    )


def _receiving(_gain_text: pl.Expr) -> pl.Expr:
    # The receiver's own gain ends at a lateral after the catch: "complete to X ... for 12
    # yards to the UTEP37 lateral to Y for 3 yards loss" read the lateral's "3 yards loss"
    # as the catch's (401757309896: -3 for a 12-yard catch).
    _catch_text = _gain_text.str.replace(_LATERAL_AFTER_CATCH_RE, "${1}")
    return (
        # Receiving yardage reads cleaned_text so the "complete to" guard fires
        # on modern "complete short middle to ..." phrasing (raw `text` left it
        # null on every completion, zeroing the receiving box-score yards).
        pl.when(
            (pl.col("pass") == True)
            .and_(pl.col("cleaned_text").str.contains(r"(?i)complete to"))
            .and_(_catch_text.str.contains(r"(?i)for no gain"))
            # CBS adds the foul's own line: "for -11 yards. Penalty ... to NEB End Zone for no gain safety."
            .and_((pl.col("type.text") != "Safety") | (_catch_text.str.contains(r"for -\d+ yards") == False)),
        )
        .then(0)
        .when(
            (pl.col("pass") == True)
            .and_(pl.col("cleaned_text").str.contains(r"(?i)complete to"))
            # "for loss of 6 yds" (no "a") is a loss too, as on the rush side
            .and_(_catch_text.str.contains(r"(?i)for (?:a )?loss of")),
        )
        .then(-1 * _catch_text.str.extract(r"(?i)for (?:a )?loss of (\d+)").cast(pl.Int32))
        .when(
            (pl.col("pass") == True)
            .and_(pl.col("cleaned_text").str.contains(r"(?i)complete to"))
            # up to the turnover only: a review's "(Original Play: ... pass complete ... for 3
            # yards loss)" after a sack's fumble is not this play's catch (401856783)
            .and_(_catch_text.str.contains(_FOR_N_YARDS_LOSS_RE)),
        )
        .then(-1 * _catch_text.str.extract(_FOR_N_YARDS_LOSS_RE).cast(pl.Int32))
        .when((pl.col("pass") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)complete to")))
        .then(_catch_text.str.extract(r"(?i)for (-?\d+)").cast(pl.Int32))
        .when((pl.col("pass") == True).and_(_catch_text.str.contains(_VENDOR_CATCH_RE)))
        .then(
            pl.coalesce(
                -1 * _catch_text.str.extract(_FOR_N_YARDS_LOSS_RE).cast(pl.Int32),
                _catch_text.str.extract(_VENDOR_CATCH_RE).cast(pl.Int32),
            )
        )
        .when(
            (pl.col("pass") == True).and_(
                pl.col("cleaned_text").str.contains(
                    r"(?i)incomplete|(?i) sacked|(?i)intercepted|(?i)pass defensed",
                ),
            ),
        )
        .then(0)
        .when((pl.col("pass") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)incompletion")))
        .then(0)
        .when((pl.col("pass") == True).and_(pl.col("cleaned_text").str.contains(r"(?i)Yd pass")))
        .then(_gain_text.str.extract(r"(?i)(\d+) Yd pass").cast(pl.Int32))
        .otherwise(None)
    )


def _interception_return() -> pl.Expr:
    # An interception return ends at the returner's fumble: "returned for 20 yards, fumbled, ... for no gain"
    _pick_text = pl.col("text").str.replace(r"(?i)\bfumble.*$", "")
    return (
        pl.when(
            (pl.col("pass") == True)
            .and_(pl.col("int_td") == True)
            .and_(pl.col("text").str.contains(r"(?i)Yd Interception Return")),
        )
        .then(pl.col("text").str.extract(r"(?i)(.+)Yd Interception Return").str.extract(r"(\d+)").cast(pl.Int32))
        .when(
            (pl.col("pass") == True).and_(pl.col("int") == True).and_(_pick_text.str.contains(r"(?i)for no gain")),
        )
        .then(0)
        .when(
            (pl.col("pass") == True).and_(pl.col("int") == True).and_(_pick_text.str.contains(r"(?i)for a loss of")),
        )
        .then(-1 * _pick_text.str.extract(r"(?i)for a loss of (\d+)").cast(pl.Int32))
        .when(
            (pl.col("pass") == True).and_(pl.col("int") == True).and_(pl.col("text").str.contains(r"(?i)for a TD")),
        )
        .then(_signed_yards(pl.col("text").str.extract(r"(?i)return\s+for (.+)"), before_fumble=True))
        .when(
            (pl.col("pass") == True).and_(pl.col("int") == True).and_(pl.col("text").str.contains(_RETURN_N_YARDS_RE))
        )
        .then(_signed_yards(pl.col("text").str.extract(_RETURN_N_YARDS_RE, 1)))
        .when((pl.col("pass") == True).and_(pl.col("int") == True))
        .then(
            _signed_yards(pl.col("text").str.replace("for a 1st", "").str.extract(r"(?i)for (.+)"), before_fumble=True),
        )
        .otherwise(None)
    )


def _kickoff() -> pl.Expr:
    return (
        pl.when(pl.col("kickoff_play") == True)
        # "S. Turner kick for 65 yds,J. Price return for 100 yds for a TD" -- the 2025 short
        # form drops the "off", and every such row came out null
        .then(pl.col("text").str.extract(r"(?i)kick(?:off)? for (.+)").str.extract(r"(\d+)").cast(pl.Int32))
        .otherwise(None)
    )


def _kickoff_return() -> pl.Expr:
    return (
        pl.when((pl.col("kickoff_play") == True).and_(pl.col("kickoff_tb") == True))
        .then(100 - cfb_touchback_yardline_expr(pl.col("season")))
        .when((pl.col("kickoff_play") == True).and_(_short_return_yards(_SHORT_KICKOFF_RETURN_RE).is_not_null()))
        .then(_short_return_yards(_SHORT_KICKOFF_RETURN_RE))
        .when(
            (pl.col("kickoff_play") == True)
            .and_(pl.col("fumble_vec") == False)
            .and_(pl.col("text").str.contains(r"(?i)for no gain").or_(_is_fair_catch())),
        )
        .then(0)
        .when(
            (pl.col("kickoff_play") == True)
            .and_(pl.col("fumble_vec") == False)
            .and_(pl.col("text").str.contains(r"(?i)out-of-bounds|out of bounds"))
            .and_(pl.col("text").str.contains(_RETURNER_STEPPED_OUT_RE) == False),
        )
        .then(cfb_kickoff_out_of_bounds_spot_expr(pl.col("season")))
        .when((pl.col("kickoff_downed") == True).or_(pl.col("kickoff_fair_catch") == True))
        .then(0)
        .when((pl.col("kickoff_play") == True).and_(pl.col("text").str.contains(r"(?i)returned by")))
        .then(_signed_yards(pl.col("text").str.extract(r"(?i)returned by (.+)"), before_fumble=True))
        .when((pl.col("kickoff_play") == True).and_(pl.col("text").str.contains(r"(?i)return\s+for")))
        .then(_signed_yards(pl.col("text").str.extract(r"(?i)return\s+for (.+)"), before_fumble=True))
        .when((pl.col("kickoff_play") == True).and_(pl.col("text").str.contains(_RETURN_N_YARDS_RE)))
        .then(_signed_yards(pl.col("text").str.extract(_RETURN_N_YARDS_RE, 1)))
        .otherwise(None)
    )


def _punt() -> pl.Expr:
    return (
        # A tipped punt keeps the yards its text states ("punt 30 yards to the TROY44 blocked by ..."), as in 42 of
        # the 58 such games' ESPN box scores. A blocked punt with no yardage is zero.
        pl.when((pl.col("punt") == True).and_(pl.col("punt_blocked") == True))
        .then(
            pl.coalesce(
                _punt_for_yards(),
                pl.col("text").str.extract(r"(?i)\bpunt (-?\d+) (?:yds?|yards?)\b", 1).cast(pl.Int32),
                pl.lit(0),
            )
        )
        .when(pl.col("punt") == True)
        .then(_punt_for_yards())
        .otherwise(None)
    )


def _punt_return() -> pl.Expr:
    short = pl.coalesce(_short_return_yards(_SHORT_PUNT_RETURN_RE), _short_return_yards(_SHORT_BLOCKED_PUNT_RE))
    return (
        pl.when((pl.col("punt") == True).and_(pl.col("punt_tb") == True))
        .then(20)
        .when((pl.col("punt") == True).and_(short.is_not_null()))
        .then(short)
        .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)fair catch|fair caught")))
        .then(0)
        .when(
            (pl.col("punt") == True).and_(
                (pl.col("punt_downed") == True).or_(pl.col("punt_oob") == True).or_(pl.col("punt_fair_catch") == True),
            ),
        )
        .then(0)
        .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)no return|no gain")))
        .then(0)
        # Losses first: the generic branches grab the first unsigned int,
        # so "returns for a loss of 9 yards" stored +9 (2,482 rows measured).
        # Read inside the return clause: in "punt for a loss of 8 yards, returned by Ryne Robinson
        # for a loss of 56 yards" the first loss is the punt's (262522509). 40 characters hold the name: 20
        # left 116 losses null ("returned by Jerome Touchstone for a loss of 3 yards", 252532305).
        .when(
            (pl.col("punt") == True).and_(
                pl.col("text").str.contains(r"(?i)return(?:s|ed)?[^,]{0,40}? for a loss of \d+")
            )
        )
        .then(-1 * pl.col("text").str.extract(r"(?i)return(?:s|ed)?[^,]{0,40}? for a loss of (\d+)", 1).cast(pl.Int32))
        # Dominant 2005-2013 shape, previously never matched: 18,746 real
        # returns carried NULL yardage ("...punt for 39 yards, returned by
        # Haruki Nakamura for 1 yard to the Cincy 16.").
        .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)returned by .{2,40}? for -?\d+ yard")))
        .then(pl.col("text").str.extract(r"(?i)returned by .{2,40}? for (-?\d+) yard", 1).cast(pl.Int32))
        .when((pl.col("punt") == True).and_(pl.col("text").str.contains(r"(?i)returned -?\d+ yards")))
        .then(_signed_yards(pl.col("text").str.extract(r"(?i)returned (.+)"), before_fumble=True))
        .when((pl.col("punt") == True).and_(pl.col("text").str.contains(_RETURN_N_YARDS_RE)))
        .then(_signed_yards(pl.col("text").str.extract(_RETURN_N_YARDS_RE, 1)))
        .when((pl.col("punt") == True).and_(pl.col("punt_blocked") == False))
        .then(_signed_yards(pl.col("text").str.extract(r"(?i)returns for (.+)"), before_fumble=True))
        .when((pl.col("punt") == True).and_(pl.col("punt_blocked") == True))
        .then(_signed_yards(pl.col("text").str.extract(r"(?i)return\s+for (.+)"), before_fumble=True))
        .otherwise(None)
    )


def _stated_yards(play_df: pl.DataFrame) -> pl.DataFrame:
    # The offense's gain ends at the turnover: every "for N yards" after an
    # interception or a lost fumble is the defender's return, and reading past the
    # clause booked it as receiving / rushing yards (O3). The guards still read the
    # whole text, so the "intercepted" -> 0 branches below still fire.
    # 2005-06 adds the fumble's own advance to the gain: "for 27 yards for no gain, fumbled at the Rice 10".
    _gain_text = _espn_text.before_turnover("cleaned_text").str.replace(
        r"(?i)(\bfor (?:a loss of )?\d+ yards?) for no gain", "${1}"
    )
    return play_df.with_columns(
        yds_rushed=_rushing(_gain_text),
        yds_receiving=_receiving(_gain_text),
        yds_int_return=_interception_return(),
        yds_kickoff=_kickoff(),
        yds_kickoff_return=_kickoff_return(),
        yds_punted=_punt(),
        yds_punt_return=_punt_return(),
        # "return for 3 yds" (2014+) and "returned for a 33 yard touchdown" (2004-06), read after
        # the fumble: an interception or punt return before it is not the fumble's return
        # ("pass intercepted by X, returned for 19 yards, fumbled by X ..." returned nothing)
        yds_fumble_return=pl.when((pl.col("fumble_vec") == True).and_(pl.col("kickoff_play") == False))
        .then(
            pl.when(_short_return_yards(_SHORT_FUMBLE_RE).is_not_null())
            .then(_short_return_yards(_SHORT_FUMBLE_RE))
            .when(_fumble_return_by_spots().is_not_null())
            .then(_fumble_return_by_spots())
            .when(pl.col("text").str.contains("(?i)fumbl"))
            .then(
                _signed_yards(
                    pl.col("text")
                    # "recovered by Utah Cody Barton , return for 0 yards , return for 13 yds": the second is the return
                    .str.replace_all(r"(?i)return for 0 yards ,\s+(return for)", "$1")
                    .str.extract(r"(?is)fumbl.*?return(?:ed)?\s+for (.+)")
                )
            )
            .otherwise(_signed_yards(pl.col("text").str.extract(r"(?i)return(?:ed)?\s+for (.+)")))
        )
        .otherwise(None),
        # The first number after "sacked" is the YARDLINE in 2004-2007 text --
        # "sacked by Pierre Bell at the ECaro 48 for a loss of 8 yards" -- so the
        # positional grab stored -48 for an 8-yard sack. 2,227 of 2,283 sacks in
        # 2005 disagreed with their own "loss of N" clause, 1,393 of them by more
        # than 25 yards. The stated loss is authoritative wherever it appears
        # (98%+ of sack rows in every era); the positional grab is the fallback.
        # Two stated forms carry the loss: "for a loss of N yards" (2004-2013) and
        # "sacked by X for N yds" (2014+; 2025's vendor feed writes "for -6 yds"). A sack row with neither -- "sacked by
        # Wendell Chavis, fumbled at the SMU 30, recovered by ..." -- states no
        # loss at all, and the old positional grab returned the yardline (-30) for
        # it. Null is the honest value there; a number that is really a yardline
        # is the defect class this branch exists to remove.
        yds_sacked=pl.when(pl.col("sack") == True)
        .then(
            pl.coalesce(
                -1 * pl.col("text").str.extract(r"(?i)loss of (\d+)", 1).cast(pl.Int32, strict=False),
                -1 * pl.col("text").str.extract(r"(?i)sacked\b[^,]*?\bfor -?(\d+) y", 1).cast(pl.Int32, strict=False),
                pl.when(pl.col("text").str.contains(r"(?i)sacked\b[^,.]*?\bfor no gain")).then(pl.lit(0, pl.Int32)),
            )
        )
        .otherwise(None),
    )


def _penalty_yards(play_df: pl.DataFrame, enforced: pl.Expr) -> pl.DataFrame:
    return play_df.with_columns(
        # a declined / offsetting foul moves no yards unless the text then enforces another
        # ("PENALTY COLO Holding declined COLO Holding (#20 C.Thomas) 10 yards from TTU27 to TTU37"). The old
        # test read penalty_detail labels ("Penalty Declined") it is never given: a named foul keeps its name.
        yds_penalty=pl.when(((pl.col("penalty_declined") == True) | (pl.col("penalty_offset") == True)) & ~enforced)
        .then(0)
        .when(pl.col("yds_penalty").is_not_null())
        .then(pl.col("yds_penalty"))
        .when(
            (pl.col("penalty_detail").is_not_null()).and_(pl.col("yds_penalty").is_null()).and_(pl.col("rush") == True),
        )
        .then(pl.col("statYardage") - pl.col("yds_rushed"))
        .when(
            (pl.col("penalty_detail").is_not_null()).and_(pl.col("yds_penalty").is_null()).and_(pl.col("int") == True),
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


def _fill_missing_catch(play_df: pl.DataFrame) -> pl.DataFrame:
    # A completion whose text states no gain the readers above know -- 2025's "X pass to Y
    # for 4 yds" (no "complete"), 2024's "pass complete to Y for a 1ST down" (no yardage at
    # all) -- takes ESPN's statYardage: it equals the stated gain on all 79 such 2025 rows and
    # the field-position change on all 874 such 2024 rows. The completion flag keeps
    # incompletions and sacks out; a play with a penalty or a fumble is left alone, since its
    # statYardage can carry the enforcement or the return. A catch that ends in a safety cannot
    # gain: Fox lists 99 on the laterals of 401309555.
    return play_df.with_columns(
        yds_receiving=pl.coalesce(
            pl.col("yds_receiving"),
            pl.when(
                (pl.col("pass") == True)  # noqa: E712
                & (pl.col("completion") == True)  # noqa: E712
                & pl.col("penalty_detail").is_null()
                & (pl.col("fumble_vec").fill_null(False) == False)  # noqa: E712
                & ((pl.col("type.text") != "Safety") | (pl.col("statYardage") <= 0))
            ).then(pl.col("statYardage").cast(pl.Int32)),
        )
    )


def _jersey_kicks(play_df: pl.DataFrame) -> pl.DataFrame:
    # The 2025 vendor template writes special teams in the NFL-like jersey style
    # -- "#43 M.Chiumento punt 43 yards to the OSU36 #0 B.Inniss return 16 yards
    # to the TEX48 (#81 N.Townsend), out of bounds", "#49 M.Diomede kickoff 65
    # yards to the TEX00, Touchback", "#96 C.Hawkins field goal attempt from 26
    # yards GOOD" -- which none of the "for N yards" / "returned by" branches
    # above read (every kick, punt, field-goal and return yardage came out null
    # on those games). The older phrasings keep their values; the jersey clauses
    # only fill what is still null, except a jersey return clause, which wins
    # over the flag-derived 0 (its ", out of bounds" tail is the returner's).
    _jersey_return = _espn_text.jersey_return_yards()
    return play_df.with_columns(
        yds_kickoff=pl.when(pl.col("kickoff_play") == True)
        .then(pl.coalesce(pl.col("yds_kickoff"), _espn_text.jersey_kickoff_yards()))
        .otherwise(pl.col("yds_kickoff")),
        yds_punted=pl.when((pl.col("punt") == True).and_(pl.col("punt_blocked") == False))
        .then(pl.coalesce(pl.col("yds_punted"), _espn_text.jersey_punt_yards()))
        .otherwise(pl.col("yds_punted")),
        yds_fg=pl.coalesce(pl.col("yds_fg"), _espn_text.jersey_fg_yards()),
        yds_punt_return=pl.when((pl.col("punt") == True).and_(_jersey_return.is_not_null()))
        .then(_jersey_return)
        .otherwise(pl.col("yds_punt_return")),
        yds_kickoff_return=pl.when(
            (pl.col("kickoff_play") == True).and_(pl.col("kickoff_tb") == False).and_(_jersey_return.is_not_null()),
        )
        .then(_jersey_return)
        .otherwise(pl.col("yds_kickoff_return")),
    )


def add_yardage(play_df: pl.DataFrame, enforced: pl.Expr) -> pl.DataFrame:
    """Resolve the stated gains before the penalty residual and vendor fallbacks."""
    return (
        play_df.pipe(_repair_completion_distance)
        .pipe(_stated_yards)
        .pipe(_penalty_yards, enforced)
        .pipe(_fill_missing_catch)
        .pipe(_jersey_kicks)
    )


def penalty_typed_carry_or_pass() -> pl.Expr:
    """A run or a pass that counts though ESPN typed its row "Penalty", for the foul enforced after it.

    The 2025+ vendor feed files about 40 such rows a season in 2025 and 150 in 2026. Through 2024 ESPN typed the same
    snaps "Rush" or "Pass Reception", so they were scrimmage plays. ``rush`` and ``pass`` are set on a "Penalty" row
    only when the snap stands (``__add_rush_pass_flags``).
    """
    return ((pl.col("type.text") == "Penalty") & ((pl.col("rush") == True) | (pl.col("pass") == True))).fill_null(False)


def ball_yards(columns: Iterable[str] | None = None) -> pl.Expr:
    """The yards the ball carrier or the catch made, without a foul marked off after the play.

    ``statYardage``, except on a run or pass ESPN typed "Penalty": there it is net of the foul, and an 11-yard run with
    a hold after it is no tackle for loss. An incompletion has no receiving yards and is a play of 0.
    Pass the frame's ``columns`` where it may lack the flags: it is then ``statYardage`` alone.
    """
    if columns is not None and not {"type.text", "rush", "pass", "yds_rushed", "yds_receiving"} <= set(columns):
        return pl.col("statYardage")
    own = pl.when(pl.col("rush") == True).then(pl.col("yds_rushed")).otherwise(pl.col("yds_receiving"))
    return pl.when(penalty_typed_carry_or_pass()).then(own.fill_null(0)).otherwise(pl.col("statYardage"))
