"""Row-level descriptor flags for the ESPN basketball play-by-play (NBA, WNBA, MBB, WBB).

:func:`espn_descriptor_flags` reads what each play's ``type_text`` and ``text`` already say and
writes it as columns, so a consumer filters on a flag instead of re-parsing the text:

* the event Booleans ``nba_enhanced_pbp`` uses (``is_field_goal`` ... ``is_timeout``), plus
  ``is_steal`` and ``is_block``;
* the shot: ``shot_value`` (2 or 3, on makes and misses), ``shot_family`` and modifier flags (``is_driving``, ``is_pullup``, ...), ``is_assisted``
  and ``is_blocked``;
* free throws: ``ft_number``, ``ft_attempts`` and ``ft_kind``;
* fouls: ``foul_class`` and its Booleans; turnovers: ``turnover_type_std``,
  ``is_live_ball_turnover`` and ``is_team_turnover``;
* ``violation_type``, ``timeout_type``, the challenge columns, and rebound / team-play flags.

The NBA and WNBA ``type_text`` is the detailed label ("Driving Floating Bank Jump Shot"), while
their ``text`` sometimes says only "two point shot". The college ``type_text`` is coarse: every
turnover is "Lost Ball Turnover" and every non-technical foul is "PersonalFoul", so the detail
is in ``text``. Each rule therefore reads ``type_text`` and ``text`` together, except turnovers,
which read ``text`` first. The college foul text ("foul on NAME.") names no class, so
``foul_class`` and its Booleans are null there.

ESPN's college challenge type labels are swapped. "Coach's Challenge (Stands)" carries the text
"(Overturned) ... retains its timeout", so ``challenge_outcome`` reads the text.

A college block or steal is its own row, right after the missed shot or turnover (a block
sometimes comes after the rebound). ``is_blocked`` and ``is_live_ball_turnover`` therefore look
ahead within the game. The NBA names the blocker or stealer inline ("X blocks", "Stolen by X").

Before 2014 the college labels are coarser still, and the text decides: "Foul Turnover" is a foul
("Foul on X") or a turnover, and WBB 2010-13 types its block row "PersonalBlock". MBB 2003-08 and
WBB 2004-08 record no turnover rows at all, so their steals link to nothing.
"""

from __future__ import annotations

import polars as pl

__all__ = ["DESCRIPTOR_SCHEMA", "ESPN_DESCRIPTOR_SCHEMA", "espn_descriptor_flags"]

_B = pl.Boolean
_S = pl.String
_I = pl.Int32

#: Every column :func:`espn_descriptor_flags` adds, in order, with its dtype.
DESCRIPTOR_SCHEMA: dict[str, pl.DataType] = {
    "is_field_goal": _B,
    "is_made_shot": _B,
    "is_missed_shot": _B,
    "is_free_throw": _B,
    "is_rebound": _B,
    "is_turnover": _B,
    "is_foul": _B,
    "is_substitution": _B,
    "is_jump_ball": _B,
    "is_timeout": _B,
    "is_steal": _B,
    "is_block": _B,
    "shot_family": _S,
    "is_driving": _B,
    "is_pullup": _B,
    "is_step_back": _B,
    "is_floater": _B,
    "is_turnaround": _B,
    "is_fadeaway": _B,
    "is_running": _B,
    "is_cutting": _B,
    "is_alley_oop": _B,
    "is_putback_type": _B,
    "is_tip": _B,
    "is_bank": _B,
    "is_reverse": _B,
    "is_finger_roll": _B,
    "is_assisted": _B,
    "is_blocked": _B,
    "ft_number": _I,
    "ft_attempts": _I,
    "ft_kind": _S,
    "foul_class": _S,
    "is_shooting_foul": _B,
    "is_offensive_foul": _B,
    "is_flagrant": _B,
    "is_technical": _B,
    "is_take_foul": _B,
    "is_looseball_foul": _B,
    "turnover_type_std": _S,
    "is_live_ball_turnover": _B,
    "is_team_turnover": _B,
    "violation_type": _S,
    "timeout_type": _S,
    "challenge_outcome": _S,
    "is_ref_review": _B,
    "challenge_timeout_retained": _B,
    "is_offensive_rebound": _B,
    "is_deadball_rebound": _B,
    "is_team_play": _B,
}
#: What :func:`espn_descriptor_flags` appends. The stats.nba.com and stats.ncaa.org frames ship their own
#: ``shot_value``, so it is not in the shared schema.
ESPN_DESCRIPTOR_SCHEMA: dict[str, pl.DataType] = {**DESCRIPTOR_SCHEMA, "shot_value": _I}

#: word-bounded so a player's name ("Tipler", "Dunkley", "Travelle") never reads as a shot or turnover;
#: the college type is CamelCase ("TipShot", "DunkShot"), hence the ``shot`` suffix
_TIP = r"\btip(?:-?in|ped|shot)?\b"
#: Shot family, first match wins (a "Tip Dunk Shot" is a dunk with ``is_tip``).
_SHOT_FAMILY = (
    (r"\bheave\b", "heave"),
    (r"\bdunk(?:shot)?\b", "dunk"),
    (_TIP, "tip"),
    (r"\bhook(?:shot)?\b", "hook"),
    (r"lay ?up|finger roll", "layup"),
)
_MODIFIERS = {
    "is_driving": r"\bdriving\b",
    "is_pullup": r"pull ?-?up",
    "is_step_back": r"step ?back",
    "is_floater": r"float",
    "is_turnaround": r"turnaround",
    "is_fadeaway": r"fade ?away",
    "is_running": r"\brunning\b",
    "is_cutting": r"\bcutting\b",
    "is_alley_oop": r"alley ?oop",
    "is_putback_type": r"putback",
    "is_tip": _TIP,
    "is_bank": r"\bbank\b",
    "is_reverse": r"\breverse\b",
    "is_finger_roll": r"finger ?roll",
}
#: Foul class, first match wins. "personalfoul" (the college catch-all) is handled before this.
_FOUL_CLASS = (
    (r"double technical", "double_technical"),
    (r"defensive 3-second|defensive three|defense 3 second", "defensive_three_seconds"),
    (r"flagrant (?:foul )?type 2|flagrant 2\b|flagrant2", "flagrant_2"),
    (r"flagrant", "flagrant_1"),
    (r"transition take", "transition_take"),
    (r"take foul|personal ?take", "take"),
    (r"shooting ?block", "shooting_block"),
    (r"personal ?block", "blocking"),
    (r"technical|tech ?foul|flopping|hanging", "technical"),
    (r"\bshooting\b", "shooting"),
    (r"\bcharge\b", "charge"),
    (r"\boffensive\b", "offensive"),
    (r"loose ball", "loose_ball"),
    (r"away from play", "away_from_play"),
    (r"clear path", "clear_path"),
    (r"double personal", "double_personal"),
    (r"inbound", "inbound"),
    (r"personal", "personal"),
    # last: one 2002 WNBA game calls every player "- Bench" ("- Bench Shooting Foul")
    (r"\bbench\b", "technical"),
)
_TURNOVER_TYPE = (
    (r"offensive goaltending", "offensive_goaltending"),
    (r"out of bounds[ -]+bad pass|bad pass out of bounds", "out_of_bounds_bad_pass"),
    (r"out of bounds[ -]+lost ball|lost ball out of bounds", "out_of_bounds_lost_ball"),
    (r"steps? out of bounds|out of bounds - step", "out_of_bounds_step"),
    (r"bad pass", "bad_pass"),
    (r"lost ball", "lost_ball"),
    (r"offensive (?:foul|charge)", "offensive_foul"),
    (r"shot clock", "shot_clock"),
    (r"\btravel(?:l?ing|l?ed|s)?\b", "traveling"),
    (r"back ?court", "backcourt"),
    (r"\b3[ -]sec", "three_seconds"),
    (r"\b5[ -]sec", "five_seconds"),
    (r"\b8[ -]sec", "eight_seconds"),
    (r"\b10[ -]sec", "ten_seconds"),
    (r"palming", "palming"),
    (r"double dribble", "double_dribble"),
    (r"disc(?:ontinued?)? dribble", "discontinued_dribble"),
    (r"kicked ball", "kicked_ball"),
    (r"inbound", "inbound"),
    (r"lane violation", "lane_violation"),
    (r"jump ?ball violation", "jump_ball_violation"),
    (r"illegal assist", "illegal_assist"),
    (r"illegal (?:screen|pick)", "illegal_screen"),
    (r"basket from below", "basket_from_below"),
    (r"too many players", "too_many_players"),
    (r"^24[ -]sec", "shot_clock"),
    (r"excess timeout", "excess_timeout"),
    (r"out of bounds", "out_of_bounds"),
    (r"\bisolation\b", "isolation"),
)
#: First match wins, on the text and then on ``type_text``. A bare "Lane" or "Double Lane" is a type only.
_VIOLATIONS = (
    (r"\bdefensive goaltending\b", "defensive_goaltending"),
    (r"\bkick(?:ed)? ball\b", "kicked_ball"),
    (r"\bdelay of game\b", "delay_of_game"),
    (r"\bjump ?ball violation\b", "jump_ball"),
    (r"\bdouble lane violation\b", "double_lane"),
    (r"\blane violation\b", "lane"),
    (r"\billegal defense$", "illegal_defense"),
    (r"^no violation$", "no_violation"),
)
_VIOLATION_TYPES = (*_VIOLATIONS, (r"^double lane$", "double_lane"), (r"^lane$", "lane"))
#: ``type_text`` values that carry no detail, so the ``text`` alone decides.
_GENERIC_TURNOVER_TYPE = "lost ball turnover"
#: college foul labels whose text ("Foul on NAME") names no class
_GENERIC_FOUL_TYPES = ("personalfoul", "foul turnover")
#: the stealer / blocker named inline: "X steals", "Stolen by X" (NBA 2002-06, WNBA 2002-12), "X lost ball turnover Y"
#: (NBA 2013-18, WNBA 2012-18: Y's box-score steals need these rows), "X blocks", "Blocked by X"
_STEAL_TEXT = r"(?i:\bsteals?\b|\bstolen by\b)| turnover ?[A-Z]\S* \S"
_BLOCK_TEXT = r"\bblocks\b|\bblocked by\b"
#: the shooter's name and the assist clause, cut from the text before the shot rules read it
_SHOT_NAME = r"^.*?\b(?:made|missed|makes|misses)\b"
_ASSIST_CLAUSE = r"assisted by .*|\([^)]*assists?\)"
_NEEDED = ("game_id", "type_text", "text")
#: "DaH'Neisha Blige", a South Carolina State player whose id ESPN also puts on other teams' own rebounds, turnovers
#: and timeouts (5 college games of 2026-27). A real player's id is never on a timeout, so the timeouts tell them apart.
_TEAM_STAND_IN = 5324810
#: the roles masks that rule out a timeout
_PLAYS = ("ft", "fga", "tov", "foul", "rebound", "sub", "steal_row", "block_row")
#: read when present; a missing one is an all-null column (an older or participant-less payload)
_OPTIONAL: dict[str, pl.DataType] = {
    "shooting_play": pl.Boolean,
    "scoring_play": pl.Boolean,
    "score_value": pl.Int64,
    "points_attempted": pl.Int64,
    "athlete_id_1": pl.Int64,
    "clock_display_value": pl.String,
    "rebound_player_name": pl.String,
    "turnover_player_name": pl.String,
    "home_team_name": pl.String,
    "away_team_name": pl.String,
}


def _first_match(col: pl.Expr, table: tuple[tuple[str, str], ...]) -> pl.Expr:
    """The label of the first pattern in ``table`` that ``col`` contains, else null."""
    out = pl.lit(None, dtype=pl.String)
    for pattern, label in reversed(table):
        out = pl.when(col.str.contains(pattern)).then(pl.lit(label)).otherwise(out)
    return out


def _names_stealer() -> pl.Expr:
    """Whether a turnover's text names who stole the ball (a capital starts the name, so the text as written)."""
    return pl.col("text").fill_null("").str.contains(_STEAL_TEXT)


def _is_timeout(tt: pl.Expr, tx: pl.Expr) -> pl.Expr:
    """A timeout by its type, or by its text on a row whose type names no event."""
    untyped = tt.is_in(["", "not available", "end game", "end period"])
    return tt.str.contains(r"time ?out") | (untyped & tx.str.contains(r"\btime ?-?out\b"))


#: ESPN calling a field goal a three.
SAYS_THREE = r"(?i)(?:three|\b3)[- ]point"
#: A heave, as a whole word: a shooter named "Heaven" takes real attempts.
HEAVE = r"(?i)\bheave\b"


def says_two(text: pl.Expr) -> pl.Expr:
    """Whether ESPN's text means a two, for text that does not match :data:`SAYS_THREE`.

    ESPN writes a three as "three point jumper" or leaves the kind of shot open ("25-foot step back jumpshot"), so a
    bare "jumper" is a two. Two wordings are left open: a "jumper" from 25 feet or more (NBA 2012-13 to 2016-17: all
    33 made ones scored 3; before that the 12 made ones scored 2, and 19 misses are read wrong for it), and a "running
    pullup jump shot", often a three (6,487 of 8,784 made in the NBA, 636 of 1,520 in the WNBA). A plain "pullup jump
    shot" is a two.
    """
    far = text.str.contains(r"(?i)\b(?:2[5-9]|[3-9]\d)-foot")
    return (
        text.str.contains(r"(?i)\btwo[- ]point|\b(?:layup|dunk|hook|tip)\b")
        | (text.str.contains(r"(?i)\bjumper\b") & ~far)
        | (text.str.contains(r"(?i)\bpullup jump shot\b") & ~text.str.contains(r"(?i)\brunning pullup"))
    )


def _shot_value(tt: pl.Expr, tx: pl.Expr) -> pl.Expr:
    """2 or 3 on a field goal: the text, else ``type_text``, ``points_attempted``, a make's ``score_value``, or the shot.

    ESPN's ``score_value`` is 0 on an NBA or WNBA miss, and ``points_attempted`` starts in 2020-21. A missed
    layup, dunk, hook or tip is a 2 (of 1.3M NBA makes so described, 4 were threes). Any other miss whose text
    gives no value stays null: 27,065 made NBA threes read only, say, "24-foot step back jumpshot". The G League's type "Two Point Shot"
    is a catch-all that also covers threes, so it settles nothing. A made shot in the words "made Free Throw" is a
    2 whatever ESPN's fields say: only a score that rose by 2 makes it a field goal
    (``_espn_basketball_roles._shot_in_ft_words``).
    """

    def said(e: pl.Expr) -> pl.Expr:
        return pl.when(e.str.contains(r"(?:three|\b3)[- ]point")).then(3).when(e.str.contains(r"two[- ]point")).then(2)

    points = [pl.col(c).cast(pl.Int64, strict=False) for c in ("points_attempted", "score_value")]
    given = [pl.when(p.is_in([2, 3])).then(p) for p in points]
    typed = pl.when(tt.str.strip_chars() != "two point shot").then(said(tt))
    close = pl.when(tx.str.contains(r"\b(?:lay-?up|dunk|hook|tip)")).then(2)
    worded = pl.when(pl.col("_ft_worded")).then(2)
    return pl.when(pl.col("is_field_goal")).then(pl.coalesce(worded, said(tx), typed, *given, close)).cast(pl.Int32)


def _event_flags(tt: pl.Expr, tx: pl.Expr, f: dict[str, pl.Expr]) -> list[pl.Expr]:
    """The ``nba_enhanced_pbp`` event Booleans plus ``is_steal`` / ``is_block``, from the roles masks."""
    return [
        f["fga"].alias("is_field_goal"),
        f["made"].alias("is_made_shot"),
        f["missed"].alias("is_missed_shot"),
        f["ft"].alias("is_free_throw"),
        f["rebound"].alias("is_rebound"),
        f["tov"].alias("is_turnover"),
        f["foul"].alias("is_foul"),
        f["sub"].alias("is_substitution"),
        f["jump"].alias("is_jump_ball"),
        (_is_timeout(tt, tx) & ~pl.any_horizontal(*[f[k] for k in _PLAYS])).alias("is_timeout"),
        (f["steal_row"] | (f["tov"] & _names_stealer())).alias("is_steal"),
        (f["block_row"] | (f["fga"] & tx.str.contains(_BLOCK_TEXT))).alias("is_block"),
        f["steal_row"].alias("_steal_row"),
        f["block_row"].alias("_block_row"),
    ]


def _shot_flags(s: pl.Expr, tx: pl.Expr) -> list[pl.Expr]:
    """``shot_family``, the modifier flags and ``is_assisted`` (False off field goals)."""
    fga = pl.col("is_field_goal")
    family = pl.when(fga).then(_first_match(s, _SHOT_FAMILY).fill_null("jump_shot"))
    mods = [(fga & s.str.contains(p)).alias(name) for name, p in _MODIFIERS.items()]
    return [
        _shot_value(pl.col("_tt"), tx).alias("shot_value"),
        family.alias("shot_family"),
        *mods,
        (pl.col("is_made_shot") & tx.str.contains(r"\bassist")).alias("is_assisted"),
    ]


def _foul_flags(tt: pl.Expr, s: pl.Expr) -> list[pl.Expr]:
    """``foul_class`` and its Booleans: null on a foul whose source names no class, False off fouls."""
    foul = pl.col("is_foul")
    # "Technical Foul on X" names its class even under a generic type; a player's name follows "on"
    lead = pl.col("_tx").str.extract(r"^(.*?)foul on ", 1)
    # a row typed as another event ("Offensive Rebound" reading "Foul on X") says nothing about the foul
    of_foul = tt.str.contains(r"foul|charge|technical|flagrant|take|block|three")
    said = _first_match(pl.col("_tx").str.replace(r"\bfoul on .*", ""), _FOUL_CLASS)
    typed = pl.when(~tt.is_in(_GENERIC_FOUL_TYPES)).then(
        pl.when(of_foul).then(_first_match(s, _FOUL_CLASS)).otherwise(said)
    )
    cls = pl.when(foul).then(pl.coalesce(_first_match(lead, _FOUL_CLASS), typed))
    known = pl.when(foul & cls.is_null()).then(None).otherwise(True)  # null where the class is unknown

    def flag(*classes: str) -> pl.Expr:
        return (pl.when(known).then(cls.is_in(classes).fill_null(False))).cast(pl.Boolean)

    return [
        cls.alias("foul_class"),
        flag("shooting", "shooting_block").alias("is_shooting_foul"),
        flag("offensive", "charge").alias("is_offensive_foul"),
        flag("flagrant_1", "flagrant_2").alias("is_flagrant"),
        flag("technical", "double_technical", "defensive_three_seconds").alias("is_technical"),
        flag("take", "transition_take").alias("is_take_foul"),
        flag("loose_ball").alias("is_looseball_foul"),
    ]


def _text_first(pattern: str, tx: pl.Expr, tt: pl.Expr) -> pl.Expr:
    """Group 1 of ``pattern`` in the text, else in ``type_text``."""
    return pl.coalesce(tx.str.extract(pattern, 1), tt.str.extract(pattern, 1))


def _mislabeled_kick(tt: pl.Expr, tx: pl.Expr) -> pl.Expr:
    """A WNBA kicked ball that ESPN sent as "X Jump Ball", typed "Jumpball Violation", from 2005 to 2010.

    WNBA.com lists a kicked-ball violation at the same clock on 837 of the 854 such rows and a jump-ball
    violation on none. The same words in 2002-04 and 2011-12 are jump-ball violations (55 of 56). ESPN's
    WNBA game ids of those years start with the year plus 20 (``250830004`` is 2005).
    """
    # through text, so a Categorical or a "250830004.0" id is read too
    digits = pl.col("game_id").cast(pl.String).str.extract(r"^(\d+)(?:\.0+)?$", 1)
    year = digits.cast(pl.Int64, strict=False) // 10_000_000
    return (tt == "jumpball violation") & tx.str.contains(r"jump ball\s*$") & year.is_between(25, 30)


def _other_flags(tt: pl.Expr, tx: pl.Expr, s: pl.Expr) -> list[pl.Expr]:
    """Free throws, turnovers, violations, timeouts, challenges, rebounds and team plays."""
    ftr = pl.col("is_free_throw")
    tov = pl.col("is_turnover")
    reb = pl.col("is_rebound")
    from_text = _first_match(tx, _TURNOVER_TYPE)
    from_type = pl.when(tt != _GENERIC_TURNOVER_TYPE).then(_first_match(tt, _TURNOVER_TYPE))
    chall = tt.str.contains(r"challenge|review")
    says_team = tx.str.contains(r"team rebound|^(?:-+ *)?team\b")
    reb_side = _text_first(r"\b(offensive|defensive|dead ?-?ball)(?: team)? ?reb", tx, tt)
    # a missing athlete marks a team rebound or turnover; a shot or free throw needs the text to say so
    # ... but only in a game that names athletes at all (a participant-less payload names none)
    player = pl.col("athlete_id_1").is_not_null()
    stand_in = (pl.col("athlete_id_1") == _TEAM_STAND_IN).fill_null(False)
    stand_in &= (stand_in & _is_timeout(tt, tx)).any().over("game_id")
    # nor a player ESPN gave no id, whom the text names ("Yves Mbala Defensive Rebound.": add_roles' name)
    said = pl.when(reb).then(pl.col("rebound_player_name")).otherwise(pl.col("turnover_player_name"))
    teams = [pl.col(c).cast(pl.String) for c in ("home_team_name", "away_team_name")]
    person = said.is_not_null() & ~pl.any_horizontal((said == t).fill_null(False) for t in teams)
    no_athlete = (~player & ~person & player.any().over("game_id")) | stand_in
    team = ((reb | tov) & no_athlete) | ((reb | tov | pl.col("is_field_goal") | ftr) & says_team)
    return [
        # the type first: where the two disagree (NBA and WNBA 2013-17) the text's numbers are the wrong ones
        pl.when(ftr).then(_text_first(r"(\d) of \d", tt, tx).cast(pl.Int32)).alias("ft_number"),
        pl.when(ftr).then(_text_first(r"\d of (\d)", tt, tx).cast(pl.Int32)).alias("ft_attempts"),
        pl.when(ftr)
        .then(
            pl.when(s.str.contains("technical"))
            .then(pl.lit("technical"))
            .when(s.str.contains("flagrant"))
            .then(pl.lit("flagrant"))
            .otherwise(pl.lit("regular"))
        )
        .alias("ft_kind"),
        pl.when(tov).then(pl.coalesce(from_text, from_type, pl.lit("unspecified"))).alias("turnover_type_std"),
        (tov & team).alias("is_team_turnover"),
        pl.when(~pl.any_horizontal(tov, reb, ftr, "is_field_goal", "is_foul", "is_substitution"))
        .then(
            pl.when(_mislabeled_kick(tt, tx))
            .then(pl.lit("kicked_ball"))
            .otherwise(pl.coalesce(_first_match(tx.str.strip_chars(), _VIOLATIONS), _first_match(tt, _VIOLATION_TYPES)))
        )
        .alias("violation_type"),
        pl.when(pl.col("is_timeout") == True)
        .then(_first_match(s, ((r"official|tv ?time", "official"), (r"short", "short"), (r"full|regular", "full"))))
        .alias("timeout_type"),
        pl.when(chall)
        .then(
            pl.coalesce(
                _first_match(
                    tx, ((r"overturned", "overturned"), (r"upheld|stands", "stands"), (r"supports?", "supported"))
                ),
                _first_match(tt, ((r"overturned", "overturned"), (r"stands", "stands"), (r"support", "supported"))),
            )
        )
        .alias("challenge_outcome"),
        s.str.contains("ref-initiated").alias("is_ref_review"),
        pl.when(~chall)
        .then(False)
        .when(tx.str.contains(r"\bretains?\b"))
        .then(True)
        .when(tx.str.contains("timeout"))
        .then(False)
        .alias("challenge_timeout_retained"),
        (reb & (reb_side == "offensive")).fill_null(False).alias("is_offensive_rebound"),
        (reb & reb_side.str.starts_with("dead")).fill_null(False).alias("is_deadball_rebound"),
        team.alias("is_team_play"),
    ]


def _linked_flags(order: list[pl.Expr] | None) -> list[pl.Expr]:
    """``is_blocked`` / ``is_live_ball_turnover``: inline (NBA) or a following row in the game (college).

    A college block or steal is the next row (WBB 2010-13 clocks it a second after the shot or
    turnover, so the clock is not compared), or, for a block, the row after a rebound on the
    shot's clock (ESPN sometimes orders shot, rebound, block). Rows are taken in ``order`` within
    each game when the frame has it.
    """

    def ahead(col: str, k: int) -> pl.Expr:
        return pl.col(col).shift(-k).over("game_id", order_by=order)

    clock = pl.col("clock_display_value")
    block1 = ahead("_block_row", 1)
    block2 = (
        ahead("_tt", 1).str.contains("rebound") & ahead("_block_row", 2) & (ahead("clock_display_value", 2) == clock)
    )
    tx = pl.col("_tx")
    return [
        (pl.col("is_missed_shot") & (tx.str.contains(_BLOCK_TEXT) | (block1 | block2).fill_null(False))).alias(
            "is_blocked"
        ),
        (pl.col("is_turnover") & (_names_stealer() | ahead("_steal_row", 1).fill_null(False))).alias(
            "is_live_ball_turnover"
        ),
    ]


def _row_order(pbp: pl.DataFrame) -> list[pl.Expr] | None:
    """The in-game row order: ``order_index`` (the ``order_repairs`` / ``v3_placement`` order) in a game
    where it is complete and distinct, then ``game_play_number``; None when the frame has neither.

    The same rule as ``espn_order_repairs._sort_in_play_order``, so a frame stacking repaired and
    unrepaired games, or one with appended rows, falls back to ESPN's order game by game.
    """
    keys = []
    if "order_index" in pbp.columns:
        idx = pl.col("order_index")
        if pbp.schema["order_index"].base_type() in (pl.Categorical, pl.Enum):  # no direct cast to an integer
            idx = idx.cast(pl.String)
        idx = idx.cast(pl.Int64, strict=False)
        usable = ((idx.null_count() == 0) & (idx.n_unique() == pl.len())).over("game_id")
        keys.append(pl.when(usable).then(idx))
    if "game_play_number" in pbp.columns:
        keys.append(pl.col("game_play_number"))
    return keys or None


def espn_descriptor_flags(pbp: pl.DataFrame) -> pl.DataFrame:
    """Append the :data:`ESPN_DESCRIPTOR_SCHEMA` columns to one or more games of ESPN basketball pbp.

    Args:
        pbp: ``helper_<lg>_play_by_play`` rows (one game or a season). Needs ``game_id``,
            ``type_text`` and ``text``; reads ``shooting_play``, ``scoring_play``, ``score_value``,
            ``points_attempted``, ``athlete_id_1``,
            ``clock_display_value`` and the in-game row order when present: ``order_index`` (the
            ``order_repairs`` / ``v3_placement`` order), else ``game_play_number``.
            Also reads :func:`~sportsdataverse._espn_basketball_roles.add_roles`' ``rebound_player_name`` and
            ``turnover_player_name`` (with ``home_team_name`` / ``away_team_name``), so run it first: a rebound or
            turnover by a player without an ``athlete_id_1`` counts as the team's when they are missing.
            Descriptor columns already on ``pbp`` are replaced.

    Returns:
        ``pbp`` with the descriptor columns appended, in :data:`ESPN_DESCRIPTOR_SCHEMA` order and dtypes.
        An empty frame gets the columns, typed and empty. Booleans are False where they do not apply
        and null only where the source cannot say (the class of a college "Foul on NAME", and a
        challenge whose text names no timeout). A label is null off its play kind, and also when
        the play names none: ``ft_number`` / ``ft_attempts`` on a technical free throw,
        ``challenge_outcome`` on a replay-center review, ``timeout_type`` on an unclassed timeout.

    Raises:
        ValueError: When ``game_id``, ``type_text`` or ``text`` is missing from a non-empty frame.
    """
    from sportsdataverse._espn_basketball_roles import with_flags

    pbp = pbp.drop(list(ESPN_DESCRIPTOR_SCHEMA), strict=False)
    if pbp.is_empty():
        return pbp.with_columns([pl.lit(None, dtype=t).alias(c) for c, t in ESPN_DESCRIPTOR_SCHEMA.items()])
    missing = [c for c in _NEEDED if c not in pbp.columns]
    if missing:
        raise ValueError(f"espn_descriptor_flags: missing column(s) {missing}")
    order = _row_order(pbp)
    tt, tx = pl.col("_tt"), pl.col("_tx")
    s = tt + pl.lit(" | ") + tx
    shot_s = tt + pl.lit(" | ") + tx.str.replace(_SHOT_NAME, "").str.replace(_ASSIST_CLAUSE, "")
    work, masks = with_flags(pbp)
    out = (
        work.with_columns(pl.lit(None, dtype=t).alias(c) for c, t in _OPTIONAL.items() if c not in pbp.columns)
        .with_columns(
            pl.col("type_text").fill_null("").str.to_lowercase().str.replace_all(r"\s+", " ").alias("_tt"),
            pl.col("text").fill_null("").str.to_lowercase().alias("_tx"),
        )
        .with_columns(_event_flags(tt, tx, masks))
        .with_columns(_shot_flags(shot_s, tx) + _foul_flags(tt, s) + _other_flags(tt, tx, s) + _linked_flags(order))
    )
    return out.with_columns([pl.col(c).cast(t) for c, t in ESPN_DESCRIPTOR_SCHEMA.items()]).select(
        [*pbp.columns, *ESPN_DESCRIPTOR_SCHEMA]
    )
