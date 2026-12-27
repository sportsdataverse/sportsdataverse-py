"""Game-state columns on the basketball play-by-play: fouls, penalty, late-period choices, possession pace.

:func:`game_state` runs inside :func:`~sportsdataverse._basketball_possession_context.possession_context`, on
its canonical rows (each with its possession, the possession's offense ``_offense``, ``possession_start_type``
and the hand-over clock), and adds :data:`GAME_STATE_SCHEMA`:

* ``team_fouls_period`` (foul rows): the fouling team's counted fouls in the foul period so far, this one
  included. A pro (NBA, WNBA, G League) foul period is the period; a college one is the half, or the quarter
  in a quarters game, and an overtime continues the last regulation period's count. A pro team foul is any
  foul but an offensive foul, a charge, a technical or a defensive three seconds; a college one is any but a
  technical that is not a player's (stats.ncaa.org's Class A or contact dead-ball technicals count; ESPN names
  no technical class, so none of its technicals count). A technical row reads the count so far. On the v3 fixtures stats.nba.com's own ``T#`` / ``PN``
  counters agree on every regular-season, playoff, G League and WNBA foul; its preseason exhibitions (an
  international opponent, trial rules) count some charges too.
* ``in_penalty`` (foul rows): that count has reached the penalty: a pro team's fifth foul of a quarter
  (:data:`PRO_PENALTY_FOULS`), fourth of an overtime, or its second in the period's last two minutes; a
  college team's seventh of a half (:data:`COLLEGE_BONUS_FOULS`, the one-and-one; the tenth is the double
  bonus) or fifth of a quarter. stats.nba.com's ``PN`` marks the same fouls. A pro game in halves (the WNBA
  through 2005) has the same rule per half: the 2002 release's ``PN`` starts on the fifth foul of a half (1,009 of
  the 1,015 team-halves that reach it), the rest on the second or third in the half's last two minutes. Its
  overtimes have no fourth-foul rule: every overtime ``PN`` there is the second foul in the last two minutes
  (no team reaches a fifth foul earlier, so the fifth is assumed).
* ``is_foul_to_give``: a non-shooting defensive foul that leaves the fouling team short of the penalty,
  with a shot clock or less left in the period (:data:`SHOT_CLOCK`): the foul a defense spends to restart
  the offense's clock without free throws (never a transition take or a clear-path foul, which give free throws
  and the ball at any count). A pro game in halves had a 30-second clock. Men's college had 35 seconds
  through 2014-15 (:func:`mens_college_shot_clock`), which the caller passes as ``_shot_clock``: without it a
  college game reads 30. Null without a clock on the foul.
* ``is_intentional_foul``: a non-shooting defensive foul by the trailing team, down by at most
  :data:`INTENTIONAL_MARGIN`, in the last :data:`INTENTIONAL_SECONDS` of regulation's last period or of an
  overtime: the foul to stop the clock. Not the officials' intentional foul, which ``foul_class`` carries.
  Null when no made shot moves the home score, which tells the home team (a truncated frame).
* ``two_for_one`` (pro quarters games only, on every row of the possession): the
  :func:`~sportsdataverse.nba.nba_possession_flags.add_two_for_one_flags` rule on this frame's possessions
  (it agrees on every possession of the v3 fixtures). The change clock is the previous possession's last row
  in the period (a period's first possession: its own first row); a change clock in
  :data:`~sportsdataverse.nba.nba_possession_flags.TWO_FOR_ONE_WINDOW` ``went`` when the first field-goal
  attempt leaves at least :data:`~sportsdataverse.nba.nba_possession_flags.TWO_FOR_ONE_GO_FLOOR` seconds,
  ``held`` when not and the possession ends with a shot clock or less left, ``other`` otherwise. College (a
  30-second shot clock) reads null: the rule that set the NBA window gives none there
  (``tools/models/ncaa_two_for_one_window.py``).
* ``is_transition`` (every row of the possession): it starts after a made field goal or free throw, a
  defensive rebound or a live-ball turnover (the possession engine's and pbpstats' ``OffMadeShot`` /
  ``OffMissedShot`` / ``OffLiveBallTurnover``), has no team timeout before its first shot (``is_ato``), and gets that first
  field-goal attempt within :data:`TRANSITION_SECONDS` of the change clock (8 for the pros, as on the NBA
  possessions release; 10 for college, hoop-math's and bigballR's; not recalibrated for a pro game in halves).
  Its change clock is the previous possession's last play (:data:`_PLAYS`): a substitution, a TV timeout or a
  foul logged after the hand-over does not restart it, nor does a technical free throw. A possession that opens on
  the defensive rebound that won it counts from the row before (a miss, or the foul between the two).
* ``is_garbage_time`` (every row of the possession): some row of it meets bigballR's margin x time-left
  bands (:data:`~sportsdataverse.nba.nba_possession_flags.GARBAGE_TIME_BANDS`). ESPN's play-by-play has no
  on-floor players, so bigballR's starters clause is not applied: a superset of the NBA and NCAA flags.

A game with 10-minute quarters and no ``_pro`` column (WNBA or women's college, which the clock cannot
tell apart) reads null in the pro/college-dependent columns, ``team_fouls_period`` included; so does a game with no
clock in its first period, whose regulation (halves or quarters) is unknown. Without ``_pro``, a game in halves
is read as college, so a WNBA game from before 2006 needs the league passed.
"""

from __future__ import annotations

from typing import Final

import polars as pl

from sportsdataverse.nba.nba_possession_flags import (
    GARBAGE_TIME_BANDS,
    TWO_FOR_ONE_GO_FLOOR,
    TWO_FOR_ONE_SHOT_CLOCK,
    TWO_FOR_ONE_WINDOW,
)

__all__ = ["GAME_STATE_SCHEMA", "game_state", "infer_foul_class", "mens_college_shot_clock"]

#: a pro team's fifth foul of a quarter puts it in the penalty (its fourth of an overtime)
PRO_PENALTY_FOULS: Final[int] = 5
#: ... or its second in the period's last two minutes
PRO_LAST_TWO_SECONDS: Final[float] = 120.0
#: a college team's seventh foul of a half is the bonus (one-and-one); a quarters game's fifth
COLLEGE_BONUS_FOULS: Final[int] = 7
COLLEGE_QUARTER_FOULS: Final[int] = 5
#: the shot clock: pros 24, college 30 (and the WNBA's while it played halves, through 2005)
SHOT_CLOCK: Final[dict[bool, float]] = {True: 24.0, False: 30.0}
#: the men's college clock by the last season (its ending year) it ran: 45 through 1992-93, 35 through 2014-15
MENS_COLLEGE_SHOT_CLOCKS: Final[tuple[tuple[int, float], ...]] = ((1993, 45.0), (2015, 35.0))
#: transition: the first field-goal attempt within this many seconds of the hand-over
TRANSITION_SECONDS: Final[dict[bool, float]] = {True: 8.0, False: 10.0}
INTENTIONAL_SECONDS: Final[float] = 60.0
INTENTIONAL_MARGIN: Final[int] = 10

GAME_STATE_SCHEMA: dict[str, pl.DataType] = {
    "team_fouls_period": pl.Int32(),
    "in_penalty": pl.Boolean(),
    "is_foul_to_give": pl.Boolean(),
    "is_intentional_foul": pl.Boolean(),
    "two_for_one": pl.String(),
    "is_transition": pl.Boolean(),
    "is_garbage_time": pl.Boolean(),
}

_UNCOUNTED_PRO = ("offensive", "charge", "technical", "double_technical", "defensive_three_seconds")
_UNCOUNTED_COLLEGE = ("technical", "double_technical")
#: ... except a player's technical (Class A, contact dead ball): 99.4% of NCAA MBB 2026's one-and-one fouls then
#: fall on the 7th to 9th team foul of the half, against 97.6% counting no technical
_PLAYER_TECHNICALS = ("classa", "contactdeadball")
_NON_SHOOTING = ("personal", "take", "transition_take", "loose_ball", "blocking", "clear_path", "inbound")
#: the non-shooting fouls a defense can spend: not a transition take or a clear path, which give free throws and
#: the ball whatever the count (a plain take, the usual label for a deliberate late foul, stays)
_GIVE = tuple(c for c in _NON_SHOOTING if c not in ("transition_take", "clear_path"))
_TRANSITION_STARTS = ("after_made_fg", "after_made_ft", "after_def_rebound", "after_live_ball_turnover")
#: the rows that can hand the ball over (transition's change clock is the last of them). ``is_steal`` where the
#: source has it: ESPN's early college games log a steal and no turnover
_PLAYS = ("is_field_goal", "is_free_throw", "is_rebound", "is_turnover", "is_jump_ball", "is_steal")
_G = "game_id"


def mens_college_shot_clock(season: int) -> float:
    """The men's college shot clock in ``season`` (the year it ends: 2015 is 2014-15), in seconds.

    Args:
        season: The season's ending year.

    Returns:
        45 through 1992-93 (from 1985-86; no source here reaches earlier), 35 from 1993-94 through 2014-15,
        30 since 2015-16. The 2015 NIT, CBI and CIT tried 30 seconds; this gives their season's 35.
    """
    return next((sec for last, sec in MENS_COLLEGE_SHOT_CLOCKS if season <= last), SHOT_CLOCK[False])


def _mens_clock_on(game_date: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    """:func:`mens_college_shot_clock` per row of a date column of ``dtype`` (a Date or Datetime, or ``MM/DD/YYYY``
    or ``YYYY-MM-DD`` text; the season turns over July 1); null where none parses, a two-digit year included.
    Unnamed: the caller aliases it."""
    if dtype in (pl.Date, pl.Datetime):
        day = game_date.cast(pl.Date)
    else:
        text = game_date.cast(pl.String).str.strip_chars()
        day = pl.coalesce(text.str.strptime(pl.Date, fmt, strict=False) for fmt in ("%m/%d/%Y", "%Y-%m-%d"))
    day = pl.when(day.dt.year() >= 1000).then(day)  # polars reads "01/03/15" as the year 15
    season = day.dt.year() + (day.dt.month() >= 7).cast(pl.Int32)
    clock = pl.lit(SHOT_CLOCK[False])
    for last, sec in reversed(MENS_COLLEGE_SHOT_CLOCKS):
        clock = pl.when(season <= last).then(pl.lit(sec)).otherwise(clock)
    return pl.when(day.is_not_null()).then(clock).cast(pl.Float64)


def _true(col: str) -> pl.Expr:
    return pl.col(col).cast(pl.Boolean).fill_null(False)


def _college_uncounted() -> pl.Expr:
    """A college foul that is no team foul: a technical, unless a player's Class A or contact dead-ball one.

    stats.ncaa.org names the technical's class (``_tech_class``); ESPN does not, so its technicals never count.
    """
    tech = pl.col("foul_class").is_in(_UNCOUNTED_COLLEGE).fill_null(False)
    return tech & ~pl.col("_tech_class").is_in(_PLAYER_TECHNICALS).fill_null(False)


def _fouls() -> list[pl.Expr]:
    """``team_fouls_period`` / ``in_penalty`` on foul rows."""
    pro = pl.col("_pro")
    foul = _true("is_foul")
    uncounted = pl.when(pro).then(pl.col("foul_class").is_in(_UNCOUNTED_PRO).fill_null(False))
    counted = (foul & ~uncounted.otherwise(_college_uncounted())).cast(pl.Int32)
    # college overtimes continue the last regulation period's count; a pro period is its own
    fper = pl.when(pro).then(pl.col("_period")).otherwise(pl.min_horizontal("_period", "_reg_periods"))
    n = counted.cum_sum().over(_G, fper, "_team", order_by="_ord")
    late = (pl.col("_sec") <= PRO_LAST_TWO_SECONDS).fill_null(False)
    n_late = (counted * late.cast(pl.Int32)).cum_sum().over(_G, "_period", "_team", order_by="_ord")
    overtime = pl.col("_period") > pl.col("_reg_periods")
    # a pro game in halves: the 2002 release never marks an overtime's 4th foul PN (only the last-two-minute rule)
    limit = (
        pl.when(pro & overtime & (pl.col("_reg_periods") != 2))
        .then(PRO_PENALTY_FOULS - 1)
        .when(pro)
        .then(PRO_PENALTY_FOULS)
        .when(pl.col("_reg_periods") == 4)
        .then(COLLEGE_QUARTER_FOULS)
        .otherwise(COLLEGE_BONUS_FOULS)
    )
    penalty = (n >= limit) | (pro & (n_late >= 2))
    # unknown with no league, no regulation (no first-period clock) or, for the penalty, no clock on the foul
    known = foul & pro.is_not_null() & pl.col("_reg_periods").is_not_null()
    return [
        pl.when(known).then(n).alias("team_fouls_period"),
        pl.when(known & pl.col("_sec").is_not_null()).then(penalty).alias("in_penalty"),
    ]


def _late_fouls(ev: pl.DataFrame) -> pl.DataFrame:
    """``is_foul_to_give`` / ``is_intentional_foul``."""
    pro = pl.col("_pro")
    defensive = (
        _true("is_foul")
        & pl.col("foul_class").is_in(_NON_SHOOTING).fill_null(False)
        & (pl.col("_team") != pl.col("_offense")).fill_null(False)
    )
    # a pro game in halves (the WNBA through 2005) had the college clock
    shot_clock = pl.coalesce(
        pl.col("_shot_clock"),
        pl.when(pro & (pl.col("_reg_periods") != 2)).then(SHOT_CLOCK[True]).otherwise(SHOT_CLOCK[False]),
    )
    spendable = pl.col("foul_class").is_in(_GIVE).fill_null(False)
    give = defensive & spendable & (pl.col("in_penalty") == False) & (pl.col("_sec") <= shot_clock)
    # the fouling team's margin before the play
    lead = (pl.col("_home_score") - pl.col("_away_score")).forward_fill().shift(1).over(_G, order_by="_ord")
    own = pl.when(pl.col("_team") == pl.col("_home_team")).then(lead).otherwise(-lead)
    late = (pl.col("_period") >= pl.col("_reg_periods")) & (pl.col("_sec") <= INTENTIONAL_SECONDS)
    intentional = defensive & late & own.fill_null(0).is_between(-INTENTIONAL_MARGIN, -1)
    # unknown without a clock or regulation, and (intentional) without a scoring row to tell the home team
    timed = pl.col("_sec").is_not_null() & pl.col("_reg_periods").is_not_null()
    sided = timed & pl.col("_home_team").is_not_null()
    return ev.with_columns(
        pl.when(timed & pro.is_not_null()).then(give.fill_null(False)).alias("is_foul_to_give"),
        pl.when(sided).then(intentional.fill_null(False)).alias("is_intentional_foul"),
    )


def _possession_flags(ev: pl.DataFrame) -> pl.DataFrame:
    """``two_for_one``, ``is_transition`` and ``is_garbage_time``: one value per possession, on all its rows."""
    pro = pl.col("_pro")
    poss = (_G, "_poss")
    fga_sec = pl.when(_true("is_field_goal")).then(pl.col("_sec"))
    first_shot = fga_sec.drop_nulls().first().over(*poss, order_by="_ord")
    end = pl.col("_sec").last().over(*poss, order_by="_ord")
    # the change clock: the previous possession's last row, in the same period (the NBA rule's, which its window
    # was calibrated on); a period's first possession counts from its own first row
    # transition's: that possession's last play, as a substitution or a foul logged after it moves no ball
    play = pl.any_horizontal(_true(c) for c in _PLAYS if c in ev.columns)
    if "ft_kind" in ev.columns:  # a technical free throw hands nothing over
        play &= (pl.col("ft_kind") != "technical").fill_null(True)
    ends = (
        ev.filter(pl.col("_poss").is_not_null())
        .group_by(*poss)
        .agg(
            pl.col("_ord").min().alias("_first"),
            pl.col("_period").first(),
            pl.col("_sec").sort_by("_ord").last().alias("_end"),
            pl.col("_sec").sort_by("_ord").first().alias("_own"),
            pl.when(play).then(pl.col("_sec")).sort_by("_ord").drop_nulls().last().alias("_last_play"),
            (_true("is_rebound") & (pl.col("possession_start_type") == "after_def_rebound"))
            .sort_by("_ord")
            .first()
            .alias("_opens_on_rebound"),
        )
        .with_columns(pl.coalesce("_last_play", "_end").alias("_last_play"))
        .with_columns(
            pl.when(pl.col("_period").shift(1).over(_G, order_by="_first") == pl.col("_period"))
            .then(pl.col(c).shift(1).over(_G, order_by="_first"))
            .otherwise(pl.col("_own"))
            .alias(name)
            for c, name in (("_end", "_change"), ("_last_play", "_handed"))
        )
        # a possession that opens on the rebound that won it: no row before it came after the hand-over
        .with_columns(pl.when("_opens_on_rebound").then("_change").otherwise("_handed").alias("_handed"))
        .select(*poss, "_change", "_handed")
    )
    ev = ev.join(ends, on=list(poss), how="left", maintain_order="left")
    change = pl.col("_change")
    lo, hi = TWO_FOR_ONE_WINDOW
    tfo = (
        pl.when(~(pro & (pl.col("_reg_periods") == 4)).fill_null(False))
        .then(None)
        .when(~((change > lo) & (change <= hi)).fill_null(False))
        .then(None)
        .when((first_shot >= TWO_FOR_ONE_GO_FLOOR).fill_null(False))
        .then(pl.lit("went"))
        .when((end <= TWO_FOR_ONE_SHOT_CLOCK).fill_null(False))
        .then(pl.lit("held"))
        .otherwise(pl.lit("other"))
    )
    window = pl.when(pro).then(TRANSITION_SECONDS[True]).otherwise(TRANSITION_SECONDS[False])
    # a timeout before the first shot is a stoppage: never transition
    live = pl.col("possession_start_type").is_in(_TRANSITION_STARTS) & (pl.col("is_ato") == False)
    transition = live & (pl.col("_handed") - first_shot <= window).fill_null(False)
    margin = (pl.col("_home_score") - pl.col("_away_score")).forward_fill().over(_G, order_by="_ord").abs()
    last_reg = pl.col("_period") == pl.col("_reg_periods")
    band = pl.any_horizontal(
        last_reg & (pl.col("_sec") <= left) & (margin >= floor) for left, floor in GARBAGE_TIME_BANDS
    ) | ((pl.col("_period") > pl.col("_reg_periods")) & (margin >= min(b[1] for b in GARBAGE_TIME_BANDS)))
    in_poss = pl.col("_poss").is_not_null()
    return ev.with_columns(
        pl.when(in_poss).then(tfo).alias("two_for_one"),
        pl.when(in_poss & pro.is_not_null()).then(transition).alias("is_transition"),
        pl.when(in_poss).then(band.fill_null(False).any().over(*poss)).alias("is_garbage_time"),
    )


def game_state(ev: pl.DataFrame) -> pl.DataFrame:
    """:data:`GAME_STATE_SCHEMA` on possession-context rows (the module docstring defines each column).

    Args:
        ev: :func:`~sportsdataverse._basketball_possession_context.possession_context`'s working frame:
            the canonical columns with ``_offense``, ``_pro``, ``_reg_periods``, ``possession_start_type`` and
            ``is_ato``, the descriptors (``is_foul``, ``foul_class``, ``is_field_goal``, ``is_made_shot``), and
            optionally ``_tech_class`` (stats.ncaa.org's technical class) and ``_shot_clock`` (seconds, when the
            league and season set it apart from :data:`SHOT_CLOCK`).

    Returns:
        ``ev`` with the columns added.
    """
    if "_tech_class" not in ev.columns:
        ev = ev.with_columns(pl.lit(None, dtype=pl.String).alias("_tech_class"))
    if "_shot_clock" not in ev.columns:
        ev = ev.with_columns(pl.lit(None, dtype=pl.Float64).alias("_shot_clock"))
    # the home team: the side whose score moves on its own made shots (the first scoring row tells)
    # v3 scores only the scoring rows, so fill forward first
    home_score = pl.col("_home_score").cast(pl.Int64).forward_fill().over(_G, order_by="_ord").fill_null(0)
    pts = home_score - home_score.shift(1).over(_G, order_by="_ord")
    home = pl.when((pts > 0) & _true("is_made_shot")).then(pl.col("_team")).drop_nulls().first().over(_G)
    ev = ev.with_columns(home.alias("_home_team")).with_columns(_fouls())
    return _possession_flags(_late_fouls(ev))


def infer_foul_class(ev: pl.DataFrame) -> pl.DataFrame:
    """Fill ``foul_class`` / ``is_shooting_foul`` / ``is_offensive_foul`` on foul rows that have no class.

    ESPN's college text ("Foul on X.") names no class, and logs no shot for a fouled miss. A foul whose player
    turns the ball over at its clock, before the other team's next free throw, is ``offensive``. One the other team's regular free throws follow, within
    ``FT_TRIP_GAP`` seconds, is ``shooting`` when that team's field-goal attempt at the foul's clock comes before
    it, or when the fouling team is short of the bonus (only a shooting foul gives free throws there);
    any other is ``personal`` (a bonus foul, a common foul, or a shooting foul on an unlogged miss in the
    bonus, which the text cannot tell apart). Classed rows are left alone.

    Args:
        ev: Canonical rows (``game_id``, ``_ord``, ``_period``, ``_sec``, ``_team``, optionally ``_player``, the
            fouler / turnover player, and ``_pro``) with ``is_foul``, ``is_turnover``, ``is_field_goal``,
            ``is_free_throw``, ``ft_kind`` and the three filled columns.

    Returns:
        ``ev`` with the three columns filled where ``foul_class`` was null on a foul row.
    """
    from sportsdataverse._basketball_possession_context import FT_TRIP_GAP, _period_lengths

    who = "_player" if "_player" in ev.columns else "_team"
    added = [] if "_tech_class" in ev.columns else ["_tech_class"]
    ev = ev.with_columns(pl.lit(None, dtype=pl.String).alias(c) for c in added)
    clock = (_G, "_period", "_sec")
    _, reg_n = _period_lengths()
    ev = ev.with_columns(reg_n.alias("_reg"))
    # the fouler's own turnover at the clock, logged before the next free throw (a later one is another play)
    tov_ord = pl.when(_true("is_turnover")).then(pl.col("_ord")).min().over(*clock, who)
    # the other team's field-goal attempt at the foul's clock, at or before the foul in play order
    fga = _true("is_field_goal").cast(pl.Int32)
    before = fga.cum_sum().over(*clock, order_by="_ord") - fga.cum_sum().over(*clock, "_team", order_by="_ord")
    regular_ft = _true("is_free_throw") & (pl.col("ft_kind").fill_null("regular") == "regular")
    nxt = (
        pl.when(regular_ft)
        .then(pl.struct("_team", "_period", "_sec", "_ord"))
        .backward_fill()
        .over(_G, order_by="_ord")
    )
    fts_follow = (
        (nxt.struct.field("_team") != pl.col("_team"))
        & (nxt.struct.field("_period") == pl.col("_period"))
        & ((pl.col("_sec") - nxt.struct.field("_sec")) <= FT_TRIP_GAP)
    ).fill_null(False)
    # the fouling team's fouls (technicals aside) in the half / quarter, this one included: below the bonus,
    # free throws come from a shooting foul only
    counted = (_true("is_foul") & ~_college_uncounted()).cast(pl.Int32)
    pro = pl.col("_pro").fill_null(False) if "_pro" in ev.columns else pl.lit(False)
    fper = pl.when(pro).then(pl.col("_period")).otherwise(pl.min_horizontal("_period", "_reg"))
    n = counted.cum_sum().over(_G, fper, "_team", order_by="_ord")
    limit = pl.when(pro | (pl.col("_reg") == 4)).then(COLLEGE_QUARTER_FOULS).otherwise(COLLEGE_BONUS_FOULS)
    own_turnover = tov_ord.is_not_null() & (~fts_follow | (tov_ord < nxt.struct.field("_ord"))).fill_null(True)
    inferred = (
        pl.when(own_turnover)
        .then(pl.lit("offensive"))
        .when(fts_follow & ((before > 0) | (n < limit)))
        .then(pl.lit("shooting"))
        .otherwise(pl.lit("personal"))
    )
    fill = _true("is_foul") & pl.col("foul_class").is_null()
    out = ev.with_columns(fill.alias("_fill"), inferred.alias("_inferred"))
    filled = pl.col("_fill")
    return out.with_columns(
        pl.when(filled).then(pl.col("_inferred")).otherwise(pl.col("foul_class")).alias("foul_class"),
        pl.when(filled)
        .then(pl.col("_inferred") == "shooting")
        .otherwise(pl.col("is_shooting_foul"))
        .alias("is_shooting_foul"),
        pl.when(filled)
        .then(pl.col("_inferred") == "offensive")
        .otherwise(pl.col("is_offensive_foul"))
        .alias("is_offensive_foul"),
    ).drop("_fill", "_inferred", "_reg", *added)
