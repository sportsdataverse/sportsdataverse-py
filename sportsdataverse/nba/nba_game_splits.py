# sportsdataverse/nba/nba_game_splits.py
"""Game situational splits for one NBA, WNBA, men's or women's college basketball game (BB-D31).

:func:`team_game_splits` and :func:`player_game_splits` count from the ESPN play-by-play in the
hoopR / wehoop ``load_<league>_pbp`` schema after
:func:`~sportsdataverse.nba.nba_game_page.shot_coordinates`, so they work on a game in progress;
:func:`~sportsdataverse.nba.nba_game_page.game_page_tables` (and so ``game_page_frames``, the live
Game on Paper processor) returns both.

Definitions:

* **Possession** -- counted, not estimated. A field-goal attempt, a free throw, a
  turnover or a rebound names the offense (a defensive rebound is the new offense's first play; a play before
  its period's first such play belongs to no possession), and a possession
  runs until the next such play is the other team's or the period ends (in a college game that lists no turnovers,
  also until the side's own basket when it plays on at a later clock; such a possession's length then includes the
  other side's unlisted one). On the test fixtures the
  count runs 0.95-1.01 of the box estimate (FGA - ORB + TOV + 0.44 FTA) in the pros and 0.99-1.05 in
  college, where 0.44 undercounts the one-and-one trips. A technical free throw neither starts nor
  ends a possession; its points land in ``non_possession_points`` when the shooting team was on
  defense. ESPN's college feed has no technical marker on its free throws, so a college technical
  counts as a possession of the shooting team. A possession's points are the rises of the offense's
  kept score on its plays (its highest score so far, capped at the highest it reaches later), so a
  stale row that dips the running score and the row that restores it add nothing, and a score the
  side never gets back to is taken off where it was scored; a stretch the feed wrote with the sides
  swapped is put back first. ``points`` is the last running score.
* **Transition** -- the possession started live (after a made shot, a defensive rebound or a steal;
  not a period's first) and took its first field-goal attempt within
  :data:`TRANSITION_WINDOW_SECONDS` of the change of possession, with no timeout in between.
  **Half-court** is every other possession.
* **Second chance** -- the possession had an offensive rebound, team rebounds included, but not the
  dead-ball one between two free throws of a trip, one after a technical free throw, or one with no
  time left. **First chance** is every other possession. ``second_chance_pts`` is the whole
  possession's points (before the rebound too); for the points after the rebound use ``sc_pts``.
* **Second-chance stats** -- the ``sc_*`` columns are
  :func:`~sportsdataverse.nba.nba_second_chance.team_second_chance_box`' and
  :func:`~sportsdataverse.nba.nba_second_chance.player_second_chance_box`': the offense's plays after
  its first offensive rebound of the possession. Like every split here they read the plays in the order
  given, so sort them first where a game has a corrected order (``order_index``); the box functions sort each
  game themselves, by ``order_index`` where every play has one, else by ``game_play_number``.
* **Live turnover** -- a steal is credited on it: in the turnover's text, or (college) a ``Steal``
  play by the other team beside it within :data:`STEAL_GAP_SECONDS`. A steal listed without its turnover
  (some college games of 2005-06 to 2008-09) is not counted here, though the play-by-play's
  ``possession_start_type`` reads it. ``pts_off_live_tov`` /
  ``pts_off_dead_tov`` are the points a team scored on possessions started by the opponent's live /
  dead turnovers.
* **Shot zones** -- ``rim`` is a two under 4 feet (play coordinates), ``mid`` any other located two,
  ``corner3`` a three at or below 8.75 feet above the rim's line (``y_legacy`` 87.5) and
  ``above_break3`` any other located three; plays without a location count as ``fg2_unlocated`` /
  ``fg3_unlocated``. A made three is one that scored 3. A miss is one when its text says "three point",
  else by ``points_attempted``, and without that value, or with 0 (older captures, and most NBA shots of
  2020-21 to 2023-24), by the location (24 feet or more in the text, 22 feet or more to the side, or 23.75
  out), unless the text means a two (a "jumper" from under 25 feet, a plain "pullup jump
  shot", a layup, a dunk, a hook or a tip).
  ``layup_dunk`` is any shot whose play type names a layup or a dunk, and
  an assisted make is one whose text credits an assist. A missed heave (ESPN's "Heave Jump Shot")
  is left out of every shot count, as the official box leaves it out of FGA and 3PA; it still names
  the offense of its possession.

Each split pair partitions the team's possessions and their points: ``transition`` + ``half_court``
and ``second_chance`` + ``first_chance`` add up to ``possessions`` and to ``points -
non_possession_points``; ``rim + mid + fg2_unlocated + fg3 = fga`` and ``corner3 + above_break3 +
fg3_unlocated = fg3``.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._common.game_flow import _runs, _states
from sportsdataverse._common.game_story import drop_rows_without_game_id
from sportsdataverse.nba.nba_game_page import (
    _REGULATION_MINUTES,
    _box_season,
    _period_clock,
    _ratio,
    _resolve_league,
    game_regulation_periods,
)
from sportsdataverse.nba.nba_play_context_constants import CORNER_THREE_MAX_Y, RIM_DISTANCE_FT
from sportsdataverse.nba.nba_possession_flags import TRANSITION_SECONDS

__all__ = [
    "STEAL_GAP_SECONDS",
    "TRANSITION_WINDOW_SECONDS",
    "player_game_splits",
    "team_game_splits",
]

#: The first-shot window of a transition possession: BB-D7's 8 seconds for the pros, the college
#: possession release's (bigballR's) 10 seconds for men's and women's college basketball.
TRANSITION_WINDOW_SECONDS: dict[str, float] = {
    "nba": TRANSITION_SECONDS,
    "wnba": TRANSITION_SECONDS,
    "mbb": 10.0,
    "wbb": 10.0,
}
#: A college ``Steal`` play this many seconds or less from its turnover marks it live (2013-14 WBB
#: logs the steal one to two seconds after the turnover).
STEAL_GAP_SECONDS: float = 3.0
#: How a possession started: live after a ``made_shot``, a ``def_rebound`` or a ``live_turnover``,
#: dead after a ``dead_turnover``, at a ``period_start``, or ``other``. Only the first three can be transition.
_LIVE_STARTS: tuple[str, ...] = ("made_shot", "def_rebound", "live_turnover")
_FAMILIES: tuple[str, ...] = ("transition", "half_court", "second_chance", "first_chance")
_ZONES: tuple[str, ...] = (
    "rim",
    "mid",
    "fg2_unlocated",
    "fg3",
    "corner3",
    "above_break3",
    "fg3_unlocated",
    "layup_dunk",
)

#: The second-chance counts of a player row (:mod:`sportsdataverse.nba.nba_second_chance`), in column order.
_SC_COUNTS: tuple[str, ...] = (
    "sc_fga",
    "sc_fgm",
    "sc_fg3a",
    "sc_fg3m",
    "sc_fta",
    "sc_ftm",
    "sc_fg_pts",
    "sc_ft_pts",
    "sc_pts",
    "sc_ast",
)
#: the second-chance columns a team row carries after its ids (``team_second_chance_box``'s)
_SC_TEAM_SCHEMA: dict[str, pl.DataType] = {
    **dict.fromkeys(("sc_poss", *_SC_COUNTS, "sc_pts_unattributed"), pl.Int64),
    **dict.fromkeys(("sc_fg_pct", "sc_fg3_pct", "sc_ft_pct", "sc_ppp"), pl.Float64),
    **{f"opp_{c}": pl.Int64 for c in ("sc_poss", *_SC_COUNTS)},
    **dict.fromkeys(("opp_sc_fg_pct", "opp_sc_ppp"), pl.Float64),
}
#: the second-chance columns a player row carries after its ids (``player_second_chance_box``'s)
_SC_PLAYER_SCHEMA: dict[str, pl.DataType] = {**dict.fromkeys(_SC_COUNTS, pl.Int64), "sc_fg_pct": pl.Float64}

_TEAM_SPLITS_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int32,
    "team_id": pl.Int32,
    "points": pl.Int64,
    "possessions": pl.Int64,
    "ppp": pl.Float64,
    "non_possession_points": pl.Int64,
    "avg_possession_seconds": pl.Float64,
    **{
        f"{family}_{m}": dt
        for family in _FAMILIES
        for m, dt in (("poss", pl.Int64), ("pts", pl.Int64), ("ppp", pl.Float64))
    },
    "tov": pl.Int64,
    "live_tov": pl.Int64,
    "dead_tov": pl.Int64,
    "tov_pct": pl.Float64,
    "pts_off_live_tov": pl.Int64,
    "pts_off_dead_tov": pl.Int64,
    "fga": pl.Int64,
    "fgm": pl.Int64,
    **{
        f"{zone}_{m}": dt for zone in _ZONES for m, dt in (("fga", pl.Int64), ("fgm", pl.Int64), ("fg_pct", pl.Float64))
    },
    "rim_rate": pl.Float64,
    "fg3a_rate": pl.Float64,
    "avg_fg2_distance": pl.Float64,
    "assisted_fgm": pl.Int64,
    "assisted_share": pl.Float64,
    "fta": pl.Int64,
    "ftm": pl.Int64,
    "ft_rate": pl.Float64,
    "bench_points": pl.Int64,
    "largest_lead": pl.Int64,
    "max_run": pl.Int64,
    **_SC_TEAM_SCHEMA,
}
_PLAYER_SPLITS_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int32,
    "athlete_id": pl.Int32,
    "team_id": pl.Int32,
    "minutes": pl.Float64,
    "est_possessions": pl.Float64,
    "points": pl.Int64,
    "fga": pl.Int64,
    "fgm": pl.Int64,
    "assisted_fgm": pl.Int64,
    "assisted_share": pl.Float64,
    "rim_fga": pl.Int64,
    "rim_fgm": pl.Int64,
    "rim_assisted_fgm": pl.Int64,
    "rim_assisted_share": pl.Float64,
    "fg3a": pl.Int64,
    "fg3m": pl.Int64,
    "fg3_assisted_fgm": pl.Int64,
    "fg3_assisted_share": pl.Float64,
    "assists": pl.Int64,
    "rebounds": pl.Int64,
    "tov": pl.Int64,
    "live_tov": pl.Int64,
    **{f"{m}_per100": pl.Float64 for m in ("pts", "ast", "reb", "tov")},
    **_SC_PLAYER_SCHEMA,
}


def _shot_kind() -> pl.Expr:
    """``"fga"``, ``"ft"``, ``"tech"`` (a technical free throw) or null, from the ``_flags`` columns."""
    return (
        pl.when(pl.col("_fga"))
        .then(pl.lit("fga"))
        .when(pl.col("_tech"))
        .then(pl.lit("tech"))
        .when(pl.col("_ft"))
        .then(pl.lit("ft"))
    )


def _three(pbp: pl.DataFrame) -> pl.Expr:
    """A three: what a made basket scored, else "three point" in the text, ``points_attempted``, or the location.

    A made basket with a ``score_value`` of 2 or 3 is that. ESPN left ``points_attempted`` null (some 0) on most NBA
    shots of 2020-21 to 2023-24, so it is read play by play, and a 0 is no value. A miss without it is a three when
    the text says "three point", or when the text does not say what the shot was ("misses 25-foot step back
    jumpshot", or nothing) and gives 24 feet or more, or the shot sits 22 feet or more to the side or 23.75 feet or
    more out (past every league's arc) but under 70. Text that means a two (``says_two``) settles it whatever the
    spot, as some 2001-02 games have their shots placed wrong.
    """
    from sportsdataverse._basketball_pbp_flags import SAYS_THREE, says_two

    txt = pl.col("text").fill_null("")
    told = txt.str.contains(r"\b(2[4-9]|[3-9]\d)-foot")
    if {"x_legacy", "y_legacy"} <= set(pbp.columns):
        x, y = pl.col("x_legacy").cast(pl.Float64), pl.col("y_legacy").cast(pl.Float64)
        # 70 feet out or more is a shot placed at the wrong basket (college layups sit 73 to 84 feet out)
        told |= (((x.abs() >= 220.0) | ((x**2 + y**2).sqrt() >= 237.5)) & (y < 700.0)).fill_null(False)
    told &= ~says_two(txt)
    if "points_attempted" in pbp.columns:
        value = pl.col("points_attempted").cast(pl.Float64, strict=False)
        told = pl.when(value.is_in([2.0, 3.0])).then(value == 3).otherwise(told)
    three = txt.str.contains(SAYS_THREE) | told
    if {"scoring_play", "score_value"} <= set(pbp.columns):
        scored = pl.col("score_value").cast(pl.Float64, strict=False)
        three = pl.when((pl.col("scoring_play") == True) & scored.is_in([2.0, 3.0])).then(scored == 3).otherwise(three)
    return three


def _scored_two(pbp: pl.DataFrame) -> pl.Expr:
    """A made three whose own row puts two points on its side and none on the other's (``_hs`` / ``_as``).

    ESPN's value and text stay a three when a review makes it a two, and the box score has the two
    (:mod:`sportsdataverse._common.basketball_season_stats` counts them the same way). The ``_dh`` / ``_da`` rises
    are no guide here: :func:`_score_rise` takes a point the score never keeps off a later basket, so a real three
    can rise by two (WNBA 320922009, where a row in the first quarter reads one point too many).
    """
    if "score_value" not in pbp.columns:
        return pl.lit(False)
    home = pl.col("_team").cast(pl.Int64) == pl.col("home_team_id").cast(pl.Int64)
    rise = {s: pl.col(s) - pl.col(s).shift(1, fill_value=0) for s in ("_hs", "_as")}
    own, other = (pl.when(home).then(rise[a]).otherwise(rise[b]) for a, b in (("_hs", "_as"), ("_as", "_hs")))
    return (pl.col("_made") & (pl.col("score_value") == 3) & (own == 2) & (other == 0)).fill_null(False)


def _flags(pbp: pl.DataFrame) -> pl.DataFrame:
    """Every play with its event flags (``_fga``, ``_ft``, ``_tov``, ...) and its points per side (``_dh`` / ``_da``).

    The points are :func:`_score_rise` of the forward-filled running score (``_hs`` / ``_as``) of one game, after
    :func:`_unswapped` puts a stretch the feed wrote with the sides swapped back on its own side. The event is
    the descriptors' (``with_flags``): the text's, else the type's, so a foul typed "Foul Turnover" ("Foul on X",
    college through 2013) is no turnover and names no offense.
    """
    from sportsdataverse._basketball_pbp_flags import HEAVE, _names_stealer
    from sportsdataverse._espn_basketball_roles import with_flags

    pbp.get_column("shooting_play")  # required (with_flags reads a missing one as False)
    tt, txt = pl.col("type_text").fill_null(""), pl.col("text").fill_null("")
    columns = pbp.columns
    pbp, event = with_flags(pbp)
    fga, is_ft = event["fga"], event["ft"]
    made = event["made"] | (is_ft & pl.col("scoring_play").fill_null(False))
    clk, per, team = pl.col("_clk"), pl.col("period_number"), pl.col("team_id")
    steal = event["steal_row"]  # college logs the steal as its own play beside the turnover

    def beside(n: int) -> pl.Expr:
        near = (clk.shift(n) - clk).abs() <= STEAL_GAP_SECONDS
        return steal.shift(n) & near & (per.shift(n) == per) & (team.shift(n) != team)

    rows = pbp.with_row_index("_i").with_columns(
        _period_clock(pbp).alias("_clk"),
        team.cast(pl.Int32).alias("_team"),
        *[
            pl.col(c).forward_fill().fill_null(0).cast(pl.Int64).alias(a)
            for c, a in (("home_score", "_hs"), ("away_score", "_as"))
        ],
    )
    return (
        rows.with_columns(*_unswapped())
        .with_columns(
            fga.alias("_fga"),
            # the official box (NBA's heave rule) charges no attempt for a missed end-of-period heave
            (fga & (tt.str.contains(HEAVE) | txt.str.contains(HEAVE)) & ~made).alias("_heave_miss"),
            (fga & _three(pbp)).alias("_three"),
            is_ft.alias("_ft"),
            (is_ft & (tt.str.contains("(?i)technical") | txt.str.contains("(?i)technical"))).alias("_tech"),
            made.alias("_made"),
            event["tov"].alias("_tov"),
            event["rebound"].alias("_reb"),
            (_names_stealer() | (beside(1) | beside(-1)).fill_null(False)).alias("_stolen"),
            tt.str.contains("(?i)time ?out").cast(pl.Int64).cum_sum().alias("_timeouts"),
            _score_rise("_hs").alias("_dh"),
            _score_rise("_as").alias("_da"),
        )
        .with_columns(pl.col("_three") & ~_scored_two(pbp))
        .drop([c for c in pbp.columns if c not in columns])
    )


#: the least gap between the sides' scores that :func:`_unswapped` reads as a switch (one play adds at most 3)
_SWAP_GAP = 4


def _unswapped() -> list[pl.Expr]:
    """``_hs`` / ``_as`` with every stretch the feed wrote with the sides swapped put back.

    Some college feeds carry each team's score in the other's column for a stretch, then switch at one row
    (MBB 401824858: 5-10 then 10-5, 401829458: 9-21 then 21-9). A row whose two scores are the previous row's
    exchanged is a switch when they differ by more than one play can add (:data:`_SWAP_GAP` or more): a score
    of up to three beside a stale row of the other side can exchange them too (NBA 401810087: 73-75, a dunk
    and a stale row, 75-73). The last stretch is taken as right (it ends on the final score). A stretch with an
    odd number of switches after it is swapped back only when its own scoring plays say so: more of them raise
    the other team's column than the scorer's (so a missed switch into a stretch never flips the rows before it
    that were right).
    """
    h, a = pl.col("_hs"), pl.col("_as")
    switch = ((h == a.shift(1)) & (a == h.shift(1)) & ((h - a).abs() >= _SWAP_GAP)).fill_null(False).cast(pl.Int64)
    after = switch.reverse().cum_sum().reverse() - switch  # the switches after the row; constant on a stretch
    up_h, up_a = (h.diff() > 0).fill_null(False), (a.diff() > 0).fill_null(False)
    scored = pl.col("scoring_play").fill_null(False) == True
    team = pl.col("team_id").cast(pl.Int64, strict=False)
    by_home, by_away = (
        scored & (team == pl.col("home_team_id").cast(pl.Int64)),
        scored & (team == pl.col("away_team_id").cast(pl.Int64)),
    )
    wrong = ((by_home & up_a & ~up_h) | (by_away & up_h & ~up_a)).fill_null(False).cast(pl.Int64)
    right = ((by_home & up_h & ~up_a) | (by_away & up_a & ~up_h)).fill_null(False).cast(pl.Int64)
    flip = (after % 2 == 1) & (wrong.sum().over(after) > right.sum().over(after))
    return [pl.when(flip).then(a).otherwise(h).alias("_hs"), pl.when(flip).then(h).otherwise(a).alias("_as")]


def _score_rise(score: str) -> pl.Expr:
    """A play's points for one side of one game: the rise of the side's level, the score it keeps.

    The level is the side's highest score so far, capped at the highest score it reaches on a later row (the
    last row keeps its own score), so it never falls and the rises add up to the last score. ESPN sometimes
    writes a row after a score with the pre-score total (a stale score) and restores it on a later row, often
    the other team's: the raw change gives the dip to the scoring possession and the restore to the next one,
    where the scorer's change is not read; the level ignores a dip the score recovers from. A score the side
    never gets back to (a rescinded free throw at the end, a three ruled a two) is taken off where it was
    scored: the level rises only to what the score keeps. A game whose score never falls gets its raw changes.
    The game story's second-chance count (:mod:`~sportsdataverse.nba.nba_second_chance`) reads the same
    ``_dh`` / ``_da``.
    """
    s = pl.col(score)
    later = s.reverse().cum_max().reverse().shift(-1)  # the highest score on a later row
    level = pl.min_horizontal(s.cum_max(), later.fill_null(s)).reverse().cum_min().reverse()
    return level - level.shift(1, fill_value=0)


def _final_points(rows: pl.DataFrame) -> tuple[int, int]:
    """Each side's points (home, away): the last running score, whatever its rises add up to."""
    return (int(rows["_hs"][-1]), int(rows["_as"][-1])) if rows.height else (0, 0)


#: field-goal attempts that make a game's plays enough to say its feed lists no turnovers
_FULL_GAME_SHOTS = 70
#: up to this many turnover rows with no text, or a timeout's ("Official TV Timeout."), are mistyped, not turnovers; a
#: full game that lists them has more
_MISTYPED_TURNOVERS = 5
#: a free throw this soon after its team's make is the make's own (and-ones, and trips the clock ran in)
_OWN_FREE_THROW_SECONDS = 8


def _unseen_turnover(rows: pl.DataFrame) -> pl.Expr:
    """On the offense-naming plays: the team scored just before, so it lost a possession the feed does not show.

    ESPN's college plays list no turnover through 2007-08 (and in part of 2008-09). When the other team turned the
    ball over between two of a side's baskets nothing said so, and the two possessions read as one. In 151 men's
    games of 2010-11, which list them, a turnover stood between a make and the same team's next shot on a later
    clock 97 times in 100. False on every play of a game that lists a turnover, is too short to tell or is played in
    quarters (three NBA games of 2001-02 list none, and the league's own count did not back the change there).

    A free throw at a technical foul's clock is passed over (``_at_tech``): those games call it a plain free throw,
    and after a technical the ball stays where it was, so the side's play before it decides. A foul's own trip at that
    clock cannot be told apart, so a turnover after one stays unseen; plays that never name a technical (the men's
    before 2007-08) keep the split.
    """
    halves = (rows["_clk"].max() or 0) > 900
    mistyped = pl.col("text").cast(pl.String).fill_null("").str.contains(r"(?i)^\s*(?:nan)?\s*$|timeout")
    listed = rows.filter(pl.col("_tov") & ~mistyped).height > 0 or rows["_tov"].sum() > _MISTYPED_TURNOVERS
    if not halves or listed or rows["_fga"].sum() < _FULL_GAME_SHOTS:
        return pl.lit(False)
    # plays of one side in a row: the play looked back to is this side's, with none of the other's between
    moved = [pl.col(c) != pl.col(c).shift(1) for c in ("_team", "period_number")]
    run = (moved[0] | moved[1]).fill_null(True).cum_sum()
    fields = ("_run", "_clk", "_made", "_fga", "_ft")
    before = pl.when(~pl.col("_at_tech")).then(pl.struct(run.alias("_run"), *fields[1:])).forward_fill().shift(1)
    last, clk, made, fga, ft = (before.struct.field(c) for c in fields)
    scored = made & (fga | ft) & (last == run) & ~pl.col("_at_tech")
    gone = clk - pl.col("_clk")
    later = gone > pl.when(pl.col("_ft")).then(_OWN_FREE_THROW_SECONDS).otherwise(0)
    # the same trip, its shots logged seconds apart: one shooter, and no foul between them
    shooter = pl.col("text").cast(pl.String).str.extract(r"(?i)^(.*?)\s+(?:made|missed)\b")
    trip = (
        pl.col("_ft")
        & pl.col("_ft").shift(1)
        & shooter.eq_missing(shooter.shift(1))
        & (pl.col("_fouls") == pl.col("_fouls").shift(1))
    )
    # a rebound listed as offensive is of a miss the feed has late or not at all, not of a new possession
    own_miss = pl.col("_reb") & pl.col("text").cast(pl.String).str.contains("(?i)offensive rebound").fill_null(False)
    return scored & later & ~trip & ~own_miss


def _split_events(pbp: pl.DataFrame) -> pl.DataFrame:
    """:func:`_flags` plus the possession each play belongs to (``_poss``), its start (``_new``) and ``_oreb``.

    Every play that does not name the offense (fouls, substitutions, timeouts, steals) belongs to the
    possession in progress in its period; a play before its period's first offense-naming play belongs to
    none (``_poss`` null), as a possession ends with its period.
    """
    home, away = int(pbp["home_team_id"][0]), int(pbp["away_team_id"][0])
    clk, per = pl.col("_clk"), pl.col("period_number")
    rows = _flags(pbp).with_columns(
        (
            (pl.col("_fga") | (pl.col("_ft") & ~pl.col("_tech")) | pl.col("_tov") | pl.col("_reb"))
            & pl.col("_team").is_in([home, away])
        ).alias("_off"),
        pl.col("text").cast(pl.String).str.contains(r"(?i)\bfoul\b").fill_null(False).cum_sum().alias("_fouls"),
        # a free throw that may be a technical's, though its own text does not say so
        (
            pl.col("_ft")
            & (pl.col("text").cast(pl.String).str.contains("(?i)technical") & ~pl.col("_ft")).any().over(per, clk)
        )
        .fill_null(False)
        .alias("_at_tech"),
        # the most recent shot before the play, and the next shot after it, with its clock
        _shot_kind().forward_fill().shift(1).alias("_prev_shot"),
        _shot_kind().backward_fill().shift(-1).alias("_next_shot"),
        pl.when(_shot_kind().is_not_null()).then(clk).backward_fill().shift(-1).alias("_next_shot_clk"),
    )
    ev = rows.filter(pl.col("_off")).with_columns(
        (
            ((pl.col("_team") != pl.col("_team").shift(1)) | (per != per.shift(1))).fill_null(True)
            | _unseen_turnover(rows).fill_null(False)
        ).alias("_new")
    )
    dead_ball = (
        (pl.col("_prev_shot") == "ft") & pl.col("_next_shot").is_in(["ft", "tech"]) & (pl.col("_next_shot_clk") == clk)
    ).fill_null(False)
    ev = ev.with_columns(
        pl.col("_new").cast(pl.Int64).cum_sum().alias("_poss"),
        (
            pl.col("_reb") & ~pl.col("_new") & (clk > 0) & (pl.col("_prev_shot") != "tech").fill_null(True) & ~dead_ball
        ).alias("_oreb"),
    )
    tagged = (
        rows.join_asof(ev.select("_i", "_poss", per.alias("_poss_per")), on="_i", strategy="backward")
        # an offense-naming play is its own possession's, whatever its period (null included)
        .with_columns(pl.when(pl.col("_off") | (pl.col("_poss_per") == per)).then(pl.col("_poss")).alias("_poss"))
        .drop("_poss_per")
    )
    return tagged.join(ev.select("_i", "_new", "_oreb"), on="_i", how="left", maintain_order="left").with_columns(
        pl.col("_new", "_oreb").fill_null(False), pl.lit(home).alias("_home"), pl.lit(away).alias("_away")
    )


def _start_type() -> pl.Expr:
    """How each possession (one row each, in order) started, from the previous possession's end."""
    same = (pl.col("period") == pl.col("period").shift(1)).fill_null(False)
    return (
        pl.when(~same)
        .then(pl.lit("period_start"))
        .when(pl.col("_starts_on_reb"))
        .then(pl.lit("def_rebound"))
        # the side's own possession before it: the turnover between them is not in the feed (_unseen_turnover)
        .when(pl.col("offense") == pl.col("offense").shift(1))
        .then(pl.lit("other"))
        .when(pl.col("_ends_made").shift(1))
        .then(pl.lit("made_shot"))
        .when(pl.col("_ends_live_tov").shift(1))
        .then(pl.lit("live_turnover"))
        .when(pl.col("_ends_tov").shift(1))
        .then(pl.lit("dead_turnover"))
        .otherwise(pl.lit("other"))
    )


def _possessions(rows: pl.DataFrame, lg: str, reg: int) -> pl.DataFrame:
    """One row per possession: offense, start type, transition, second chance, points, length."""
    poss = (
        rows.filter(pl.col("_off"))
        .group_by("_poss", maintain_order=True)
        .agg(
            pl.col("period_number").first().alias("period"),
            pl.col("_team").first().alias("offense"),
            pl.col("_reb").first().alias("_starts_on_reb"),
            pl.col("_i").last().alias("_last_i"),
            pl.col("_clk").last().alias("_end_clk"),
            (pl.col("_made") & (pl.col("_fga") | pl.col("_ft"))).last().alias("_ends_made"),
            pl.col("_tov").last().alias("_ends_tov"),
            (pl.col("_tov") & pl.col("_stolen")).last().alias("_ends_live_tov"),
            pl.col("_i").filter(pl.col("_fga")).first().alias("_shot_i"),
            pl.col("_clk").filter(pl.col("_fga")).first().alias("_shot_clk"),
            pl.col("_oreb").any().alias("second_chance"),
        )
        .sort("_poss")
    )
    same = (pl.col("period") == pl.col("period").shift(1)).fill_null(False)
    period_secs = pl.when(pl.col("period") <= reg).then(pl.lit(60.0 * _REGULATION_MINUTES[lg] / reg)).otherwise(300.0)
    poss = poss.with_columns(
        _start_type().alias("start_type"),
        pl.when(same).then(pl.col("_end_clk").shift(1)).otherwise(period_secs).alias("_start_clk"),
        pl.col("_last_i").shift(1).alias("_prev_i"),
    )
    # a timeout between the change of possession and the first shot is a set play, not transition
    timeouts = rows["_timeouts"]
    stopped = [
        s is not None and p is not None and timeouts[s] > timeouts[p]
        for s, p in zip(poss["_shot_i"].to_list(), poss["_prev_i"].to_list(), strict=True)
    ]
    own = pl.when(pl.col("offense") == pl.col("_home")).then(pl.col("_dh")).otherwise(pl.col("_da"))
    pts = (
        rows.filter(pl.col("_poss").is_not_null())
        .join(poss.select("_poss", "offense"), on="_poss")
        .group_by("_poss")
        .agg(own.sum().alias("pts"))
    )
    window = TRANSITION_WINDOW_SECONDS[lg]
    quick = ((pl.col("_start_clk") - pl.col("_shot_clk")) <= window).fill_null(False)
    return (
        poss.with_columns(pl.Series("_stopped", stopped, dtype=pl.Boolean))
        .join(pts, on="_poss", how="left", maintain_order="left")
        .with_columns(
            (pl.col("start_type").is_in(_LIVE_STARTS) & quick & ~pl.col("_stopped")).alias("transition"),
            (pl.col("_start_clk") - pl.col("_end_clk")).clip(lower_bound=0.0).alias("seconds"),
            pl.col("pts").fill_null(0),
        )
    )


def _zone_counts(shots: pl.DataFrame, by: list[str]) -> pl.DataFrame:
    """FGA / FGM by zone, assisted makes, and the mean located-two distance, per ``by`` group."""
    dist = (pl.col("x_legacy") ** 2 + pl.col("y_legacy") ** 2).sqrt() / 10.0
    three, made = pl.col("_three"), pl.col("_made")
    located = pl.col("x_legacy").is_not_null() & pl.col("y_legacy").is_not_null()
    assisted = made & pl.col("text").fill_null("").str.contains("(?i)assist")
    zones = {
        "rim": ~three & located & (dist < RIM_DISTANCE_FT),
        "mid": ~three & located & (dist >= RIM_DISTANCE_FT),
        "fg2_unlocated": ~three & ~located,
        "fg3": three,
        "corner3": three & located & (pl.col("y_legacy") <= CORNER_THREE_MAX_Y),
        "above_break3": three & located & (pl.col("y_legacy") > CORNER_THREE_MAX_Y),
        "fg3_unlocated": three & ~located,
        "layup_dunk": pl.col("type_text").fill_null("").str.contains("(?i)lay ?up|dunk"),
    }
    return shots.group_by(by).agg(
        pl.len().cast(pl.Int64).alias("fga"),
        made.sum().cast(pl.Int64).alias("fgm"),
        *[m.sum().cast(pl.Int64).alias(f"{z}_fga") for z, m in zones.items()],
        *[(m & made).sum().cast(pl.Int64).alias(f"{z}_fgm") for z, m in zones.items()],
        assisted.sum().cast(pl.Int64).alias("assisted_fgm"),
        dist.filter(~three & located).mean().alias("avg_fg2_distance"),
        *[(assisted & zones[z]).sum().cast(pl.Int64).alias(f"{z}_assisted_fgm") for z in ("rim", "fg3")],
    )


def _offense_rows(poss: pl.DataFrame) -> pl.DataFrame:
    """Per offense team: possessions, possession points, length, the four families, points off turnovers."""

    def family(name: str, mask: pl.Expr) -> list[pl.Expr]:
        return [
            mask.sum().cast(pl.Int64).alias(f"{name}_poss"),
            pl.col("pts").filter(mask).sum().cast(pl.Int64).alias(f"{name}_pts"),
        ]

    started = pl.col("start_type")
    return poss.group_by(pl.col("offense").alias("team_id")).agg(
        pl.len().cast(pl.Int64).alias("possessions"),
        pl.col("pts").sum().cast(pl.Int64).alias("_poss_pts"),
        pl.col("seconds").mean().alias("avg_possession_seconds"),
        *family("transition", pl.col("transition")),
        *family("half_court", ~pl.col("transition")),
        *family("second_chance", pl.col("second_chance")),
        *family("first_chance", ~pl.col("second_chance")),
        pl.col("pts").filter(started == "live_turnover").sum().cast(pl.Int64).alias("pts_off_live_tov"),
        pl.col("pts").filter(started == "dead_turnover").sum().cast(pl.Int64).alias("pts_off_dead_tov"),
    )


def _score_rows(rows: pl.DataFrame, home: int, away: int) -> dict[str, dict[int, int]]:
    """``points``, ``largest_lead`` and ``max_run`` per team, from the running score."""
    total = _final_points(rows)
    margin = rows["_hs"] - rows["_as"]
    score = rows.select(
        pl.lit("g").alias("game_id"),
        pl.lit(0.0).alias("elapsed"),
        pl.lit(0.0).alias("game_seconds"),
        pl.col("_hs").alias("home_score"),
        pl.col("_as").alias("away_score"),
    )
    runs = _runs(_states(score))  # BB-D27's run rule: a score correction stays in the run
    return {
        "points": {home: int(total[0]), away: int(total[1])},
        "largest_lead": {home: max(int(margin.max() or 0), 0), away: max(-int(margin.min() or 0), 0)},
        "max_run": {
            home if side == "home" else away: int(n)
            for side, n in zip(runs["side"].to_list(), runs["max_run"].to_list(), strict=True)
        },
    }


def _team_rows(rows: pl.DataFrame, poss: pl.DataFrame, player_box: pl.DataFrame | None) -> pl.DataFrame:
    """Both teams' split row from the tagged plays and the possessions."""
    home, away = int(rows["_home"][0]), int(rows["_away"][0])
    ev = rows.filter(pl.col("_team").is_in([home, away])).with_columns(pl.col("_team").alias("team_id"))
    parts = [
        _offense_rows(poss),
        ev.filter(pl.col("_tov"))
        .group_by("team_id")
        .agg(pl.len().cast(pl.Int64).alias("tov"), pl.col("_stolen").sum().cast(pl.Int64).alias("live_tov")),
        ev.filter(pl.col("_ft"))
        .group_by("team_id")
        .agg(pl.len().cast(pl.Int64).alias("fta"), pl.col("_made").sum().cast(pl.Int64).alias("ftm")),
        _zone_counts(ev.filter((pl.col("_fga") == True) & (pl.col("_heave_miss") == False)), ["team_id"]),
    ]
    has_bench = (
        player_box is not None and player_box.height and {"starter", "points", "team_id"} <= set(player_box.columns)
    )
    if has_bench:
        assert player_box is not None
        parts.append(
            player_box.filter(pl.col("starter").fill_null(False) == False)
            .group_by(pl.col("team_id").cast(pl.Int32))
            .agg(pl.col("points").sum().cast(pl.Int64).alias("bench_points"))
        )
    out = pl.DataFrame({"team_id": [home, away]}, schema={"team_id": pl.Int32})
    for part in parts:
        out = out.join(
            part.with_columns(pl.col("team_id").cast(pl.Int32)), on="team_id", how="left", maintain_order="left"
        )
    counts = [c for c, dt in _TEAM_SPLITS_SCHEMA.items() if dt == pl.Int64 and c in out.columns and c != "bench_points"]
    score = _score_rows(rows, home, away)
    return out.with_columns(
        pl.col(counts).fill_null(0),
        *[pl.col("team_id").replace_strict(m, default=0, return_dtype=pl.Int64).alias(c) for c, m in score.items()],
        *([] if has_bench else [pl.lit(None, dtype=pl.Int64).alias("bench_points")]),
        pl.lit(int(rows["game_id"][0]), dtype=pl.Int32).alias("game_id"),
    )


def team_game_splits(
    pbp: pl.DataFrame,
    player_box: pl.DataFrame | None = None,
    *,
    league: str | None = None,
    regulation_periods: int | None = None,
) -> pl.DataFrame:
    """Situational splits for both teams of one game, counted from its play-by-play (works mid-game).

    Possessions, transition / half-court, second / first chance, live / dead turnovers and the
    points off each, shot zones, assisted share, free throws, bench points, largest lead and biggest
    run, as the module docstring defines them. ``points`` is every point the team scored (the
    running score) and ``ppp`` is ``points / possessions``; each family's ``_pts`` add up to
    ``points - non_possession_points``. Rows without a ``game_id`` (in ``pbp`` or ``player_box``) are dropped
    with a UserWarning.

    Args:
        pbp: One game's plays in the basketball pbp schema, after
            :func:`~sportsdataverse.nba.nba_game_page.shot_coordinates` (``type_text``, ``text``,
            ``shooting_play``, ``scoring_play``, ``points_attempted`` and ``score_value`` if present, ``team_id``,
            ``home_team_id``, ``away_team_id``, ``home_score``, ``away_score``, ``period_number``, a
            period clock and ``x_legacy`` / ``y_legacy``), in play order.
        player_box: The game's player box, for ``bench_points`` (``team_id``, ``points``, ``starter``;
            null without them).
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"`` (default NBA).
        regulation_periods: The game's regulation periods (2 or 4), for a period's first clock;
            default :func:`~sportsdataverse.nba.nba_game_page.game_regulation_periods` from ``season``.

    Returns:
        One row per team: ``game_id``, ``team_id``, the totals, the four families as
        ``<family>_poss`` / ``_pts`` / ``_ppp``, the turnover, zone, assist and free-throw columns,
        ``bench_points``, ``largest_lead`` and ``max_run``, then the second-chance columns of
        :func:`~sportsdataverse.nba.nba_second_chance.team_second_chance_box` (``sc_poss`` ...
        ``opp_sc_ppp``); an empty frame with those columns before tip-off.

    Raises:
        ValueError: If the league is unknown or ``pbp`` holds more than one game.
        polars.exceptions.ColumnNotFoundError: If a required column is missing.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_page import game_page_frames
            from sportsdataverse.nba.nba_pbp import espn_nba_pbp
            frames = game_page_frames(espn_nba_pbp(401766458, return_parsed=False))
            frames["team_game_splits"].select("team_id", "possessions", "ppp", "transition_ppp")

        From warehouse frames::

            import polars as pl
            from sportsdataverse.nba.nba_game_page import shot_coordinates
            from sportsdataverse.nba.nba_game_splits import team_game_splits
            from sportsdataverse.wbb.wbb_loaders import load_wbb_pbp, load_wbb_player_boxscore
            pbp = load_wbb_pbp([2024]).filter(pl.col("game_id") == 401638645)
            box = load_wbb_player_boxscore([2024]).filter(pl.col("game_id") == 401638645)
            team_game_splits(shot_coordinates(pbp), box, league="wbb")

        See Also:
            * `hoopR`_ -- the R companion for NBA and men's college play-by-play
            * `wehoop`_ -- the R companion for WNBA and women's college play-by-play

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    lg = _resolve_league(league, None)
    if player_box is None:
        (pbp,) = drop_rows_without_game_id("game_splits", pbp=pbp)
    else:
        pbp, player_box = drop_rows_without_game_id("game_splits", pbp=pbp, player_box=player_box)
    if pbp.height == 0:
        return pl.DataFrame(schema=_TEAM_SPLITS_SCHEMA)
    if pbp["game_id"].n_unique() > 1:
        raise ValueError(f"team_game_splits reads one game; got {pbp['game_id'].n_unique()} game_id values")
    reg = regulation_periods if regulation_periods is not None else game_regulation_periods(lg, season=_box_season(pbp))
    from sportsdataverse.nba.nba_second_chance import _team_box, _window  # imports this module

    rows = _split_events(pbp)
    out = _team_rows(rows, _possessions(rows, lg, reg), player_box)
    sc = _team_box(_window(rows) if rows["_new"].any() else pl.DataFrame()).drop("game_id", "opp_team_id")
    assert out.schema["team_id"] == sc.schema["team_id"]
    out = out.join(sc, on="team_id", how="left", maintain_order="left").with_columns(
        pl.col([c for c, dt in _SC_TEAM_SCHEMA.items() if dt == pl.Int64]).fill_null(0)
    )
    return out.with_columns(
        (pl.col("tov") - pl.col("live_tov")).alias("dead_tov"),
        *[_ratio(pl.col(f"{z}_fgm"), pl.col(f"{z}_fga")).alias(f"{z}_fg_pct") for z in _ZONES],
        *[_ratio(pl.col(f"{f}_pts"), pl.col(f"{f}_poss")).alias(f"{f}_ppp") for f in _FAMILIES],
        _ratio(pl.col("points"), pl.col("possessions")).alias("ppp"),
        (pl.col("points") - pl.col("_poss_pts")).alias("non_possession_points"),
        _ratio(pl.col("tov"), pl.col("possessions")).alias("tov_pct"),
        _ratio(pl.col("rim_fga"), pl.col("fga")).alias("rim_rate"),
        _ratio(pl.col("fg3_fga"), pl.col("fga")).alias("fg3a_rate"),
        _ratio(pl.col("assisted_fgm"), pl.col("fgm")).alias("assisted_share"),
        _ratio(pl.col("fta"), pl.col("fga")).alias("ft_rate"),
    ).select([pl.col(c).cast(dt) for c, dt in _TEAM_SPLITS_SCHEMA.items()])


def _player_counts(rows: pl.DataFrame, box: pl.DataFrame | None) -> pl.DataFrame:
    """Per ``(athlete_id, team_id)`` on the plays: shots by zone, points, rebounds, turnovers, assists.

    Only the counted plays: a foul's ``team_id`` can be the other side's (WNBA 2017). ESPN's older
    plays can also name the stealer first on a turnover ("A bad pass (B steals)", ``athlete_id_1``
    B): with a box, a turnover whose first athlete plays for the other team goes to the second.
    """
    key = ["athlete_id", "team_id"]
    a1, a2 = pl.col("athlete_id_1").cast(pl.Int32), pl.col("athlete_id_2").cast(pl.Int32)
    actor = a1
    if box is not None:
        roster = dict(box.select(pl.col("athlete_id").cast(pl.Int32), pl.col("team_id").cast(pl.Int32)).iter_rows())
        other_side = (a1.replace_strict(roster, default=None) != pl.col("_team")).fill_null(False)
        actor = pl.when(pl.col("_tov") & other_side & a2.is_not_null()).then(a2).otherwise(a1)
    mine = rows.filter(pl.col("athlete_id_1").is_not_null() & (pl.col("_off") | pl.col("_ft"))).with_columns(
        actor.alias("athlete_id"), pl.col("_team").alias("team_id")
    )
    shots = _zone_counts(mine.filter((pl.col("_fga") == True) & (pl.col("_heave_miss") == False)), key).rename(
        {"fg3_fga": "fg3a", "fg3_fgm": "fg3m"}
    )
    # points from the plays, not score_value: 2015-16 NBA free throws all ship scoreValue 0
    points = (
        pl.when(pl.col("_made") & pl.col("_ft"))
        .then(1)
        .when(pl.col("_made") & pl.col("_fga"))
        .then(2 + pl.col("_three").cast(pl.Int64))
        .otherwise(0)
    )
    other = mine.group_by(key).agg(
        points.sum().cast(pl.Int64).alias("points"),
        pl.col("_reb").sum().cast(pl.Int64).alias("rebounds"),
        pl.col("_tov").sum().cast(pl.Int64).alias("tov"),
        (pl.col("_tov") & pl.col("_stolen")).sum().cast(pl.Int64).alias("live_tov"),
    )
    passer = (
        pl.col("_fga") & pl.col("_made") & pl.col("text").fill_null("").str.contains("(?i)assist") & a2.is_not_null()
    )
    ast = (
        rows.filter(passer)
        .group_by(a2.alias("athlete_id"), pl.col("_team").alias("team_id"))
        .agg(pl.len().cast(pl.Int64).alias("assists"))
    )
    return other.join(shots, on=key, how="full", coalesce=True).join(ast, on=key, how="full", coalesce=True)


def _player_rows(pbp: pl.DataFrame, box: pl.DataFrame | None, teams: pl.Series) -> pl.DataFrame:
    """:func:`_player_counts` of the ``teams``' plays, joined to the game's ``sc_*`` (``player_second_chance_box``'s)."""
    from sportsdataverse.nba.nba_second_chance import _player_box, _window  # imports this module

    events = _split_events(pbp)
    counted = _player_counts(events.filter(pl.col("_team").is_in(teams.to_list())), box)
    key = ["athlete_id", "team_id"]
    sc = _player_box(_window(events) if events["_new"].any() else pl.DataFrame(), None).drop("game_id")
    assert all(counted.schema[k] == sc.schema[k] for k in key)
    return counted.join(sc, on=key, how="full", coalesce=True)


def _with_participation(counted: pl.DataFrame, box: pl.DataFrame | None) -> pl.DataFrame:
    """Keep the box roster and minutes, or just the players in the events without a box."""
    key = ["athlete_id", "team_id"]
    if box is None:
        return counted.sort(key).with_columns(pl.lit(None, dtype=pl.Float64).alias("minutes"))
    minutes = pl.col("minutes").cast(pl.Float64) if "minutes" in box.columns else pl.lit(None, dtype=pl.Float64)
    players = box.select(
        pl.col("athlete_id").cast(pl.Int32), pl.col("team_id").cast(pl.Int32), minutes.alias("minutes")
    )
    return players.join(counted, on=key, how="left", maintain_order="left")


def player_game_splits(
    pbp: pl.DataFrame,
    player_box: pl.DataFrame | None = None,
    *,
    league: str | None = None,
    regulation_periods: int | None = None,
) -> pl.DataFrame:
    """Per-player shot, assist and turnover splits of one game, counted from its play-by-play (works mid-game).

    Counted from the plays the player is the first athlete on: field goals (rim, three and their
    assisted makes, as in :func:`team_game_splits`), turnovers (``live_tov`` with a steal credited),
    rebounds and points; ``assists`` are the made shots crediting the player as the passer
    (``athlete_id_2`` on a make whose text names an assist). ``est_possessions`` is an estimate, not an
    on-court count (that needs the lineup on each play): the team's counted possessions times the
    player's share of the team's minutes (``minutes`` over the team's minutes / 5), so a mid-game box
    gives the share so far. The per-100 rates divide by it and are null without minutes or before the
    team has a counted possession. Rows without a ``game_id`` (in ``pbp`` or ``player_box``) are dropped with a
    UserWarning.

    Args:
        pbp: One game's plays, as :func:`team_game_splits` takes them (plus ``athlete_id_1`` /
            ``athlete_id_2``).
        player_box: The game's player box (``athlete_id``, ``team_id``, ``minutes``): every boxed
            player gets one row (a play crediting a player to the other team is left out); without a
            box, every player on the plays gets one, with null minutes.
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"`` (default NBA).
        regulation_periods: The game's regulation periods; see :func:`team_game_splits`.

    Returns:
        One row per player: ``game_id``, ``athlete_id``, ``team_id``, ``minutes``, ``est_possessions``,
        the shot, assist, rebound and turnover counts and shares, and ``pts`` / ``ast`` / ``reb`` /
        ``tov_per100``, then ``player_second_chance_box``'s ``sc_fga`` ... ``sc_fg_pct``; an empty frame with
        those columns when there are no plays and no box.

    Raises:
        ValueError: If the league is unknown or ``pbp`` holds more than one game.
        polars.exceptions.ColumnNotFoundError: If a required column is missing.

    Example:
        Quick start::

            from sportsdataverse.nba.nba_game_page import game_page_frames
            from sportsdataverse.wnba.wnba_pbp import espn_wnba_pbp
            frames = game_page_frames(espn_wnba_pbp(401726992, return_parsed=False), league="wnba")
            frames["player_game_splits"].sort("est_possessions", descending=True).head()

        Who scored at the rim off passes::

            frames["player_game_splits"].select("athlete_id", "rim_fgm", "rim_assisted_share")

        See Also:
            * `hoopR`_ -- the R companion for NBA and men's college play-by-play
            * `wehoop`_ -- the R companion for WNBA and women's college play-by-play

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    lg = _resolve_league(league, None)
    if player_box is None:
        (pbp,) = drop_rows_without_game_id("game_splits", pbp=pbp)
    else:
        pbp, player_box = drop_rows_without_game_id("game_splits", pbp=pbp, player_box=player_box)
    box = player_box if player_box is not None and player_box.height and "athlete_id" in player_box.columns else None
    if pbp.height == 0 and box is None:
        return pl.DataFrame(schema=_PLAYER_SPLITS_SCHEMA)
    if pbp.height and pbp["game_id"].n_unique() > 1:
        raise ValueError(f"player_game_splits reads one game; got {pbp['game_id'].n_unique()} game_id values")
    team = pl.DataFrame(schema={"team_id": pl.Int32, "possessions": pl.Int64})
    counted = pl.DataFrame(schema={"athlete_id": pl.Int32, "team_id": pl.Int32})
    src = pbp if pbp.height else box
    assert src is not None  # the no-plays, no-box case returned above
    game_id = int(src["game_id"][0])
    if pbp.height:
        team = team_game_splits(pbp, league=lg, regulation_periods=regulation_periods).select("team_id", "possessions")
        counted = _player_rows(pbp, box, team["team_id"])
    counted = _with_participation(counted, box)
    out = counted.join(
        team.with_columns(pl.col("team_id").cast(pl.Int32)), on="team_id", how="left", maintain_order="left"
    )
    counts = [c for c, dt in _PLAYER_SPLITS_SCHEMA.items() if dt == pl.Int64]
    out = out.with_columns(
        [(pl.col(c) if c in out.columns else pl.lit(None, dtype=pl.Int64)).fill_null(0).alias(c) for c in counts]
    )
    share = pl.col("minutes") / (pl.col("minutes").sum().over("team_id") / 5.0)
    est = pl.when(pl.col("minutes") > 0).then(pl.col("possessions").cast(pl.Float64) * share)
    per100 = (("pts", "points"), ("ast", "assists"), ("reb", "rebounds"), ("tov", "tov"))
    return (
        out.with_columns(pl.lit(game_id, dtype=pl.Int32).alias("game_id"), est.alias("est_possessions"))
        .with_columns(
            _ratio(pl.col("assisted_fgm"), pl.col("fgm")).alias("assisted_share"),
            _ratio(pl.col("rim_assisted_fgm"), pl.col("rim_fgm")).alias("rim_assisted_share"),
            _ratio(pl.col("fg3_assisted_fgm"), pl.col("fg3m")).alias("fg3_assisted_share"),
            *[_ratio(100.0 * pl.col(src), pl.col("est_possessions")).alias(f"{m}_per100") for m, src in per100],
            _ratio(pl.col("sc_fgm"), pl.col("sc_fga")).alias("sc_fg_pct"),
        )
        .select([pl.col(c).cast(dt) for c, dt in _PLAYER_SPLITS_SCHEMA.items()])
    )
