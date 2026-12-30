"""Possession-context columns on the basketball play-by-play (ESPN, stats.ncaa.org, stats.nba.com v3).

:func:`possession_context` reads one or more games in play order, each row already carrying its possession
and that possession's offense (the source's own: ESPN through
:func:`~sportsdataverse.nba.nba_second_chance.second_chance_plays`, stats.ncaa.org its ``poss_num`` /
``poss_team``), plus the shared play descriptors
(:data:`~sportsdataverse._basketball_pbp_flags.DESCRIPTOR_SCHEMA`), and returns :data:`CONTEXT_SCHEMA`:

* ``possession_start_type``: how the ball changed hands. ``period_start`` for a period's first possession;
  otherwise the last of these before the possession's first row, back to the previous possession's first
  row: ``after_made_fg``, ``after_made_ft`` (not a technical or flagrant one, after which the ball stays),
  ``after_live_ball_turnover``, ``after_dead_ball_turnover``,
  ``after_jump_ball``, or a missed shot or free throw, ``after_def_rebound`` (the rebound that wins the
  ball may sit on either possession: ESPN keys it on the new one, stats.ncaa.org on the old), unless that
  rebound is a team rebound (``is_team_play``: out of bounds, an inbound), which is ``after_other_dead_ball``;
  else ``after_def_rebound`` when the first row is a player rebound, ``after_other_dead_ball`` otherwise. A
  held ball on the first row, at a team rebound's clock (a tie-up on the rebound) or with no hand-over, makes it
  ``after_jump_ball``; after a make, a turnover or a player's rebound it is a held ball within the possession
  that hand-over began. An ESPN possession right after one of the same side (a game that lists no turnovers) has
  no hand-over either: the turnover between them is not in the feed. A steal ESPN lists with no turnover beside it,
  by the side that has the ball next, is a live-ball turnover.
* ``is_ato``: a team timeout (not an official one) comes after that event (or after the possession's
  first-row rebound or held ball) and before the possession's first field-goal attempt, free throw or turnover.
* ``seconds_into_possession``: the period clock run since that event (since the period began for
  ``period_start``, since the rebound or held ball when the possession's first row is one).
* ``is_putback``: an unassisted field-goal attempt whose previous attempt, rebound, free throw, timeout, held ball
  or foul (a dead ball means an inbound came first; a foul at the shot's own clock is the shot's) is a player's live
  offensive rebound in the same possession, at most :data:`PUTBACK_SECONDS` earlier. A team rebound is a ball out
  of bounds.
* ``is_and_one``: a made field goal with, at its clock, a foul by the other team, whose team shoots the next
  free throw, alone and regular, within :data:`FT_TRIP_GAP` seconds (no foul class needed, so ESPN MBB has
  it too), or listed that lone free throw just before the make at the same clock (0.4-0.7% of a season's
  and-ones); False when that free throw is a technical or flagrant one. Its trip's kind is ``and_one``.
* ``ft_trip_id`` / ``ft_trip_kind`` on free-throw rows: a run is one team's free throws, each within
  :data:`FT_TRIP_GAP` seconds of the last (stats.ncaa.org's clock runs between them); in a run the j-th
  ``1 of m``, ``2 of m``, ... of one kind and length make that trip j, so a source listing them out of order,
  running two trips together or keying a technical inside a trip reads right. Trips are numbered 1, 2, ...
  in each game by their first row. The kind is
  ``technical`` / ``flagrant`` (the free throw says so), ``and_one``, ``away_from_play``, ``shooting``
  (the other team's foul at that clock is a shooting foul) or ``bonus`` (it is a classed non-shooting
  foul); null when the foul's class is unknown (ESPN MBB has no foul class in its text).
* ``is_end_period_heave``: a field-goal attempt with :data:`HEAVE_SECONDS` or less left in the period that
  is typed a heave or comes from :data:`HEAVE_FEET` or more.
* ``is_clutch``: the last :data:`CLUTCH_SECONDS` of regulation's last period or of an overtime, with the
  score within :data:`CLUTCH_MARGIN` before the play.

The regulation periods are read from the clock: a first period longer than 15 minutes is a half (two
periods), otherwise a quarter (four). Every lag and running count is taken within a game, in play order.

:func:`possession_context` also returns :mod:`~sportsdataverse._basketball_game_state`'s
:data:`~sportsdataverse._basketball_game_state.GAME_STATE_SCHEMA` (team fouls, penalty, foul to give, intentional
foul, 2-for-1, transition, garbage time). Each adapter appends what its source lacks: ESPN all of it
(:data:`ESPN_CONTEXT_SCHEMA`), stats.ncaa.org all but its own pace flags and the 2-for-1
(:data:`NCAA_CONTEXT_SCHEMA`), v3 the context and the two late-foul flags (:data:`V3_CONTEXT_SCHEMA`).
"""

from __future__ import annotations

from typing import Final, TypedDict

import polars as pl

from sportsdataverse._basketball_game_state import (
    _NON_SHOOTING,
    GAME_STATE_SCHEMA,
    _mens_clock_on,
    game_state,
    infer_foul_class,
)
from sportsdataverse._basketball_untimed_overtime import working_seconds

__all__ = [
    "CONTEXT_SCHEMA",
    "ESPN_CONTEXT_SCHEMA",
    "NCAA_CONTEXT_SCHEMA",
    "V3_CONTEXT_SCHEMA",
    "espn_possession_context",
    "ncaa_possession_context",
    "possession_context",
    "v3_possession_context",
]

#: the putback window, seconds from the offensive rebound to the shot (the audit's 2-3 s; pbpstats uses 2)
PUTBACK_SECONDS: Final[float] = 3.0
#: a heave: at most this many seconds left (CTG's projected-heave window, nba_play_context_constants)
HEAVE_SECONDS: Final[float] = 4.0
#: ... and typed a heave or taken from at least this far (feet); 47 is half court
HEAVE_FEET: Final[float] = 40.0
#: free throws at most this many seconds apart stay one trip (stats.ncaa.org's clock runs between them)
FT_TRIP_GAP: Final[float] = 5.0
#: the NBA's clutch definition: the last five minutes, the score within five
CLUTCH_SECONDS: Final[float] = 300.0
CLUTCH_MARGIN: Final[int] = 5

CONTEXT_SCHEMA: dict[str, pl.DataType] = {
    "possession_start_type": pl.String(),
    "is_ato": pl.Boolean(),
    "seconds_into_possession": pl.Float64(),
    "is_putback": pl.Boolean(),
    "is_and_one": pl.Boolean(),
    "ft_trip_id": pl.Int32(),
    "ft_trip_kind": pl.String(),
    "is_end_period_heave": pl.Boolean(),
    "is_clutch": pl.Boolean(),
}

#: the canonical columns an adapter adds beside the descriptors (read here, dropped after)
CANONICAL = ("_ord", "_period", "_sec", "_team", "_poss", "_offense", "_home_score", "_away_score")
#: ... optional: ``_made_ft`` (default: never), ``_dist`` (shot distance in feet; default: unknown) and ``_pro``
#: (a pro game; default: 12-minute quarters are pro, halves college, 10-minute quarters unknown) and ``_untimed``
#: (a play whose time is unknown, ``_sec`` telling only which plays share a moment; default: none)
_DESCRIPTORS = (
    "is_field_goal",
    "is_made_shot",
    "is_missed_shot",
    "is_free_throw",
    "is_rebound",
    "is_offensive_rebound",
    "is_deadball_rebound",
    "is_team_play",
    "is_turnover",
    "is_live_ball_turnover",
    "is_foul",
    "is_shooting_foul",
    "is_timeout",
    "timeout_type",
    "is_jump_ball",
    "is_assisted",
    "shot_family",
    "ft_number",
    "ft_attempts",
    "ft_kind",
    "foul_class",
)
_G = "game_id"


class _Window(TypedDict):
    partition_by: list[str]
    order_by: str


def _over(*by: str) -> _Window:
    return {"partition_by": [_G, *by], "order_by": "_ord"}


def _true(col: str) -> pl.Expr:
    return pl.col(col).cast(pl.Boolean).fill_null(False)


def _next_ft(cols: tuple[str, ...]) -> dict[str, pl.Expr]:
    """``cols`` of the next free-throw row at or after this one, in the game's play order, all from that one row."""
    row = pl.when(_true("is_free_throw")).then(pl.struct(cols)).backward_fill().over(**_over())
    return {c: row.struct.field(c) for c in cols}


def _period_lengths() -> tuple[pl.Expr, pl.Expr]:
    """Each row's period length in seconds and the game's regulation period count.

    Regulation comes from the game's first period: 20-minute halves (a clock above 12:00), 12-minute quarters
    (above 10:00) or 10-minute quarters; every period past regulation is a 5-minute overtime. Never the
    period's own first clock reading, which a source can start late.
    """
    first = pl.col("_sec").filter(pl.col("_period") == 1).max().over(_G)
    # no clock in the first period (a frame starting at the second half): regulation unknown, the lengths null
    reg_len = pl.when(first > 720).then(1200.0).when(first > 600).then(720.0).when(first.is_not_null()).then(600.0)
    reg_n = pl.when(reg_len == 1200.0).then(2).when(reg_len.is_not_null()).then(4)
    return pl.when(pl.col("_period") > reg_n).then(300.0).otherwise(reg_len), reg_n


def _codes(lone_steal: bool = False) -> pl.Expr:
    """The event that hands the ball over, on its own row (null elsewhere); ``lone_steal``: ``_lone_steal`` is one."""
    made_fg = _true("is_field_goal") & _true("is_made_shot")
    # a technical or flagrant free throw leaves the ball where it was: it hands nothing over. stats.ncaa.org
    # labels by clock, so at a clock that also has the other team's shooting or bonus foul it may be that trip's
    tech = pl.col("ft_kind").is_in(["technical", "flagrant"]).fill_null(False)
    trip_foul = pl.col("_shoot_by_other") | pl.col("_bonus_by_other")
    ft = _true("is_free_throw") & ((tech & ~trip_foul) == False)
    return (
        pl.when(made_fg)
        .then(pl.lit("after_made_fg"))
        .when(ft & _true("_made_ft"))
        .then(pl.lit("after_made_ft"))
        .when(_true("is_live_ball_turnover") | (pl.col("_lone_steal") if lone_steal else pl.lit(False)))
        .then(pl.lit("after_live_ball_turnover"))
        .when(_true("is_turnover"))
        .then(pl.lit("after_dead_ball_turnover"))
        .when(_true("is_jump_ball"))
        .then(pl.lit("after_jump_ball"))
        # a miss: the ball changes hands on its rebound, which a source may key on either possession
        .when((_true("is_field_goal") & _true("is_missed_shot")) | (ft & ~_true("_made_ft")))
        .then(pl.lit("after_def_rebound"))
    )


def _starts(ev: pl.DataFrame) -> pl.DataFrame:
    """Per possession: ``possession_start_type``, its start clock and the timeouts counted before it."""
    team_to = _true("is_timeout") & (pl.col("timeout_type").fill_null("") != "official")
    ev = ev.with_columns(
        _codes("_lone_steal" in ev.columns).alias("_code"),
        team_to.cast(pl.Int32).cum_sum().over(**_over()).alias("_to_cum"),
    ).with_columns(
        # the last hand-over strictly before this row, with where and when it happened
        *(
            pl.when(pl.col("_code").is_not_null())
            .then(pl.col(c))
            .forward_fill()
            .shift(1)
            .over(**_over())
            .alias(f"_last{c}")
            for c in ("_code", "_ord", "_sec", "_period", "_to_cum")
        ),
        pl.col("_to_cum").shift(1).over(**_over()).fill_null(0).alias("_to_before"),
        pl.when(_true("is_rebound")).then(pl.col("_sec")).forward_fill().shift(1).over(**_over()).alias("_lastreb_sec"),
        # the last rebound, and the last player (not team) rebound, strictly before this row
        *(
            pl.when(reb).then(pl.col("_ord")).forward_fill().shift(1).over(**_over()).alias(name)
            for name, reb in (
                ("_lastreb_ord", _true("is_rebound")),
                ("_lastpreb_ord", _true("is_rebound") & ~_true("is_team_play")),
            )
        ),
    )
    need = [_G, "_poss", "_ord", "_period", "_sec", "_period_len", "_to_cum", "_to_before", "is_rebound"]
    need += ["is_team_play", "is_jump_ball", "_lastreb_ord", "_lastreb_sec", "_lastpreb_ord"]
    need += [f"_last{c}" for c in ("_code", "_ord", "_sec", "_period", "_to_cum")]
    need += [c for c in ev.columns if c == "_unseen_to"]
    first = ev.filter(pl.col("_poss").is_not_null()).group_by(_G, "_poss").agg(pl.col(need[2:]).sort_by("_ord").first())
    prev_start = pl.col("_ord").shift(1).over(_G, order_by="_ord")
    first = first.with_columns(
        prev_start.alias("_prev_start"), pl.col("_period").shift(1).over(_G, order_by="_ord").alias("_prev_period")
    )
    return _classify_starts(first)


def _classify_starts(first: pl.DataFrame) -> pl.DataFrame:
    """Choose the reason, start clock and timeout baseline together on each possession's first event.

    A period reset takes priority. A jump can win a dead ball, but cannot displace a make
    or a player's rebound. The provider may put the winning rebound on either possession.
    """
    new_period = pl.col("_prev_period").is_null() | (pl.col("_prev_period") != pl.col("_period"))
    seen = ((pl.col("_last_ord") >= pl.col("_prev_start")) & (pl.col("_last_period") == pl.col("_period"))).fill_null(
        False
    )
    if "_unseen_to" in first.columns:  # ESPN's: a turnover the feed does not list came before the possession
        seen &= ~pl.col("_unseen_to") | (pl.col("_last_code") == "after_live_ball_turnover").fill_null(False)
    rebound = _true("is_rebound")
    # a first-row rebound starts the clock only when it won a miss (not, e.g., a team rebound of a technical)
    won_miss = rebound & (~seen | (pl.col("_last_code") == "after_def_rebound"))
    # a team rebound of a miss (the ball out of bounds) restarts from an inbound: a dead-ball start, as pbpstats
    # and the v3 engine type it, whether the rebound closes the last possession or opens this one
    # ... unless a player's rebound already won it on the old possession, whatever team rebound is logged after it
    # (stats.ncaa.org logs the defensive board there, then may log a dead-ball team rebound on either possession)
    after_miss = seen & (pl.col("_last_code") == "after_def_rebound")
    reb_after_miss = after_miss & (pl.col("_lastreb_ord") > pl.col("_last_ord")).fill_null(False)
    player_won = after_miss & (pl.col("_lastpreb_ord") > pl.col("_last_ord")).fill_null(False)
    team_reb = ~player_won & ((won_miss & _true("is_team_play")) | (~rebound & reb_after_miss))
    # a held ball that opens the possession is its hand-over when nothing else is: after a team rebound or no
    # hand-over (a dead-ball start otherwise). After a make or a player's rebound it is a held ball within the
    # possession that hand-over began (the v3 engine's OffMadeShot / OffMissedShot). After a team rebound only at
    # its clock: a tie-up on the rebound, which the team rebound records; later, it is a held ball after the inbound
    tie_up = team_reb & (pl.col("_sec") == pl.col("_lastreb_sec")).fill_null(False)
    jump = _true("is_jump_ball") & ~new_period & (tie_up | ~seen)
    kind = (
        pl.when(new_period)
        .then(pl.lit("period_start"))
        .when(jump)
        .then(pl.lit("after_jump_ball"))
        .when(team_reb)
        .then(pl.lit("after_other_dead_ball"))
        .when(seen)
        .then(pl.col("_last_code"))
        .when(rebound)
        .then(pl.lit("after_def_rebound"))
        .otherwise(pl.lit("after_other_dead_ball"))
    )
    # a possession won on its own first row's rebound runs from the rebound, not the miss
    start_sec = (
        pl.when(new_period)
        .then(pl.col("_period_len"))
        .when(won_miss | jump)
        .then(pl.col("_sec"))
        .when(seen)
        .then(pl.col("_last_sec"))
        .otherwise(pl.col("_sec"))
    )
    base = (
        pl.when(won_miss)
        .then(pl.col("_to_cum"))
        .when(jump)
        .then(pl.col("_to_before"))
        .when(seen & ~new_period)
        .then(pl.col("_last_to_cum"))
    )
    return first.select(
        _G,
        "_poss",
        kind.alias("possession_start_type"),
        start_sec.alias("_start_sec"),
        base.otherwise(pl.col("_to_before")).alias("_to_base"),
    )


def _possession_columns(ev: pl.DataFrame) -> pl.DataFrame:
    """``possession_start_type``, ``is_ato`` and ``seconds_into_possession`` on every row of a possession."""
    starts = _starts(ev)
    action = _true("is_field_goal") | _true("is_free_throw") | _true("is_turnover")
    team_to = _true("is_timeout") & (pl.col("timeout_type").fill_null("") != "official")
    to_cum = team_to.cast(pl.Int32).cum_sum().over(**_over())
    tagged = ev.with_columns(to_cum.alias("_to_cum")).join(starts, on=[_G, "_poss"], how="left", maintain_order="left")
    first_action_to = pl.when(action).then(pl.col("_to_cum")).drop_nulls().first().over(_G, "_poss")
    in_poss = pl.col("_poss").is_not_null()
    return tagged.with_columns(
        pl.when(in_poss)
        .then(pl.coalesce(first_action_to, pl.col("_to_cum").max().over(_G, "_poss")) > pl.col("_to_base"))
        .alias("is_ato"),
        pl.when(in_poss)
        .then((pl.col("_start_sec") - pl.col("_sec")).clip(lower_bound=0))
        .alias("seconds_into_possession"),
    )


def _row_columns(ev: pl.DataFrame) -> pl.DataFrame:
    """``is_putback``, ``is_and_one``, ``is_end_period_heave`` and ``is_clutch``."""
    fga = _true("is_field_goal")
    # a row just after its team's make at the same clock: a free throw there is that make's, never a later one's
    last_make = (
        pl.when(fga & _true("is_made_shot")).then(pl.struct("_team", "_period", "_sec")).forward_fill().shift(1)
    ).over(**_over())
    same = [last_make.struct.field(c) == pl.col(c) for c in ("_team", "_period", "_sec")]
    ev = ev.with_columns(pl.all_horizontal(same).fill_null(False).alias("_ft_after_make"))
    live_oreb = _true("is_offensive_rebound") & ~_true("is_deadball_rebound") & ~_true("is_team_play")
    # a dead ball since the rebound (another rebound, a free throw, a timeout, a held ball, a foul) means an inbound first
    # (not a foul at the next shot's own clock: that is the foul on the shot, which some sources list first)
    next_shot = pl.when(fga).then(pl.col("_sec")).backward_fill().over(**_over())
    stopped = _true("is_foul") & (pl.col("_sec") != next_shot).fill_null(True)
    dead = _true("is_rebound") | _true("is_free_throw") | _true("is_timeout") | _true("is_jump_ball") | stopped
    kind = pl.when(live_oreb).then(pl.lit("oreb")).when(fga | dead).then(pl.lit("other"))
    prior = {
        c: pl.when(kind.is_not_null()).then(pl.col(c)).forward_fill().shift(1).over(**_over())
        for c in ("_sec", "_poss")
    }
    prior_kind = kind.forward_fill().shift(1).over(**_over())
    second_try = (fga & ~_true("is_assisted") & (prior_kind == "oreb") & (prior["_poss"] == pl.col("_poss"))).fill_null(
        False
    )
    soon = ((prior["_sec"] - pl.col("_sec")) <= PUTBACK_SECONDS).fill_null(False)
    putback = pl.when(second_try & pl.col("_untimed")).then(None).otherwise(second_try & soon)
    clock = ("_period", "_sec")
    fouls_at_clock = _true("is_foul").cast(pl.Int32).sum().over(_G, *clock)
    own_fouls = _true("is_foul").cast(pl.Int32).sum().over(_G, *clock, "_team")
    fouled_make = fga & _true("is_made_shot") & (fouls_at_clock > own_fouls)
    # the next free throw after the make: the and-one's, when the shooter's team shoots it alone, regular,
    # within FT_TRIP_GAP seconds (stats.ncaa.org's clock can run a second or two between foul and shot)
    nxt = _next_ft(("_team", "_period", "_sec", "ft_attempts", "ft_kind", "_ord"))
    near = (nxt["_team"] == pl.col("_team")) & (nxt["_period"] == pl.col("_period"))
    near = near & ((pl.col("_sec") - nxt["_sec"]) <= FT_TRIP_GAP)
    one_shot = (nxt["ft_attempts"] == 1) & (nxt["ft_kind"] == "regular")
    # a free throw naming no "n of m" (stats.ncaa.org's V1 text) cannot say it was one shot
    after = (
        pl.when(~(fouled_make & near.fill_null(False)))
        .then(False)
        .when(nxt["ft_kind"].is_in(["technical", "flagrant"]).fill_null(False))
        .then(False)
        .when(nxt["ft_attempts"].is_null())
        .then(None)
        .otherwise(one_shot.fill_null(False))
    )
    # a source can list the and-one's free throw before its make, at the same clock: the shooter's team's lone
    # regular free throw just before
    cols = ("_team", "_period", "_sec", "ft_attempts", "ft_kind", "_ord", "_ft_after_make")
    prv = pl.when(_true("is_free_throw")).then(pl.struct(cols)).forward_fill().shift(1).over(**_over())
    # with no shot, rebound or turnover between: a putback after a missed and-one free throw is not paired with it again
    last_play = (
        pl.when(fga | _true("is_rebound") | _true("is_turnover"))
        .then(pl.col("_ord"))
        .forward_fill()
        .shift(1)
        .over(**_over())
    )
    before = (
        fouled_make
        & (last_play.is_null() | (last_play < prv.struct.field("_ord")))
        & (prv.struct.field("_ft_after_make") == False)
        & (prv.struct.field("_team") == pl.col("_team"))
        & (prv.struct.field("_period") == pl.col("_period"))
        & (prv.struct.field("_sec") == pl.col("_sec"))
        & (prv.struct.field("ft_attempts") == 1)
        & (prv.struct.field("ft_kind") == "regular")
    ).fill_null(False)
    and_one = pl.when(before & (after == False).fill_null(True)).then(True).otherwise(after)
    and_one_ft = pl.when(after == True).then(nxt["_ord"]).when(and_one == True).then(prv.struct.field("_ord"))
    late = fga & (pl.col("_sec") <= HEAVE_SECONDS)
    far = (pl.col("shot_family") == "heave").fill_null(False) | (pl.col("_dist") >= HEAVE_FEET).fill_null(False)
    unknown = pl.col("shot_family").is_null() & pl.col("_dist").is_null()
    heave = pl.when(~late).then(False).when(late.is_null() | unknown).then(None).otherwise(far)
    margin = (pl.col("_home_score") - pl.col("_away_score")).forward_fill().shift(1).over(**_over()).fill_null(0)
    clutch = (
        (pl.col("_period") >= pl.col("_reg_periods"))
        & ((pl.col("_sec") <= CLUTCH_SECONDS) | pl.col("_untimed"))
        & (margin.abs() <= CLUTCH_MARGIN)
    ).fill_null(False)
    # a whole overtime is clutch time, but only the last minutes of a quarter are: unknown where it has no clock
    clutch = (
        pl.when(clutch & pl.col("_untimed") & (pl.col("_period") == pl.col("_reg_periods")))
        .then(None)
        .otherwise(clutch)
    )
    return ev.with_columns(
        putback.alias("is_putback"),
        and_one.alias("is_and_one"),
        and_one_ft.alias("_and_one_ft"),
        heave.alias("is_end_period_heave"),
        clutch.alias("is_clutch"),
    ).drop("_ft_after_make")


def _fouls_at_clock() -> list[pl.Expr]:
    """Whether the other team committed a shooting, away-from-play or classed non-shooting foul at the row's clock."""

    def other(flag: pl.Expr) -> pl.Expr:
        n = flag.cast(pl.Int32)
        return (n.sum().over(_G, "_period", "_sec") - n.sum().over(_G, "_period", "_sec", "_team")) > 0

    foul = _true("is_foul")
    return [
        other(foul & _true("is_shooting_foul")).alias("_shoot_by_other"),
        other(foul & (pl.col("foul_class") == "away_from_play").fill_null(False)).alias("_afp_by_other"),
        other(foul & pl.col("foul_class").is_in(_NON_SHOOTING).fill_null(False)).alias("_bonus_by_other"),
    ]


def _ft_trips(ev: pl.DataFrame) -> pl.DataFrame:
    """``ft_trip_id`` / ``ft_trip_kind`` on free-throw rows."""
    and_one_fts = ev["_and_one_ft"].drop_nulls().implode()
    # the last foul before each row, for a trip whose clock ran on from its foul's (ESPN college 6:00 -> 5:59)
    last_foul: pl.Expr = pl.when(_true("is_foul")).then(pl.struct("_team", "_period", "_sec", "foul_class"))
    last_foul = last_foul.forward_fill().over(**_over())
    near_foul = (
        (last_foul.struct.field("_team") != pl.col("_team"))
        & (last_foul.struct.field("_period") == pl.col("_period"))
        & ((last_foul.struct.field("_sec") - pl.col("_sec")) <= FT_TRIP_GAP)
    ).fill_null(False)
    lf_class = pl.when(near_foul).then(last_foul.struct.field("foul_class"))
    ev = ev.with_columns(
        pl.when(lf_class.is_in(["technical", "double_technical"]))
        .then(pl.lit("technical"))
        .when(lf_class.is_in(["flagrant_1", "flagrant_2"]))
        .then(pl.lit("flagrant"))
        .alias("_lf_tech"),
        lf_class.is_in(["shooting", "shooting_block"]).fill_null(False).alias("_lf_shoot"),
        lf_class.is_in(_NON_SHOOTING).fill_null(False).alias("_lf_bonus"),
    )
    ft = ev.filter(_true("is_free_throw")).with_columns(pl.col("ft_kind").fill_null("").alias("_kind"))
    # a run: one team's free throws, each within FT_TRIP_GAP seconds of the last; in a run the j-th "n of m"
    # of each kind and n joins that kind's trip j, so a source listing them out of order ("2of2" before
    # "1of2"), running two trips together or keying a technical between a trip's two reads right
    prev = {c: pl.col(c).shift(1).over(**_over()) for c in ("_team", "_period", "_sec")}
    new_run = (
        (prev["_team"] != pl.col("_team"))
        | (prev["_period"] != pl.col("_period"))
        | ((prev["_sec"] - pl.col("_sec")) > FT_TRIP_GAP)
    ).fill_null(True)
    ft = ft.with_columns(new_run.cast(pl.Int32).cum_sum().over(**_over()).alias("_run"))
    nth = pl.int_range(pl.len()).over(_G, "_run", "_kind", "ft_attempts", "ft_number", order_by="_ord")
    ft = ft.with_columns(pl.when(pl.col("ft_number").is_null()).then(0).otherwise(nth).alias("_nth"))
    first = pl.col("_ord").min().over(_G, "_run", "_kind", "ft_attempts", "_nth")
    ft = ft.with_columns(first.rank("dense").over(_G).cast(pl.Int32).alias("ft_trip_id"))
    trip = (_G, "ft_trip_id")
    kind = (
        pl.when(pl.col("ft_kind").is_in(["technical", "flagrant"]).fill_null(False))
        .then(pl.col("ft_kind"))
        .when(pl.col("_ord").is_in(and_one_fts).any().over(*trip))
        .then(pl.lit("and_one"))
        .when(pl.col("_afp_by_other").any().over(*trip))
        .then(pl.lit("away_from_play"))
        .when(pl.col("_shoot_by_other").any().over(*trip))
        .then(pl.lit("shooting"))
        .when(pl.col("_bonus_by_other").any().over(*trip))
        .then(pl.lit("bonus"))
        .when(pl.col("_lf_tech").first().over(*trip).is_not_null())
        .then(pl.col("_lf_tech").first().over(*trip))
        .when(pl.col("_lf_shoot").first().over(*trip))
        .then(pl.lit("shooting"))
        .when(pl.col("_lf_bonus").first().over(*trip))
        .then(pl.lit("bonus"))
    )
    ft = ft.with_columns(kind.first().over(*trip).alias("ft_trip_kind"))
    return ev.join(ft.select("_ord", "ft_trip_id", "ft_trip_kind"), on="_ord", how="left", maintain_order="left")


def possession_context(ev: pl.DataFrame) -> pl.DataFrame:
    """The :data:`CONTEXT_SCHEMA` and game-state columns for canonical play rows, as the module docstrings define them.

    Args:
        ev: One or more games, any row order: ``game_id``, the canonical columns (:data:`CANONICAL`:
            ``_ord`` the play order, unique across the whole frame (the joins key on it alone); ``_period``;
            ``_sec`` the seconds left in the period; ``_team`` the row's team; ``_poss`` the possession within
            the game, null off any; ``_offense`` the team with the ball; ``_home_score`` / ``_away_score``
            after the play), optionally ``_made_ft``, ``_dist``, ``_pro`` (inferred from the period length when
            absent) and ``_tech_class``, and the shared descriptor columns.

    Returns:
        ``_ord`` and the :data:`CONTEXT_SCHEMA` and
        :data:`~sportsdataverse._basketball_game_state.GAME_STATE_SCHEMA` columns, one row per input row. The
        possession columns are null on a row with no possession. ``is_and_one`` is null where the next free
        throw names no "n of m" (stats.ncaa.org's V1 text, and older ESPN college finals: "missed Free
        Throw."), and ``is_end_period_heave`` where a late shot has neither a type nor a distance, or no clock;
        ``is_putback`` is null where ``_untimed`` hides how soon after its rebound a shot came;
        the other context Booleans are never null. The game-state columns' nulls are in
        :mod:`~sportsdataverse._basketball_game_state`.

    Raises:
        ValueError: When a column the rules read is missing.
    """
    missing = [c for c in (_G, *CANONICAL, *_DESCRIPTORS) if c not in ev.columns]
    if missing:
        raise ValueError(f"possession_context: missing column(s) {missing}")
    if not ev["_ord"].is_unique().all():
        raise ValueError("possession_context: _ord must be unique across the frame")
    out_schema = {**CONTEXT_SCHEMA, **GAME_STATE_SCHEMA}
    ev = (
        ev.drop(list(out_schema), strict=False)
        .with_columns(
            pl.lit(None, dtype=pl.Boolean).alias("_made_ft") if "_made_ft" not in ev.columns else pl.col("_made_ft"),
            pl.lit(None, dtype=pl.Float64).alias("_dist") if "_dist" not in ev.columns else pl.col("_dist"),
            pl.lit(False).alias("_untimed") if "_untimed" not in ev.columns else pl.col("_untimed"),
            pl.col("_sec").cast(pl.Float64),
        )
        .sort(_G, "_ord")
    )
    period_len, reg_n = _period_lengths()
    ev = ev.with_columns(period_len.alias("_period_len"), reg_n.alias("_reg_periods"), *_fouls_at_clock())
    if "_pro" not in ev.columns:
        pro = pl.when(pl.col("_period_len").max().over(_G) == 720.0).then(True).when(pl.col("_reg_periods") == 2)
        ev = ev.with_columns(pro.then(False).alias("_pro"))
    if ev.is_empty():
        return ev.select("_ord", *(pl.lit(None, dtype=t).alias(c) for c, t in out_schema.items()))
    out = game_state(_ft_trips(_row_columns(_possession_columns(ev))))
    return out.select("_ord", *(pl.col(c).cast(t) for c, t in out_schema.items())).sort("_ord")


#: the ESPN release adds its possession and offense too (the second-chance count's, which the release lacked)
ESPN_CONTEXT_SCHEMA: dict[str, pl.DataType] = {
    "possession_number": pl.Int64(),
    "offense_team_id": pl.Int32(),
    **CONTEXT_SCHEMA,
    **GAME_STATE_SCHEMA,
}
#: stats.ncaa.org rows already carry ``is_transition`` / ``is_garbage_time`` (bigballR's) and an ``in_penalty``
#: qualifier (Int8, filled in place), and college has no 2-for-1
NCAA_CONTEXT_SCHEMA: dict[str, pl.DataType] = {
    **CONTEXT_SCHEMA,
    **{
        c: t
        for c, t in GAME_STATE_SCHEMA.items()
        if c not in ("two_for_one", "is_transition", "is_garbage_time", "in_penalty")
    },
}
#: stats.nba.com's v3 text already carries the foul counters; its possessions release the pace flags
V3_CONTEXT_SCHEMA: dict[str, pl.DataType] = {
    **CONTEXT_SCHEMA,
    "is_foul_to_give": pl.Boolean(),
    "is_intentional_foul": pl.Boolean(),
}
_FOUL_FILLED = ("foul_class", "is_shooting_foul", "is_offensive_foul")


def _attach(
    pbp: pl.DataFrame, ev: pl.DataFrame, schema: dict[str, pl.DataType], rename: dict[str, str] | None = None
) -> pl.DataFrame:
    """``pbp`` (with an ``_ord`` row index) plus the context columns, in input order, ``_ord`` dropped.

    ``rename`` maps a schema name to the context column it takes (one the frame already has under that name).
    """
    rename = rename or {}
    ctx = possession_context(ev).rename({v: k for k, v in rename.items()})
    return (
        pbp.join(ctx, on="_ord", how="left", maintain_order="left")
        .with_columns(pl.col(c).cast(t) for c, t in schema.items())
        .select(*[c for c in pbp.columns if c not in (*schema, "_ord")], *schema)
    )


def espn_possession_context(
    pbp: pl.DataFrame, *, pro: bool | None = None, shot_clock: float | None = None
) -> pl.DataFrame:
    """:data:`ESPN_CONTEXT_SCHEMA` appended to ESPN basketball pbp that carries the descriptor flags.

    The possession and its offense are
    :func:`~sportsdataverse.nba.nba_second_chance.second_chance_plays`' (a field-goal attempt, a free throw,
    a turnover or a rebound names the offense). Context columns already on ``pbp`` are replaced.

    Args:
        pbp: One or more games of ``helper_<lg>_play_by_play`` output (any row order: plays are read in
            ``order_index`` order where the game's is complete, else ``game_play_number``'s), with the
            :func:`~sportsdataverse._basketball_pbp_flags.espn_descriptor_flags` columns (and
            ``shot_distance``, when present, for the heave). Without ``is_steal``, a steal listed alone is not read.
        pro: A pro game (NBA, WNBA): the penalty, shot clock and 2-for-1 rules. ``None`` reads it from the
            clock (12-minute quarters pro, halves college), which leaves a 10-minute-quarters game unknown.
        shot_clock: The shot clock in seconds, for ``is_foul_to_give``, when the league's rule does not give it
            (:func:`~sportsdataverse._basketball_game_state.mens_college_shot_clock`). ``None``: 24 pro, 30
            college.

    Returns:
        ``pbp`` with the columns appended (null on a row without a ``game_id``), and a foul row with no
        ``foul_class`` (ESPN's college text names none) given an inferred one
        (:func:`~sportsdataverse._basketball_game_state.infer_foul_class`) with its ``is_shooting_foul`` /
        ``is_offensive_foul``; an empty ``pbp`` gets the columns typed and empty.

    Raises:
        ValueError: When ``pbp`` has no period clock, or lacks a descriptor column the rules read.
    """
    from sportsdataverse._basketball_pbp_flags import _row_order
    from sportsdataverse.nba.nba_game_page import _CLOCK_COLUMNS
    from sportsdataverse.nba.nba_second_chance import second_chance_plays

    pbp = pbp.drop(list(ESPN_CONTEXT_SCHEMA), strict=False)
    if pbp.is_empty():
        return pbp.with_columns(pl.lit(None, dtype=t).alias(c) for c, t in ESPN_CONTEXT_SCHEMA.items())
    # a frame of several leagues carries both period clocks (quarters and halves), each null on the other's rows
    clocks = [pl.col(c) for c in _CLOCK_COLUMNS if c in pbp.columns]
    if not clocks:
        raise ValueError(f"espn_possession_context: pbp lacks a period clock (one of {list(_CLOCK_COLUMNS)})")
    if missing := [c for c in (*_DESCRIPTORS, "is_offensive_foul") if c not in pbp.columns]:
        raise ValueError(f"espn_possession_context: missing column(s) {missing}")
    clock = pl.coalesce(*clocks)
    # the play order is the descriptors' and second_chance_plays' (order_index where usable, then
    # game_play_number): _ord numbers the rows in it, frame-wide
    rows = pbp.with_row_index("_row")
    order = rows.select("_row", _G, *(_row_order(pbp) or [])).sort(_G, *(_row_order(pbp) or []), "_row")
    indexed = rows.join(order.select("_row").with_row_index("_ord"), on="_row", maintain_order="left").drop("_row")
    sc = second_chance_plays(indexed)
    ev = sc.with_columns(
        pl.col("period_number").alias("_period"),
        clock.alias("_sec"),
        pl.col("team_id").cast(pl.Int64).alias("_team"),
        pl.col("possession_number").alias("_poss"),
        pl.col("offense_team_id").cast(pl.Int64).alias("_offense"),
        pl.col("home_score").alias("_home_score"),
        pl.col("away_score").alias("_away_score"),
        (_true("is_free_throw") & _true("scoring_play")).alias("_made_ft"),
        (pl.col("shot_distance") if "shot_distance" in pbp.columns else pl.lit(None, dtype=pl.Float64)).alias("_dist"),
        *([pl.lit(pro).alias("_pro")] if pro is not None else []),
        *([pl.lit(shot_clock, dtype=pl.Float64).alias("_shot_clock")] if shot_clock is not None else []),
        *([pl.col("athlete_id_1").alias("_player")] if "athlete_id_1" in pbp.columns else []),
    )
    # callers may leave out the steal flag, as _basketball_game_state lets them
    ev = ev.with_columns(pl.lit(None, dtype=pl.Boolean).alias(c) for c in ("is_steal",) if c not in ev.columns)
    # two possessions of one side in a row: a turnover the feed does not list came between (_unseen_turnover), so the
    # basket before it did not hand the ball over
    runs = ev.group_by(_G, "_poss").agg(
        pl.col("_offense").first(), pl.col("_period").first(), _true("is_rebound").sort_by("_ord").first().alias("_reb")
    )
    again = [(pl.col(c) == pl.col(c).shift(1).over(_G, order_by="_poss")) for c in ("_offense", "_period")]
    runs = runs.filter(pl.col("_poss").is_not_null()).select(
        _G,
        "_poss",
        (again[0] & again[1]).fill_null(False).alias("_unseen_to"),
        pl.when(~pl.col("_reb")).then(pl.col("_offense")).shift(-1).over(_G, order_by="_poss").alias("_next_offense"),
    )
    # a steal with no turnover beside it (college through 2008-09 lists the steal alone) by the side that has the ball
    # next is the turnover: it handed the ball over, live (not to a possession that opens on a rebound: that miss is
    # later than the steal, in a feed that lost its shots)
    beside = [_true("is_turnover").shift(k).over(**_over()).fill_null(False) for k in (-2, -1, 0, 1, 2)]
    ev = ev.join(runs, on=[_G, "_poss"], how="left", maintain_order="left").with_columns(
        pl.col("_unseen_to").fill_null(False),
        (_true("is_steal") & ~pl.any_horizontal(beside) & (pl.col("_team") == pl.col("_next_offense")))
        .fill_null(False)
        .alias("_lone_steal"),
    )
    ev = infer_foul_class(ev)
    base = indexed.drop(_FOUL_FILLED).join(
        ev.select("_ord", "possession_number", "offense_team_id", *_FOUL_FILLED),
        on="_ord",
        how="left",
        maintain_order="left",
    )
    return _attach(base.select(*indexed.columns, "possession_number", "offense_team_id"), ev, ESPN_CONTEXT_SCHEMA)


def ncaa_possession_context(pbp: pl.DataFrame, *, mens: bool = False) -> pl.DataFrame:
    """:data:`NCAA_CONTEXT_SCHEMA` appended to ``parse_ncaa_bb_game_pbp`` rows (with their descriptor columns).

    The possession and its offense are the page's ``poss_num`` / ``poss_team``. A game whose descriptors are
    all null (an unsplit 2009-10 page) gets null context columns. Context columns already on ``pbp`` are
    replaced.

    Args:
        pbp: One or more games of ``parse_ncaa_bb_game_pbp`` rows, in play order.
        mens: Men's games: ``is_foul_to_give`` reads each row's ``game_date`` for the men's shot clock (35
            seconds through 2014-15, :func:`~sportsdataverse._basketball_game_state.mens_college_shot_clock`).
            Default False, and a date that does not parse, read 30. True needs a ``game_date`` column.

    Returns:
        ``pbp`` with the columns appended; an empty ``pbp`` gets them typed and empty.

    Raises:
        ValueError: When ``pbp`` lacks a column the rules read (``game_date`` when ``mens`` is True).
    """
    if mens and "game_date" not in pbp.columns:
        raise ValueError("ncaa_possession_context(mens=True) needs a game_date column")
    pbp = pbp.drop(list(NCAA_CONTEXT_SCHEMA), strict=False)
    if pbp.is_empty():
        return pbp.with_columns(pl.lit(None, dtype=t).alias(c) for c, t in NCAA_CONTEXT_SCHEMA.items())
    mm_ss = pl.col("clock").str.extract_groups(r"^(\d+):(\d+(?:\.\d+)?)")
    indexed = pbp.with_row_index("_ord")
    ev = indexed.with_columns(
        pl.col("period").alias("_period"),
        (mm_ss.struct.field("1").cast(pl.Float64) * 60 + mm_ss.struct.field("2").cast(pl.Float64)).alias("_sec"),
        pl.col("event_team").alias("_team"),
        pl.col("poss_num").alias("_poss"),
        pl.col("poss_team").alias("_offense"),
        pl.col("home_score").alias("_home_score"),
        pl.col("away_score").alias("_away_score"),
        (_true("is_free_throw") & (pl.col("event_result") == "made")).alias("_made_ft"),
        pl.lit(False).alias("_pro"),
        (
            _mens_clock_on(pl.col("game_date"), pbp.schema["game_date"]) if mens else pl.lit(None, dtype=pl.Float64)
        ).alias("_shot_clock"),
        pl.col("foul_tech_class").alias("_tech_class"),
    )
    out = _attach(indexed, ev, {**NCAA_CONTEXT_SCHEMA, "_penalty": pl.Boolean()}, {"_penalty": "in_penalty"})
    unsplit = pl.col("is_field_goal").is_null().all().over(_G)
    out = out.with_columns(pl.when(~unsplit).then(pl.col(c)).alias(c) for c in NCAA_CONTEXT_SCHEMA)
    # the qualifier column the builder already carries (always null: the vendor prints no penalty token), filled
    # in place and in its dtype: 1 / 0 on a foul row, null elsewhere
    penalty = pl.when(~unsplit).then(pl.col("_penalty")).cast(pl.Int8).alias("in_penalty")
    return out.with_columns(penalty).drop("_penalty")


def v3_possession_context(pbp: pl.DataFrame, possessions: pl.DataFrame) -> pl.DataFrame:
    """:data:`V3_CONTEXT_SCHEMA` appended to stats.nba.com v3 pbp, on the possession engine's possessions.

    Each row takes the possession whose ``start_order_index``..``end_order_index`` holds its ``order_index``, and
    that possession's ``offense_team_id``. The v3 text's own ``team_fouls_period`` / ``in_penalty`` stay as they are
    (this module's rule reproduces them on the fixtures), and the pace flags (``is_transition``,
    ``is_garbage_time``, ``two_for_one``) live on the possessions release. Context columns already on ``pbp`` are
    replaced.

    Args:
        pbp: One or more games of ``enhanced_pbp_from_payload`` output (NBA, WNBA, G League), any row order.
        possessions: ``build_possessions`` output for the same games (``game_id``, ``start_order_index``,
            ``end_order_index``, ``possession_number``, ``offense_team_id``).

    Returns:
        ``pbp`` in its row order with the columns appended; a row no possession covers (the period rows, the
        opening jump ball) gets null possession columns. An empty ``pbp`` gets them typed and empty. In a G League
        period without a clock (null ``seconds_remaining``) what needs a time is null:
        ``seconds_into_possession``, ``is_foul_to_give``, ``is_intentional_foul``, ``is_putback`` on an
        unassisted shot after an offensive rebound, and ``is_clutch`` in a fourth quarter within the margin.

    Raises:
        ValueError: When a column the rules read is missing from either frame, the ``game_id`` dtypes differ, or
            two possessions' order-index spans overlap.
    """
    pbp = pbp.drop(list(V3_CONTEXT_SCHEMA), strict=False)
    if pbp.is_empty():
        return pbp.with_columns(pl.lit(None, dtype=t).alias(c) for c, t in V3_CONTEXT_SCHEMA.items())
    indexed, ev = _v3_events(pbp, possessions)
    out = _attach(indexed, ev, V3_CONTEXT_SCHEMA)
    measured = ("seconds_into_possession", "is_foul_to_give", "is_intentional_foul")
    return out.with_columns(pl.when(~ev["_untimed"]).then(pl.col(c)).alias(c) for c in measured)


def _v3_score(col: str) -> pl.Expr:
    """A v3 score string as Int64, null on a row that stamps no score (both sides ``""`` or ``"0"``)."""
    home, away = (pl.col(c).cast(pl.Utf8).str.strip_chars().fill_null("") for c in ("score_home", "score_away"))
    stamped = ~(home.is_in(["", "0"]) & away.is_in(["", "0"]))
    return pl.when(stamped).then(pl.col(col).cast(pl.Utf8).str.strip_chars().cast(pl.Int64, strict=False))


def _v3_events(pbp: pl.DataFrame, possessions: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """``pbp`` with its ``_ord`` and the canonical v3 rows for :func:`possession_context`."""
    span = ("start_order_index", "end_order_index")
    missing = [c for c in (_G, *span, "possession_number", "offense_team_id") if c not in possessions.columns]
    if missing:
        raise ValueError(f"v3_possession_context: possessions is missing column(s) {missing}")
    need = (_G, "order_index", "period", "seconds_remaining", "team_id", "score_home", "score_away", "shot_result")
    missing = [c for c in (*need, "shot_distance", "is_free_throw") if c not in pbp.columns]
    if missing:
        raise ValueError(f"v3_possession_context: pbp is missing column(s) {missing}")
    if pbp.schema[_G] != possessions.schema[_G]:
        raise ValueError(f"v3_possession_context: game_id dtypes differ ({pbp.schema[_G]} vs {possessions.schema[_G]})")
    start, end = (pl.col(c).cast(pl.Int64) for c in span)
    cover = possessions.select(
        _G,
        pl.int_ranges(start, end + 1).alias("_oi"),
        pl.col("possession_number").cast(pl.Int64).alias("_poss"),
        pl.col("offense_team_id").cast(pl.Int64).alias("_offense"),
    ).explode("_oi", empty_as_null=False)
    if cover.select(_G, "_oi").drop_nulls().is_duplicated().any():
        raise ValueError("v3_possession_context: two possessions' order_index spans overlap")
    rows = pbp.with_row_index("_row")
    order = rows.select("_row", _G, "order_index").sort(_G, "order_index", "_row")
    indexed = rows.join(order.select("_row").with_row_index("_ord"), on="_row", maintain_order="left").drop("_row")
    ev = indexed.join(
        cover,
        left_on=[_G, pl.col("order_index").cast(pl.Int64)],
        right_on=[_G, "_oi"],
        how="left",
        maintain_order="left",
    )
    ev = ev.join(working_seconds(pbp), on=[_G, "order_index"], how="left", maintain_order="left").with_columns(
        pl.col("period").alias("_period"),
        pl.coalesce("_working", "seconds_remaining").alias("_sec"),
        pl.col("_working").is_not_null().alias("_untimed"),
        pl.col("team_id").cast(pl.Int64).alias("_team"),
        # v3 stamps the running score only on a scoring row: "" elsewhere, or "0" on both sides in pre-2017-18
        # payloads, which is never a real score (a make leaves one side at 1 or more). A free throw's shot_result
        # is always empty, so a make is a free throw that stamps a score (nba_possession_rules.is_made_ft_row).
        *(_v3_score(c).alias(a) for c, a in (("score_home", "_home_score"), ("score_away", "_away_score"))),
        (_true("is_free_throw") & _v3_score("score_home").is_not_null()).alias("_made_ft"),
        pl.col("shot_distance").cast(pl.Float64).alias("_dist"),
        pl.lit(True).alias("_pro"),
    )
    return indexed, ev
