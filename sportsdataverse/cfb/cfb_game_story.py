"""Football game story: how the winner won it, in expected points (college; the NFL binds it too).

The football adapter of :mod:`sportsdataverse._common.game_story`. It reads the ESPN-processed play
frame (:class:`~sportsdataverse.cfb.cfb_pbp.CFBPlayProcess` / ``NFLPlayProcess`` output, the
``espn_cfb_pbp`` / ``espn_nfl_pbp`` releases), whose ``EPA`` is the offense's expected points added
and ``wpa`` its win-probability change. :mod:`sportsdataverse.nfl.nfl_game_story` binds the NFL.

Each side's value for an EPA edge is the sum of its offense's ``EPA`` over the edge's plays, so a
defense's work shows as the other offense's lower EPA, and ``points_worth`` is the winner's less the
loser's.

* **Accounting** (every play with an EPA, once): ``passing`` (``pass`` scrimmage plays), ``rushing``
  (``rush`` scrimmage plays), ``special_teams`` (kickoffs, punts and field goals) and ``other``
  (penalties without a play, kneels, conversions). Their sum is the net EPA, which telescopes to the
  margin less the expected points that halves start and end with: close to it, not equal.
* **Splits**: ``turnovers`` (plays the offense turned over, ``is_pos_team_turnover``),
  ``explosive_plays`` (``EPA_explosive``), ``red_zone`` (scrimmage plays from 20 yards out or closer),
  ``late_downs`` (``late_down``: third and fourth down) and ``success_rate``. The success rate's value is
  each offense's rate on scrimmage plays (``EPA_success``); its points are
  ``(rate - game rate) * plays * (e_s - e_f)``, the successes above the game's pooled rate priced at the
  game's own mean EPA of a successful play less an unsuccessful one.

The moment is the play with the largest ``|wpa|`` (turned to the home side), among the plays whose
``wpa`` measures the play itself:

* not a row that is no play (timeouts, the two-minute warning, end-of-period rows; defensive: their
  ``wpa`` is 0 in the 2025-26 releases);
* not before the game's first scrimmage play unless it scores: the opening kickoff's ``wp_before`` is the
  pregame line, so its ``wpa`` is the step from the line to the in-game model, not the kick (in a
  lopsided game that step outweighs every play). A play scores when either side's running score rises
  above its highest before it; the game's first row has nothing before it, so it scores only when its
  type is a touchdown (a kick or fumble return), since a frame can open on a score already posted;
* where the frame has ``home_wp_before`` and ``home_wp_after``, not a play that leaves the score as it
  was while its ``home_wp_after`` sits more than ``0.05`` from the ``home_wp_before`` of the next play in
  the same period: the after-state was misread (a 2-yard gain parsed as ending at the 1, an onside kick
  priced for the wrong team, the snap before a last-second field goal read as ending at the 1 with no
  time left), so the ``wpa`` is not the play's. Timeout rows in between are passed over (their own
  ``home_wp_before`` can be stale) and widen the tolerance to ``0.15``, since a timeout moves the next
  play's starting state on its own; across a period break a play is not judged. ``0.05`` is a judgment
  inside the working range (about 0.03 to 0.09: from 0.10 the Ohio State-Michigan 2026 misread at 0.091
  passes); a play whose after-state is misread is left out, not re-measured.

Field goals, punts, penalties and kick returns stay in, though the frame does not count them as
scrimmage plays: a winning field goal is often the moment. A game where no play passes falls back
to the ``deciding_score`` moment. A partial record is dropped with a :class:`UserWarning` (unless ``schedule``
tells it, below): a game whose
plays stop before the fourth quarter short of its final (the old feed's stub games, or a live game not yet
in it; a game called early, whose plays reach its final, is kept), or whose plays carry no period. The top performer is the player with the most EPA as passer,
rusher or receiver combined (a target credits both; ties: touchdowns).

Given the schedule's finals (``schedule``), a game whose plays stop before the fourth quarter short of its
final is told on them instead of dropped, when the schedule has its final and at least one of its plays carries
an EPA (an offense and a play to price): its final is the schedule's, matched to the plays' teams by id (a
schedule that lists the sides the other way round is turned to the plays' home side; one naming other teams, or
with a side's final below the score where the plays stop, is not used), and ``summary.pbp_partial`` is true, with
``periods_agree`` false and ``n_periods`` under 4. Its edges, moment, periods, runs and performers are the plays'
own, so they tell only the part of the game the plays reach, and it has no ``deciding_score`` moment (the score
that put the winner ahead for good may come after the plays stop). The schedule's final is the one the story
takes even where the release has its own (on the 2004-2026 release the two agree on every such game). A game
whose plays stop where the schedule's final says (no release final) is whole, not partial. Otherwise the schedule
is not read: a whole game keeps the release's final. The old feed's stub games (a few unprocessed rows: no
offense, no EPA, often no team ids) stay dropped.
"""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._common.game_story import drop_rows_without_game_id, game_story

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["cfb_game_story"]

_REGULATION = 4
_SPECIAL = r"(?i)kickoff|punt|field goal"
_SCRIM = pl.col("scrimmage_play").fill_null(False) == True
#: accounting edges -> the plays each covers (together, every play with an EPA once)
_ACCOUNTING: dict[str, pl.Expr] = {
    "passing": _SCRIM & (pl.col("pass").fill_null(False) == True),
    "rushing": _SCRIM & (pl.col("rush").fill_null(False) == True) & (pl.col("pass").fill_null(False) == False),
}
#: split edges -> their plays
_SPLITS: dict[str, pl.Expr] = {
    "turnovers": pl.col("is_pos_team_turnover").fill_null(False) == True,
    "explosive_plays": pl.col("EPA_explosive").fill_null(False) == True,
    "red_zone": _SCRIM & (pl.col("start.yardsToEndzone") <= 20).fill_null(False),
    "late_downs": _SCRIM & (pl.col("late_down").fill_null(False) == True),
}
_EDGE_ORDER = (
    "passing",
    "rushing",
    "special_teams",
    "other",
    "turnovers",
    "explosive_plays",
    "success_rate",
    "red_zone",
    "late_downs",
)
#: rows that are no play: never the moment, and passed over when finding the play after one
_NOT_PLAYS = (
    "Timeout",
    "Official Timeout",
    "Two-minute warning",
    "Two-Minute Warning",
    "End Period",
    "End of Half",
    "End of Game",
)
#: a kickoff's text, college ("kickoff") or NFL ("kicks 65 yards")
_KICK_TEXT = r"(?i)\bkickoff\b|\bkicks\b"
#: a touchdown play's type ("Kickoff Return Touchdown", "Fumble Return Touchdown"): the only score that can come
#: before the first snap (a safety or a field goal is a snap or follows one). The type, not the text: the text
#: can name a score that did not stand ("... return 100 yards TOUCHDOWN nullified by penalty")
_SCORE_TYPE = r"(?i)touchdown"
#: the most a play's ``home_wp_after`` may sit from the next play's ``home_wp_before`` for its ``wpa`` to count
_WP_AGREE = 0.05
#: the same, when a timeout row sits between the play and the next (the 99.5th percentile of a clean play's gap
#: across a timeout is 0.08 in college 2026 and 0.07 in the NFL 2025; a misread onside kick sits about 0.4 off)
_WP_AGREE_ACROSS_TIMEOUT = 0.15
#: the schedule columns ``schedule=`` reads (the ``cfb_schedules`` release / ``load_cfb_schedule`` names)
_SCHEDULE_COLUMNS = ("game_id", "home_id", "away_id", "home_points", "away_points")


def _schedule_finals(schedule: pl.DataFrame, last: pl.DataFrame) -> pl.DataFrame:
    """``game_id`` with ``_sh`` / ``_sa``, the schedule's final turned to the plays' home side, for the games of
    ``last`` whose schedule row names the plays' two teams, has both scores (and is ``completed`` where the
    schedule says), and is no lower on either side than the plays' last running score (``_h`` / ``_a``)."""
    missing = [c for c in _SCHEDULE_COLUMNS if c not in schedule.columns]
    if missing:
        raise pl.exceptions.ColumnNotFoundError(f"schedule has no {missing}")
    # the game id cast at the boundary as the plays' is (strict: a bad id raises); a team id or score that is not
    # a number reads null, so one malformed row cannot sink the whole games of the call
    sched = schedule.select(
        pl.col("game_id").cast(pl.Int64),
        *(pl.col(c).cast(pl.Int64, strict=False) for c in _SCHEDULE_COLUMNS[1:]),
        (pl.col("completed").fill_null(False) == True).alias("_done")  # noqa: E712
        if "completed" in schedule.columns
        else pl.lit(True).alias("_done"),
    ).filter(pl.col("_done") & pl.col("home_points").is_not_null() & pl.col("away_points").is_not_null())
    j = last.select("game_id", "homeTeamId", "awayTeamId", "_h", "_a").join(sched, on="game_id", how="inner")
    same = (pl.col("home_id") == pl.col("homeTeamId")) & (pl.col("away_id") == pl.col("awayTeamId"))
    flip = (pl.col("home_id") == pl.col("awayTeamId")) & (pl.col("away_id") == pl.col("homeTeamId"))
    out = j.filter((same | flip).fill_null(False)).select(
        "game_id",
        "_h",
        "_a",
        pl.when(same).then("home_points").otherwise("away_points").alias("_sh"),
        pl.when(same).then("away_points").otherwise("home_points").alias("_sa"),
    )
    # a running score only rises: a final below where the plays stop belongs to another game or another feed
    # rows that name the plays' teams, one per game (the first; a row naming other teams never shadows it)
    return (
        out.filter(((pl.col("_sh") >= pl.col("_h")) & (pl.col("_sa") >= pl.col("_a"))).fill_null(True))
        .select("game_id", "_sh", "_sa")
        .unique("game_id", keep="first", maintain_order=True)
    )


def _plays(pbp: pl.DataFrame) -> pl.DataFrame:
    """The plays with an ``_phase`` (the accounting edge each belongs to) and the ids cast."""
    # the processor's own frame names the offense ``pos_team``; the releases rename it ``pos_team_id``
    if "pos_team_id" not in pbp.columns and "pos_team" in pbp.columns:
        pbp = pbp.rename({"pos_team": "pos_team_id"})
    phase = (
        pl.when(_ACCOUNTING["passing"])
        .then(pl.lit("passing"))
        .when(_ACCOUNTING["rushing"])
        .then(pl.lit("rushing"))
        .when(~_SCRIM & pl.col("type.text").cast(pl.Utf8).str.contains(_SPECIAL).fill_null(False))
        .then(pl.lit("special_teams"))
        .otherwise(pl.lit("other"))
    )
    return pbp.with_columns(
        pl.col("game_id").cast(pl.Int64),
        pl.col("pos_team_id").cast(pl.Int64),
        pl.col("homeTeamId").cast(pl.Int64),
        pl.col("awayTeamId").cast(pl.Int64),
        pl.col("EPA").cast(pl.Float64),
        phase.alias("_phase"),
    )


def _edges(p: pl.DataFrame) -> pl.DataFrame:
    """:data:`~sportsdataverse._common.game_story.EDGE_ROWS_SCHEMA` rows for every game and offense."""
    off = p.filter(pl.col("pos_team_id").is_not_null() & pl.col("EPA").is_not_null() & pl.col("EPA").is_not_nan())
    by = ["game_id", pl.col("pos_team_id").alias("team_id")]
    phases = (
        off.group_by(*by, "_phase")
        .agg(pl.col("EPA").sum().alias("value"))
        .select("game_id", "team_id", pl.col("_phase").alias("edge"), "value")
    )
    splits = [
        off.filter(mask)
        .group_by(*by)
        .agg(pl.col("EPA").sum().alias("value"))
        .select("game_id", "team_id", pl.lit(name).alias("edge"), "value")
        for name, mask in _SPLITS.items()
    ]
    # every side gets every EPA edge, 0 when it had none of those plays
    teams = off.select("game_id", pl.col("pos_team_id").alias("team_id")).unique()
    grid = teams.join(pl.DataFrame({"edge": [e for e in _EDGE_ORDER if e != "success_rate"]}), how="cross")
    epa = grid.join(pl.concat([phases, *splits], how="vertical_relaxed"), on=["game_id", "team_id", "edge"], how="left")
    epa = epa.with_columns(pl.col("value").fill_null(0.0), pl.col("value").fill_null(0.0).alias("points"))
    scrim = off.filter(_SCRIM).with_columns((pl.col("EPA_success").fill_null(False) == True).alias("_s"))
    price = scrim.group_by("game_id").agg(
        pl.col("_s").mean().alias("_g_rate"),
        (pl.col("EPA").filter(pl.col("_s")).mean() - pl.col("EPA").filter(pl.col("_s") == False).mean()).alias(
            "_e_gap"
        ),
    )
    sr = (
        scrim.group_by(*by)
        .agg(pl.col("_s").mean().alias("value"), pl.len().alias("_n"))
        .join(price, on="game_id", how="left")
        .with_columns(
            ((pl.col("value") - pl.col("_g_rate")) * pl.col("_n") * pl.col("_e_gap")).alias("points"),
            pl.lit("success_rate").alias("edge"),
        )
    )
    cols = ["game_id", "team_id", "edge", "value", "points"]
    order = {e: i for i, e in enumerate(_EDGE_ORDER)}
    return pl.concat([epa.select(cols), sr.select(cols)], how="vertical_relaxed").with_columns(
        pl.col("edge").replace_strict(order, return_dtype=pl.Int64).alias("edge_order"),
        pl.when(pl.col("edge").is_in(["passing", "rushing", "special_teams", "other"]))
        .then(pl.lit("accounting"))
        .otherwise(pl.lit("split"))
        .alias("kind"),
        pl.lit("points").alias("unit"),
    )


def _players(p: pl.DataFrame) -> pl.DataFrame:
    """Each player's EPA as passer, rusher or receiver, and touchdowns (the tiebreak)."""
    roles = []
    for role, td in (("passer", "pass_td"), ("rusher", "rush_td"), ("receiver", "pass_td")):
        if f"{role}_player_id" not in p.columns:
            continue
        roles.append(
            p.filter(
                pl.col(f"{role}_player_id").is_not_null() & pl.col("EPA").is_not_null() & pl.col("EPA").is_not_nan()
            ).select(
                "game_id",
                pl.col("pos_team_id").alias("team_id"),
                pl.col(f"{role}_player_id").cast(pl.Int64).alias("player_id"),
                pl.col(f"{role}_player_name").cast(pl.Utf8).alias("player_name"),
                "EPA",
                (pl.col(td).fill_null(False) == True).cast(pl.Float64).alias("_td")
                if td in p.columns
                else pl.lit(0.0).alias("_td"),
            )
        )
    if not roles:
        return pl.DataFrame(
            schema={
                "game_id": pl.Int64,
                "team_id": pl.Int64,
                "player_id": pl.Int64,
                "player_name": pl.Utf8,
                "metric": pl.Utf8,
                "value": pl.Float64,
                "tiebreak": pl.Float64,
            }
        )
    return (
        pl.concat(roles)
        .group_by("game_id", "team_id", "player_id")
        .agg(
            pl.col("player_name").drop_nulls().first(),
            pl.col("EPA").sum().alias("value"),
            pl.col("_td").sum().alias("tiebreak"),
        )
        .with_columns(pl.lit("epa").alias("metric"))
    )


def _moment_candidate(q: pl.DataFrame) -> pl.Expr:
    """True on the plays of ``q`` whose ``wpa`` may be the moment (the rules in the module docstring).

    The expression reads each play's neighbors, so it must run on ``q`` in game order (``game_id``, then
    ``game_play_number``); ``q`` is read only for its column names.
    """
    g = "game_id"
    not_play = pl.col("type.text").cast(pl.Utf8).is_in(_NOT_PLAYS).fill_null(False)
    i = pl.int_range(pl.len(), dtype=pl.Int64).over(g)
    # a kick the frame marks as a scrimmage play (an opening kickoff fumbled to the kicking team) is not a snap
    kick = pl.col("text").cast(pl.Utf8).str.contains(_KICK_TEXT).fill_null(False)
    first_snap = pl.when(_SCRIM & (kick == False)).then(i).min().over(g)
    # a score: either side's running score above its highest before the play, so a stale row that dips back
    # to an earlier score is not one, nor is the row after it that restores the score. The game's first row
    # has no row before it: it scores only when its type is a touchdown, since a frame can open on a score already
    # posted (the scoring play missing), which would otherwise let the opening kickoff's pregame step through
    first_scores = (i == 0) & pl.col("type.text").cast(pl.Utf8).str.contains(_SCORE_TYPE).fill_null(False)
    scored = first_scores
    for side in ("homeScore", "awayScore"):
        run = pl.col(side).cast(pl.Int64, strict=False).forward_fill().fill_null(0)
        scored = scored | (run > run.cum_max().shift(1)).fill_null(False).over(g)
    ok = (not_play == False) & ((i >= first_snap) | scored).fill_null(False)
    if {"home_wp_before", "home_wp_after"} <= set(q.columns):
        # judged against the next play, in the same period: the college model's win probability steps at a
        # quarter break on its own (2.3% of 2026's Q1-Q2 pairs move more than 0.05 across it, 0.3% within a
        # quarter). A timeout row in between is passed over but moves that play's starting state (timeouts
        # left, the clock), so the play is held to the wider _WP_AGREE_ACROSS_TIMEOUT there
        # the next play's state, read on that play even where it is null (then the play is not judged): a NaN
        # marks a play's missing value so the backward fill passes over timeout rows only
        ref = not_play == False
        wp_mark = pl.col("home_wp_before").cast(pl.Float64).fill_null(float("nan"))
        nxt_wp = pl.when(ref).then(wp_mark).shift(-1).backward_fill().over(g).fill_nan(None)
        period_mark = pl.col("period.number").cast(pl.Float64).fill_null(float("nan"))
        nxt_period = pl.when(ref).then(period_mark).shift(-1).backward_fill().over(g).fill_nan(None)
        adjacent = (not_play.shift(-1).over(g) == False).fill_null(False)
        tol = pl.when(adjacent).then(pl.lit(_WP_AGREE)).otherwise(pl.lit(_WP_AGREE_ACROSS_TIMEOUT))
        gap = (pl.col("home_wp_after") - nxt_wp).abs()
        same_period = (nxt_period == pl.col("period.number").cast(pl.Float64)).fill_null(False)
        misread = (same_period & (scored == False) & (gap > tol)).fill_null(False)
        ok = ok & (misread == False)
    return ok


def _football_game_story(pbp: pl.DataFrame, schedule: pl.DataFrame | None = None) -> dict[str, pl.DataFrame]:
    """:func:`cfb_game_story` without the pandas option: the frames for the ESPN-processed play frame ``pbp``
    (a partial game told on ``schedule``'s final where it has one)."""
    (pbp,) = drop_rows_without_game_id(pbp=pbp)
    p = _plays(pbp)
    priced = pl.col("pos_team_id").is_not_null() & pl.col("EPA").is_not_null() & pl.col("EPA").is_not_nan()
    last = (
        p.sort("game_id", "game_play_number", maintain_order=True)
        .group_by("game_id", maintain_order=True)
        .agg(
            pl.col("homeTeamId", "awayTeamId").drop_nulls().first(),
            pl.col("homeScore").drop_nulls().last().cast(pl.Int64).alias("_h"),
            pl.col("awayScore").drop_nulls().last().cast(pl.Int64).alias("_a"),
            pl.col("period.number").cast(pl.Int64, strict=False).max().alias("_reach"),
            priced.any().alias("_priced"),
            # each side's official final where the frame has it, independently of the other's
            *(
                pl.col(c).drop_nulls().first().cast(pl.Int64).alias(a)
                if c in p.columns
                else pl.lit(None, dtype=pl.Int64).alias(a)
                for c, a in (("homeFinalScore", "_hf"), ("awayFinalScore", "_af"))
            ),
        )
    )
    # partial records, dropped: a game whose plays stop before the fourth quarter short of its final (the old
    # feed's stub games end in the first or second quarter with no final; a game called early and ruled final
    # where its plays end is kept), and a game whose plays carry no period at all
    no_period = pl.col("_reach").is_null()
    if schedule is None:
        last = last.with_columns(pl.lit(None, dtype=pl.Int64).alias("_sh"), pl.lit(None, dtype=pl.Int64).alias("_sa"))
    else:
        last = last.join(_schedule_finals(schedule, last), on="game_id", how="left", maintain_order="left")
    # the plays reach the final: the release's, else the schedule's (a game called early is whole)
    reached = (pl.coalesce("_hf", "_sh") == pl.col("_h")) & (pl.coalesce("_af", "_sa") == pl.col("_a"))
    short = (pl.col("_reach") < _REGULATION) & ~reached.fill_null(False)
    # a partial game the schedule has a final for, with a play to price, is told on that final (pbp_partial)
    partial = (short & pl.col("_sh").is_not_null() & pl.col("_sa").is_not_null() & pl.col("_priced")).fill_null(False)
    short = short & ~partial
    dropped = {
        "carry no period": last.filter(no_period)["game_id"],
        "end before the fourth quarter short of their final": last.filter(short.fill_null(False))["game_id"],
    }
    for why, ids in dropped.items():
        if ids.len():
            warnings.warn(
                f"game_story: dropped {ids.len()} game(s) whose plays {why} (a partial play-by-play): "
                f"{ids.sort().head(10).to_list()}",
                UserWarning,
                stacklevel=3,
            )
    keep = ~(no_period | short).fill_null(False)
    last = last.filter(keep)
    p = p.join(last.select("game_id"), on="game_id", how="semi")
    games = last.select(
        "game_id",
        pl.col("homeTeamId").alias("home_team_id"),
        pl.col("awayTeamId").alias("away_team_id"),
        # a partial game's final is the schedule's; else the release's final, else the last running score
        pl.when(partial).then("_sh").otherwise(pl.coalesce("_hf", "_h")).alias("home_score"),
        pl.when(partial).then("_sa").otherwise(pl.coalesce("_af", "_a")).alias("away_score"),
        pl.lit(_REGULATION, dtype=pl.Int64).alias("regulation_periods"),
        partial.alias("pbp_partial"),
    )
    home = pl.col("pos_team_id") == pl.col("homeTeamId")
    q = p.sort("game_id", pl.col("game_play_number").cast(pl.Int64), maintain_order=True)  # game order
    plays = q.select(
        "game_id",
        pl.col("id").cast(pl.Int64).alias("play_id"),
        pl.col("game_play_number").cast(pl.Int64).alias("order"),
        pl.col("period.number").cast(pl.Int64).alias("period"),
        pl.col("clock.displayValue").cast(pl.Utf8).alias("clock"),
        pl.col("pos_team_id").alias("team_id"),
        pl.col("text").cast(pl.Utf8),
        pl.col("homeScore").cast(pl.Int64).alias("home_score"),
        pl.col("awayScore").cast(pl.Int64).alias("away_score"),
        pl.when(pl.col("pos_team_id").is_null() | (_moment_candidate(q) == False))
        .then(None)
        .when(home)
        .then(pl.col("wpa"))
        .otherwise(-pl.col("wpa"))
        .cast(pl.Float64)
        .alias("wpa"),
    )
    story = game_story(games, _edges(p), plays, _players(p))
    # a partial game's plays cannot show the score that put the winner ahead for good: no deciding_score moment
    cut = story["summary"].filter(pl.col("pbp_partial")).select("game_id")
    if cut.height:
        story["moment"] = story["moment"].filter(
            ~(pl.col("game_id").is_in(cut["game_id"].implode()) & (pl.col("rule") == "deciding_score"))
        )
    return story


def cfb_game_story(
    pbp: pl.DataFrame, *, schedule: pl.DataFrame | None = None, return_as_pandas: bool = False
) -> dict[str, pl.DataFrame] | dict[str, pd.DataFrame]:
    """How the winner won it, for one or many college football games: edges in EPA, the moment, periods, runs, performers.

    Args:
        pbp: The ESPN-processed plays of one or many games: ``load_cfb_pbp`` (the ``espn_cfb_pbp``
            release) or a live game's ``CFBPlayProcess.plays_frame`` (set by ``run_processing_pipeline()``). Needs ``game_id``,
            ``id``, ``game_play_number``, ``period.number``, ``clock.displayValue``, ``text``,
            ``pos_team_id`` (the processor's frame calls it ``pos_team``), ``homeTeamId``, ``awayTeamId``, ``homeScore``, ``awayScore``, ``EPA``, ``wpa``,
            ``scrimmage_play``, ``pass``, ``rush``, ``type.text``, ``is_pos_team_turnover``,
            ``EPA_explosive``, ``EPA_success``, ``start.yardsToEndzone``, ``late_down`` and the
            ``passer`` / ``rusher`` / ``receiver`` ``_player_id`` / ``_player_name`` columns. With
            ``home_wp_before`` and ``home_wp_after`` too (both releases and the processor carry them), plays
            whose after-state was misread are kept out of the moment.
        schedule: The games' schedule rows, to tell a partial play-by-play on the schedule's final:
            ``load_cfb_schedule`` (the ``cfb_schedules`` release) or any frame with ``game_id``, ``home_id``,
            ``away_id``, ``home_points`` and ``away_points`` (and ``completed``, read where present: a row that
            is not completed has no final). A game whose plays stop before the fourth quarter short of its
            final is then told when the schedule's row names its two teams and has both scores, neither below
            where the plays stop, and at least one of its plays carries an EPA, with ``summary.pbp_partial``
            true (see the module docstring). ``None``
            (the default) drops such games, as before.
        return_as_pandas: Return pandas frames instead of polars.

    Returns:
        ``{"summary", "edges", "moment", "periods", "runs", "performers"}``, the frames of
        :data:`~sportsdataverse._common.game_story.GAME_STORY_SCHEMAS`. ``summary.pbp_partial`` is true
        for a game told on a partial play-by-play and the schedule's final (only with ``schedule``). Edges are the accounting
        phases (``passing``, ``rushing``, ``special_teams``, ``other``) and the splits
        (``turnovers``, ``explosive_plays``, ``success_rate``, ``red_zone``, ``late_downs``), each in
        expected points and ranked by ``points_worth``. The moment is the largest-``|wpa|`` play from
        the first snap on (an opening kickoff only if it scores), never a timeout row, and never a play
        that leaves the score as it was while its ``home_wp_after`` sits more than 0.05 from the next
        play's ``home_wp_before`` in the same period (0.15 across a timeout; see the module docstring). The
        final score is the release's
        ``homeFinalScore`` / ``awayFinalScore`` where present, else the last running score (a partial
        game told on ``schedule``: the schedule's). Plays without a ``game_id``, games whose plays stop
        before the fourth quarter short of their final (a partial play-by-play, or a live game not yet in it)
        that ``schedule`` does not rescue, and games whose plays carry no period are dropped with a
        :class:`UserWarning`.

    Raises:
        polars.exceptions.ColumnNotFoundError: If ``pbp`` lacks a column named above, or ``schedule`` one of
            its five.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb import load_cfb_pbp
            from sportsdataverse.cfb.cfb_game_story import cfb_game_story
            pbp = load_cfb_pbp([2025]).filter(pl.col("game_id") == 401752873)
            story = cfb_game_story(pbp)
            story["edges"].head(3)

        A live game::

            from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
            proc = CFBPlayProcess(gameId=401752873)
            proc.espn_cfb_pbp()
            proc.run_processing_pipeline()
            cfb_game_story(proc.plays_frame)["moment"]

        The deciding play of each game in a week::

            week = load_cfb_pbp([2025]).filter(pl.col("week") == 5)
            cfb_game_story(week)["moment"].select("game_id", "text", "winner_wpa")

        A season with the old feed's partial play-by-plays told on the schedule's final::

            from sportsdataverse.cfb import load_cfb_schedule
            story = cfb_game_story(load_cfb_pbp([2007]), schedule=load_cfb_schedule([2007]))
            story["summary"].filter(pl.col("pbp_partial"))

        See Also:
            * `cfbfastR`_ -- the R companion for college football play-by-play

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    story = _football_game_story(pbp, schedule)
    if return_as_pandas:
        return {k: v.to_pandas() for k, v in story.items()}
    return story
