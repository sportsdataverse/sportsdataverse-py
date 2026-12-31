"""End-of-period 2-for-1s in the college game: the NBA flags' logic on the stats.ncaa.org releases.

:func:`ncaa_two_for_one_flags` marks ``ncaa_{mbb,wbb}_possessions`` rows with the columns
:func:`~sportsdataverse.nba.nba_possession_flags.add_two_for_one_flags` gives the NBA, and
:func:`ncaa_two_for_one_summary` totals them. No published file carries these columns: a caller adds them.

What is the same as the NBA: a team gets the ball near a period's end and either shoots early enough to have the
ball again (``went``) or uses the shot clock down and leaves the last shot to the opponent (``held``); early
turnovers and trips to the line are ``other``; the outcome is the rest of the period. The outcome code is the NBA's own.

What differs is :data:`NCAA_TWO_FOR_ONE_RULES`, by league and season: the shot clock (men 35 seconds through 2014-15,
30 since; women 30 throughout), the go floor (the first-shot clock from which the ball comes back, fitted per rule
era by ``tools/models/ncaa_two_for_one_window.py``) and regulation's last period (men 2; women 2 through 2014-15 and 4
since). The window is **not** fitted on college games: it is the NBA's, which starts 6 and ends 19 seconds
above its floor, moved to the college floor. The rule that set the NBA window looks for seconds where teams shoot
sooner than usual, and college shows none strong enough (``tools/models/ncaa_two_for_one_summary.csv``).
So ``went`` says what happened, not that the team meant it: most college ``went`` possessions are ordinary quick ones.
``tools/models/ncaa_two_for_one_points.py`` holds the go rates and points of five published seasons per league.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final, NamedTuple

import polars as pl

from sportsdataverse.nba.nba_possession_flags import (
    _SEQ_KEYS,
    TWO_FOR_ONE_GO_FLOOR,
    TWO_FOR_ONE_SCHEMA,
    TWO_FOR_ONE_WINDOW,
    _check_boot,
    _choice,
    _sequence_outcomes,
    _summarize,
    _summary_rows,
)

__all__ = ["NCAA_TWO_FOR_ONE_RULES", "NcaaTwoForOneRule", "ncaa_two_for_one_flags", "ncaa_two_for_one_summary"]


class NcaaTwoForOneRule(NamedTuple):
    """One rule era: its first season (the ending year), shot clock, go floor and regulation's last period."""

    first_season: int
    shot_clock: float
    go_floor: float
    last_period: int

    @property
    def window(self) -> tuple[float, float]:
        """``(lo, hi]`` on the change clock: the NBA window, moved by the difference of the two go floors."""
        lo, hi = (edge - TWO_FOR_ONE_GO_FLOOR + self.go_floor for edge in TWO_FOR_ONE_WINDOW)
        return lo, hi


#: Each league's rule eras, oldest first; the last one runs on. 2009-10 and before are left out (the 2010 release's
#: possessions are broken, about 10 a game). The 2019-20 eras are the 20-second reset after an offensive rebound.
NCAA_TWO_FOR_ONE_RULES: Final[Mapping[str, tuple[NcaaTwoForOneRule, ...]]] = MappingProxyType(
    {
        "mens": (
            NcaaTwoForOneRule(2011, 35.0, 41.0, 2),
            NcaaTwoForOneRule(2016, 30.0, 36.0, 2),
            NcaaTwoForOneRule(2020, 30.0, 36.0, 2),
        ),
        "womens": (
            NcaaTwoForOneRule(2011, 30.0, 34.0, 2),
            NcaaTwoForOneRule(2016, 30.0, 34.0, 4),
            NcaaTwoForOneRule(2020, 30.0, 35.0, 4),
        ),
    }
)

_KEYS: Final[list[str]] = ["contest_id", "poss_num"]
_PBP_COLS: Final[list[str]] = [
    *_KEYS,
    "season",
    "period",
    "clock",
    "home",
    "away",
    "poss_team",
    "event_team",
    "event_type",
    "event_result",
    "shot_value",
    "home_score",
    "away_score",
]


def _rules(league: str) -> tuple[NcaaTwoForOneRule, ...]:
    if league not in NCAA_TWO_FOR_ONE_RULES:
        raise ValueError(f"league must be one of {list(NCAA_TWO_FOR_ONE_RULES)}, got {league!r}")
    return NCAA_TWO_FOR_ONE_RULES[league]


def _by_season(league: str) -> pl.DataFrame:
    """``season`` (an era's first) with ``_lo``, ``_hi``, ``_floor``, ``_shot_clock`` and ``_last``, for an as-of join."""
    eras = _rules(league)
    return pl.DataFrame(
        [(e.first_season, *e.window, e.go_floor, e.shot_clock, e.last_period) for e in eras],
        schema={
            "season": pl.Int64,
            "_lo": pl.Float64,
            "_hi": pl.Float64,
            "_floor": pl.Float64,
            "_shot_clock": pl.Float64,
            "_last": pl.Int64,
        },
        orient="row",
    )


def _need(name: str, frame: pl.DataFrame, cols: list[str]) -> None:
    missing = [c for c in cols if c not in frame.columns]
    if missing:
        raise ValueError(f"{name} is missing columns {missing}")


def _every_possession(pbp: pl.DataFrame, league: str) -> pl.DataFrame:
    """The play-by-play's possessions under the NBA frame's names, ready for its choice and outcome code.

    Teams go by name: a non-Division I team has no ESPN id.
    """
    parts = pl.col("clock").str.split(":")
    mins, secs = (parts.list.get(i, null_on_oob=True).cast(pl.Float64, strict=False) for i in (0, 1))
    free_throw = pl.col("event_type").eq_missing(pl.lit("Free Throw"))
    shot = pl.col("event_result").is_in(["made", "missed"]) & ~free_throw
    own_points = (
        pl.when((pl.col("event_result") == "made") & (pl.col("event_team") == pl.col("poss_team")))
        .then(pl.when(free_throw).then(1).otherwise(pl.col("shot_value")))
        .fill_null(0)
    )
    lead = pl.col("home_score").forward_fill().over("contest_id") - pl.col("away_score").forward_fill().over(
        "contest_id"
    )
    side = ["game_id", "period"]
    return (
        pbp.select(_PBP_COLS)
        .with_columns(
            (mins * 60 + secs).alias("_sec"),
            own_points.alias("_pts"),
            lead.shift(1).over("contest_id").fill_null(0).alias("_lead"),
        )
        .filter(pl.col("poss_num").is_not_null() & pl.col("poss_team").is_not_null())
        .group_by(_KEYS, maintain_order=True)
        .agg(
            pl.col("season").first().cast(pl.Int64),
            pl.col("period", "home", "away").first(),
            pl.col("poss_team").first().alias("offense_team_id"),
            pl.col("_sec").first().alias("_start"),
            pl.col("_sec").last().alias("end_seconds_remaining"),
            pl.col("_sec").filter(shot).first().alias("first_shot_clock"),
            pl.col("_pts").sum().cast(pl.Int64).alias("points"),
            pl.col("_lead").first(),
        )
        .rename({"contest_id": "game_id", "poss_num": "possession_number"})
        .sort("game_id", "possession_number")
        .with_columns((pl.col("offense_team_id") == pl.col("home")).alias("_home_ball"))
        .with_columns(
            pl.coalesce(pl.col("end_seconds_remaining").shift(1).over(side), pl.col("_start")).alias("change_clock"),
            pl.when(pl.col("_home_ball")).then(pl.col("away")).otherwise(pl.col("home")).alias("defense_team_id"),
            pl.when(pl.col("_home_ball")).then(pl.col("_lead")).otherwise(-pl.col("_lead")).alias("margin_at_change"),
            pl.col("points").cum_sum(reverse=True).over(_SEQ_KEYS).alias("_rcum"),
        )
        .with_row_index("_row")
        .sort("season")
        .join_asof(_by_season(league), on="season", strategy="backward")
        .with_columns(
            _choice("sdv", (pl.col("_lo"), pl.col("_hi")), pl.col("_floor"), pl.col("_shot_clock")).alias("two_for_one")
        )
        .sort("_row")
    )


def ncaa_two_for_one_flags(possessions: pl.DataFrame, pbp: pl.DataFrame, *, league: str) -> pl.DataFrame:
    """Append the 2-for-1 choice and its end-of-period outcome to college possessions.

    The college version of :func:`~sportsdataverse.nba.nba_possession_flags.add_two_for_one_flags`, with the same
    columns, for ``ncaa_mbb_possessions`` and ``ncaa_wbb_possessions``. A possession is in the window when the ball
    changed hands with this many seconds left in the period, ``(lo, hi]``:

    * men: ``(47, 60]`` through 2014-15 (35-second shot clock), ``(42, 55]`` since 2015-16 (30 seconds);
    * women: ``(40, 53]`` through 2018-19, ``(41, 54]`` since 2019-20 (30 seconds throughout).

    In the window it is ``went`` when the first shot leaves at least the era's go floor (41, 36, 34 and 35 seconds in
    the order above), ``held`` when not and the possession ends with a shot clock or less left, else ``other`` (an
    early turnover or trip to the line, or a possession that ended between the two). Every period counts: the men's
    halves, the women's quarters (halves through 2014-15) and overtimes. Seasons before 2010-11 get no flag.

    What the data cannot tell:

    * **Intent.** The window is the NBA's moved to the college floor, because no second of the clock shows college
      teams shooting clearly sooner than usual. Treat ``went`` as "shot early enough", not as a decision.
    * **Fractions of a second.** The clock is whole seconds, also in the last minute, and a possession starts at the
      last reading of the one before. The shot clock itself, and its reset, are not in the data.
    * **Late fouling.** In a close men's second half a trailing team fouls to get the ball back, which looks like an
      extra possession. :func:`ncaa_two_for_one_summary` leaves out regulation's last period and overtimes.

    Args:
        possessions: ``load_ncaa_mbb_possessions`` / ``load_ncaa_wbb_possessions`` rows, any subset: the clocks and
            the rest of the period are read from ``pbp``.
        pbp: ``load_ncaa_mbb_pbp`` / ``load_ncaa_wbb_pbp`` rows of the same contests, whole contests in the release's
            row order.
        league: ``"mens"`` or ``"womens"``: which rules apply.

    Returns:
        ``possessions`` in its own row order with ``change_clock``, ``first_shot_clock``, ``two_for_one``,
        ``extra_possession``, ``sequence_points``, ``sequence_points_allowed``, ``sequence_net`` and
        ``margin_at_change`` appended. Points are each team's own on its own possessions.

    Raises:
        ValueError: If ``league`` is unknown, a needed column is missing, a column it would write exists,
            ``contest_id`` differs in dtype between the frames, or a possession is not in ``pbp``.

    Example:
        Flag one season::

            from sportsdataverse.mbb import load_ncaa_mbb_pbp, load_ncaa_mbb_possessions, ncaa_two_for_one_flags
            poss = ncaa_two_for_one_flags(load_ncaa_mbb_possessions(2026), load_ncaa_mbb_pbp(2026), league="mens")
            print(poss.group_by("two_for_one").len())

        The women's game::

            from sportsdataverse.wbb import load_ncaa_wbb_pbp, load_ncaa_wbb_possessions
            w = ncaa_two_for_one_flags(load_ncaa_wbb_possessions(2026), load_ncaa_wbb_pbp(2026), league="womens")

    See Also:
        * :func:`ncaa_two_for_one_summary` -- go rate, extra-possession rate and clock-matched net.
        * `hoopR`_ -- the R loaders for the men's release
        * `wehoop`_ -- the R loaders for the women's release

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    _rules(league)
    _need("possessions", possessions, [*_KEYS, "poss_team"])
    _need("pbp", pbp, _PBP_COLS)
    clash = [c for c in TWO_FOR_ONE_SCHEMA if c in possessions.columns]
    if clash:
        raise ValueError(f"possessions already has {clash}; drop them before re-flagging")
    if possessions.schema["contest_id"] != pbp.schema["contest_id"]:
        raise ValueError(
            f"contest_id dtype differs: possessions {possessions.schema['contest_id']} vs pbp {pbp.schema['contest_id']}"
        )
    g = _every_possession(pbp, league)
    flags = g.select("_row", pl.col("game_id").alias("contest_id"), pl.col("possession_number").alias("poss_num")).join(
        _sequence_outcomes(g), on="_row"
    )
    lost = possessions.filter(pl.col("poss_team").is_not_null()).join(flags, on=_KEYS, how="anti").height
    if lost:
        raise ValueError(
            f"pbp has no events for {lost} of {possessions.height} possessions; pass the pbp they came from"
        )
    return possessions.join(flags.drop("_row"), on=_KEYS, how="left", maintain_order="left")


def ncaa_two_for_one_summary(
    flagged: pl.DataFrame,
    *,
    league: str,
    by: tuple[str, ...] = ("poss_team",),
    exclude_garbage: bool = True,
    late_margin_max: int | None = None,
    n_boot: int = 1000,
    ci: float = 0.90,
    seed: int = 0,
) -> pl.DataFrame:
    """How often college teams shoot early near a period's end, and what the rest of the period brings.

    The columns of :func:`~sportsdataverse.nba.nba_possession_flags.two_for_one_summary`, from
    :func:`ncaa_two_for_one_flags` rows. Descriptive, not causal: ``net_diff`` is not the value of going 2-for-1, and in
    college an early shot is mostly just an early shot (see the flags' notes).

    Kept by default: possessions with a ``two_for_one`` value in the periods before regulation's last one, outside
    garbage time. The NBA summary keeps close last periods; here late fouling fills them, so ``late_margin_max=10`` has
    to be asked for.

    Args:
        flagged: :func:`ncaa_two_for_one_flags` output with every possession of each contest.
        league: ``"mens"`` or ``"womens"``: which period is regulation's last.
        by: Group columns; ``()`` for one league row. Default ``("poss_team",)``.
        exclude_garbage: Drop ``is_garbage_time`` possessions. Default True.
        late_margin_max: Keep regulation's last period and overtimes when ``|margin_at_change|`` is up to this.
            Default None: leave those periods out.
        n_boot: Bootstrap replicates, at least 1. Default 1000.
        ci: Interval coverage, strictly between 0 and 1. Default 0.90.
        seed: Bootstrap seed. Default 0.

    Returns:
        One row per group, sorted by ``by``: the ``by`` columns, then ``games``, ``n_went``, ``n_held``, ``n_other``,
        ``go_rate``, the ``extra_rate_*`` and ``net_*`` columns and ``net_diff`` with its interval. Zero rows when no
        possession is kept.

    Raises:
        ValueError: If ``league`` is unknown, a needed column is missing, ``n_boot`` is below 1, or ``ci`` is not
            strictly between 0 and 1.

    Example:
        One line per season::

            from sportsdataverse.mbb import ncaa_two_for_one_summary
            # poss: ncaa_two_for_one_flags output
            print(ncaa_two_for_one_summary(poss, league="mens", by=("season",)))

        Per team::

            ncaa_two_for_one_summary(poss, league="mens").sort("n_went", descending=True).head()

    See Also:
        * :func:`ncaa_two_for_one_flags` -- the flags this summarizes.
        * `hoopR`_ -- the R loaders for the men's release

    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    _rules(league)
    _check_boot(n_boot, ci)
    keys = [f"_by_{i}" for i in range(len(by))]
    garbage = ["is_garbage_time"] if exclude_garbage else []
    _need(
        "flagged",
        flagged,
        [*by, *_KEYS, "season", "period", "poss_team", "home", "away", *garbage, *TWO_FOR_ONE_SCHEMA],
    )
    home_ball = pl.col("poss_team") == pl.col("home")
    named = (
        flagged.filter(pl.col("poss_team").is_not_null())
        .select(
            pl.col("contest_id").alias("game_id"),
            pl.col("poss_num").alias("possession_number"),
            "period",
            pl.col("season").cast(pl.Int64),
            pl.col("poss_team").alias("offense_team_id"),
            pl.when(home_ball).then(pl.col("away")).otherwise(pl.col("home")).alias("defense_team_id"),
            pl.lit(0).alias("points"),  # the outcome points are flagged's own; only the ball coming back is re-read
            *(pl.col(c).cast(pl.Boolean) for c in garbage),
            *TWO_FOR_ONE_SCHEMA,
            *(pl.col(c).alias(k) for c, k in zip(by, keys, strict=True)),
        )
        .sort("season")
        .join_asof(_by_season(league), on="season", strategy="backward")
    )
    margin = -1 if late_margin_max is None else late_margin_max  # no margin is below 0: the late periods drop out
    kept = _summary_rows(named, keys, exclude_garbage, margin, last_period=pl.col("_last"))
    return _summarize(kept, keys, n_boot, ci, seed).rename(dict(zip(keys, by, strict=True)))
