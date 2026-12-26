"""Team / coach tendencies from released play-by-play: pace, run-pass, efficiency, finishing, fourth downs.

League-agnostic (the CFB and NFL processors emit the same columns). One
function, :func:`tendencies`, turns any slice of released ``espn_{league}_pbp``
plays into one row per group key -- a team-season by default, a coach-season
when the caller has joined a ``coach`` column onto the plays -- carrying
COUNTS and the rates built from them, so :func:`aggregate_tendencies` can sum
seasons into play-weighted careers without averaging averages.

Column families (offense unless prefixed ``def_``, which is the same metric
allowed while the group's DEFENSE was on the field):

* volume -- ``games``, ``plays``, ``drives``, ``plays_per_game``,
  ``plays_per_drive``, ``drives_per_game``
* pace -- drive-level: ESPN's own elapsed drive clock over its own offensive
  play count (``sec_per_play``), and the same on situation-neutral drives
  (``sec_per_play_neutral``); ``pace_coverage`` is the share of drives with
  a usable clock, so a season whose clock is sparse can be excluded. Only
  regulation drives carry a clock (overtime has none; ESPN files its drives
  as 0:00), and an ESPN drive id holding snaps by both offenses is clocked
  once, for its owner (ESPN's drive team, else the offense with the most
  standing snaps).
* run / pass -- ``pass_rate`` overall and on every split below.
* splits (:data:`SPLITS`) -- situation-neutral (win probability 20-80%, first
  four quarters, outside the last two minutes of a half; the win probability
  is the score-and-clock ``wp_before_naive`` in both leagues), by down
  (``d1..d4``), early / standard / passing downs, score state at the snap
  (``leading`` / ``tied`` / ``trailing`` from ``pos_score_diff_start``, else
  ``pos_score_diff``), half, third down by distance (``d3_short`` 1-3,
  ``d3_medium`` 4-6, ``d3_long`` 7+), ``red_zone`` (20 or fewer yards to the end
  zone; ``rz_play`` only when that distance is missing), field zone
  (``own_half`` / ``opp_half``: 50+ / under 50 yards to the end zone) and
  ``one_score`` (within 8 at the snap). Each split ``s`` carries ``plays_s``,
  ``passes_s``, ``epa_s``, ``successes_s`` and the rates ``pass_rate_s``,
  ``epa_per_play_s``, ``success_rate_s``. The ``def_`` twins read the split
  from the OFFENSE's side (``def_plays_leading`` is snaps the opponent took
  while ahead).
* game context (optional, :data:`CONTEXTS`) -- when the plays carry a Boolean
  ``ctx_{c}`` column (``home``, ``away``, ``neutral_site``, ``vs_ranked``,
  ``after_bye``, ``opener``, ``one_score_game``), the split ``c`` plus
  ``games_{c}``, with ``ctx_win`` ``wins_{c}`` / ``win_rate_{c}``, and with
  ``ctx_tie`` ``ties_{c}``, so losses are ``games - wins - ties``
  (``win_rate_{c}`` stays wins over games: a tie is not a win). The defense
  reads ``def_ctx_{c}`` / ``def_ctx_win`` / ``def_ctx_tie``: the DEFENDING team's
  context. An absent column emits nothing; the data-repo wrappers join them.
  A null value is not true. An all-null column is fine when it is Boolean, but
  a ``Null``-dtype column (``pl.lit(None)``) raises ``TypeError``: build
  ``ctx_*`` as Boolean even when no value is known.
* efficiency -- EPA per play, success rate, yards per play, explosive rate,
  with rush / pass splits; third downs converted (a first down or the
  offense's own touchdown -- a pick-six or fumble-return score is the
  defense's, ``defense_score_play``) and over expected (the league's bundled
  distance curve; the NFL has one up to 2014 and one after).
* finishing -- red-zone and scoring-opportunity trips, touchdown rate,
  conversion rate (TD or FG), points per trip; scripted (first two drives
  of each half) vs non-scripted EPA per play, success rate, points per drive.
* fourth down -- decisions, the same rule as Game on Paper's
  ``fourthDownDecision``: the snap that stands (a punt or field goal counts
  even with a flag on the return; a kneel, a timeout, and a snap a penalty
  wiped out are not decisions, kicks included), plus a non-kick snap (a
  pre-snap foul's included) the defense's foul made a first down (a go). Then went (a go), model go, go
  rate, go rate when the model says go, go rate when it says kick, agreement
  rate (the exact call: a field goal where the model said punt does not
  agree), and the win probability left on the table per decision (the model's
  pick's WP minus the chosen option's, in points, on the decisions that went
  against it).

Example:
    Team-seasons from one released season::

        import polars as pl
        from sportsdataverse.football.tendencies import tendencies
        pbp = pl.read_parquet(".../play_by_play_2024.parquet")
        teams = tendencies(pbp, league="nfl")
        teams.sort("pass_rate_neutral", descending=True).select("pos_team", "pass_rate_neutral").head()

    Coach-seasons, once a ``coach`` (and ``def_coach``) column is on the plays::

        coaches = tendencies(
            pbp.with_columns(coach=..., def_coach=...),
            group_cols=("season", "pos_team", "coach"),
            def_group_cols=("season", "def_pos_team", "def_coach"),
        )
"""

from __future__ import annotations

from typing import Optional

import polars as pl

from sportsdataverse.football.drive_points import DRIVE_RESULT_POINTS, with_drive_points
from sportsdataverse.football.usage_box import load_third_down_curve

__all__ = ["aggregate_tendencies", "tendencies"]

#: play-level splits: each emits ``plays_`` / ``passes_`` / ``epa_`` / ``successes_{s}``
#: and the three rates below (the first thirteen are the shipped names, in order)
SPLITS: tuple[str, ...] = (
    "neutral",
    "d1",
    "d2",
    "d3",
    "d4",
    "early_down",
    "standard_down",
    "passing_down",
    "leading",
    "tied",
    "trailing",
    "first_half",
    "second_half",
    "d3_short",
    "d3_medium",
    "d3_long",
    "red_zone",
    "own_half",
    "opp_half",
    "one_score",
)
#: game-context splits, each read from an optional Boolean ``ctx_{c}`` input column
#: (``def_ctx_{c}`` for the defense: the DEFENDING team's context); ``ctx_win`` adds wins, ``ctx_tie`` ties
CONTEXTS: tuple[str, ...] = ("home", "away", "neutral_site", "vs_ranked", "after_bye", "opener", "one_score_game")


def _split_rates(s: str) -> tuple[tuple[str, str, str], ...]:
    return (
        (f"pass_rate_{s}", f"passes_{s}", f"plays_{s}"),
        (f"epa_per_play_{s}", f"epa_{s}", f"plays_{s}"),
        (f"success_rate_{s}", f"successes_{s}", f"plays_{s}"),
    )


#: (rate column, numerator count, denominator count) -- the contract that lets
#: careers be summed then re-rated
RATES: tuple[tuple[str, str, str], ...] = (
    ("plays_per_game", "plays", "games"),
    ("plays_per_drive", "plays", "drives"),
    ("drives_per_game", "drives", "games"),
    ("sec_per_play", "drive_seconds", "drive_plays"),
    ("sec_per_play_neutral", "drive_seconds_neutral", "drive_plays_neutral"),
    ("pace_coverage", "drives_with_clock", "drives"),
    ("pass_rate", "passes", "plays"),
    ("epa_per_play", "epa", "plays"),
    ("epa_per_rush", "epa_rush", "rushes"),
    ("epa_per_pass", "epa_pass", "passes"),
    ("success_rate", "successes", "plays"),
    ("success_rate_rush", "successes_rush", "rushes"),
    ("success_rate_pass", "successes_pass", "passes"),
    *(r for s in SPLITS for r in _split_rates(s)),
    *(r for c in CONTEXTS for r in (*_split_rates(c), (f"win_rate_{c}", f"wins_{c}", f"games_{c}"))),
    ("ypp", "yards", "plays"),
    ("ypp_rush", "yards_rush", "rushes"),
    ("ypp_pass", "yards_pass", "passes"),
    ("explosive_rate", "explosives", "plays"),
    ("explosive_rate_rush", "explosives_rush", "rushes"),
    ("explosive_rate_pass", "explosives_pass", "passes"),
    ("third_down_rate", "third_down_conversions", "third_down_opportunities"),
    ("rz_trip_rate", "rz_trips", "drives"),
    ("rz_td_rate", "rz_tds", "rz_trips"),
    ("rz_conversion_rate", "rz_scores", "rz_trips"),
    ("rz_pts_per_trip", "rz_points", "rz_trips"),
    ("so_trip_rate", "so_trips", "drives"),
    ("so_td_rate", "so_tds", "so_trips"),
    ("so_conversion_rate", "so_scores", "so_trips"),
    ("so_pts_per_trip", "so_points", "so_trips"),
    ("pts_per_drive", "drive_points", "drives"),
    ("scripted_epa_per_play", "scripted_epa", "scripted_plays"),
    ("scripted_success_rate", "scripted_successes", "scripted_plays"),
    ("scripted_pts_per_drive", "scripted_points", "scripted_drives"),
    ("non_scripted_epa_per_play", "non_scripted_epa", "non_scripted_plays"),
    ("non_scripted_success_rate", "non_scripted_successes", "non_scripted_plays"),
    ("non_scripted_pts_per_drive", "non_scripted_points", "non_scripted_drives"),
    ("go_rate", "fourth_went", "fourth_decisions"),
    ("go_rate_when_model_says_go", "fourth_went_when_go", "fourth_model_go"),
    ("go_rate_when_model_says_kick", "fourth_went_when_kick", "fourth_model_kick"),
    ("fourth_agreement_rate", "fourth_agreed", "fourth_decisions"),
    ("fourth_wp_left_per_decision", "fourth_wp_left", "fourth_decisions"),
    ("fourth_conversion_rate", "fourth_converted", "fourth_went"),
)
_DIFF_RATES: tuple[tuple[str, str, str], ...] = (
    ("third_down_over_expected", "third_down_conversions", "third_down_expected"),
)

#: kept for importers; the rule lives in :mod:`sportsdataverse.football.drive_points`
_DRIVE_RESULT_POINTS = DRIVE_RESULT_POINTS
_SCRIPTED_DRIVES_PER_HALF = 2
#: the win probability "situation-neutral" reads in both leagues: the score-and-clock
#: model (no pregame line; NFL's is nflfastR's ``wp``), as CFB adjusted EPA's garbage-time
#: rule does, so a heavy favorite's tied first quarter is neutral
_NEUTRAL_WP = "wp_before_naive"


def _col(df: pl.DataFrame, *names: str) -> Optional[str]:
    for n in names:
        if n in df.columns:
            return n
    return None


def _clock_seconds(expr: pl.Expr) -> pl.Expr:
    """``"7:13"`` -> 433.0; unparsable -> null."""
    parts = expr.cast(pl.Utf8).str.split(":")
    return (
        pl.when(parts.list.len() == 2)
        .then(parts.list.get(0).cast(pl.Float64, strict=False) * 60 + parts.list.get(1).cast(pl.Float64, strict=False))
        .otherwise(None)
    )


# A fourth-down DECISION and its call, Game on Paper's fourthDownDecision (astro/src/utils/fourthDown.ts) on the t_*
# flags: a kneel is none; a snap (pre-snap fouls included) the defense's foul made a first down is a go unless it was a
# kick; any other no-play is none, kicks included (first_down_penalty is not trustworthy on a kick: 2025 NFL, 4 of 26 were followed by another fourth down);
# else the punt, field goal, or run / pass / sack that stood, whatever was flagged on the return. The TS also requires
# penalty_flag on the two foul branches; no 2025 NFL or CFB fourth down sets either flag without it, and leaving it out
# keeps a frame without penalty_flag from counting a wiped-out kick.
# ponytail: a kick a foul really did make a first down (Roughing the Kicker, ~0.5% of decisions) is missed, and so is a
# fake field goal a defensive foul wiped out (its "(Field Goal formation)" text marks it a kick, as "(Punt formation)"
# does a fake punt); reading the next snap's down would catch both.
# A wiped-out field goal carries fg_attempt=False (sdv-py #1556), so its text marks it a kick, as punt_play does a punt.
_KICK = pl.col("t_punt") | pl.col("t_punt_play") | pl.col("t_fg") | pl.col("t_fg_play")
# "field goal" (NFL, and the "(Field Goal formation)" of a pre-snap foul), CFB's "45 yd FG GOOD", and the kicker fouls a
# CFB row may name with no kick in its text ("Roughing the Kicker ... 1ST down", "Running Into The Kicker ... NO PLAY")
_FG_TEXT = r"(?i)field goal|\bFG\b|roughing the (kicker|holder)|running into (the )?kicker"
_FOURTH_CHOICE = (
    pl.when(~(pl.col("t_down") == 4).fill_null(False) | pl.col("t_kneel"))
    .then(pl.lit(None, dtype=pl.Utf8))
    .when(pl.col("t_fd_penalty") & ~_KICK)
    .then(pl.lit("go"))
    .when(pl.col("t_no_play"))
    .then(pl.lit(None, dtype=pl.Utf8))
    .when(pl.col("t_punt"))
    .then(pl.lit("punt"))
    .when(pl.col("t_fg"))
    .then(pl.lit("field_goal"))
    .when(pl.col("t_rush") | pl.col("t_pass") | pl.col("t_sack"))
    .then(pl.lit("go"))
    .otherwise(pl.lit(None, dtype=pl.Utf8))
)


def _with_fourth(df: pl.DataFrame) -> pl.DataFrame:
    """Add the fourth-down choice (``_FOURTH_CHOICE``) and each option's WP to a ``_prepare``d frame."""
    # NaN as null, as the game page skips a non-finite WP (a NaN would poison the group's sum)
    wp = {
        f"t_{c}": pl.col(c).cast(pl.Float64, strict=False).fill_nan(None)
        if c in df.columns
        else pl.lit(None, dtype=pl.Float64)
        for c in ("go_wp", "punt_wp", "fg_wp")
    }
    fg_play = (
        pl.col("text").cast(pl.Utf8).str.contains(_FG_TEXT).fill_null(False) if "text" in df.columns else pl.lit(False)
    )
    df = df.with_columns(t_fg_play=fg_play, **wp).with_columns(t_fourth_choice=_FOURTH_CHOICE)
    return df.with_columns(
        t_fourth_decision=pl.col("t_fourth_choice").is_not_null(),
        t_fourth_went=(pl.col("t_fourth_choice") == "go").fill_null(False),
    )


def _season_curves(league: str, plays: pl.DataFrame) -> pl.DataFrame:
    """The bundled curve of every season in ``plays``, one block of rows per season."""
    if "season" not in plays.columns:
        return load_third_down_curve(league)
    seasons = plays.get_column("season").unique()
    return pl.concat(
        load_third_down_curve(league, s).with_columns(season=pl.lit(s, dtype=seasons.dtype)) for s in seasons.to_list()
    )


def _with_expected(df: pl.DataFrame, curve: pl.DataFrame | None) -> pl.DataFrame:
    """Attach ``t_expected``, the curve's conversion rate at the play's yards to go."""
    if curve is None or not curve.height or "t_distance" not in df.columns:
        return df.with_columns(t_expected=pl.lit(None, dtype=pl.Float64))
    # the bundled curves carry the season they are read for; a caller's own has none
    by_season = ["season"] if "season" in curve.columns else []
    c = curve.select(
        *by_season, pl.col("distance").cast(pl.Int64).alias("t_dist_key"), pl.col("rate").alias("t_expected")
    )
    df = df.with_columns(t_dist_key=pl.col("t_distance").clip(1, 25).round(0).cast(pl.Int64))
    return df.join(c, on=[*by_season, "t_dist_key"], how="left", nulls_equal=True)


def _prepare(plays: pl.DataFrame, curve: Optional[pl.DataFrame]) -> pl.DataFrame:
    """Type and flag every play once; the aggregations only read the ``t_*`` columns."""
    # every play, before any filter: field goals and return TDs are special-teams rows
    df = with_drive_points(plays, out="t_drive_pts")
    b = lambda c: pl.col(c).cast(pl.Boolean, strict=False).fill_null(False) if c in df.columns else pl.lit(False)  # noqa: E731
    f = lambda c: pl.col(c).cast(pl.Float64, strict=False) if c in df.columns else pl.lit(None, dtype=pl.Float64)  # noqa: E731
    down = _col(df, "start.down", "down")
    dist = _col(df, "start.distance", "distance")
    period = _col(df, "period", "period.number")

    def first(*cols: str) -> pl.Expr:
        """Per row, the first non-null of the columns present."""
        have = [f(c) for c in cols if c in df.columns]
        return pl.coalesce(have) if have else pl.lit(None, dtype=pl.Float64)

    exprs: list[pl.Expr] = [
        b("scrimmage_play").alias("t_scrimmage"),
        b("penalty_no_play").alias("t_no_play"),
        b("first_down_penalty").alias("t_fd_penalty"),
        b("kneel_down").alias("t_kneel"),
        b("punt_play").alias("t_punt_play"),
        b("sack_vec").alias("t_sack"),
        b("rush").alias("t_rush"),
        b("pass").alias("t_pass"),
        b("punt").alias("t_punt"),
        b("fg_attempt").alias("t_fg"),
        b("EPA_success").alias("t_success"),
        b("EPA_explosive").alias("t_explosive"),
        b("first_down_created").alias("t_first_down"),
        # the offense's own touchdown: a pick-six or fumble-return score is the defense's
        (b("touchdown") & ~b("defense_score_play")).alias("t_touchdown"),
        b("scoring_opp").alias("t_so"),
        b("standard_down").alias("t_standard_down"),
        b("passing_down").alias("t_passing_down"),
        f("EPA").alias("t_epa"),
        f("statYardage").alias("t_yards"),
        f(_NEUTRAL_WP).alias("t_wp"),
        # the score at the snap; pos_score_diff is the score AFTER the play, so a touchdown
        # that flips the lead would count its own EPA as "leading"
        first("pos_score_diff_start", "pos_score_diff").alias("t_score_diff"),
        f("go_boost").alias("t_go_boost"),
        (pl.col(down).cast(pl.Int64, strict=False) if down else pl.lit(None, dtype=pl.Int64)).alias("t_down"),
        (pl.col(dist).cast(pl.Float64, strict=False) if dist else pl.lit(None, dtype=pl.Float64)).alias("t_distance"),
        (pl.col(period).cast(pl.Int64, strict=False) if period else pl.lit(None, dtype=pl.Int64)).alias("t_period"),
        first("start.yardsToEndzone", "yards_to_goal", "yardline_100").alias("t_ytg"),
        (
            pl.col("fourth_down_recommendation").cast(pl.Utf8)
            if "fourth_down_recommendation" in df.columns
            else pl.lit(None, dtype=pl.Utf8)
        ).alias("t_rec"),
        (pl.col("drive.id").cast(pl.Utf8) if "drive.id" in df.columns else pl.lit(None, dtype=pl.Utf8)).alias(
            "t_drive"
        ),
        (
            _clock_seconds(pl.col("drive.timeElapsed.displayValue"))
            if "drive.timeElapsed.displayValue" in df.columns
            else pl.lit(None, dtype=pl.Float64)
        ).alias("t_drive_seconds"),
        f("drive.offensivePlays").alias("t_drive_plays"),
        (
            (
                pl.col("clock.minutes").cast(pl.Float64, strict=False) * 60
                + pl.col("clock.seconds").cast(pl.Float64, strict=False)
            )
            if {"clock.minutes", "clock.seconds"} <= set(df.columns)
            else pl.lit(None, dtype=pl.Float64)
        ).alias("t_clock"),
    ]
    df = df.with_columns(exprs)
    half = pl.when(pl.col("t_period") <= 2).then(1).when(pl.col("t_period") <= 4).then(2).otherwise(3)
    last_two = pl.col("t_clock").is_not_null() & (pl.col("t_clock") <= 120) & pl.col("t_period").is_in([2, 4])
    neutral = (pl.col("t_wp").is_between(0.2, 0.8) & (pl.col("t_period") <= 4) & ~last_two.fill_null(False)).fill_null(
        False
    )
    df = df.with_columns(
        t_half=half,
        t_neutral=neutral,
        t_standing=(pl.col("t_scrimmage") & (pl.col("t_no_play") == False)),
        # red zone from yards to go: NFL rz_play reads ESPN's absolute yardLine, which is the
        # wrong end of the field for one team a game; the flag only fills a missing distance
        t_rz=pl.coalesce(pl.col("t_ytg") <= 20, b("rz_play")),
        t_leading=(pl.col("t_score_diff") > 0).fill_null(False),
        t_tied=(pl.col("t_score_diff") == 0).fill_null(False),
        t_trailing=(pl.col("t_score_diff") < 0).fill_null(False),
        t_early_down=pl.col("t_down").is_in([1, 2]).fill_null(False),
        t_third=(pl.col("t_down") == 3).fill_null(False),
        t_converted=(pl.col("t_first_down") | pl.col("t_touchdown")),
    )
    df = _with_fourth(df)
    return _with_expected(df, curve)


def _drive_owners(df: pl.DataFrame) -> pl.DataFrame:
    """``t_own_drive``: the snap's offense owns its ESPN drive id.

    An ESPN drive id can hold standing snaps by BOTH offenses (a turnover filed
    under the passer's drive, a shifted drive header), but its clock and play
    count are one drive's. The owner is the offense ESPN names
    (``drive.team.displayName``) when one of the drive's offenses matches it,
    else the offense with the most standing snaps, the first snap breaking a tie
    -- the rule cfb-data's ``team_summaries`` uses.
    """
    if "pos_team" not in df.columns:
        return df.with_columns(t_own_drive=pl.lit(True))
    label = (
        pl.col("drive.team.displayName").cast(pl.Utf8)
        if "drive.team.displayName" in df.columns
        else pl.lit(None, dtype=pl.Utf8)
    )
    owner = (
        df.filter(pl.col("t_standing") & pl.col("t_drive").is_not_null())
        .with_row_index("_i")
        .group_by("game_id", "t_drive", "pos_team")
        .agg(
            espn=(pl.col("pos_team").cast(pl.Utf8) == label).fill_null(False).any(),
            n=pl.len(),
            first=pl.col("_i").min(),
        )
        .group_by("game_id", "t_drive")
        .agg(t_owner=pl.col("pos_team").sort_by(["espn", "n", "first"], descending=[True, True, False]).first())
    )
    # row order restored explicitly (join's maintain_order needs a newer polars than the floor)
    return (
        df.with_row_index("_row")
        .join(owner, on=["game_id", "t_drive"], how="left")
        .sort("_row")
        .with_columns(t_own_drive=(pl.col("pos_team") == pl.col("t_owner")).fill_null(True))
        .drop("t_owner", "_row")
    )


def _drive_frame(df: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    """One row per (keys, game, drive) from standing scrimmage plays."""
    d = df.filter(pl.col("t_standing") & pl.col("t_drive").is_not_null())
    if d.height == 0:
        return pl.DataFrame()
    order = _col(d, "game_play_number", "sequenceNumber", "id")
    drv = (
        d.with_columns(_ord=pl.col(order).cast(pl.Int64, strict=False) if order else pl.int_range(pl.len()))
        .group_by([*keys, "game_id", "t_drive"], maintain_order=True)
        .agg(
            half=pl.col("t_half").min(),
            first_play=pl.col("_ord").min(),
            plays=pl.len(),
            epa=pl.col("t_epa").sum(),
            successes=pl.col("t_success").sum(),
            neutral_start=pl.col("t_neutral").first(),
            rz=pl.col("t_rz").any(),
            so=pl.col("t_so").any(),
            touchdown=pl.col("t_touchdown").any(),
            # each offense's points once: with keys that leave out the offense two teams can
            # share a drive id ESPN merged across a change of possession, and both scored
            pts=pl.col("t_drive_pts").filter(pl.col("pos_team").is_first_distinct()).sum()
            if "pos_team" in d.columns
            else pl.col("t_drive_pts").first(),
            clock_seconds=pl.col("t_drive_seconds").first(),
            clock_plays=pl.col("t_drive_plays").first(),
            # any: a group holding both offenses (a league-wide key) still clocks a shared drive once
            owned=pl.col("t_own_drive").any(),
        )
        .sort([*keys, "game_id", "half", "first_play"])
    )
    return drv.with_columns(
        drive_index=pl.int_range(pl.len()).over([*keys, "game_id", "half"]),
    ).with_columns(
        scripted=pl.col("drive_index") < _SCRIPTED_DRIVES_PER_HALF,
        # a usable clock: regulation only (overtime has no game clock; ESPN files its
        # drives as 0:00, one 2025 drive as 15:00), and only on the drive's owner, so a
        # drive id shared by both offenses is counted once
        has_clock=(
            pl.col("clock_seconds").is_not_null() & (pl.col("clock_plays") > 0) & (pl.col("half") < 3) & pl.col("owned")
        ),
    )


def _offense_counts(df: pl.DataFrame, keys: list[str], ctx: str = "ctx_") -> pl.DataFrame:
    """Play counts per group; ``ctx`` is the context-column prefix this side reads."""
    p = df.filter(pl.col("t_standing"))
    rush, pas = pl.col("t_rush"), pl.col("t_pass")
    down, dist, ytg = pl.col("t_down"), pl.col("t_distance"), pl.col("t_ytg")

    def _n(mask: pl.Expr) -> pl.Expr:
        return mask.sum()

    def _split(name: str, mask: pl.Expr) -> list[pl.Expr]:
        return [
            _n(mask).alias(f"plays_{name}"),
            _n(mask & pas).alias(f"passes_{name}"),
            pl.col("t_epa").filter(mask).sum().alias(f"epa_{name}"),
            _n(mask & pl.col("t_success")).alias(f"successes_{name}"),
        ]

    context: list[pl.Expr] = []
    for c in CONTEXTS:
        if f"{ctx}{c}" not in p.columns:
            continue
        m = pl.col(f"{ctx}{c}").fill_null(False)
        context += [*_split(c, m), pl.col("game_id").filter(m).n_unique().alias(f"games_{c}")]
        for result, count in (("win", "wins"), ("tie", "ties")):
            if f"{ctx}{result}" in p.columns:
                hit = m & pl.col(f"{ctx}{result}").fill_null(False)
                context.append(pl.col("game_id").filter(hit).n_unique().alias(f"{count}_{c}"))

    aggs: list[pl.Expr] = [
        pl.col("game_id").n_unique().alias("games"),
        pl.len().alias("plays"),
        _n(rush).alias("rushes"),
        _n(pas).alias("passes"),
        pl.col("t_epa").sum().alias("epa"),
        pl.col("t_epa").filter(rush).sum().alias("epa_rush"),
        pl.col("t_epa").filter(pas).sum().alias("epa_pass"),
        _n(pl.col("t_success")).alias("successes"),
        _n(pl.col("t_success") & rush).alias("successes_rush"),
        _n(pl.col("t_success") & pas).alias("successes_pass"),
        pl.col("t_yards").sum().alias("yards"),
        pl.col("t_yards").filter(rush).sum().alias("yards_rush"),
        pl.col("t_yards").filter(pas).sum().alias("yards_pass"),
        _n(pl.col("t_explosive")).alias("explosives"),
        _n(pl.col("t_explosive") & rush).alias("explosives_rush"),
        _n(pl.col("t_explosive") & pas).alias("explosives_pass"),
        _n(pl.col("t_third")).alias("third_down_opportunities"),
        _n(pl.col("t_third") & pl.col("t_converted")).alias("third_down_conversions"),
        pl.when(pl.col("t_expected").filter(pl.col("t_third")).drop_nulls().len() > 0)
        .then(pl.col("t_expected").filter(pl.col("t_third")).sum())
        .otherwise(None)
        .alias("third_down_expected"),
        *_split("neutral", pl.col("t_neutral")),
        *_split("d1", down == 1),
        *_split("d2", down == 2),
        *_split("d3", down == 3),
        *_split("d4", down == 4),
        *_split("early_down", pl.col("t_early_down")),
        *_split("standard_down", pl.col("t_standard_down")),
        *_split("passing_down", pl.col("t_passing_down")),
        *_split("leading", pl.col("t_leading")),
        *_split("tied", pl.col("t_tied")),
        *_split("trailing", pl.col("t_trailing")),
        *_split("first_half", pl.col("t_half") == 1),
        *_split("second_half", pl.col("t_half") == 2),
        *_split("d3_short", (down == 3) & (dist <= 3)),
        *_split("d3_medium", (down == 3) & dist.is_between(3, 6, closed="right")),
        *_split("d3_long", (down == 3) & (dist > 6)),
        *_split("red_zone", pl.col("t_rz")),
        *_split("own_half", ytg >= 50),
        *_split("opp_half", ytg < 50),
        *_split("one_score", pl.col("t_score_diff").abs() <= 8),
        *context,
    ]
    return p.group_by(keys, maintain_order=True).agg(aggs)


def _fourth_counts(df: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    d = df.filter(pl.col("t_fourth_decision"))
    went, rec, choice = pl.col("t_fourth_went"), pl.col("t_rec"), pl.col("t_fourth_choice")
    says_go = rec == "go"
    says_kick = rec.is_in(["punt", "field_goal"])
    agreed = (choice == rec).fill_null(False)
    against = rec.is_not_null() & ~agreed
    wp = {"go": pl.col("t_go_wp"), "punt": pl.col("t_punt_wp"), "field_goal": pl.col("t_fg_wp")}

    def wp_of(c: pl.Expr) -> pl.Expr:
        return (
            pl.when(c == "go")
            .then(wp["go"])
            .when(c == "punt")
            .then(wp["punt"])
            .when(c == "field_goal")
            .then(wp["field_goal"])
        )

    # the pick's WP minus the chosen option's, in points (go_boost's unit), as the game page's WP Lost; a release
    # without the per-option WPs falls back to go_boost (go minus the best kick) on the go-vs-kick disagreements
    if {"go_wp", "punt_wp", "fg_wp"} <= set(df.columns):
        left = (wp_of(rec) - wp_of(choice)) * 100.0
    else:
        left = (
            pl.when(says_go & ~went)
            .then(pl.col("t_go_boost"))
            .when(says_kick & went)
            .then(-pl.col("t_go_boost"))
            .otherwise(0.0)
        )
    return d.group_by(keys, maintain_order=True).agg(
        fourth_decisions=pl.len(),
        fourth_went=went.sum(),
        # a go the defense's foul made a first down converted, though the processor marks no first down on a no-play
        fourth_converted=(went & (pl.col("t_converted") | pl.col("t_fd_penalty"))).sum(),
        fourth_model_go=says_go.sum(),
        fourth_model_kick=says_kick.sum(),
        fourth_went_when_go=(says_go & went).sum(),
        fourth_went_when_kick=(says_kick & went).sum(),
        fourth_agreed=agreed.sum(),
        fourth_wp_left=left.clip(lower_bound=0.0).fill_null(0.0).filter(against).sum(),
    )


def _drive_counts(drv: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    if drv.height == 0:
        return pl.DataFrame()
    return drv.group_by(keys, maintain_order=True).agg(
        drives=pl.len(),
        drives_with_clock=pl.col("has_clock").sum(),
        drive_seconds=pl.col("clock_seconds").filter(pl.col("has_clock")).sum(),
        drive_plays=pl.col("clock_plays").filter(pl.col("has_clock")).sum(),
        drive_seconds_neutral=pl.col("clock_seconds").filter(pl.col("has_clock") & pl.col("neutral_start")).sum(),
        drive_plays_neutral=pl.col("clock_plays").filter(pl.col("has_clock") & pl.col("neutral_start")).sum(),
        drive_points=pl.col("pts").sum(),
        rz_trips=pl.col("rz").sum(),
        rz_tds=(pl.col("rz") & pl.col("touchdown")).sum(),
        rz_scores=(pl.col("rz") & (pl.col("pts") > 0)).sum(),
        rz_points=pl.col("pts").filter(pl.col("rz")).sum(),
        so_trips=pl.col("so").sum(),
        so_tds=(pl.col("so") & pl.col("touchdown")).sum(),
        so_scores=(pl.col("so") & (pl.col("pts") > 0)).sum(),
        so_points=pl.col("pts").filter(pl.col("so")).sum(),
        scripted_drives=pl.col("scripted").sum(),
        scripted_plays=pl.col("plays").filter(pl.col("scripted")).sum(),
        scripted_epa=pl.col("epa").filter(pl.col("scripted")).sum(),
        scripted_successes=pl.col("successes").filter(pl.col("scripted")).sum(),
        scripted_points=pl.col("pts").filter(pl.col("scripted")).sum(),
        non_scripted_drives=(pl.col("scripted") == False).sum(),
        non_scripted_plays=pl.col("plays").filter(pl.col("scripted") == False).sum(),
        non_scripted_epa=pl.col("epa").filter(pl.col("scripted") == False).sum(),
        non_scripted_successes=pl.col("successes").filter(pl.col("scripted") == False).sum(),
        non_scripted_points=pl.col("pts").filter(pl.col("scripted") == False).sum(),
    )


def _apply_rates(df: pl.DataFrame, prefix: str = "") -> pl.DataFrame:
    exprs = []
    have = set(df.columns)
    for rate, num, den in RATES:
        n, d = f"{prefix}{num}", f"{prefix}{den}"
        if {n, d} <= have:
            exprs.append(pl.when(pl.col(d) > 0).then(pl.col(n) / pl.col(d)).otherwise(None).alias(f"{prefix}{rate}"))
    for rate, a, b_ in _DIFF_RATES:
        if {f"{prefix}{a}", f"{prefix}{b_}"} <= have:
            exprs.append((pl.col(f"{prefix}{a}") - pl.col(f"{prefix}{b_}")).alias(f"{prefix}{rate}"))
    return df.with_columns(exprs) if exprs else df


def _join_all(frames: list[pl.DataFrame], keys: list[str]) -> pl.DataFrame:
    out: Optional[pl.DataFrame] = None
    for f in frames:
        if f is None or f.height == 0:
            continue
        out = f if out is None else out.join(f, on=keys, how="full", coalesce=True)
    return out if out is not None else pl.DataFrame()


def tendencies(
    plays: pl.DataFrame,
    *,
    league: str = "cfb",
    group_cols: tuple[str, ...] = ("season", "pos_team"),
    def_group_cols: tuple[str, ...] = ("season", "def_pos_team"),
    third_down_curve: Optional[pl.DataFrame] = None,
) -> pl.DataFrame:
    """Tendency counts and rates per group from released plays.

    Args:
        plays: plays in the released ``espn_{league}_pbp`` shape (any number
            of games / seasons), optionally with extra grouping columns joined
            on (a ``coach`` on the offense side, a ``def_coach`` on the defense)
            and Boolean game-context columns (``ctx_{c}`` / ``def_ctx_{c}``,
            ``c`` in :data:`CONTEXTS`, ``win`` or ``tie``). Pass every play of each game in
            feed order, not only scrimmage plays: the drive points read the field
            goals, kickoffs and scoreboard rows too.
        league: ``"cfb"`` or ``"nfl"`` -- selects the bundled third-down curve.
        group_cols: the offense grouping (a team-season by default).
        def_group_cols: the defense grouping, one column per ``group_cols``
            entry in the same order; each is renamed onto its offense twin so
            the defense-allowed columns land on the same row
            (``def_pos_team`` -> ``pos_team``, ``def_coach`` -> ``coach``).
        third_down_curve: override the bundled curve.

    Returns:
        One row per group with the volume, pace, run-pass, split, efficiency,
        finishing and fourth-down columns (counts and rates), the game-context
        columns for each context column present, and their ``def_``-prefixed
        defense-allowed twins. Empty input -> empty frame.

    Raises:
        ValueError: a grouping column is missing.
        TypeError: a ``ctx_*`` / ``def_ctx_*`` column is not Boolean, including an
            all-null ``Null``-dtype column (never cast).

    Example:
        Quick start::

            from sportsdataverse.football.tendencies import tendencies
            out = tendencies(pbp, league="cfb")
            out.select("pos_team", "sec_per_play_neutral", "pass_rate_neutral", "go_rate_when_model_says_go")
    """
    if not isinstance(plays, pl.DataFrame) or plays.height == 0:
        return pl.DataFrame()
    keys, dkeys = list(group_cols), list(def_group_cols)
    missing = [k for k in [*keys, *dkeys, "game_id"] if k not in plays.columns]
    if missing:
        raise ValueError(f"plays lack grouping columns: {missing}")
    for c, dtype in plays.schema.items():
        if c.startswith(("ctx_", "def_ctx_")) and dtype != pl.Boolean:
            raise TypeError(f"context column {c!r} must be Boolean, got {dtype}")
    curve = third_down_curve
    if curve is None:
        try:
            curve = _season_curves(league, plays)
        except (FileNotFoundError, OSError, ValueError):
            curve = None
    df = _drive_owners(_prepare(plays, curve))

    off = _join_all(
        [_offense_counts(df, keys), _fourth_counts(df, keys), _drive_counts(_drive_frame(df, keys), keys)], keys
    )
    if off.height == 0:
        return pl.DataFrame()
    off = _apply_rates(off)

    # defense-allowed: the same offense aggregations grouped by the defending key
    d_off = _join_all(
        [_offense_counts(df, dkeys, ctx="def_ctx_"), _drive_counts(_drive_frame(df, dkeys), dkeys)], dkeys
    )
    if d_off.height:
        d_off = d_off.rename({c: f"def_{c}" for c in d_off.columns if c not in dkeys})
        d_off = _apply_rates(d_off, prefix="def_")
        # every defending key maps positionally onto its offense key (def_pos_team
        # -> pos_team, def_coach -> coach), so any number of keys joins
        d_off = d_off.rename({d: k for d, k in zip(dkeys, keys) if d != k})
        off = off.join(d_off, on=list(keys), how="left")
    # counts read 0 when a group had nothing to count; expected third downs stay
    # null when no curve was available, so the over-expected rate stays null too
    count_cols = [
        c
        for c in off.columns
        if c not in keys and off.schema[c].is_numeric() and not _is_rate(c) and not c.endswith("third_down_expected")
    ]
    return off.with_columns([pl.col(c).fill_null(0) for c in count_cols]).sort(keys)


_RATE_NAMES = {r for r, _, _ in RATES} | {r for r, _, _ in _DIFF_RATES}


def _is_rate(col: str) -> bool:
    base = col[4:] if col.startswith("def_") else col
    return base in _RATE_NAMES


def aggregate_tendencies(frames: list[pl.DataFrame], keys: tuple[str, ...] = ("coach",)) -> pl.DataFrame:
    """Sum tendency rows over seasons (play-weighted) and recompute every rate.

    Args:
        frames: outputs of :func:`tendencies` (any seasons / groups).
        keys: the identity to sum on (``("coach",)`` for careers,
            ``("pos_team",)`` for a franchise across seasons).

    Returns:
        One row per key with summed counts, ``seasons`` / ``first_season`` /
        ``last_season`` when a ``season`` column was present, and the rates
        recomputed from the sums. A ``ties_*`` sum is null when one of the
        key's rows has no ties count (that season was built without ``ctx_tie``). Empty input -> empty frame.

    Example:
        Careers from per-season coach rows::

            from sportsdataverse.football.tendencies import aggregate_tendencies
            careers = aggregate_tendencies([season_rows], keys=("coach",))
    """
    keep = [f for f in frames if f is not None and f.height]
    if not keep:
        return pl.DataFrame()
    ks = list(keys)
    for frame in keep:  # every frame, or a diagonal concat would invent a null identity
        absent = [k for k in ks if k not in frame.columns]
        if absent:
            raise ValueError(f"frames lack aggregation keys: {absent}")
    df = pl.concat(keep, how="diagonal_relaxed")
    # ids are never counts: a summed team id is a number that means nothing
    counts = [
        c
        for c in df.columns
        if c not in ks and c != "season" and df.schema[c].is_numeric() and not _is_rate(c) and not c.endswith("_id")
    ]
    # expected third downs are null when no curve was available; a plain sum
    # would read 0 and turn "over expected" into the raw conversion count
    aggs = [
        (
            pl.when(pl.col(c).is_not_null().any()).then(pl.col(c).sum()).otherwise(None).alias(c)
            if c.endswith("third_down_expected")
            # a season built without ctx_tie has no ties column: its ties are unknown, not 0
            else pl.when(pl.col(c).is_not_null().all()).then(pl.col(c).sum()).alias(c)
            if c.startswith(("ties_", "def_ties_"))
            else pl.col(c).sum()
        )
        for c in counts
    ]
    if "season" in df.columns:
        aggs += [
            pl.col("season").n_unique().alias("seasons"),
            pl.col("season").min().alias("first_season"),
            pl.col("season").max().alias("last_season"),
        ]
    g = df.group_by(ks, maintain_order=True).agg(aggs)
    g = _apply_rates(g)
    return _apply_rates(g, prefix="def_")
