"""Walk-forward team features: strength of schedule / record, carry-forward weights.

Everything here is computed AS OF a week: a row keyed
``(season, as_of_week, team_id)`` uses only games played strictly before
that week and ratings from that week's vintage, so the output registers
directly on :class:`~sportsdataverse.wexp.store.VintageStore` under the
EXCLUSIVE convention.

Two families:

- :func:`sos_sor_vintages` — strength of schedule (faced and remaining)
  and strength of record, the latter as *actual wins minus the wins a
  league-average team would be expected to take from the same slate*.
- :func:`carry_forward_weights` — how much of last season's team metrics
  should still be believed, given returning production and continuity
  (QB / head coach), decayed to zero once the current season has enough
  evidence of its own.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.wexp.backtest import normalize_walk_weeks

__all__ = ["carry_forward_weights", "cfb_scoring_opportunities", "sos_sor_vintages"]


def _schedule_sides(walk: pl.DataFrame) -> pl.DataFrame:
    """Keep both perspectives on the full schedule, including unplayed opponents."""
    return pl.concat(
        [
            walk.select(
                "season",
                "week",
                team_id="home_team_id",
                opp_id="away_team_id",
                is_home=pl.lit(True),
                neutral_site="neutral_site",
                won=pl.col("home_win").cast(pl.Float64),
            ),
            walk.select(
                "season",
                "week",
                team_id="away_team_id",
                opp_id="home_team_id",
                is_home=pl.lit(False),
                neutral_site="neutral_site",
                won=1.0 - pl.col("home_win").cast(pl.Float64),
            ),
        ]
    )


def _played_strength(prior: pl.DataFrame, sigma: float, hfa: float) -> pl.DataFrame:
    """Compare actual wins to expected wins by a rating-zero team at the same sites."""
    site_edge = pl.when(pl.col("is_home")).then(hfa).otherwise(-hfa)
    edge = pl.when(pl.col("neutral_site").eq(True)).then(0.0).otherwise(site_edge)
    prior = prior.with_columns(exp_win=_norm_cdf((edge - pl.col("opp_rating")) / sigma))
    return prior.group_by("team_id").agg(
        sos_played=pl.col("opp_rating").mean(),
        sor=(pl.col("won").sum() - pl.col("exp_win").sum()),
        games_played=pl.len(),
    )


def sos_sor_vintages(
    oracle: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    sigma: float = 15.5,
    hfa: float = 3.0,
) -> pl.DataFrame:
    """As-of strength of schedule + strength of record, per team per week.

    For each ``(season, as_of_week)`` the team's completed games in
    strictly earlier weeks are joined to that vintage's opponent ratings.
    Strength of record uses the standard construction: the wins a
    league-average team (rating 0) would be expected to take from the
    same opponents at the same sites, subtracted from the wins actually
    taken. Positive SOR = the record is better than the schedule alone
    would produce.

    Args:
        oracle: Market-oracle frame (contract columns incl. team ids,
            ``home_win`` and ``neutral_site``).
        ratings: Tidy vintage ratings — ``season``, ``as_of_week``,
            ``team_id`` (Utf8) and ``rating`` in MARGIN points (e.g.
            ``off_coef - def_coef``, or ``adj_net``).
        sigma: Margin SD for the expected-wins normal link.
        hfa: Home-field advantage in margin points (0 at neutral sites).

    Returns:
        One row per ``(season, as_of_week, team_id)``: ``sos_played``
        (mean rating of opponents already faced), ``sos_remaining`` (mean
        rating of opponents still scheduled, rated as-of; postseason games
        count too, so this includes opponents a team meets only by
        qualifying), ``sor`` (wins above a
        league-average team's expectation), ``games_played``. Weeks with
        no completed games emit no rows.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.wexp import build_nfl_market_oracle, ridge_margin_vintages, sos_sor_vintages
            oracle = build_nfl_market_oracle([2022, 2023])
            ratings = ridge_margin_vintages(oracle, lam=25.0).select(
                "season", "as_of_week", "team_id", rating=pl.col("off_coef") - pl.col("def_coef"))
            sos = sos_sor_vintages(oracle, ratings)
            sos.filter(pl.col("as_of_week") == 10).sort("sor", descending=True).head()
    """
    walk = normalize_walk_weeks(oracle)
    sides = _schedule_sides(walk)
    played = sides.drop_nulls("won")
    weeks = walk.select("season", "week").unique().sort("season", "week")

    frames: list[pl.DataFrame] = []
    for season, week in weeks.iter_rows():
        this_season = pl.col("season") == season
        opponents = ratings.filter(this_season & (pl.col("as_of_week") == week)).select(
            opp_id="team_id", opp_rating="rating"
        )
        if opponents.is_empty():
            continue
        # A result first contributes after its week. Its opponent still counts
        # toward the remaining schedule at the start of that same week.
        prior = played.filter(this_season & (pl.col("week") < week)).join(opponents, on="opp_id", how="inner")
        if prior.is_empty():
            continue
        record = _played_strength(prior, sigma, hfa)
        remaining = (
            sides.filter(this_season & (pl.col("week") >= week))
            .join(opponents, on="opp_id", how="inner")
            .group_by("team_id")
            .agg(sos_remaining=pl.col("opp_rating").mean())
        )
        frames.append(
            record.join(remaining, on="team_id", how="left").with_columns(
                season=pl.lit(season, dtype=pl.Int32),
                as_of_week=pl.lit(week, dtype=pl.Int32),
            )
        )
    if not frames:
        return pl.DataFrame(
            schema={
                "season": pl.Int32,
                "as_of_week": pl.Int32,
                "team_id": pl.Utf8,
                "sos_played": pl.Float64,
                "sos_remaining": pl.Float64,
                "sor": pl.Float64,
                "games_played": pl.Int64,
            }
        )
    return pl.concat(frames, how="vertical").select(
        "season", "as_of_week", "team_id", "sos_played", "sos_remaining", "sor", "games_played"
    )


def _team_id_utf8(frame: pl.DataFrame) -> pl.Expr:
    """Canonicalize a ``team_id`` column to Utf8 without inventing digits.

    Both league contracts have to work here: CFB carries numeric ESPN ids,
    NFL carries the nflverse abbreviation, and that abbreviation IS the
    canonical id. A blanket ``cast(Int64).cast(Utf8)`` raises on ``"KC"``;
    a blanket ``cast(Utf8)`` turns a Float64-origin ``52.0`` into
    ``"52.0"``, which then matches nothing and degrades silently.

    So branch on the incoming dtype: numeric ids go through Int64 first
    (never float -> string), string ids pass through untouched.
    """
    if frame.schema["team_id"].is_numeric():
        return pl.col("team_id").cast(pl.Int64).cast(pl.Utf8)
    return pl.col("team_id").cast(pl.Utf8)


def _norm_cdf(expr: pl.Expr) -> pl.Expr:
    """Normal CDF via the logistic approximation (polars has no erf).

    Max absolute error ~0.0095 over the whole real line, which is far
    below the noise in any single-season SOS/SOR estimate and keeps the
    computation inside polars instead of round-tripping through numpy
    per week.
    """
    return 1.0 / (1.0 + (-1.702 * expr).exp())


def _check_weight_keys(frame: pl.DataFrame, source: str) -> None:
    """Reject duplicate keys after normalizing the team identifier."""
    if frame.select("season", "team_id").is_duplicated().any():
        raise ValueError(f"{source} has duplicate (season, team_id) rows")


def _returning_weights(returning: pl.DataFrame) -> pl.DataFrame:
    base_frame = returning.select(
        season=pl.col("season").cast(pl.Int32),
        team_id=_team_id_utf8(returning),
        ret=pl.col("overall_returning").cast(pl.Float64).clip(0.0, 1.0),
    )
    _check_weight_keys(base_frame, "returning")
    return base_frame


def carry_forward_weights(
    returning: pl.DataFrame,
    *,
    qb_continuity: pl.DataFrame | None = None,
    hc_continuity: pl.DataFrame | None = None,
    base: float = 0.35,
    w_returning: float = 0.35,
    w_qb: float = 0.20,
    w_hc: float = 0.10,
    last_week: int = 4,
) -> pl.DataFrame:
    """How much of last season's metrics to still believe, by team and week.

    The weight blends three pieces of continuity evidence — returning
    production, whether the starting QB is the same, and whether the head
    coach is the same — into a 0-1 credence on last season's team
    metrics. It then RAMPS TO ZERO across the opening weeks: the current
    season carries the estimate on its own merits from week
    ``last_week + 1`` onward.

    Ramp: full weight in week 1, then linearly down so week
    ``last_week + 1`` is exactly 0. With the default ``last_week=4`` the
    multipliers are 1.00 / 0.75 / 0.50 / 0.25 / 0.00 for weeks 1-5.

    Args:
        returning: ``season``, ``team_id``, ``overall_returning`` (0-1).
        qb_continuity: Optional ``season``, ``team_id``, ``qb_continuity``
            (0/1). Missing teams contribute the neutral 0.5.
        hc_continuity: Optional ``season``, ``team_id``, ``hc_continuity``
            (0/1). Missing teams contribute the neutral 0.5 (no free source
            exists yet; the term is wired for later).
        base: Weight floor for a team with zero continuity evidence.
        w_returning: Weight contribution of returning production.
        w_qb: Weight contribution of QB continuity.
        w_hc: Weight contribution of head-coach continuity.
        last_week: Final week that carries ANY prior-season weight.

    Returns:
        One row per ``(season, team_id, week)`` for weeks
        ``1..last_week+1`` with ``carry_weight`` in ``[0, 1]``.

    Raises:
        ValueError: An input repeats a team-season or a continuity table
            shares no ``(season, team_id)`` key with ``returning``.

    Example:
        Quick start::

            from sportsdataverse.cfb import load_cfb_returning_production
            from sportsdataverse.wexp.features import carry_forward_weights
            w = carry_forward_weights(load_cfb_returning_production(seasons=[2024]))
    """
    base_frame = _returning_weights(returning)
    for frame, col, name in (
        (qb_continuity, "qb_continuity", "qb"),
        (hc_continuity, "hc_continuity", "hc"),
    ):
        if frame is None:
            base_frame = base_frame.with_columns(pl.lit(0.5).alias(name))
            continue
        tidy = frame.select(
            season=pl.col("season").cast(pl.Int32),
            team_id=_team_id_utf8(frame),
            **{name: pl.col(col).cast(pl.Float64)},
        )
        _check_weight_keys(tidy, f"{name}_continuity")
        # A key that matches NOTHING degrades silently: the left join misses
        # on every row, `fill_null(0.5)` hands back the neutral credence for
        # the whole league, and the result looks like a plausible answer.
        # `_team_id_utf8` rules out the dtype half of this; what remains is a
        # genuinely different id namespace (ESPN numeric ids vs nflverse
        # abbreviations) or a season range that does not overlap.
        if tidy.height and base_frame.join(tidy, on=["season", "team_id"], how="inner").height == 0:
            raise ValueError(
                f"{name}_continuity shares no (season, team_id) key with `returning` — "
                "every team would silently receive the neutral 0.5 weight. Check that both "
                "frames use the same id namespace and overlapping seasons."
            )
        base_frame = base_frame.join(tidy, on=["season", "team_id"], how="left").with_columns(
            pl.col(name).fill_null(0.5)
        )

    scored = base_frame.with_columns(
        credence=(base + w_returning * pl.col("ret") + w_qb * pl.col("qb") + w_hc * pl.col("hc")).clip(0.0, 1.0)
    )
    ramp = pl.DataFrame(
        {
            "week": list(range(1, last_week + 2)),
            "ramp": [max(0.0, 1.0 - (w - 1) / last_week) for w in range(1, last_week + 2)],
        },
        schema={"week": pl.Int32, "ramp": pl.Float64},
    )
    return (
        scored.join(ramp, how="cross")
        .with_columns(carry_weight=pl.col("credence") * pl.col("ramp"))
        .select("season", "team_id", "week", "carry_weight")
        .sort("season", "team_id", "week")
    )


# A drive that reaches this many yards from the goal line is a "scoring
# opportunity" — the standard finishing-drives threshold (the opponent's
# 40-yard line).
SCORING_OPP_YARDS = 40.0
_TD_POINTS = 7.0  # TD + expected PAT; 2-pt / missed-PAT variance is noise here
_FG_POINTS = 3.0


def _with_team_ids(pbp: pl.DataFrame, required: list[str]) -> pl.DataFrame:
    """Drop rows missing ``required`` or a team, with the ESPN ids in ``pos_team`` / ``def_pos_team`` as Int64.

    The ``load_cfb_pbp`` release names the teams in ``pos_team`` /
    ``def_pos_team`` and carries the ids in ``pos_team_id`` /
    ``def_pos_team_id``, so those win when present. Older frames hold the
    ids in ``pos_team`` itself (some as Float64: never stringify a float),
    and a row with a null id falls back to it, so a release frame
    concatenated with older rows keeps every row.

    Raises:
        ValueError: A kept row's team cannot be read as an integer id (a team
            name with no ``pos_team_id`` / ``def_pos_team_id`` on that row).
    """
    pbp = pbp.drop_nulls(required)
    try:
        for col in ("pos_team", "def_pos_team"):
            if f"{col}_id" in pbp.columns:
                fallback = pl.when(pl.col(f"{col}_id").is_null()).then(pl.col(col)).cast(pl.Int64)
                pbp = pbp.with_columns(pl.coalesce(pl.col(f"{col}_id").cast(pl.Int64), fallback).alias(col))
        pbp = pbp.with_columns(pl.col("pos_team").cast(pl.Int64), pl.col("def_pos_team").cast(pl.Int64))
    except (pl.exceptions.InvalidOperationError, pl.exceptions.ComputeError) as exc:
        raise ValueError(
            "cannot read integer team ids: pos_team / def_pos_team hold team names (or non-integer values) on rows "
            "with no pos_team_id / def_pos_team_id; pass the load_cfb_pbp frame with its id columns"
        ) from exc
    return pbp.drop_nulls(["pos_team", "def_pos_team"])


def cfb_scoring_opportunities(pbp: pl.DataFrame) -> pl.DataFrame:
    """Per team-game scoring-opportunity rate and finishing efficiency.

    Splits offensive quality into the two questions margin conflates:
    how often does an offense reach scoring range, and how many points
    does it take away once there. Two teams with identical yards-per-play
    can differ enormously on the second.

    - ``scoring_opps`` — drives whose closest approach is within
      :data:`SCORING_OPP_YARDS` of the goal line.
    - ``opp_rate`` — scoring opportunities per drive.
    - ``points_per_opp`` — points scored per scoring opportunity
      (finishing). Teams with no opportunity get a null, never a 0.

    Args:
        pbp: Play frame carrying ``game_id``, ``pos_team_id`` /
            ``def_pos_team_id`` (or the ids in ``pos_team`` /
            ``def_pos_team``), ``drive.id``, ``start.yardsToEndzone``,
            ``touchdown`` and ``fg_made``. The ``load_cfb_pbp`` frame works as is.

    Returns:
        One row per (game, offense): ``game_id`` / ``off_team_id`` /
        ``def_team_id`` (Utf8), ``drives``, ``scoring_opps``,
        ``opp_rate``, ``points``, ``points_per_opp``.

    Raises:
        ValueError: A row's team is a name with no ``pos_team_id`` /
            ``def_pos_team_id`` to read the id from.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.wexp.features import cfb_scoring_opportunities
            eff = cfb_scoring_opportunities(pl.read_parquet("pbp_2019.parquet"))
    """
    plays = _with_team_ids(pbp, ["drive.id"]).with_columns(
        pl.col("game_id").cast(pl.Int64),
        pl.col("start.yardsToEndzone").cast(pl.Float64).alias("ytg"),
        pl.col("touchdown").cast(pl.Boolean).fill_null(False).alias("td"),
        pl.col("fg_made").cast(pl.Boolean).fill_null(False).alias("fg"),
    )
    drives = plays.group_by("game_id", "drive.id").agg(
        off=pl.col("pos_team").first(),
        deft=pl.col("def_pos_team").first(),
        closest=pl.col("ytg").min(),
        pts=_TD_POINTS * pl.col("td").sum() + _FG_POINTS * pl.col("fg").sum(),
    )
    drives = drives.with_columns(is_opp=(pl.col("closest") <= SCORING_OPP_YARDS))
    return (
        drives.group_by("game_id", "off", "deft")
        .agg(
            drives=pl.len(),
            scoring_opps=pl.col("is_opp").sum(),
            points=pl.col("pts").sum(),
            opp_points=pl.col("pts").filter(pl.col("is_opp") == True).sum(),  # noqa: E712
        )
        .with_columns(
            opp_rate=pl.col("scoring_opps") / pl.col("drives"),
            points_per_opp=pl.when(pl.col("scoring_opps") > 0)
            .then(pl.col("opp_points") / pl.col("scoring_opps"))
            .otherwise(None),
        )
        .select(
            game_id=pl.col("game_id").cast(pl.Utf8),
            off_team_id=pl.col("off").cast(pl.Utf8),
            def_team_id=pl.col("deft").cast(pl.Utf8),
            drives=pl.col("drives").cast(pl.Int64),
            scoring_opps=pl.col("scoring_opps").cast(pl.Int64),
            opp_rate=pl.col("opp_rate"),
            points=pl.col("points"),
            points_per_opp=pl.col("points_per_opp"),
        )
    )
