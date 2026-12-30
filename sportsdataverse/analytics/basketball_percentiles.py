"""Percentile ladders of team-game rates for the NBA, WNBA and men's / women's college basketball.

The basketball twin of ``load_cfb_percentiles`` / ``load_nfl_percentiles``: 99 rows a season
(``pctile`` 0.01-0.99), one column per team-game metric, each cell the value at that quantile of
the season's team-games. A page looks a game's number up in the ladder to say how good a night it was.

Two steps, both pure functions over release frames:

* :func:`basketball_team_games` -- one row per team and game. The rates are the game page's own
  (:func:`sportsdataverse.nba.nba_game_page.team_game_rates`: possessions, turnover repairs,
  null rules), so the ladder ranks the number the page prints.
* :func:`basketball_percentiles` -- the ladder.

``possessions``, ``pace``, ``off_rtg``, ``efg_pct``, ``ft_rate``, ``tov_pct`` and ``orb_pct`` equal
:func:`sportsdataverse.nba.nba_game_page.team_game_rates`, null rules included: women's college
boxes before 2009 record no turnovers, so everything built on possessions is null there. Women's
college boxes before 2010 that show no assists, steals or blocks for either team did not record them:
null, not 0.

``reb`` is offensive plus defensive rebounds in the NBA and WNBA: ESPN's NBA totals also count about
eight team rebounds a game before 2021, and stop during 2019-20 and 2020-21, which would split one
season's ladder in two. In college it is ESPN's total.

Example:
    Quick start::

        from sportsdataverse.nba import load_nba_schedule, load_nba_team_boxscore
        from sportsdataverse.analytics.basketball_percentiles import basketball_percentiles, basketball_team_games

        games = basketball_team_games(load_nba_team_boxscore([2026]), load_nba_schedule([2026]), "nba")
        basketball_percentiles(games).select("pctile", "off_rtg", "efg_pct", "pace")
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.analytics.rolling_windows import COUNTED_SEASON_TYPES

__all__ = [
    "PERCENTILES",
    "PERCENTILES_SCHEMA",
    "TEAM_GAMES_SCHEMA",
    "TEAM_GAME_METRICS",
    "basketball_percentiles",
    "basketball_team_games",
]

#: the ladder's metrics, in column order
TEAM_GAME_METRICS: tuple[str, ...] = (
    "pts",
    "possessions",
    "pace",
    "off_rtg",
    "net_rtg",
    "efg_pct",
    "ts_pct",
    "fg_pct",
    "fg2_pct",
    "fg3_pct",
    "ft_pct",
    "fg3a_rate",
    "ft_rate",
    "tov_pct",
    "orb_pct",
    "drb_pct",
    "ast_pct",
    "stl_pct",
    "blk_pct",
    "reb",
    "ast",
    "stl",
    "blk",
    "tov",
)

#: the ladder's rungs
PERCENTILES: tuple[float, ...] = tuple(round(i / 100, 2) for i in range(1, 100))

TEAM_GAMES_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "game_id": pl.Int64(),
    "team_id": pl.Int64(),
    "opponent_team_id": pl.Int64(),
    **{m: pl.Float64() for m in TEAM_GAME_METRICS},
}

PERCENTILES_SCHEMA: dict[str, pl.DataType] = {
    "pctile": pl.Float64(),
    **{m: pl.Float64() for m in TEAM_GAME_METRICS},
    "season": pl.Int64(),
    "team_games": pl.Int64(),
}

#: First WBB season whose box scores all carry assists, steals and blocks. Share of games in which both
#: teams show 0: assists 100% (2004-05), 96%, 49%, 8% (2008), 0.1% (2009); steals 14% (2008), 8% (2009);
#: blocks 99% (2008), 0.7% (2009). Before it, a 0 for both teams means "not recorded".
_WBB_FIRST_FULL_BOX_SEASON = 2010
#: A rung is published only when at least this share of the season's team-games has the metric.
_MIN_COVERAGE = 0.5

_LEAGUES = ("nba", "wnba", "mbb", "wbb")
_COLLEGE = ("mbb", "wbb")


def _counted_games(schedule: pl.DataFrame, league: str) -> pl.DataFrame:
    """The schedule rows the ladder counts: real games of the regular season and postseason.

    Pro All-Star and Cup finals are out. A college game counts only between two Division I teams.
    """
    from sportsdataverse._common.player_box_expected import EXHIBITION_TYPES
    from sportsdataverse._common.schedule_types import STD_TYPED_EXHIBITIONS

    sched = schedule.filter(pl.col("season_type").is_in(COUNTED_SEASON_TYPES))
    if league not in _COLLEGE:
        return sched.filter(
            (pl.col("type_abbreviation").fill_null("").is_in(EXHIBITION_TYPES) == False)
            & (pl.col("game_id").cast(pl.Int64).is_in(list(STD_TYPED_EXHIBITIONS)) == False)
        )
    from sportsdataverse.mbb.mbb_college_season import _division_one_ids

    teams = _division_one_ids(schedule)
    for side in ("home", "away"):
        sched = sched.with_columns(pl.col("season").cast(pl.Int64), pl.col(f"{side}_id").cast(pl.Int64)).join(
            teams, left_on=["season", f"{side}_id"], right_on=["season", "team_id"], how="semi"
        )
    return sched


def _paired_team_box(team_box: pl.DataFrame, schedule: pl.DataFrame, league: str) -> pl.DataFrame:
    """Each counted team box row beside its opponent's, with the game's possessions and minutes."""
    from sportsdataverse._common.official_seasons import _box_turnovers, official_game_rows
    from sportsdataverse.nba.nba_game_page import _repair_shifted_rebounds

    rows = official_game_rows(team_box, _counted_games(schedule, league), league=league, season_type=None)
    # a game without a home row and an away row has null box sums there, fta included
    games = rows.filter(pl.col("fta").is_not_null()).select(
        pl.col("game_id").cast(pl.Int64), "possessions", "game_minutes"
    )
    box = team_box.with_columns(pl.col("season", "game_id", "team_id").cast(pl.Int64))
    if league == "nba":
        box = _repair_shifted_rebounds(box)
    if league == "wbb":
        old = pl.col("season") < _WBB_FIRST_FULL_BOX_SEASON
        box = box.with_columns(
            pl.when((old & (pl.col(c).fill_null(0).sum().over("game_id") == 0)) == False).then(pl.col(c))
            for c in ("assists", "steals", "blocks")
        )
    fga, fg3a = pl.col("field_goals_attempted"), pl.col("three_point_field_goals_attempted")
    orb, drb = pl.col("offensive_rebounds"), pl.col("defensive_rebounds")
    own = box.with_columns(_box_turnovers(box, league).alias("tov"))
    opp = own.select(
        "game_id",
        pl.col("team_id").alias("opponent_team_id"),
        pl.col("team_score").alias("_opp_pts"),
        fga.alias("_opp_fga"),
        (fga - fg3a).alias("_opp_fg2a"),
        orb.alias("_opp_orb"),
        drb.alias("_opp_drb"),
    )
    assert own.schema["game_id"] == opp.schema["game_id"] == games.schema["game_id"]
    keep = [c for c in own.columns if c not in opp.columns or c == "game_id"]
    return (
        own.select(keep)
        .join(opp, on="game_id", how="inner")
        .filter((pl.col("team_id") != pl.col("opponent_team_id")) & (fga > 0) & (pl.col("_opp_fga") > 0))
        .join(games, on="game_id", how="inner", validate="m:1")
    )


def basketball_team_games(team_box: pl.DataFrame, schedule: pl.DataFrame, league: str) -> pl.DataFrame:
    """One row per team and game with the rates a percentile ladder ranks.

    Counted: completed regular-season and postseason games (ESPN season types 2 and 3) whose box has
    one home and one away team with field-goal attempts on both sides. NBA and WNBA All-Star games
    and in-season Cup finals are out, and so is the NBA play-in (season type 5). A college game
    counts only when both teams are Division I
    (:func:`sportsdataverse.mbb.mbb_college_season.college_teams`), so blowouts of lower-division
    guests do not stretch the ladder.

    A rate a box score cannot support is null, by the rules in the module docstring.

    Args:
        team_box: ``load_{nba,wnba,mbb,wbb}_team_boxscore`` rows, any number of seasons.
        schedule: ``load_{nba,wnba,mbb,wbb}_schedule`` rows for the same seasons.
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"``.

    Returns:
        pl.DataFrame: :data:`TEAM_GAMES_SCHEMA`, sorted by season, game and team. Shares are 0-1
        fractions; ratings are per 100 possessions; ``pace`` is possessions per regulation length.
        ``ast_pct`` is assists per made field goal, ``stl_pct`` steals per opponent possession and
        ``blk_pct`` blocks per opponent two-point attempt. ``net_rtg`` is ``off_rtg`` minus the
        opponent's.

    Raises:
        ValueError: unknown ``league``.

    Example:
        Quick start::

            from sportsdataverse.wbb import load_wbb_schedule, load_wbb_team_boxscore
            from sportsdataverse.analytics.basketball_percentiles import basketball_team_games

            games = basketball_team_games(load_wbb_team_boxscore([2026]), load_wbb_schedule([2026]), "wbb")

        Pipeline next step (one line)::

            games.sort("off_rtg", descending=True).select("game_id", "team_id", "off_rtg", "pts").head()

        See Also:
            * :func:`basketball_percentiles` -- the ladder built from these rows.
            * `hoopR`_ -- the men's box score loaders in R.
            * `wehoop`_ -- the women's box score loaders in R.

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    from sportsdataverse._common.possessions import ft_possession_weight
    from sportsdataverse.nba.nba_game_page import _REGULATION_MINUTES, _ratio

    if league not in _LEAGUES:
        raise ValueError(f"league must be one of {list(_LEAGUES)}, got {league!r}")
    if team_box.height == 0 or schedule.height == 0:
        return pl.DataFrame(schema=TEAM_GAMES_SCHEMA)
    g = _paired_team_box(team_box, schedule, league)
    fga, fta = pl.col("field_goals_attempted"), pl.col("free_throws_attempted")
    fgm, fg3m, fg3a = (
        pl.col("field_goals_made"),
        pl.col("three_point_field_goals_made"),
        pl.col("three_point_field_goals_attempted"),
    )
    orb, drb = pl.col("offensive_rebounds"), pl.col("defensive_rebounds")
    poss, w = pl.col("possessions"), ft_possession_weight(league)
    out = g.select(
        "season",
        "game_id",
        "team_id",
        "opponent_team_id",
        pl.col("team_score").alias("pts"),
        poss,
        (_REGULATION_MINUTES[league] * poss / pl.col("game_minutes")).alias("pace"),
        _ratio(100.0 * pl.col("team_score"), poss).alias("off_rtg"),
        _ratio(100.0 * (pl.col("team_score") - pl.col("_opp_pts")), poss).alias("net_rtg"),
        _ratio(fgm + 0.5 * fg3m, fga).alias("efg_pct"),
        # 0.44 in every league: the page's (and box scores') true-shooting convention
        _ratio(pl.col("team_score"), 2.0 * (fga + 0.44 * fta)).alias("ts_pct"),
        _ratio(fgm, fga).alias("fg_pct"),
        _ratio(fgm - fg3m, fga - fg3a).alias("fg2_pct"),
        _ratio(fg3m, fg3a).alias("fg3_pct"),
        _ratio(pl.col("free_throws_made"), fta).alias("ft_pct"),
        _ratio(fg3a, fga).alias("fg3a_rate"),
        _ratio(fta, fga).alias("ft_rate"),
        _ratio(pl.col("tov"), fga + w * fta + pl.col("tov")).alias("tov_pct"),
        _ratio(orb, orb + pl.col("_opp_drb")).alias("orb_pct"),
        _ratio(drb, drb + pl.col("_opp_orb")).alias("drb_pct"),
        _ratio(pl.col("assists"), fgm).alias("ast_pct"),
        _ratio(pl.col("steals"), poss).alias("stl_pct"),
        _ratio(pl.col("blocks"), pl.col("_opp_fg2a")).alias("blk_pct"),
        (pl.col("total_rebounds") if league in _COLLEGE else orb + drb).alias("reb"),
        pl.col("assists").alias("ast"),
        pl.col("steals").alias("stl"),
        pl.col("blocks").alias("blk"),
        "tov",
    )
    return out.select(list(TEAM_GAMES_SCHEMA)).cast(TEAM_GAMES_SCHEMA).sort("season", "game_id", "team_id")


def basketball_percentiles(games: pl.DataFrame) -> pl.DataFrame:
    """The percentile ladder of a season's team-games, one season after another.

    Every cell is the linear-interpolated quantile of its column over the season's team-games that
    have a value; a metric that fewer than half of them have is null on every rung. The ladder always
    climbs with the number itself: the 0.99 rung of ``tov_pct`` is a very turnover-prone night, not a
    good one. There is no ``def_rtg`` column because both teams of each game are counted, so its
    ladder is ``off_rtg``'s; look a defense up there from the top down.

    Args:
        games: :func:`basketball_team_games` rows of one league, any number of seasons.

    Returns:
        pl.DataFrame: 99 rows per season, :data:`PERCENTILES_SCHEMA`: ``pctile`` (0.01-0.99), the
        :data:`TEAM_GAME_METRICS`, ``season`` and ``team_games`` (the team-games ranked: ESPN's women's
        college box scores cover only part of the schedule before 2016-17).

    Example:
        Quick start::

            from sportsdataverse.wnba import load_wnba_schedule, load_wnba_team_boxscore
            from sportsdataverse.analytics.basketball_percentiles import basketball_percentiles, basketball_team_games

            games = basketball_team_games(load_wnba_team_boxscore([2026]), load_wnba_schedule([2026]), "wnba")
            ladder = basketball_percentiles(games)

        Pipeline next step (one line)::

            ladder.filter(ladder["pctile"].is_in([0.1, 0.5, 0.9])).select("pctile", "off_rtg", "tov_pct")

        See Also:
            * :func:`basketball_team_games` -- the rows the ladder ranks.
            * `hoopR`_ -- the men's box score loaders in R.
            * `wehoop`_ -- the women's box score loaders in R.

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    if games.height == 0:
        return pl.DataFrame(schema=PERCENTILES_SCHEMA)

    def rung(p: float) -> list[pl.Expr]:
        covered = {m: pl.col(m).is_not_null().mean() >= _MIN_COVERAGE for m in TEAM_GAME_METRICS}
        return [pl.when(ok).then(pl.col(m).quantile(p, interpolation="linear")).alias(m) for m, ok in covered.items()]

    # A NumPy round trip may encode a missing measurement as NaN, not null.
    games = games.with_columns(pl.col(TEAM_GAME_METRICS).fill_nan(None))
    by_season = games.group_by("season")
    parts = [by_season.agg(pl.lit(p).alias("pctile"), pl.len().alias("team_games"), *rung(p)) for p in PERCENTILES]
    return pl.concat(parts).sort("season", "pctile").select(list(PERCENTILES_SCHEMA)).cast(PERCENTILES_SCHEMA)
