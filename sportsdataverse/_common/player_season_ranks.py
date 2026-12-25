"""One ranked player-season table with a minutes minimum: the shared core of ``{lg}_player_season_ranks``.

:func:`player_season_ranks` turns a league-season of ESPN player box scores
(``load_{lg}_player_boxscore``) into one row per ``(season, athlete_id)``: per-game, per-36 and
shooting rates and the season usage, each with ``_n`` (its sample), ``_rank`` and ``_pct``. The
games are :func:`~sportsdataverse._common.player_box_expected.player_game_box_rows`' ``in_rate``
ones, so they are the games of ``{lg}_player_season_box_rates``: the pros' regular season without
exhibitions and Cup finals, every college game.

**Who is ranked.** Two conditions, both needed:

* ``qualified``: at least ``min_minutes``, :data:`MIN_MINUTES_SHARE` of the minutes in a full
  team-season to date (:data:`REGULATION_MINUTES` a game times the typical team's games). It is one
  number per league-season, so a leaderboard is one population and a hot first week never tops it.
  The typical team is the median over team-games, not over teams: more than half of the teams in a
  college file are opponents from outside Division I with a game or two each, and a plain median
  would read the season as short.
* the rate's own sample gate, the smallest ``_n`` at which its odd and even games agree at
  r = 0.5 (``rate_gates``: ``PLAYER_BOX_MIN_N``, ``PLAYER_RANK_MIN_N``, and ``PER36_MIN_N``). It
  matters for shooting (attempts, not minutes) and early in a season. Three-point percentage never
  gets there within a season, in any of the four leagues, so ``fg3_pct`` is given and never ranked.

**The share.** A quarter of the team's minutes is 12 a game in the NBA and 10 elsewhere, averaged
over every game, missed ones included. On the 2025-26 seasons (WNBA 2026) it keeps 280 NBA players
(9.3 a team, 81% of all minutes), 131 WNBA (8.7, 88%), 2,996 men (8.2 per Division I team, 87%) and
2,922 women (8.0, 87%): the rotation. A tenth keeps 11 to 14 a team, the end of the bench included.

Averages equal ESPN's own season line to its one decimal. ``games`` can be lower than ESPN's
``gamesPlayed``, which also counts an appearance listed at zero minutes (83 of 571 NBA players in
2023-24, by a game or so); it is no game here.

A stat a game's box lacks (null) leaves that game out of the stat's own sums and ``_n``; it is never
read as zero.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._common.league_context import MIN_COHORT_PLAYERS, attach_ranks, attach_sample_sizes
from sportsdataverse._common.player_box_expected import PER36_MIN_N, _usage_parts, player_game_box_rows
from sportsdataverse._common.possessions import TS_FT_WEIGHT
from sportsdataverse._common.rate_gates import PLAYER_BOX_MIN_N, PLAYER_RANK_MIN_N

__all__ = [
    "LOWER_IS_BETTER",
    "MIN_MINUTES_SHARE",
    "PLAYER_BOX_COLUMNS",
    "PLAYER_SEASON_RANKS_SCHEMA",
    "RANKED_RATES",
    "REGULATION_MINUTES",
    "player_season_ranks",
    "rank_game_rows",
]

#: The share of a full team-season's minutes a player needs to be ranked.
MIN_MINUTES_SHARE = 0.25
#: League -> the minutes of a game without overtime.
REGULATION_MINUTES: dict[str, int] = {"nba": 48, "wnba": 40, "mbb": 40, "wbb": 40}

# Short name -> ESPN player box column.
_COUNTS: dict[str, str] = {
    "pts": "points",
    "reb": "rebounds",
    "ast": "assists",
    "stl": "steals",
    "blk": "blocks",
    "tov": "turnovers",
    "fgm": "field_goals_made",
    "fga": "field_goals_attempted",
    "fg3m": "three_point_field_goals_made",
    "fg3a": "three_point_field_goals_attempted",
    "ftm": "free_throws_made",
    "fta": "free_throws_attempted",
}
#: The ``load_{lg}_player_boxscore`` columns the table reads.
PLAYER_BOX_COLUMNS: list[str] = [
    "game_id",
    "season",
    "season_type",
    "game_date",
    "team_id",
    "athlete_id",
    "minutes",
    "did_not_play",
    *_COUNTS.values(),
]
_BOX_STATS = ("pts", "reb", "ast", "stl", "blk", "tov", "fg3m")
# Shooting rate -> (numerator, attempts), columns of rank_game_rows.
_SHOOTING: dict[str, tuple[str, str]] = {
    "fg_pct": ("fgm", "fga"),
    "fg3_pct": ("fg3m", "fg3a"),
    "ft_pct": ("ftm", "fta"),
    "efg_pct": ("efgm", "fga"),
    "ts_pct": ("half_pts", "tsa"),
}
#: The rates the table ranks, in column order.
RANKED_RATES: list[str] = [
    "min_pg",
    *[f"{s}_pg" for s in _BOX_STATS],
    *[f"{s}_per36" for s in _BOX_STATS],
    *_SHOOTING,
    "usg_pct",
]
#: The rates where the lowest value ranks first.
LOWER_IS_BETTER: tuple[str, ...] = ("tov_pg", "tov_per36")

PLAYER_SEASON_RANKS_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "athlete_id": pl.Int64(),
    "team_id": pl.Int64(),
    "games": pl.Int64(),
    "minutes": pl.Float64(),
    "min_minutes": pl.Float64(),
    "qualified": pl.Boolean(),
    **{
        c: t
        for m in RANKED_RATES
        for c, t in ((m, pl.Float64()), (f"{m}_n", pl.Int64()), (f"{m}_rank", pl.Float64()), (f"{m}_pct", pl.Float64()))
    },
}


def rank_game_rows(player_box: pl.DataFrame, *, league: str, schedule: pl.DataFrame | None = None) -> pl.DataFrame:
    """The played player-games with every count the season rates sum.

    Args:
        player_box: ``load_{lg}_player_boxscore`` rows (:data:`PLAYER_BOX_COLUMNS`; whole seasons).
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"``.
        schedule: As in :func:`~sportsdataverse._common.player_box_expected.player_game_box_rows`.

    Returns:
        ``season``, ``game_id``, ``game_date``, ``team_id``, ``athlete_id``, ``minutes`` and
        ``in_rate``; the box counts under short names; ``efgm`` (FGM + 0.5 x 3PM), ``tsa``
        (FGA + 0.44 x FTA) and ``half_pts``; and the usage sums
        ``uses`` over ``usg_den``, both zero in a game without a usage, whose minutes ``usg_min``
        leaves out. A count the box lacks stays null.

    Raises:
        ValueError: If ``league`` is not one of the four.
    """
    rows = _usage_parts(player_game_box_rows(player_box, league=league, schedule=schedule))
    keep = ["season", "game_id", "game_date", "team_id", "athlete_id", "minutes", "in_rate"]
    rows = rows.select(
        *keep,
        pl.col("_u_num").alias("uses"),
        pl.col("_u_den").alias("usg_den"),
        pl.col("_u_min").alias("usg_min"),
    )
    played = (pl.col("minutes").fill_null(0.0) > 0) & (pl.col("did_not_play").fill_null(False) == False)  # noqa: E712
    counts = (
        player_box.filter(played & pl.col("athlete_id").is_not_null() & pl.col("team_id").is_not_null())
        # the same row player_game_box_rows keeps of a repeated player-game
        .unique(["game_id", "athlete_id"], keep="first")
        .select(
            pl.col("game_id").cast(pl.Int64),
            pl.col("athlete_id").cast(pl.Int64),
            *[pl.col(src).cast(pl.Float64).alias(c) for c, src in _COUNTS.items()],
        )
    )
    return rows.join(counts, on=["game_id", "athlete_id"], how="left", maintain_order="left").with_columns(
        (pl.col("fgm") + 0.5 * pl.col("fg3m")).alias("efgm"),
        (pl.col("fga") + TS_FT_WEIGHT * pl.col("fta")).alias("tsa"),
        (0.5 * pl.col("pts")).alias("half_pts"),
    )


def _typical_team_games(rows: pl.DataFrame) -> pl.DataFrame:
    """``season``, ``_team_games``: the median, over team-games, of the games that team has played."""
    return (
        rows.select("season", "team_id", "game_id")
        .unique()
        .with_columns(pl.len().over("season", "team_id").alias("_games"))
        .group_by("season")
        .agg(pl.col("_games").median().alias("_team_games"))
    )


def player_season_ranks(player_box: pl.DataFrame, *, league: str, schedule: pl.DataFrame | None = None) -> pl.DataFrame:
    """Every player-season's box rates, ranked among the players over a minutes minimum.

    Args:
        player_box: ``load_{lg}_player_boxscore`` rows (:data:`PLAYER_BOX_COLUMNS`). Whole seasons,
            or a season to date: the minutes minimum is measured on the teams in it.
        league: ``"nba"``, ``"wnba"``, ``"mbb"`` or ``"wbb"``.
        schedule: The pros' ``load_{lg}_schedule`` rows, to leave out a Cup final. Ignored for college.

    Returns:
        :data:`PLAYER_SEASON_RANKS_SCHEMA` rows, one per player with a minute played, sorted by
        season and ``pts_pg_rank``. ``team_id`` is the team of the last game. ``<m>_n`` is games for
        a ``_pg`` rate, minutes for a ``_per36`` rate and usage, attempts for a shooting rate (true
        shooting: FGA + 0.44 x FTA). A rank is null when the player is not ``qualified``, when ``<m>_n``
        is under the rate's gate, or with fewer than ten ranked players. Turnovers rank low to high.

    Raises:
        ValueError: If ``league`` is not one of the four.
    """
    rows = rank_game_rows(player_box, league=league, schedule=schedule).filter(pl.col("in_rate") == True)  # noqa: E712
    if rows.is_empty():
        return pl.DataFrame(schema=PLAYER_SEASON_RANKS_SCHEMA)

    def both(num: str, den: str) -> pl.Expr:
        return pl.col(num).is_not_null() & pl.col(den).is_not_null()

    agg = (
        rows.sort("season", "athlete_id", "game_date", "game_id")
        .group_by("season", "athlete_id")
        .agg(
            pl.col("team_id").last(),
            pl.len().alias("games"),
            pl.col("minutes").sum(),
            *[pl.col(s).sum().alias(f"_{s}") for s in _BOX_STATS],
            *[pl.col(s).count().alias(f"_g_{s}") for s in _BOX_STATS],
            *[pl.col("minutes").filter(pl.col(s).is_not_null()).sum().alias(f"_m_{s}") for s in _BOX_STATS],
            *[pl.col(num).filter(both(num, den)).sum().alias(f"_num_{m}") for m, (num, den) in _SHOOTING.items()],
            *[pl.col(den).filter(both(num, den)).sum().alias(f"_den_{m}") for m, (num, den) in _SHOOTING.items()],
            pl.col("uses", "usg_den", "usg_min").sum(),
        )
        .join(_typical_team_games(rows), on="season", how="left")
        .with_columns((MIN_MINUTES_SHARE * REGULATION_MINUTES[league] * pl.col("_team_games")).alias("min_minutes"))
        .with_columns((pl.col("minutes") >= pl.col("min_minutes")).alias("qualified"))
    )

    def ratio(num: str, den: str, scale: float = 1.0) -> pl.Expr:
        return pl.when(pl.col(den) > 0).then(scale * pl.col(num) / pl.col(den))

    agg = agg.with_columns(
        ratio("minutes", "games").alias("min_pg"),
        *[ratio(f"_{s}", f"_g_{s}").alias(f"{s}_pg") for s in _BOX_STATS],
        *[ratio(f"_{s}", f"_m_{s}", 36.0).alias(f"{s}_per36") for s in _BOX_STATS],
        *[ratio(f"_num_{m}", f"_den_{m}").alias(m) for m in _SHOOTING],
        ratio("uses", "usg_den", 100.0).alias("usg_pct"),
    )
    agg = attach_sample_sizes(
        agg,
        {
            "min_pg": pl.col("games"),
            **{f"{s}_pg": pl.col(f"_g_{s}") for s in _BOX_STATS},
            **{f"{s}_per36": pl.col(f"_m_{s}") for s in _BOX_STATS},
            **{m: pl.col(f"_den_{m}") for m in _SHOOTING},
            "usg_pct": pl.col("usg_min"),
        },
    )
    agg = attach_ranks(
        agg,
        RANKED_RATES,
        min_cohort=MIN_COHORT_PLAYERS,
        lower_is_better=LOWER_IS_BETTER,
        qualifier=pl.col("qualified"),
        min_n={**PLAYER_BOX_MIN_N[league], **PER36_MIN_N[league], **PLAYER_RANK_MIN_N[league]},
    )
    return agg.select([pl.col(c).cast(t) for c, t in PLAYER_SEASON_RANKS_SCHEMA.items()]).sort(
        ["season", "pts_pg_rank", "athlete_id"], nulls_last=True
    )
