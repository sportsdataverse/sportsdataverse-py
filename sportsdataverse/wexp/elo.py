"""General margin-Elo engine for the bake-off (Axis A1 + baseline oracle #4).

League-agnostic: consumes the oracle-frame game contract
(``season, week, home_team, away_team, neutral_site, home_margin``) and
emits pre-game ratings + P(home). Every constant is a tunable
(:class:`EloConfig`) — the fixed "K=20/HFA=65/1/3-reversion" recipe was
refuted in RESEARCH; seeds here are starting points for the harness sweep
(k~9.1, z~402, carryover~0.53).

MOV multiplier: ``ln(|pd|+1) * 2.2 / ((elo_w - elo_l)*0.001 + 2.2)``
— log-diminishing returns plus the autocorrelation correction that shrinks
credit when big favorites win big.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

import polars as pl

__all__ = ["MIN_GROUP_SIZE", "EloConfig", "elo_ratings"]

#: Smallest group whose mean is a season-start target: a smaller conference regresses to the league
#: mean instead, so a two-team mean (the Pac-12 had two FBS teams in 2024-25) never anchors a season.
#: The conference rankings use the same N=7 rule.
MIN_GROUP_SIZE: int = 7


@dataclass(frozen=True)
class EloConfig:
    """Tunable Elo parameters (all seeds, none sacred).

    Attributes:
        k: Update step size.
        z: Logistic scale (``p = 1/(10^(-diff/z)+1)``).
        hfa: Home-field advantage in rating points (0 applied at neutral sites).
        init: Rating for a team's first-ever appearance.
        carryover: Fraction of (rating - init) kept across seasons
            (0 = full reset, 1 = no reversion; seed ~0.53).
        mov_mult: Apply the margin-of-victory multiplier.
        season_start_group: Column stem naming each team's group, such as
            ``"conference"`` (read from ``home_<stem>`` / ``away_<stem>``).
            When set, a returning team regresses toward its group's mean
            instead of ``init``: ``target + carryover * (rating - target)``,
            where ``target`` is the mean end-of-season rating of last
            season's teams in its group. A team's group is the last label it
            carried, so the target uses last season's alignment; a group
            with fewer than ``min_group_size`` of last season's teams, or a
            team that never carried a label, falls back to ``init``: the
            league mean, since Elo is zero-sum from a common start. A team
            keeps its last non-empty label, and a team first seen in a later
            season starts at ``init``. ``None`` (the default) keeps the
            league-mean target. The 2026-12-03 season-start study
            chose the conference mean for college (MBB, WBB, CFB) and the
            league mean for the pros.
        fallback_group: Column stem of a coarser group, such as
            ``"division"`` (``home_<stem>`` / ``away_<stem>``), used when a
            team's ``season_start_group`` is too small or unlabeled: its
            mean comes from the same pool of last season's teams under the
            same ``min_group_size``, and only when that also fails does the
            target fall back to ``init``. Needs ``season_start_group``.
        min_group_size: Smallest group whose mean is used
            (:data:`MIN_GROUP_SIZE`).

    Raises:
        ValueError: ``min_group_size`` is below 1, or ``fallback_group`` is
            set without ``season_start_group`` or equal to it.

    Example:
        Quick start::

            from sportsdataverse.wexp import EloConfig, build_nfl_market_oracle, elo_ratings
            rated = elo_ratings(build_nfl_market_oracle([2023]), EloConfig(k=9.1, carryover=0.53))
    """

    k: float = 20.0
    z: float = 400.0
    hfa: float = 65.0
    init: float = 1500.0
    carryover: float = 0.67
    mov_mult: bool = True
    season_start_group: str | None = None
    min_group_size: int = MIN_GROUP_SIZE
    fallback_group: str | None = None

    def __post_init__(self) -> None:
        if self.min_group_size < 1:
            raise ValueError(f"min_group_size must be at least 1, got {self.min_group_size}")
        if self.fallback_group and not self.season_start_group:
            raise ValueError("fallback_group needs season_start_group")
        if self.fallback_group and self.fallback_group == self.season_start_group:
            raise ValueError("fallback_group must differ from season_start_group")


# Only immutable parameters are shared. Each walk owns its ratings and season history.
_DEFAULT_CONFIG = EloConfig()


def _home_gain(diff: float, p_home: float, margin: float, config: EloConfig) -> float:
    """Rating points a game moves from the away team to the home team.

    ``diff`` is the home team's rating lead before the game, its home-field advantage included.
    """
    s_home = 1.0 if margin > 0 else 0.0 if margin < 0 else 0.5
    mult = 1.0
    if config.mov_mult and margin != 0:
        # ties keep mult=1: log(|0|+1)=0 would zero the update and
        # silently discard the s_home=0.5 signal (review find)
        winner_diff = diff if margin > 0 else -diff
        mult = max(math.log(abs(margin) + 1.0) * 2.2 / (winner_diff * 0.001 + 2.2), 0.0)
    return config.k * mult * (s_home - p_home)


def _elo_targets(
    ratings: dict[str, float],
    played_season: dict[str, int],
    cur_season: int | None,
    labels: dict[str, dict[str, str]],
    levels: list[str],
    config: EloConfig,
) -> dict[str, float]:
    # new season: snapshot last season's end-of-season ratings once, before anyone reverts. Only
    # teams that completed a game last season count toward a group's mean and size: never a stale
    # rating, never a team seen only in an unplayed game
    pool = {t: r for t, r in ratings.items() if played_season.get(t) == cur_season}
    means: dict[str, dict[str, float]] = {}
    for lv in levels:
        by_group: dict[str, list[float]] = {}
        for team, rating in pool.items():
            if team in labels[lv]:
                by_group.setdefault(labels[lv][team], []).append(rating)
        means[lv] = {g: sum(v) / len(v) for g, v in by_group.items() if len(v) >= config.min_group_size}
    targets: dict[str, float] = {}
    for team in ratings:
        for lv in levels:  # the finest group that is labeled and big enough
            g = labels[lv].get(team)
            if g is not None and g in means[lv]:
                targets[team] = means[lv][g]
                break
    return targets


def _elo_at_kickoff(
    home_team: str,
    away_team: str,
    season: int,
    ratings: dict[str, float],
    last_season: dict[str, int],
    targets: dict[str, float],
    shifts: dict[tuple[int, str], float],
    config: EloConfig,
) -> tuple[float, float]:
    """Apply continuity shifts once on a team's first appearance each season."""
    for team in (home_team, away_team):
        if team not in ratings:
            ratings[team] = config.init + shifts.get((season, team), 0.0)
            last_season[team] = season
        elif last_season[team] != season:
            # season boundary: revert toward the target, once per team per season
            target = targets.get(team, config.init)
            ratings[team] = target + config.carryover * (ratings[team] - target) + shifts.get((season, team), 0.0)
            last_season[team] = season
    return ratings[home_team], ratings[away_team]


def _walk_elo(
    ordered: pl.DataFrame,
    config: EloConfig,
    levels: list[str],
    shifts: dict[tuple[int, str], float],
    hfa_by_season: dict[int, float] | None,
) -> pl.DataFrame:
    labels: dict[str, dict[str, str]] = {lv: {} for lv in levels}  # level -> team -> last non-empty label
    targets: dict[str, float] = {}  # team -> this season's regression target
    cur_season = None
    ratings: dict[str, float] = {}
    last_season: dict[str, int] = {}
    played_season: dict[str, int] = {}  # team -> latest season it played a completed game in
    home_pre: list[float] = []
    away_pre: list[float] = []
    p_homes: list[float] = []

    for row in ordered.iter_rows(named=True):
        season = row["season"]
        if config.season_start_group and season != cur_season:
            targets = _elo_targets(ratings, played_season, cur_season, labels, levels, config)
            cur_season = season
        h, a = _elo_at_kickoff(
            row["home_team"], row["away_team"], season, ratings, last_season, targets, shifts, config
        )
        for lv in levels:
            for team, side in ((row["home_team"], "home"), (row["away_team"], "away")):
                label = row[f"{side}_{lv}"]
                if label is not None and str(label) != "":
                    labels[lv][team] = str(label)
        season_hfa = config.hfa if hfa_by_season is None else hfa_by_season.get(season, config.hfa)
        hfa = 0.0 if row["neutral_site"] else season_hfa
        diff = h + hfa - a
        p_home = 1.0 / (10.0 ** (-diff / config.z) + 1.0)
        home_pre.append(h)
        away_pre.append(a)
        p_homes.append(p_home)

        margin = row["home_margin"]
        if margin is None:
            continue
        played_season[row["home_team"]] = played_season[row["away_team"]] = season
        delta = _home_gain(diff, p_home, margin, config)
        ratings[row["home_team"]] = h + delta
        ratings[row["away_team"]] = a - delta

    return (
        ordered.with_columns(
            home_elo_pre=pl.Series(home_pre, dtype=pl.Float64),
            away_elo_pre=pl.Series(away_pre, dtype=pl.Float64),
            p_home=pl.Series(p_homes, dtype=pl.Float64),
        )
        .sort("__order")
        .drop("__order")
    )


def elo_ratings(
    games: pl.DataFrame,
    config: EloConfig = _DEFAULT_CONFIG,
    season_priors: pl.DataFrame | None = None,
    hfa_by_season: dict[int, float] | None = None,
) -> pl.DataFrame:
    """Walk games chronologically and emit pre-game Elo ratings + P(home).

    Games are processed in ``(season, week)`` order; the emitted rating for
    a game NEVER includes that game's result (walk-forward by construction).
    Ties (margin 0) score as 0.5. Unplayed games (null ``home_margin``)
    still get a pre-game rating and probability but do not update ratings.

    The order is the raw ``(season, week)``. ESPN restarts college football
    postseason weeks at 1, so on a raw CFB oracle bowl results would update
    ratings ahead of the regular season: pass
    ``sportsdataverse.wexp.backtest.normalize_walk_weeks(oracle)`` instead
    (``run_backtest`` does this itself).

    Args:
        games: Frame with ``game_id``, ``season``, ``week``, ``home_team``,
            ``away_team``, ``neutral_site``, ``home_margin``, plus
            ``home_<stem>`` / ``away_<stem>`` for each of
            ``config.season_start_group`` and ``config.fallback_group``
            that is set. A group's mean counts the teams that completed a
            game in the previous season of the walk (the last one played
            when seasons are missing).
        config: Tunable parameters.
        season_priors: Optional continuity-prior table with ``season``,
            ``team``, ``prior_shift`` (rating points). The shift is added
            ONCE per team at its season entry (first appearance or season
            boundary, after the carryover reversion) — the Axis D3/D4
            hook. Teams absent from the table shift by 0. Priors are
            preseason knowledge for their ``season``; never derive them
            from that season's games.
        hfa_by_season: Optional season -> HFA override in rating points
            (Axis F ``per_era``; e.g. ``{2020: 0.0}`` for the no-fans
            COVID season). Seasons absent from the map use ``config.hfa``.
            Values are a-priori/tuned parameters — never fit them from
            the season they apply to inside a walk-forward run.

    Returns:
        The input rows (original order) with ``home_elo_pre``,
        ``away_elo_pre``, ``p_home`` appended.

    Raises:
        ValueError: ``season_priors`` has duplicate ``(season, team)`` rows,
            or ``config.season_start_group`` / ``config.fallback_group``
            names columns ``games`` lacks.

    Example:
        Quick start::

            from sportsdataverse.wexp import EloConfig, build_nfl_market_oracle, elo_ratings
            games = build_nfl_market_oracle([2022, 2023])
            rated = elo_ratings(games, EloConfig(k=9.1, z=402, carryover=0.53))

        College: regress toward the conference mean (ESPN restarts postseason
        weeks at 1, so walk by a per-season date rank instead)::

            import polars as pl
            from sportsdataverse.cfb import load_cfb_schedule
            games = (
                load_cfb_schedule([2023, 2024])
                .filter(pl.col("completed") == True)
                .select(
                    "game_id", "season", "home_conference", "away_conference",
                    home_team=pl.col("home_id"), away_team=pl.col("away_id"),
                    neutral_site=pl.col("neutral_site").fill_null(False),
                    home_margin=pl.col("home_points").cast(pl.Float64) - pl.col("away_points").cast(pl.Float64),
                    week=pl.col("start_date").rank("dense").over("season"),
                )
            )
            rated = elo_ratings(games, EloConfig(carryover=0.67, season_start_group="conference"))
    """
    stem = config.season_start_group
    levels = [lv for lv in (stem, config.fallback_group) if lv]  # finest first
    missing = [c for lv in levels for c in (f"home_{lv}", f"away_{lv}") if c not in games.columns]
    if missing:
        raise ValueError(f"season_start_group / fallback_group need column(s) {missing}")
    shifts: dict[tuple[int, str], float] = {}
    if season_priors is not None:
        n_dup = season_priors.height - season_priors.unique(subset=["season", "team"]).height
        if n_dup:
            raise ValueError(f"season_priors has {n_dup} duplicate (season, team) row(s)")
        shifts = {
            (int(r["season"]), str(r["team"])): float(r["prior_shift"]) for r in season_priors.iter_rows(named=True)
        }
    ordered = games.with_row_index("__order").sort("season", "week", "__order")

    return _walk_elo(ordered, config, levels, shifts, hfa_by_season)
