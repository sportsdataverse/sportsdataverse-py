"""The NCAA Evaluation Tool (NET) ranking, rebuilt from game results and box scores.

The NCAA publishes the NET ranking every day from early December but not its arithmetic. Since
2020-21 it has two parts, "Adjusted Net Efficiency" and the "Team Value Index", which this module
fits from Division I games alone (no preseason information, as the NCAA states)::

    score = E + w * V          # ranked high to low

* ``E``, adjusted net efficiency: a ridge regression (penalty :data:`NET_FORMULA_RIDGE`) of each
  game's net points per 100 possessions on both teams and the venue. Each side is measured on its
  own possessions, ``FGA - ORB + TOV + 0.475 * FTA``.
* ``V``, the Team Value Index: a logistic regression of win or loss on both teams and the venue,
  with an L2 penalty of :data:`NET_FORMULA_VALUE_PENALTY` times the average number of Division I
  games per team.
* ``w``: one weight per league and season (:data:`NET_FORMULA_WEIGHTS`). It is the only number that
  changes from year to year, and game data does not predict it, so a season's weight comes from one
  official ranking of that season (:func:`fit_net_formula_weight`).

Both regressions take ONE row per game: the home team (the first team at a neutral site) against
the away team, and a venue term that is 1 at a home site and 0 at a neutral one. The venue term's
penalty is half the team penalty. Feeding a mirrored second row per game changes the fit.

How close it is, on the ESPN schedule and team box the package reads
(``tests/mbb/test_mbb_net_formula.py`` holds the observations): see :data:`NET_FORMULA_WEIGHTS`.
The constants were checked on rankings they were not chosen on (men's 2025-26 and 2026-27 daily
rankings, women's 2024 to 2027): none of 0.475, the ridge penalty or the value penalty improved
there when moved.

Credits: the closest earlier public recreation is Brian Hare's ``bchare/ncaabball``, whose box
score archive and daily official rankings the men's checks use; the two-part form follows the
NCAA's own description and "How the NCAA uses machine learning for the NET" (Google Cloud, 2020).
The official rankings are mirrored by warrennolan.com.
"""

from __future__ import annotations

import datetime
import io
import math
import os
import sys
import warnings
from collections.abc import Mapping
from functools import lru_cache
from importlib.resources import files
from types import MappingProxyType
from typing import Literal

import numpy as np
import polars as pl

from sportsdataverse._common.possessions import COLLEGE_FT_POSSESSION_WEIGHT
from sportsdataverse._common.ratings import id_text
from sportsdataverse.errors import InsufficientInputError, NetWeightWarning

__all__ = [
    "NET_AUTO_MIN_GAMES",
    "NET_AUTO_SWITCH",
    "NET_FORMULA_FIRST_SEASON",
    "NET_FORMULA_RIDGE",
    "NET_FORMULA_VALUE_PENALTY",
    "NET_FORMULA_WEIGHTS",
    "NET_METHODS",
    "NetMethod",
    "fit_net_formula_weight",
    "net_auto_method",
    "net_site_corrections",
    "net_formula_components",
    "net_formula_weight",
]

#: The ways ``net_estimate`` can be made: see
#: :func:`sportsdataverse.mbb.mbb_college_season.net_estimate`.
NET_METHODS: tuple[str, ...] = ("auto", "blend", "formula")
NetMethod = Literal["auto", "blend", "formula"]

#: Ridge penalty on the team effects of the efficiency regression (half of it on the venue term).
NET_FORMULA_RIDGE = 1.0
#: L2 penalty of the Team Value Index regression, per average Division I game per team.
NET_FORMULA_VALUE_PENALTY = 0.0105
#: The weight on the Team Value Index, by (league, season). Each is fitted to official rankings of
#: that season (:func:`fit_net_formula_weight`); see ``tests/fixtures/net_formula/README.md``.
NET_FORMULA_WEIGHTS: Mapping[tuple[str, int], float] = MappingProxyType(
    {
        ("mens", 2024): 2.01,
        ("mens", 2025): 1.95,
        ("mens", 2026): 2.47,
        ("mens", 2027): 2.14,
        ("womens", 2021): 0.62,
        ("womens", 2022): 0.19,
        ("womens", 2023): 0.74,
        ("womens", 2024): 0.58,
        ("womens", 2025): 0.85,
        ("womens", 2026): 1.27,
        ("womens", 2027): 0.96,
    }
)
#: The first season the formula was checked against an official ranking, by league. ``auto``
#: (:func:`net_auto_method`) never picks the formula before it.
NET_FORMULA_FIRST_SEASON: Mapping[str, int] = MappingProxyType(
    {lg: min(s for (league, s) in NET_FORMULA_WEIGHTS if league == lg) for lg in ("mens", "womens")}
)
#: ``auto`` switches to the formula on this (month, day) of the year the season starts in: the
#: NCAA's first ranking of a season comes out in the first days of December.
NET_AUTO_SWITCH = (12, 1)
#: ... and only once Division I teams average this many Division I results. A guard, not a fitted
#: number: on the released data teams average 5.6 to 7.3 results before December 1 in every
#: season except the women's 2020-21 (1.1, a season that started on November 25), so the value
#: decides one switch day, 2020-12-19. Four is about the results a team has at the NCAA's first
#: ranking of a normal season's pace, and below it the Team Value Index rests on one or two games.
NET_AUTO_MIN_GAMES = 4.0

#: Share of a season's Division I results that must have a usable box score for the formula to run.
_MIN_BOX_SHARE = 0.90
_BOX_REQUIRED = (
    "game_id",
    "team_id",
    "field_goals_attempted",
    "offensive_rebounds",
    "turnovers",
    "free_throws_attempted",
    "team_score",
)
_RESULT_REQUIRED = ("game_id", "season", "home_team_id", "away_team_id", "home_score", "away_score", "neutral_site")
_COMPONENT_SCHEMA = {
    "season": pl.Int64,
    "team_id": pl.Utf8,
    "net_efficiency": pl.Float64,
    "net_value": pl.Float64,
    "net_games": pl.Int64,
    "net_box_games": pl.Int64,
}


def _check_league(league: str) -> None:
    if league not in NET_FORMULA_FIRST_SEASON:
        raise ValueError(f"league must be 'mens' or 'womens', got {league!r}")


def as_calendar_date(value: datetime.date | str) -> datetime.date:
    """``value`` as a plain date: a ``datetime``, a pandas ``Timestamp`` or an ISO string gives its calendar day."""
    if isinstance(value, datetime.datetime):  # pandas.Timestamp is one
        return value.date()
    if isinstance(value, datetime.date):
        return value
    if isinstance(value, str):
        return datetime.date.fromisoformat(value[:10])
    raise TypeError(f"as_of_date must be a date, got {type(value).__name__}")


_PACKAGE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _caller_stacklevel() -> int:
    """The ``stacklevel`` that points a warning at the first frame outside this package."""
    level, frame = 1, sys._getframe(1)
    while frame is not None and os.path.abspath(frame.f_code.co_filename).startswith(_PACKAGE_DIR):
        level, frame = level + 1, frame.f_back  # type: ignore[assignment]
    return level


def net_auto_method(
    season: int,
    as_of_date: datetime.date,
    *,
    league: str = "mens",
    games_per_team: float | None = None,
) -> Literal["blend", "formula"]:
    """Which method ``net_method="auto"`` uses for a season on a date.

    The rule: from December 1 of the season, once Division I teams average
    :data:`NET_AUTO_MIN_GAMES` Division I results, ``auto`` uses the formula, for the seasons the
    formula has been checked on (:data:`NET_FORMULA_FIRST_SEASON` on). Before that it uses the
    blend. Both inputs only grow during a season, so the choice changes once and never returns.
    It reads no box score and no network. Men's seasons before 2024 and women's before 2021 are
    always the blend.

    Args:
        season: The season (``2027`` is 2026-27).
        as_of_date: The date of the table: games before it count. For a finished season pass
            any date after its last game. A ``datetime`` or pandas ``Timestamp`` counts as its day.
        league: ``"mens"`` or ``"womens"``.
        games_per_team: Division I results per Division I team so far. ``None`` skips that
            condition (the date alone decides).

    Returns:
        ``"blend"`` or ``"formula"``.

    Example:
        Quick start::

            import datetime
            from sportsdataverse.mbb.mbb_net_formula import net_auto_method
            net_auto_method(2027, datetime.date(2026, 11, 20))  # "blend"
            net_auto_method(2027, datetime.date(2026, 12, 1))   # "formula"
    """
    _check_league(league)
    if season < NET_FORMULA_FIRST_SEASON[league]:
        return "blend"
    if as_calendar_date(as_of_date) < datetime.date(season - 1, *NET_AUTO_SWITCH):
        return "blend"
    if games_per_team is not None and not games_per_team >= NET_AUTO_MIN_GAMES:
        return "blend"
    return "formula"


def net_formula_weight(season: int, *, league: str = "mens") -> tuple[float, str]:
    """The Team Value Index weight for a season, and where it comes from.

    A season in :data:`NET_FORMULA_WEIGHTS` returns its own weight (``"bundled"``). A later season
    has no official ranking behind it yet: it gets the mean of the two most recent earlier
    seasons' weights (``"carried_forward"``) with a :class:`~sportsdataverse.errors.NetWeightWarning`.
    On the seasons that can be checked that costs about 0.6 ranks of average miss, against 0.3
    with the season's own weight.

    Args:
        season: The season.
        league: ``"mens"`` or ``"womens"``.

    Returns:
        ``(weight, source)`` with ``source`` ``"bundled"`` or ``"carried_forward"``.

    Raises:
        ValueError: If the season is before the league's first bundled season: there is no
            earlier weight to carry. Pass a weight yourself.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_net_formula import net_formula_weight
            net_formula_weight(2027, league="womens")  # (0.96, "bundled")
    """
    _check_league(league)
    own = NET_FORMULA_WEIGHTS.get((league, int(season)))
    if own is not None:
        return float(own), "bundled"
    earlier = sorted(s for (lg, s) in NET_FORMULA_WEIGHTS if lg == league and s < season)[-2:]
    if not earlier:
        raise ValueError(
            f"no NET formula weight for {league} {season}: the first bundled season is "
            f"{NET_FORMULA_FIRST_SEASON[league]}. Pass net_weight= (fit_net_formula_weight fits one from an "
            "official ranking of that season) or use net_method='blend'."
        )
    weight = float(np.mean([NET_FORMULA_WEIGHTS[(league, s)] for s in earlier]))
    warnings.warn(
        f"no NET formula weight is bundled for {league} {season}; using {weight:.3f}, the mean of "
        f"{', '.join(str(s) for s in earlier)}. The season has not been checked against an official ranking: "
        "fit one with fit_net_formula_weight and pass it as net_weight=.",
        NetWeightWarning,
        stacklevel=_caller_stacklevel(),
    )
    return weight, "carried_forward"


def _box_totals(team_box: pl.DataFrame) -> pl.DataFrame:
    """One row per (game_id, team_id): points and the team's own possessions."""
    from sportsdataverse.mbb.mbb_team_ratings import _turnovers

    w = COLLEGE_FT_POSSESSION_WEIGHT
    return (
        team_box.select(
            id_text(team_box, "game_id"),
            id_text(team_box, "team_id"),
            pl.col("team_score").cast(pl.Float64).alias("pts"),
            (
                pl.col("field_goals_attempted").cast(pl.Float64)
                - pl.col("offensive_rebounds").cast(pl.Float64)
                + _turnovers(team_box)
                + w * pl.col("free_throws_attempted").cast(pl.Float64)
            ).alias("poss"),
        )
        .unique(["game_id", "team_id"], keep="first", maintain_order=True)
        .filter(pl.col("pts").is_not_null() & (pl.col("poss") > 0.0))  # an all-zero shell has no efficiency
    )


@lru_cache(maxsize=1)
def _site_corrections() -> pl.DataFrame:
    raw = (files("sportsdataverse.mbb") / "data" / "net_site_corrections.csv").read_bytes()
    return pl.read_csv(io.BytesIO(raw), schema_overrides={"game_id": pl.Utf8, "season": pl.Int64})


def net_site_corrections() -> pl.DataFrame:
    """Games whose site in the NCAA's records differs from ESPN's neutral-site flag.

    The NCAA ranks from its own game records, and for a few games a season they place the game
    differently from ESPN's schedule: mostly a "neutral" game the NCAA counts as a home game.
    The bundled list (``mbb/data/net_site_corrections.csv``, with its notes beside it) has the
    men's games of 2023-24 to 2026-27 and four women's games of 2026-27; the formula applies it,
    the blend does not. With the corrections the men's average miss on the ESPN inputs falls by
    a third (0.67 to 0.44 ranks on 2027-01-01). A season after the list ends simply has none.

    Returns:
        ``league``, ``season``, ``game_id``, ``date``, ``site`` (``"home"``: the listed home team
        is at home; ``"away"``: the listed away team is; ``"neutral"``) and ``espn_site``. A copy:
        editing it changes nothing.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_net_formula import net_site_corrections
            net_site_corrections().filter(season=2027)
    """
    return _site_corrections().clone()


def _formula_games(
    results: pl.DataFrame, team_box: pl.DataFrame, teams: pl.DataFrame, *, site_corrections: bool = True
) -> pl.DataFrame:
    """One row per decided Division I game: home and away ids, venue, home win and the home side's net efficiency."""
    missing = [c for c in _RESULT_REQUIRED if c not in results.columns]
    if missing:
        raise InsufficientInputError(f"the NET formula needs these result columns: {missing}")
    missing = [c for c in _BOX_REQUIRED if c not in team_box.columns]
    if missing:
        raise InsufficientInputError(f"the NET formula needs a team box with {list(_BOX_REQUIRED)}; missing {missing}.")
    d1 = teams.select("season", "team_id").unique()
    games = (
        results.select(
            id_text(results, "game_id"),
            pl.col("season").cast(pl.Int64),
            id_text(results, "home_team_id"),
            id_text(results, "away_team_id"),
            pl.col("home_score").cast(pl.Float64),
            pl.col("away_score").cast(pl.Float64),
            pl.col("neutral_site").cast(pl.Boolean).fill_null(False),
            (
                pl.col("completed").cast(pl.Boolean).fill_null(False)
                if "completed" in results.columns
                else pl.lit(True)
            ).alias("_done"),
        )
        .filter(pl.col("_done") & pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
        .filter(pl.col("home_score") != pl.col("away_score"))  # ESPN scores an unplayed game 0-0
        .unique("game_id", keep="first", maintain_order=True)
        .join(d1.rename({"team_id": "home_team_id"}), on=["season", "home_team_id"], how="semi")
        .join(d1.rename({"team_id": "away_team_id"}), on=["season", "away_team_id"], how="semi")
    )
    site = _site_corrections().select("game_id", "site") if site_corrections else None
    if site is not None and site.height:
        # the NCAA's placement wins: swap the sides when the listed away team is the one at home
        swap = pl.col("site") == "away"
        games = (
            games.join(site, on="game_id", how="left", validate="m:1")
            .with_columns(
                pl.when(swap).then(pl.col("away_team_id")).otherwise(pl.col("home_team_id")).alias("home_team_id"),
                pl.when(swap).then(pl.col("home_team_id")).otherwise(pl.col("away_team_id")).alias("away_team_id"),
                pl.when(swap).then(pl.col("away_score")).otherwise(pl.col("home_score")).alias("home_score"),
                pl.when(swap).then(pl.col("home_score")).otherwise(pl.col("away_score")).alias("away_score"),
                pl.when(pl.col("site").is_null())
                .then(pl.col("neutral_site"))
                .otherwise(pl.col("site") == "neutral")
                .alias("neutral_site"),
            )
            .drop("site")
        )
    box = _box_totals(team_box)
    side = lambda s: box.rename({"team_id": f"{s}_team_id", "pts": f"{s}_pts", "poss": f"{s}_poss"})  # noqa: E731
    return (
        games.join(side("home"), on=["game_id", "home_team_id"], how="left", validate="1:1")
        .join(side("away"), on=["game_id", "away_team_id"], how="left", validate="1:1")
        .with_columns(
            pl.when(pl.col("neutral_site")).then(0.0).otherwise(1.0).alias("venue"),
            (pl.col("home_score") > pl.col("away_score")).cast(pl.Float64).alias("home_win"),
            (100.0 * (pl.col("home_pts") / pl.col("home_poss") - pl.col("away_pts") / pl.col("away_poss"))).alias(
                "net_eff"
            ),
        )
        .select("game_id", "season", "home_team_id", "away_team_id", "venue", "home_win", "net_eff")
        .sort("season", "game_id")  # a fixed order, so shuffled input rows give the same floats
    )


def _gram(i: np.ndarray, j: np.ndarray, h: np.ndarray, w: np.ndarray, n: int) -> np.ndarray:
    """``X' diag(w) X`` for rows ``e_i - e_j + h * e_venue``."""
    g = np.zeros((n + 1, n + 1))
    np.add.at(g, (i, i), w)
    np.add.at(g, (j, j), w)
    np.add.at(g, (i, j), -w)
    np.add.at(g, (j, i), -w)
    c = np.bincount(i, w * h, n) - np.bincount(j, w * h, n)
    g[:n, n] = c
    g[n, :n] = c
    g[n, n] = float((w * h * h).sum())
    return g


def _xt(i: np.ndarray, j: np.ndarray, h: np.ndarray, v: np.ndarray, n: int) -> np.ndarray:
    out: np.ndarray = np.r_[np.bincount(i, v, n) - np.bincount(j, v, n), float((v * h).sum())]
    return out


def _fit_efficiency(i: np.ndarray, j: np.ndarray, h: np.ndarray, y: np.ndarray, n: int) -> np.ndarray:
    pen = np.r_[np.full(n, NET_FORMULA_RIDGE), NET_FORMULA_RIDGE / 2.0]
    beta: np.ndarray = np.linalg.solve(_gram(i, j, h, np.ones(len(i)), n) + np.diag(pen), _xt(i, j, h, y, n))
    return beta[:n]


def _fit_value(i: np.ndarray, j: np.ndarray, h: np.ndarray, win: np.ndarray, n: int) -> np.ndarray:
    lam = NET_FORMULA_VALUE_PENALTY * 2.0 * len(i) / n
    pen = np.r_[np.full(n, lam), lam / 2.0]
    b = np.zeros(n + 1)
    for _ in range(100):  # Newton steps; 7 to 10 on every real slate checked
        p = 1.0 / (1.0 + np.exp(-(b[i] - b[j] + b[n] * h)))
        step = np.linalg.solve(_gram(i, j, h, p * (1.0 - p), n) + np.diag(pen), _xt(i, j, h, p - win, n) + pen * b)
        b -= np.clip(step, -2.0, 2.0)
        if float(np.abs(step).max()) < 1e-9:
            return b[:n]
    raise InsufficientInputError("the NET formula's Team Value Index regression did not converge in 100 steps")


def net_formula_components(
    results: pl.DataFrame, team_box: pl.DataFrame, teams: pl.DataFrame, *, site_corrections: bool = True
) -> pl.DataFrame:
    """The formula's two parts for every Division I team with a Division I result.

    Args:
        results: Played games (:func:`~sportsdataverse.mbb.mbb_college_season.split_season`).
        team_box: The ESPN team box for the season(s).
        teams: The Division I teams (:func:`~sportsdataverse.mbb.mbb_college_season.college_teams`).
        site_corrections: Place the games of :func:`net_site_corrections` as the NCAA does
            (default). ``False`` takes every site from ``neutral_site``.

    Returns:
        One row per (season, team_id): ``net_efficiency`` (adjusted net points per 100
        possessions), ``net_value`` (the Team Value Index, in log-odds), ``net_games`` (the team's
        Division I results) and ``net_box_games`` (those with a usable box score). A Division I
        team with no Division I result has no row, and one with results but no usable box score
        has a null ``net_efficiency`` (the regression would otherwise call it exactly average).
        Each season is fitted on its own. A game entered twice under two ``game_id``s counts
        twice: the released ESPN data has none.

    Raises:
        InsufficientInputError: If a required column is missing, a season has no decided
            Division I game, fewer than 90% of a season's Division I results have a usable box
            score, or the value regression does not converge.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_net_formula import net_formula_components
            parts = net_formula_components(played, team_box, teams)
    """
    games = _formula_games(results, team_box, teams, site_corrections=site_corrections)
    if games.height == 0:
        raise InsufficientInputError("the NET formula needs at least one decided Division I game")
    out = []
    for (season,), g in games.partition_by("season", as_dict=True, maintain_order=True).items():
        boxed = g.filter(pl.col("net_eff").is_finite())
        if boxed.height < _MIN_BOX_SHARE * g.height:
            raise InsufficientInputError(
                f"the NET formula needs box scores: only {boxed.height} of season {season}'s {g.height} Division I "
                f"results have a usable one (at least {_MIN_BOX_SHARE:.0%} needed). net_method='blend' rates on the "
                "games that have one."
            )
        ids = sorted(set(g["home_team_id"].to_list()) | set(g["away_team_id"].to_list()))
        ix = {t: k for k, t in enumerate(ids)}
        n = len(ids)

        def arrays(f: pl.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
            home: np.ndarray = np.fromiter((ix[t] for t in f["home_team_id"].to_list()), np.int64, f.height)
            away: np.ndarray = np.fromiter((ix[t] for t in f["away_team_id"].to_list()), np.int64, f.height)
            return home, away, f["venue"].to_numpy().astype(np.float64)

        i, j, h = arrays(g)
        bi, bj, bh = arrays(boxed)
        out.append(
            pl.DataFrame(
                {
                    "season": [int(season)] * n,
                    "team_id": ids,
                    "net_efficiency": _fit_efficiency(bi, bj, bh, boxed["net_eff"].to_numpy().astype(np.float64), n),
                    "net_value": _fit_value(i, j, h, g["home_win"].to_numpy().astype(np.float64), n),
                    "net_games": np.bincount(np.r_[i, j], minlength=n),
                    "net_box_games": np.bincount(np.r_[bi, bj], minlength=n),
                },
                schema=_COMPONENT_SCHEMA,
            )
        )
    # no box score at all: the ridge leaves such a team at exactly 0.0, the league average, which is no estimate
    return pl.concat(out).with_columns(
        pl.when(pl.col("net_box_games") > 0).then(pl.col("net_efficiency")).alias("net_efficiency")
    )


def _order_loss(x: np.ndarray, depth: int = 5) -> float:
    """How far ``x`` (in official order, best first) is from decreasing: summed overlaps up to ``depth`` places apart."""
    x = x / x.std()
    return float(sum(np.maximum(0.0, x[k:] - x[:-k]).sum() for k in range(1, depth + 1)))


def fit_net_formula_weight(
    results: pl.DataFrame,
    team_box: pl.DataFrame,
    teams: pl.DataFrame,
    official: pl.DataFrame,
    *,
    grid: tuple[float, float, float] = (0.05, 4.0, 0.01),
) -> float:
    """The Team Value Index weight that best reproduces one official NET ranking.

    Fits nothing but the weight: the two parts come from :func:`net_formula_components` on the
    games the official ranking covers, and the weight is the grid value whose score puts the
    teams closest to the official order. One ranking is enough: a weight fitted on a season's
    first ranking is within 0.02 ranks of average miss of the best one for the rest of the season.

    Args:
        results: The games the official ranking covers (played before its date), one season.
        team_box: The ESPN team box for that season.
        teams: The Division I teams.
        official: The official ranking: ``team_id`` (the ESPN team id, as in ``teams``; the NCAA
            publishes names, so match them first) and ``net_rank``, one row per team.
        grid: ``(first, last, step)`` of the weights tried.

    Returns:
        The weight, rounded to the grid.

    Raises:
        ValueError: If ``results`` holds more than one season, ``official`` repeats a team or a
            rank, it covers fewer than 90% of the rated teams, or the best weight is the first
            or last of the grid (widen it).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_net_formula import fit_net_formula_weight
            weight = fit_net_formula_weight(played, team_box, teams, official)  # official: team_id, net_rank
    """
    parts = net_formula_components(results, team_box, teams)
    if parts["season"].n_unique() != 1:
        raise ValueError("fit_net_formula_weight takes one season at a time")
    off = official.select(id_text(official, "team_id"), pl.col("net_rank").cast(pl.Float64)).drop_nulls()
    for col in ("team_id", "net_rank"):
        if off[col].n_unique() != off.height:
            raise ValueError(f"the official ranking repeats a {col}: each team and each rank must appear once")
    parts = parts.filter(pl.col("net_efficiency").is_not_null())
    both = parts.join(off, on="team_id", how="inner").sort("net_rank")
    if both.height < 0.9 * parts.height:
        raise ValueError(
            f"the official ranking matches only {both.height} of the {parts.height} rated teams: check the team ids"
        )
    e, v = both["net_efficiency"].to_numpy(), both["net_value"].to_numpy()
    first, last, step = grid
    tried = np.round(np.arange(first, last + step / 2, step), 10)
    best = float(tried[int(np.argmin([_order_loss(e + w * v) for w in tried]))])
    if math.isclose(best, tried[0]) or math.isclose(best, tried[-1]):
        raise ValueError(f"the best weight {best} is at the edge of the grid {grid}: widen it")
    return round(best, 6)
