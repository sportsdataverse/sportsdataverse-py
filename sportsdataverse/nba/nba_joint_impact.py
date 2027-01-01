"""Season impact rating that reads the box score, every lineup and each player's own past in one fit.

The other season ratings take these in turns. :func:`~sportsdataverse.nba.nba_reml_rapm.nba_reml_rapm` shrinks one
season's lineups toward a box prior and forgets the year before; :func:`~sportsdataverse.nba.nba_darko.nba_darko`
carries a finished rating from year to year and never sees the lineups. Here each player holds a belief, for offense
and for defense, and a season updates everyone's belief together:

1. **Between seasons** the skill drifts with age and gets less certain.
2. **The box prior** of the season is read as a noisy measurement of the skill plus a lasting *miss*: how far the box
   score is off for this player, year after year. Few possessions make it noisier and move its level.
3. **Every possession** is then fitted at once, with all current beliefs as the prior. Nobody is rated before the
   teammates: what a lineup scored is split by how sure the filter is of each of its ten players. What the lineups say
   beyond the box score also teaches the miss.

What one season's lineups say about two players together is not carried to the next: a belief is kept per player.
With no earlier seasons and no miss this is the ridge of ``nba_reml_rapm`` with one penalty per player. The thirteen
settings in :data:`JOINT_IMPACT_PARAMS` were fitted on how well a season's ratings predict the margins of the next
season's games (``tools/models/joint_impact/fit.py``, with the results beside it). No published file reads this rating.

:func:`joint_impact_season` updates one season from a saved belief, so a season under way needs only its own
possessions. :func:`nba_joint_impact` runs a whole history.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import astuple, dataclass
from typing import Any

import numpy as np
import pandas as pd
import polars as pl
from scipy.linalg import cho_factor, cho_solve
from scipy.linalg.lapack import dtrtri

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.nba.nba_rapm import _DEF, _OFF, _possessions_league, build_rapm_design

#: Possessions at which the few-minutes term ``1 / (1 + w / LOW_POSS)`` is one half. A priori.
LOW_POSS: float = 2000.0

#: Age read for a player without a listed age: between the two aging slopes, so only ``drift`` applies.
DEFAULT_AGE: float = 27.0

#: Output columns of :func:`nba_joint_impact` and of the first frame of :func:`joint_impact_season`, in order.
JOINT_IMPACT_SCHEMA: dict[str, type[pl.DataType]] = {
    "player_id": pl.Int64,
    "season": pl.Int64,
    "o_joint_impact": pl.Float64,
    "d_joint_impact": pl.Float64,
    "joint_impact": pl.Float64,
    "joint_impact_sd": pl.Float64,
    "projected_rating": pl.Float64,
    "projected_sd": pl.Float64,
    "off_poss": pl.Int64,
    "def_poss": pl.Int64,
}

#: Columns of the belief that :func:`joint_impact_season` returns and takes back. Ratings here are on the filter's own
#: level, not centered; ``birth_season`` is the season of age 0, null while no age is known.
JOINT_IMPACT_STATE_SCHEMA: dict[str, type[pl.DataType]] = {
    "league_id": pl.Utf8,
    "player_id": pl.Int64,
    "season": pl.Int64,
    "birth_season": pl.Float64,
    "o_skill": pl.Float64,
    "d_skill": pl.Float64,
    "o_miss": pl.Float64,
    "d_miss": pl.Float64,
    "o_skill_var": pl.Float64,
    "d_skill_var": pl.Float64,
    "o_cov": pl.Float64,
    "d_cov": pl.Float64,
    "o_miss_var": pl.Float64,
    "d_miss_var": pl.Float64,
}

_STATE_PAIRS: tuple[tuple[str, str], ...] = (
    ("o_skill", "d_skill"),
    ("o_miss", "d_miss"),
    ("o_skill_var", "d_skill_var"),
    ("o_cov", "d_cov"),
    ("o_miss_var", "d_miss_var"),
)


@dataclass(frozen=True)
class JointImpactParams:
    """Settings of the filter, each for one side of the ball, in points per 100 possessions.

    Attributes:
        season_var: Variance a player's skill gains from one season to the next.
        noise_scale: Multiplier on the season's variance of points per possession (times 100), the lineup noise.
        miss_var: Long-run variance of the box score's lasting miss.
        box_var: Variance of the box prior around skill plus miss that no number of possessions removes.
        box_poss_var: Variance of the box prior times possessions.
        entry_var: Variance of a newcomer's skill.
        miss_carry: Share of the miss kept from one season to the next.
        entry_level: Mean skill of a newcomer who plays a lot.
        entry_low: What is added to ``entry_level`` as possessions go to 0.
        box_low: What the box prior reads too high as possessions go to 0.
        drift: Yearly change at every age.
        growth: Yearly gain per year under 27.
        decline: Yearly loss per year over 29.
        luck_share: Share of a possession's three-point luck taken out of its points. 0, the default, reads the points
            as they were scored.

    Raises:
        ValueError: If a setting is not finite, a variance or ``noise_scale`` is not positive, ``miss_carry`` is
            outside [0, 1), or ``luck_share`` is outside [0, 1].

    Example:
        The NBA's settings with a skill that moves twice as fast::

            from dataclasses import replace
            from sportsdataverse.nba.nba_joint_impact import JOINT_IMPACT_PARAMS
            nba = JOINT_IMPACT_PARAMS["00"]
            faster = replace(nba, season_var=2 * nba.season_var)

    See Also:
        * `hoopR`_ -- NBA data in R
        * `wehoop`_ -- WNBA data in R
        * `nba_api`_ -- stats.nba.com in Python

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    .. _nba_api: https://github.com/swar/nba_api
    """

    season_var: float
    noise_scale: float
    miss_var: float
    box_var: float
    box_poss_var: float
    entry_var: float
    miss_carry: float
    entry_level: float
    entry_low: float
    box_low: float
    drift: float
    growth: float
    decline: float
    luck_share: float = 0.0

    def __post_init__(self) -> None:
        if not all(np.isfinite(v) for v in astuple(self)):
            raise ValueError("every setting must be finite")
        if min(astuple(self)[:6]) <= 0:
            raise ValueError("the variances and noise_scale must be positive")
        if not 0 <= self.miss_carry < 1:
            raise ValueError(f"miss_carry must be in [0, 1), got {self.miss_carry}")
        if not 0 <= self.luck_share <= 1:
            raise ValueError(f"luck_share must be in [0, 1], got {self.luck_share}")


#: Settings by league id, fitted by ``tools/models/joint_impact/fit.py`` on the margins of the NBA seasons 2003 to 2026
#: and the WNBA seasons 2001 to 2026. Those seasons can't test this rating again. Ratings don't change when all six
#: variances are multiplied by one number, so the fit can't set it: it is set so that from one season to the next ratings
#: move as far, on average, as their standard deviations say.
JOINT_IMPACT_PARAMS: dict[str, JointImpactParams] = {
    "00": JointImpactParams(
        season_var=0.169595,
        noise_scale=0.604179,
        miss_var=0.48702,
        box_var=0.118982,
        box_poss_var=623.837,
        entry_var=12.0505,
        miss_carry=0.673502,
        entry_level=-2.25383,
        entry_low=-1.50784,
        box_low=2.4823,
        drift=-0.0568239,
        growth=0.0554016,
        decline=0.0466151,
    ),
    "10": JointImpactParams(
        season_var=0.402649,
        noise_scale=0.470438,
        miss_var=0.0981346,
        box_var=0.311929,
        box_poss_var=3524.48,
        entry_var=5.08893,
        miss_carry=0.787534,
        entry_level=-1.93092,
        entry_low=-3.14375,
        box_low=2.01285,
        drift=-0.386525,
        growth=0.0698803,
        decline=0.0366828,
    ),
}

#: NBA settings for both optional inputs of :mod:`~sportsdataverse.nba.nba_joint_impact_inputs`, fitted by the same script
#: (``--optional-inputs``) on the same seasons. Use them only when the possessions have a ``three_point_luck`` column and
#: the box prior comes from :func:`~sportsdataverse.nba.nba_joint_impact_inputs.tracking_box_prior`. No published file does.
JOINT_IMPACT_OPTIONAL_PARAMS: JointImpactParams = JointImpactParams(
    season_var=0.202932,
    noise_scale=0.682445,
    miss_var=0.551428,
    box_var=0.087109,
    box_poss_var=479.012,
    entry_var=14.7087,
    miss_carry=0.706126,
    entry_level=-1.7704,
    entry_low=-1.43898,
    box_low=2.50472,
    drift=0.0291412,
    growth=0.0491093,
    decline=0.0493036,
    luck_share=0.787156,
)


@dataclass(frozen=True)
class _Equations:
    """One season's possessions, reduced to what the fit needs. A defender's points saved enter with a minus sign.

    Attributes:
        pids: Player ids, sorted.
        counts: Offensive, then defensive possessions.
        gram: Centered ``X'X``.
        rhs: Centered ``X'y``, points times 100.
        variance: Variance of points times 100.
        luck_rhs: Centered ``X'l`` of the three-point luck ``l``, points times 100; None when it was not given.
        luck_variance: Variance of ``l``.
        luck_covariance: Covariance of ``l`` with points times 100.
    """

    pids: np.ndarray
    counts: np.ndarray
    gram: np.ndarray
    rhs: np.ndarray
    variance: float
    luck_rhs: np.ndarray | None = None
    luck_variance: float = 0.0
    luck_covariance: float = 0.0

    def without_luck(self, share: float) -> tuple[np.ndarray, float]:
        """``rhs`` and ``variance`` of the points less ``share`` of their three-point luck."""
        if share == 0:
            return self.rhs, self.variance
        if self.luck_rhs is None:
            raise ValueError("luck_share is above 0 but the possessions have no three_point_luck column")
        variance = self.variance - 2.0 * share * self.luck_covariance + share**2 * self.luck_variance
        return self.rhs - share * self.luck_rhs, variance


def _equations(possessions: pl.DataFrame) -> _Equations | None:
    """The :class:`_Equations` of a season, None when no possession has a full lineup."""
    X, y, ids = build_rapm_design(possessions)
    if not ids:
        return None
    pts = y * 100.0
    sign: np.ndarray = np.repeat([1.0, -1.0], len(ids))
    counts = np.asarray(X.sum(axis=0), dtype=np.float64).ravel()
    mean = sign * counts / len(pts)

    def centered(v: np.ndarray) -> np.ndarray:
        out: np.ndarray = sign * np.asarray(X.T @ v, dtype=np.float64).ravel() - mean * v.sum()
        return out

    luck: dict[str, Any] = {}
    if "three_point_luck" in possessions.columns:
        extra = possessions.drop_nulls(_OFF + _DEF)["three_point_luck"].cast(pl.Float64).fill_null(0.0)
        points = extra.to_numpy() * 100.0
        luck = {
            "luck_rhs": centered(points),
            "luck_variance": float(points.var()),
            "luck_covariance": float(((points - points.mean()) * (pts - pts.mean())).mean()),
        }
    return _Equations(
        pids=np.asarray(ids, dtype=np.int64),
        counts=counts,
        gram=(X.T @ X).toarray() * sign[:, None] * sign[None, :] - len(pts) * np.outer(mean, mean),
        rhs=centered(pts),
        variance=float(pts.var()),
        **luck,
    )


def _low(weight: np.ndarray) -> np.ndarray:
    """1 for no possessions, toward 0 for many."""
    low: np.ndarray = 1.0 / (1.0 + weight / LOW_POSS)
    return low


def _roll(state: pl.DataFrame, season: int, p: JointImpactParams) -> pl.DataFrame:
    """The belief before ``season``: one year of aging and lost certainty for each season since the last fit."""
    last = int(state["season"][0])
    for year in range(last, season):
        age = (year - pl.col("birth_season")).fill_null(DEFAULT_AGE)
        change = (
            p.drift + p.growth * (27.0 - age).clip(lower_bound=0.0) - p.decline * (age - 29.0).clip(lower_bound=0.0)
        )
        state = state.with_columns(
            pl.lit(year + 1, dtype=pl.Int64).alias("season"),
            *(pl.col(c) + change for c in _STATE_PAIRS[0]),
            *(pl.col(c) * p.miss_carry for c in _STATE_PAIRS[1]),
            *(pl.col(c) + p.season_var for c in _STATE_PAIRS[2]),
            *(pl.col(c) * p.miss_carry for c in _STATE_PAIRS[3]),
            *(pl.col(c) * p.miss_carry**2 + (1.0 - p.miss_carry**2) * p.miss_var for c in _STATE_PAIRS[4]),
        )
    return state


def _birth_seasons(ages: pl.DataFrame, season: int) -> pl.DataFrame:
    """``(player_id, birth)`` from each player's listed age nearest to ``season``, the earlier one on a tie."""
    return (
        ages.select(
            pl.col("player_id").cast(pl.Int64),
            pl.col("season").cast(pl.Int64),
            pl.col("age").cast(pl.Float64).fill_nan(None),
        )
        .drop_nulls()
        .sort("player_id", (pl.col("season") - season).abs(), "season", "age")
        .unique("player_id", keep="first", maintain_order=True)
        .select("player_id", birth=pl.col("season") - pl.col("age"))
    )


def _enter(
    state: pl.DataFrame | None,
    pids: np.ndarray,
    weight: np.ndarray,
    season: int,
    ages: pl.DataFrame,
    p: JointImpactParams,
) -> pl.DataFrame:
    """The belief before ``season`` with this season's newcomers added, sorted by player."""
    new = pl.DataFrame({"player_id": pids, "low": _low(weight)})
    if state is not None:
        new = new.join(state, on="player_id", how="anti")
    level = p.entry_level + p.entry_low * pl.col("low")
    zero = pl.lit(0.0)
    new = new.select(
        "player_id",
        pl.lit(season, dtype=pl.Int64).alias("season"),
        pl.lit(None, dtype=pl.Float64).alias("birth_season"),
        *(level.alias(c) for c in _STATE_PAIRS[0]),
        *(zero.alias(c) for c in _STATE_PAIRS[1]),
        *(pl.lit(p.entry_var).alias(c) for c in _STATE_PAIRS[2]),
        *(zero.alias(c) for c in _STATE_PAIRS[3]),
        *(pl.lit(p.miss_var).alias(c) for c in _STATE_PAIRS[4]),
    )
    both = new if state is None else pl.concat([state, new])
    return (
        both.join(_birth_seasons(ages, season), on="player_id", how="left")
        .with_columns(pl.coalesce("birth_season", "birth").alias("birth_season"))
        .drop("birth")
        .sort("player_id")
    )


def _read_box(b: np.ndarray, box: np.ndarray, weight: np.ndarray, p: JointImpactParams) -> None:
    """Update ``b`` (5, n: skill, miss, skill var, cov, miss var) in place with one side's box prior."""
    j = np.flatnonzero(np.isfinite(box) & (weight > 0))
    skill, miss, var, cov, miss_var = b[:, j]
    seen = box[j] - (skill + miss + p.box_low * _low(weight[j]))
    to_skill, to_miss = var + cov, cov + miss_var
    total = to_skill + to_miss + p.box_var + p.box_poss_var / weight[j]
    b[:, j] = (
        skill + to_skill * seen / total,
        miss + to_miss * seen / total,
        var - to_skill**2 / total,
        cov - to_skill * to_miss / total,
        miss_var - to_miss**2 / total,
    )


def joint_impact_season(
    possessions: pl.DataFrame,
    box_prior: pl.DataFrame,
    ages: pl.DataFrame,
    season: int,
    *,
    state: pl.DataFrame | None = None,
    league_id: str | None = None,
    params: JointImpactParams | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """One season's ratings, and the belief to start the next season from.

    Pass the returned belief back as ``state`` for the next season. Rating a season again (a season under way, every
    night) starts from the belief after the season before, never from its own.

    Args:
        possessions: The season's possession rows: ``points``, ``off_player_1..5``, ``def_player_1..5``, and
            ``game_id`` to tell the league. Regular season only, as the settings were fitted. Rows with an empty
            lineup slot are dropped.
        box_prior: ``player_id``, ``season``, ``o_box_prior``, ``d_box_prior``, the columns of
            :func:`~sportsdataverse.nba.nba_loaders.load_nba_player_impact`'s regular-season rows. From
            :func:`~sportsdataverse.nba.nba_box_prior.apply_box_prior`, rename ``o_prior`` and ``d_prior`` and add the
            season. Other seasons' rows are ignored. A player without a row is rated on the past and the lineups.
        ages: ``player_id``, ``season``, ``age``. Only a player's first season is looked up: the listed age nearest to
            it, which then counts on by one a year. A player without any is given no growth or decline.
        season: The season's ending year.
        state: The belief after an earlier season (:data:`JOINT_IMPACT_STATE_SCHEMA`), or None to start here. Skipped
            seasons only age the players.
        league_id: ``"00"``, ``"10"`` or ``"20"``; read from ``game_id`` when None, so give it for a season
            without rows. The G League ("20") has no fitted settings and needs ``params``.
        params: Settings to use instead of the league's :data:`JOINT_IMPACT_PARAMS`.

    Returns:
        ``(ratings, state)``. **ratings** has one row per player of the season (:data:`JOINT_IMPACT_SCHEMA`), in points
        per 100 possessions, best first. Both sides are centered, so the average over possessions is 0 and a positive
        defense is good. ``projected_rating`` is a year of aging later, centered on the same players. Next season's
        newcomers are usually below average, so those who stay end up about 0.2 above it. The standard deviations are
        the filter's own, given its settings, and leave out how sure the average itself is (less than 2% either way in
        the seasons 1997 to 2004). **state** holds everyone seen so far. Both are empty for a season without
        usable possessions, except that ``state`` then comes back aged to ``season``.

    Raises:
        ValueError: If ``state`` is from ``season`` or later or from another league, ``box_prior`` lists a player twice, or the possessions
            name another league than ``league_id``.

    Example:
        Two seasons, the second from the first one's belief (the ages need a residential IP)::

            import polars as pl
            from sportsdataverse.nba import (
                joint_impact_season, load_nba_player_impact, load_nba_stats_possessions, nba_player_ages
            )
            belief = None
            for season in (2025, 2026):
                possessions = load_nba_stats_possessions([season - 1])  # this loader takes the starting year
                possessions = possessions.filter(pl.col("game_id").str.starts_with("002"))
                box_prior = load_nba_player_impact([season]).filter(pl.col("season_type") == "Regular Season")
                ages = nba_player_ages(f"{season - 1}-{season % 100}").with_columns(season=pl.lit(season))
                ratings, belief = joint_impact_season(possessions, box_prior, ages, season, state=belief)
            print(ratings.head())

        See Also:
            * `hoopR`_ -- NBA data in R
            * `wehoop`_ -- WNBA data in R
            * `nba_api`_ -- stats.nba.com in Python

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    league = _possessions_league(possessions, league_id)
    if params is None and league not in JOINT_IMPACT_PARAMS:
        raise ValueError(f"no settings are fitted for league {league}; give params=")
    p = params or JOINT_IMPACT_PARAMS[league]
    if state is not None and state.is_empty():
        state = None
    if state is not None:
        if state["season"].n_unique() != 1 or int(state["season"][0]) >= season:
            raise ValueError(f"state must come from one season before {season}")
        if state["league_id"].unique().to_list() != [league]:
            raise ValueError(f"state is from league {state['league_id'].unique().to_list()}, the season from {league}")
        state = _roll(
            state.select(pl.col(c).cast(t) for c, t in JOINT_IMPACT_STATE_SCHEMA.items() if c != "league_id"), season, p
        )
    eq = _equations(possessions)
    if eq is None:
        ratings = pl.DataFrame(schema=JOINT_IMPACT_SCHEMA)
        if state is None:
            return ratings, pl.DataFrame(schema=JOINT_IMPACT_STATE_SCHEMA)
    else:
        ratings, state = _rate(eq, box_prior, ages, season, state, p)
    return ratings, state.select(pl.lit(league).alias("league_id"), *list(JOINT_IMPACT_STATE_SCHEMA)[1:])


def _rate(
    eq: _Equations,
    box_prior: pl.DataFrame,
    ages: pl.DataFrame,
    season: int,
    state: pl.DataFrame | None,
    p: JointImpactParams,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """:func:`joint_impact_season` from the season's equations and a belief already rolled to ``season``."""
    pids, counts, n = eq.pids, eq.counts, len(eq.pids)
    weight = counts[:n] + counts[n:]
    belief = _enter(state, pids, weight, season, ages, p)
    at: np.ndarray = np.asarray(np.searchsorted(belief["player_id"].to_numpy(), np.asarray(pids)))
    sides = [belief.select([pair[e] for pair in _STATE_PAIRS]).to_numpy()[at].T.copy() for e in (0, 1)]
    for b, box in zip(sides, _box_columns(box_prior, season, pids), strict=True):
        _read_box(b, box, weight, p)
    between = _read_lineups(sides, eq, p)
    belief = belief.with_columns(
        pl.Series(pair[e], _put(belief[pair[e]].to_numpy(), at, sides[e][k]))
        for e in (0, 1)
        for k, pair in enumerate(_STATE_PAIRS)
    )
    ahead = _roll(belief, season + 1, p)
    coming = (ahead["o_skill"] + ahead["d_skill"]).to_numpy()[at]
    offense, defense, next_year = (v - float(v @ weight / weight.sum()) for v in (sides[0][0], sides[1][0], coming))
    total_var = np.maximum(sides[0][2] + sides[1][2] + 2.0 * between, 0.0)
    ratings = pl.DataFrame(
        {
            "player_id": pids,
            "season": np.full(n, season),
            "o_joint_impact": offense,
            "d_joint_impact": defense,
            "joint_impact": offense + defense,
            "joint_impact_sd": np.sqrt(total_var),
            "projected_rating": next_year,
            "projected_sd": np.sqrt(total_var + 2.0 * p.season_var),
            "off_poss": counts[:n].astype(np.int64),
            "def_poss": counts[n:].astype(np.int64),
        },
        schema=JOINT_IMPACT_SCHEMA,
    ).sort(pl.col("joint_impact").round(9), "player_id", descending=[True, False])  # ties to rounding: by id
    return ratings, belief


def _box_columns(box_prior: pl.DataFrame, season: int, pids: np.ndarray) -> list[np.ndarray]:
    """The season's offense and defense box priors in the order of ``pids``, NaN where there is none."""
    own = box_prior.filter(pl.col("season") == season).select(
        pl.col("player_id").cast(pl.Int64), "o_box_prior", "d_box_prior"
    )
    if own["player_id"].n_unique() != own.height:
        raise ValueError(f"box_prior lists a player twice in {season}")
    j = pl.DataFrame({"player_id": pids}).join(own, on="player_id", how="left", maintain_order="left")
    return [j[c].cast(pl.Float64).fill_null(np.nan).to_numpy() for c in ("o_box_prior", "d_box_prior")]


def _read_lineups(sides: list[np.ndarray], eq: _Equations, p: JointImpactParams) -> np.ndarray:
    """Update both sides in place from every possession at once; return each player's offense-defense covariance."""
    rhs, variance = eq.without_luck(p.luck_share)
    n, noise = len(eq.pids), max(variance, 1e-9) * p.noise_scale
    prior = np.concatenate([b[0] for b in sides])
    scale = np.sqrt(np.concatenate([b[2] for b in sides]))  # solve in prior standard deviations: well conditioned
    system = eq.gram / noise * scale[:, None] * scale[None, :]
    system[np.diag_indices_from(system)] += 1.0
    chol, _ = cho_factor(system, lower=True, overwrite_a=True)
    fitted = prior + scale * cho_solve((chol, True), scale * (rhs - eq.gram @ prior) / noise)
    inv = np.tril(dtrtri(chol, lower=1)[0]) * scale[None, :]
    var = (inv**2).sum(axis=0)
    for e, b in enumerate(sides):
        new, new_var = fitted[e * n : (e + 1) * n], var[e * n : (e + 1) * n]
        share = b[3] / b[2]
        b[:] = (
            new,
            b[1] + share * (new - b[0]),
            new_var,
            share * new_var,
            b[4] + share**2 * (new_var - b[2]),
        )
    between: np.ndarray = (inv[:, :n] * inv[:, n:]).sum(axis=0)
    return between


def _put(values: np.ndarray, at: np.ndarray, new: np.ndarray) -> np.ndarray:
    """A copy of ``values`` with ``new`` at positions ``at``."""
    out = values.copy()
    out[at] = new
    return out


def nba_joint_impact(
    possessions: Mapping[int, pl.DataFrame],
    box_prior: pl.DataFrame,
    ages: pl.DataFrame,
    *,
    league_id: str | None = None,
    params: JointImpactParams | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Season impact ratings for a whole history, each season read from the ones before it.

    Runs :func:`joint_impact_season` over the seasons in order. A season's rating never uses a later season's games, so
    adding a season leaves the earlier ones as they were. Works for the WNBA too: the league comes from ``game_id``.

    Args:
        possessions: Regular-season possession rows by ending year, as :func:`joint_impact_season` takes them.
        box_prior: ``player_id``, ``season``, ``o_box_prior``, ``d_box_prior`` for those seasons.
        ages: ``player_id``, ``season``, ``age``.
        league_id: ``"00"``, ``"10"`` or ``"20"``; read from ``game_id`` when None. The G League ("20") has no fitted
            settings and needs ``params``.
        params: Settings to use instead of the league's :data:`JOINT_IMPACT_PARAMS`.
        return_as_pandas: Return a pandas frame instead of a polars one.

    Returns:
        One row per player and season, seasons in order and the best first in each:

        |col_name |types |description |
        |:---|:---|:---|
        |`player_id` |`int` |NBA or WNBA stats person id. |
        |`season` |`int` |Ending year of the season. |
        |`o_joint_impact` |`float` |Offense, points per 100 possessions above average. |
        |`d_joint_impact` |`float` |Defense, points saved per 100 possessions above average. |
        |`joint_impact` |`float` |Offense plus defense. |
        |`joint_impact_sd` |`float` |Standard deviation of `joint_impact`, given the settings. |
        |`projected_rating` |`float` |The rating after a year of aging, 0 being the average of these players. |
        |`projected_sd` |`float` |Standard deviation of `projected_rating`. |
        |`off_poss` |`int` |Offensive possessions. |
        |`def_poss` |`int` |Defensive possessions. |

        Empty, with these columns, when no season has usable possessions.

    Raises:
        ValueError: If the seasons come from more than one league, ``box_prior`` lists a player twice in a season, or
            the possessions name another league than ``league_id``.

    Example:
        Rate two seasons from the public releases (the ages need a residential IP)::

            import polars as pl
            from sportsdataverse.nba import (
                load_nba_player_impact, load_nba_stats_possessions, nba_joint_impact, nba_player_ages
            )
            years = (2025, 2026)
            seasons = {y: load_nba_stats_possessions([y - 1]) for y in years}  # this loader takes the starting year
            seasons = {y: p.filter(pl.col("game_id").str.starts_with("002")) for y, p in seasons.items()}
            prior = load_nba_player_impact(list(years)).filter(pl.col("season_type") == "Regular Season")
            ages = pl.concat(nba_player_ages(f"{y - 1}-{y % 100}").with_columns(season=pl.lit(y)) for y in years)
            ratings = nba_joint_impact(seasons, prior, ages)
            print(ratings.head())

        See Also:
            * `hoopR`_ -- NBA data in R
            * `wehoop`_ -- WNBA data in R
            * `nba_api`_ -- stats.nba.com in Python

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    leagues = {_possessions_league(p, league_id) for p in possessions.values() if not p.is_empty()}
    if len(leagues) > 1:
        raise ValueError(f"possessions come from leagues {sorted(leagues)}; rate one league at a time")
    league_id = league_id or next(iter(leagues), None)  # a season without rows can't tell its own
    state: pl.DataFrame | None = None
    frames = [pl.DataFrame(schema=JOINT_IMPACT_SCHEMA)]
    for season in sorted(possessions):
        ratings, state = joint_impact_season(
            possessions[season], box_prior, ages, season, state=state, league_id=league_id, params=params
        )
        frames.append(ratings)
    out = pl.concat(frames)
    return _as_pandas(out) if return_as_pandas else out
