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

Further settings are 0 unless given, and then nothing below is read. Each takes a step other public ratings describe:
points less shooting luck or less what home court and the score explain, recent games and the playoffs counted by their
own weights, a box prior trusted less as a career grows, skill that moves faster for the young and after a trade, a
newcomer placed by draft slot, age and height, and a projection that reads next season's expected box line. The columns
they read come from :mod:`~sportsdataverse.nba.nba_joint_impact_inputs` and
:mod:`~sportsdataverse.nba.nba_joint_impact_steps`.

:func:`joint_impact_season` updates one season from a saved belief, so a season under way needs only its own
possessions. :func:`nba_joint_impact` runs a whole history.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import astuple, dataclass

import numpy as np
import pandas as pd
import polars as pl
from scipy.linalg import cho_factor, cho_solve
from scipy.linalg.lapack import dtrtri

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.nba.nba_rapm import _DEF, _OFF, _possessions_league, build_rapm_design

#: Possessions at which the few-minutes term ``1 / (1 + w / LOW_POSS)`` is one half. A priori.
LOW_POSS: float = 2000.0

#: Least variance of points times 100 that a handful of possessions can show, so the prior still counts.
_LEAST_VARIANCE: float = 1e-9

#: Ridge, in possessions, on what draft slot, age and height say about a newcomer's first season. A priori.
NEWCOMER_RIDGE: float = 20000.0

#: Career possessions on both sides, this season's included, at which ``box_trust`` leaves the box prior's noise alone:
#: the middle player-season of 1997 to 2026.
CAREER_POSS: float = 17320.0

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
#: level, not centered; ``birth_season`` is the season of age 0, null while no age is known; ``career_poss`` counts
#: possessions on both sides since the first season fitted.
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
    "career_poss": pl.Float64,
}

_STATE_PAIRS: tuple[tuple[str, str], ...] = (
    ("o_skill", "d_skill"),
    ("o_miss", "d_miss"),
    ("o_skill_var", "d_skill_var"),
    ("o_cov", "d_cov"),
    ("o_miss_var", "d_miss_var"),
)


#: Responses in points times 100: the points, then what each of these shares can take out of them.
_RESPONSES: tuple[tuple[str, str], ...] = (
    ("luck_share", "three_point_luck"),
    ("free_throw_share", "free_throw_luck"),
    ("context_share", "context_points"),
    ("trip_share", "trip_points"),
)

#: Possession weights by setting and column.
_WEIGHTS: tuple[tuple[str, str], ...] = (
    ("recency_share", "recency"),
    ("playoff_share", "playoffs"),
    ("blowout_share", "decided"),
    ("preseason_share", "preseason"),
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
        luck_share: Share of a possession's ``three_point_luck`` taken out of its points. This setting and every one
            below, down to ``offense_decline``, is 0 by default, which leaves its step out.
        free_throw_share: Share of a possession's ``free_throw_luck`` taken out of its points.
        context_share: Share of a possession's ``context_points`` taken out of its points.
        recency_share: How far a possession's weight follows its ``recency``, from 0 (all count the same) to 1.
        playoff_share: Weight of a possession marked ``playoffs``. Such rows never count as the season's possessions.
        box_trust: Power of career possessions in the box prior's noise: above 0, it is trusted less as a career grows.
        young_speed: Log of how much faster the skill's variance grows at age 22 than at 25.
        move_speed: Log of how much faster it grows into a season that starts with another team.
        entry_draft: What the first pick adds to a newcomer's mean skill, over an undrafted one.
        entry_age: What three years of age at entry add to it.
        entry_height_off: What 3.5 inches of height add to a newcomer's offense.
        entry_height_def: What they add to the defense.
        projection_share: Share of the change from ``o_box_prior`` to ``o_box_next`` (and ``d_``) that the projection
            takes over.
        belief_spread: How many times larger the variance of a belief is, once the box prior is read, than the filter
            says. This and the next two change standard deviations only, never a rating; at 1, the default, they do
            nothing.
        noise_spread: The same for the lineup noise, which ``noise_scale`` sets for the best forecasts.
        ahead_spread: The same for ``projected_sd``.
        trip_share: Share of a possession's ``trip_points`` taken out of its points, on top of the
            ``free_throw_share`` of the same effect that its free-throw luck already holds.
        blowout_share: How far a possession's weight falls with its ``decided``, from 0 (all count the same) to 1 (none
            in a game that is over).
        preseason_share: Weight of a possession marked ``preseason``. Such rows never count as the season's possessions.
        coach_speed: Log of how much faster a skill's variance grows into a season that starts under another coach of the
            same team.
        offense_decline: Further yearly loss on offense alone for each year of age over 30, on top of ``decline``.

    Raises:
        ValueError: If a setting is not finite, a variance, ``noise_scale`` or a spread is not positive, ``miss_carry``
            is outside [0, 1), one of the shares of points and possessions is outside [0, 1], or
            ``recency_share`` and ``blowout_share`` add up to more than 1.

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
    free_throw_share: float = 0.0
    context_share: float = 0.0
    recency_share: float = 0.0
    playoff_share: float = 0.0
    box_trust: float = 0.0
    young_speed: float = 0.0
    move_speed: float = 0.0
    entry_draft: float = 0.0
    entry_age: float = 0.0
    entry_height_off: float = 0.0
    entry_height_def: float = 0.0
    projection_share: float = 0.0
    belief_spread: float = 1.0
    noise_spread: float = 1.0
    ahead_spread: float = 1.0
    trip_share: float = 0.0
    blowout_share: float = 0.0
    preseason_share: float = 0.0
    coach_speed: float = 0.0
    offense_decline: float = 0.0

    def __post_init__(self) -> None:
        if not all(np.isfinite(v) for v in astuple(self)):
            raise ValueError("every setting must be finite")
        if min(*astuple(self)[:6], self.belief_spread, self.noise_spread, self.ahead_spread) <= 0:
            raise ValueError("the variances, noise_scale and the spreads must be positive")
        if not 0 <= self.miss_carry < 1:
            raise ValueError(f"miss_carry must be in [0, 1), got {self.miss_carry}")
        for name in [share for share, _ in _RESPONSES + _WEIGHTS]:
            if not 0 <= getattr(self, name) <= 1:
                raise ValueError(f"{name} must be in [0, 1], got {getattr(self, name)}")
        if self.recency_share + self.blowout_share > 1:
            raise ValueError("recency_share and blowout_share add up to more than 1: a possession could count below 0")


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

#: NBA settings with every optional step on, fitted together by ``tools/models/joint_impact/every_step.py`` on the same
#: seasons. Use them only with all the inputs the steps read: possessions through
#: :func:`~sportsdataverse.nba.nba_joint_impact_inputs.three_point_luck`,
#: :func:`~sportsdataverse.nba.nba_joint_impact_inputs.free_throw_luck` and
#: :func:`~sportsdataverse.nba.nba_joint_impact_steps.lineup_context`, a box prior put together with
#: :data:`~sportsdataverse.nba.nba_joint_impact_steps.FULL_BOX_AMOUNTS` and with next season's columns, who changed teams,
#: and the players' draft slots and heights.
#: ``box_trust`` came out below 0: the box prior is trusted more with a longer career, not less. The three spreads are
#: measured, not fitted to the margins. No published file reads them.
JOINT_IMPACT_FULL_PARAMS: JointImpactParams = JointImpactParams(
    season_var=0.245038,
    noise_scale=0.611188,
    miss_var=0.227396,
    box_var=0.327704,
    box_poss_var=115.957,
    entry_var=2.38877,
    miss_carry=0.899436,
    entry_level=-2.63502,
    entry_low=-1.50147,
    box_low=1.16894,
    drift=-0.195182,
    growth=0.0834616,
    decline=0.0576047,
    luck_share=0.813018,
    free_throw_share=0.622225,
    context_share=0.397559,
    recency_share=0.359333,
    playoff_share=0.424812,
    box_trust=-1.25934,
    young_speed=-0.482063,
    move_speed=0.602135,
    entry_draft=1.09471,
    entry_age=1.52897,
    entry_height_off=0.235224,
    entry_height_def=0.2413,
    projection_share=0.433247,
    belief_spread=2.33254,
    noise_spread=1.63616,
    ahead_spread=1.88751,
)


@dataclass(frozen=True)
class _Moments:
    """Weighted sums over a group of possessions. ``X`` has a defender's column with a minus sign, ``Y`` the responses.

    Attributes:
        total: Sum of the weights.
        gram: ``X'WX``.
        players: ``X'W1``.
        points: ``X'WY``.
        sums: ``1'WY``.
        squares: ``Y'WY``.
    """

    total: float
    gram: np.ndarray
    players: np.ndarray
    points: np.ndarray
    sums: np.ndarray
    squares: np.ndarray

    def plus(self, other: _Moments, share: float) -> _Moments:
        """These sums with ``share`` of ``other``'s added."""
        return _Moments(*(a + share * b for a, b in zip(vars(self).values(), vars(other).values(), strict=True)))


@dataclass(frozen=True)
class _Equations:
    """One season's possessions, reduced to what the fit needs.

    Attributes:
        pids: Player ids of the regular season, sorted.
        counts: Their offensive, then defensive possessions.
        every: Sums over its possessions, each counted once.
        added: Sums that each setting of :data:`_WEIGHTS` adds times its value; only for columns that were given.
        columns: The optional columns that were given.
    """

    pids: np.ndarray
    counts: np.ndarray
    every: _Moments
    added: Mapping[str, _Moments]
    columns: frozenset[str]

    def system(self, p: JointImpactParams) -> tuple[np.ndarray, np.ndarray, float]:
        """``X'X`` and ``X'y`` with the season's mean taken out, and the variance of ``y``, under the shares of ``p``."""
        for share, column in _RESPONSES + _WEIGHTS:
            if getattr(p, share) and column not in self.columns:
                raise ValueError(f"{share} is above 0 but the possessions have no {column} column")
        m = self.every
        for share, sums in self.added.items():
            if getattr(p, share):
                m = m.plus(sums, getattr(p, share))
        if m.total <= 0:  # every possession was in a game that was over: nothing to learn
            return np.zeros_like(m.gram), np.zeros(len(m.gram)), _LEAST_VARIANCE
        y = np.array([1.0, *(-getattr(p, share) for share, _ in _RESPONSES)])
        on = np.flatnonzero(y)  # a column that isn't used may hold anything
        y, sums = y[on], m.sums[on]
        mean = m.players / m.total
        variance = float(y @ m.squares[np.ix_(on, on)] @ y) / m.total - (float(sums @ y) / m.total) ** 2
        return (
            m.gram - m.total * np.outer(mean, mean),
            m.points[:, on] @ y - mean * float(sums @ y),
            max(variance, _LEAST_VARIANCE),
        )


def _equations(possessions: pl.DataFrame) -> _Equations | None:
    """The :class:`_Equations` of a season, None when no possession of its regular season has a full lineup."""
    full = possessions.drop_nulls(_OFF + _DEF)
    X, y, ids = build_rapm_design(full)
    if not ids:
        return None
    given = [column for _, column in _RESPONSES + _WEIGHTS if column in full.columns]
    extra = {c: full[c].cast(pl.Float64).fill_null(1.0 if c == "recency" else 0.0).to_numpy() for c in given}
    nothing = np.zeros(len(y))
    responses = np.column_stack([y, *(extra.get(c, nothing) for _, c in _RESPONSES)]) * 100.0
    playoffs, preseason = (extra.get(c, nothing) > 0 for c in ("playoffs", "preseason"))
    regular = np.where(playoffs | preseason, 0.0, 1.0)
    counts = np.asarray(X.T @ regular, dtype=np.float64).ravel()
    n = len(ids)
    own = np.flatnonzero(counts[:n] + counts[n:] > 0)  # a player of the playoffs or preseason alone isn't rated
    if not own.size:
        return None
    both = np.concatenate([own, own + n])
    sign: np.ndarray = np.repeat([1.0, -1.0], own.size)
    X = X[:, both]

    def sums(weight: np.ndarray) -> _Moments:
        rows = X.multiply(weight[:, None]).tocsr()
        return _Moments(
            total=float(weight.sum()),
            gram=(rows.T @ X).toarray() * sign[:, None] * sign[None, :],
            players=sign * np.asarray(rows.sum(axis=0), dtype=np.float64).ravel(),
            points=sign[:, None] * np.asarray(rows.T @ responses, dtype=np.float64),
            sums=weight @ responses,
            squares=(responses * weight[:, None]).T @ responses,
        )

    added = {"recency_share": regular * (extra["recency"] - 1.0)} if "recency" in extra else {}
    if "playoffs" in extra:
        added["playoff_share"] = playoffs.astype(np.float64)
    if "decided" in extra:
        added["blowout_share"] = -regular * extra["decided"]
    if "preseason" in extra:
        added["preseason_share"] = preseason.astype(np.float64)
    return _Equations(
        pids=np.asarray(ids, dtype=np.int64)[own],
        counts=counts[both],
        every=sums(regular),
        added={share: sums(weight) for share, weight in added.items()},
        columns=frozenset(given),
    )


def _low(weight: np.ndarray) -> np.ndarray:
    """1 for no possessions, toward 0 for many."""
    low: np.ndarray = 1.0 / (1.0 + weight / LOW_POSS)
    return low


def _speed(age: pl.Expr, p: JointImpactParams, moved: Mapping[str, list[int]] | None = None) -> pl.Expr:
    """Factor on ``season_var``: above 1 for the young and for who starts the season with another team or coach."""
    log = p.young_speed * ((25.0 - age) / 3.0).clip(-1.0, 2.0).fill_null(0.0)
    for setting, who in (moved or {}).items():
        log = log + getattr(p, setting) * pl.col("player_id").is_in(who).cast(pl.Float64)
    return log.exp()


def _roll(
    state: pl.DataFrame, season: int, p: JointImpactParams, moved: Mapping[str, list[int]] | None = None
) -> pl.DataFrame:
    """The belief before ``season``: one year of aging and lost certainty for each season since the last fit."""
    last = int(state["season"][0])
    for year in range(last, season):
        listed = year - pl.col("birth_season")
        age = listed.fill_null(DEFAULT_AGE)
        change = (
            p.drift + p.growth * (27.0 - age).clip(lower_bound=0.0) - p.decline * (age - 29.0).clip(lower_bound=0.0)
        )
        late = p.offense_decline * (age - 30.0).clip(lower_bound=0.0)
        gained = p.season_var * _speed(listed, p, moved if year == season - 1 else None)
        state = state.with_columns(
            pl.lit(year + 1, dtype=pl.Int64).alias("season"),
            *(pl.col(c) + aged for c, aged in zip(_STATE_PAIRS[0], (change - late, change), strict=True)),
            *(pl.col(c) * p.miss_carry for c in _STATE_PAIRS[1]),
            *(pl.col(c) + gained for c in _STATE_PAIRS[2]),
            *(pl.col(c) * p.miss_carry for c in _STATE_PAIRS[3]),
            *(pl.col(c) * p.miss_carry**2 + (1.0 - p.miss_carry**2) * p.miss_var for c in _STATE_PAIRS[4]),
        )
    return state


def _saved(state: pl.DataFrame, season: int, league: str, p: JointImpactParams) -> pl.DataFrame:
    """A belief from an earlier season, checked, without its league."""
    if state["season"].n_unique() != 1 or int(state["season"][0]) >= season:
        raise ValueError(f"state must come from one season before {season}")
    if state["league_id"].unique().to_list() != [league]:
        raise ValueError(f"state is from league {state['league_id'].unique().to_list()}, the season from {league}")
    if "career_poss" not in state.columns:  # saved before the column was added
        if p.box_trust:
            raise ValueError("box_trust needs a state with career_poss: fit the earlier seasons again")
        state = state.with_columns(career_poss=pl.lit(float("nan")))
    return state.select(pl.col(c).cast(t) for c, t in JOINT_IMPACT_STATE_SCHEMA.items() if c != "league_id")


def _birth_seasons(ages: pl.DataFrame, who: pl.DataFrame) -> pl.DataFrame:
    """``(player_id, season, birth)`` for rows of ``(player_id, season)``, from the listed age nearest to the season.

    The earlier one on a tie; no row for a player without a listed age.
    """
    listed = ages.select(
        pl.col("player_id").cast(pl.Int64),
        pl.col("season").cast(pl.Int64).alias("listed"),
        pl.col("age").cast(pl.Float64).fill_nan(None),
    ).drop_nulls()
    return (
        who.select(pl.col("player_id", "season").cast(pl.Int64))
        .unique()
        .join(listed, on="player_id", how="inner")
        .sort("player_id", "season", (pl.col("listed") - pl.col("season")).abs(), "listed", "age")
        .unique(["player_id", "season"], keep="first", maintain_order=True)
        .select("player_id", "season", birth=pl.col("listed") - pl.col("age"))
    )


def _enter(
    state: pl.DataFrame | None,
    pids: np.ndarray,
    weight: np.ndarray,
    season: int,
    ages: pl.DataFrame,
    p: JointImpactParams,
    players: pl.DataFrame | None = None,
    played: float = 1.0,
) -> pl.DataFrame:
    """The belief before ``season`` with this season's newcomers added, sorted by player.

    ``played`` is the share of the season's games behind the possessions. A newcomer's few-minutes term reads the
    possessions at the season's pace, ``weight / played``: early in a season every newcomer has few, and that alone
    says nothing about a player.
    """
    if not 0.0 < played <= 1.0:
        raise ValueError(f"played must be above 0 and at most 1, got {played}")
    new = pl.DataFrame({"player_id": pids, "low": _low(weight / played)})
    if state is not None:
        new = new.join(state, on="player_id", how="anti")
    level = p.entry_level + p.entry_low * pl.col("low")
    sides = [level, level]
    if state is not None and (p.entry_draft or p.entry_age or p.entry_height_off or p.entry_height_def):
        new = new.join(entry_profile(new["player_id"], season, ages, players), on="player_id", how="left")
        known = level + p.entry_draft * pl.col("draft") + p.entry_age * pl.col("age")
        sides = [known + h * pl.col("height") for h in (p.entry_height_off, p.entry_height_def)]
    zero = pl.lit(0.0)
    new = new.select(
        "player_id",
        pl.lit(season, dtype=pl.Int64).alias("season"),
        pl.lit(None, dtype=pl.Float64).alias("birth_season"),
        *(side.alias(c) for side, c in zip(sides, _STATE_PAIRS[0], strict=True)),
        *(zero.alias(c) for c in _STATE_PAIRS[1]),
        *(pl.lit(p.entry_var).alias(c) for c in _STATE_PAIRS[2]),
        *(zero.alias(c) for c in _STATE_PAIRS[3]),
        *(pl.lit(p.miss_var).alias(c) for c in _STATE_PAIRS[4]),
        career_poss=zero,
    )
    both = new if state is None else pl.concat([state, new])
    born = _birth_seasons(ages, both.select("player_id", pl.lit(season, pl.Int64).alias("season"))).drop("season")
    return (
        both.join(born, on="player_id", how="left")
        .with_columns(pl.coalesce("birth_season", "birth").alias("birth_season"))
        .drop("birth")
        .sort("player_id")
    )


def entry_profile(player_ids: pl.Series, season: int, ages: pl.DataFrame, players: pl.DataFrame | None) -> pl.DataFrame:
    """What is known of newcomers before their first game, each number 0 for the usual newcomer or when unknown.

    Args:
        player_ids: Who to look up.
        season: The season they enter, by ending year.
        ages: ``player_id``, ``season``, ``age``.
        players: ``player_id``, ``draft_pick`` (overall; null when undrafted) and ``height_in``, one row per player.

    Returns:
        ``player_id``, ``draft`` (1 for the first pick, falling with the log of the slot to 0 at 61 and for the
        undrafted), ``age`` (years from 23, over 3) and ``height`` (inches from 79, over 3.5).

    Raises:
        ValueError: If ``players`` is missing or lists a player twice.

    Example:
        The first pick of 2023 in his first season::

            entry_profile(pl.Series([1641705]), 2024, ages, players)
    """
    who = pl.DataFrame({"player_id": player_ids.cast(pl.Int64)}).with_columns(pl.lit(season, pl.Int64).alias("season"))
    return _profiles(who, ages, players).drop("season")


def _profiles(who: pl.DataFrame, ages: pl.DataFrame, players: pl.DataFrame | None) -> pl.DataFrame:
    """:func:`entry_profile` for rows of ``(player_id, season)``, each with its own season."""
    if players is None:
        raise ValueError("the entry settings need players= with draft_pick and height_in")
    own = players.select(
        pl.col("player_id").cast(pl.Int64), pl.col("draft_pick").cast(pl.Float64), pl.col("height_in").cast(pl.Float64)
    )
    if own["player_id"].n_unique() != own.height:
        raise ValueError("players lists a player twice")
    last = float(np.log(61.0))
    return (
        who.join(own, on="player_id", how="left", maintain_order="left")
        .join(_birth_seasons(ages, who), on=["player_id", "season"], how="left", maintain_order="left")
        .select(
            "player_id",
            "season",
            draft=(1.0 - pl.col("draft_pick").clip(1.0, 61.0).log() / last).fill_null(0.0),
            age=((pl.col("season") - pl.col("birth") - 23.0) / 3.0).fill_null(0.0),
            height=((pl.col("height_in") - 79.0) / 3.5).fill_null(0.0),
        )
    )


def _read_box(b: np.ndarray, box: np.ndarray, weight: np.ndarray, career: np.ndarray, p: JointImpactParams) -> None:
    """Update ``b`` (5, n: skill, miss, skill var, cov, miss var) in place with one side's box prior."""
    j = np.flatnonzero(np.isfinite(box) & (weight > 0))
    skill, miss, var, cov, miss_var = b[:, j]
    seen = box[j] - (skill + miss + p.box_low * _low(weight[j]))
    to_skill, to_miss = var + cov, cov + miss_var
    trust = ((career[j] / CAREER_POSS + 0.25) / 1.25) ** p.box_trust
    total = to_skill + to_miss + p.box_var * trust + p.box_poss_var / weight[j]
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
    players: pl.DataFrame | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """One season's ratings, and the belief to start the next season from.

    Pass the returned belief back as ``state`` for the next season. Rating a season again (a season under way, every
    night) starts from the belief after the season before, never from its own.

    Args:
        possessions: The season's possession rows: ``points``, ``off_player_1..5``, ``def_player_1..5``, and
            ``game_id`` to tell the league. Regular season only, as the settings were fitted, but for rows marked
            ``playoffs`` or ``preseason``, which count as much as ``playoff_share`` and ``preseason_share`` say. Rows
            with an empty lineup slot are dropped.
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
        params: Settings to use instead of the league's :data:`JOINT_IMPACT_PARAMS`. Settings other than 0
            from ``luck_share`` on read more columns, named in :class:`JointImpactParams`.
        players: Read for the ``entry_``, ``move_speed`` and ``coach_speed`` settings only: ``player_id``,
            ``draft_pick`` (overall, null when undrafted) and ``height_in``, one row per player, for ``move_speed`` also
            ``moved_seasons``, a list of the seasons he began with another team than he ended the one before with, and
            for ``coach_speed`` ``coached_seasons``, those he began under another coach of the same team.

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
        state = _roll(_saved(state, season, league, p), season, p, _moved(players, season, p))
    eq = _equations(possessions)
    if eq is None:
        ratings = pl.DataFrame(schema=JOINT_IMPACT_SCHEMA)
        if state is None:
            return ratings, pl.DataFrame(schema=JOINT_IMPACT_STATE_SCHEMA)
    else:
        ratings, state = _rate(eq, box_prior, ages, season, state, p, players)
    return ratings, state.select(pl.lit(league).alias("league_id"), *list(JOINT_IMPACT_STATE_SCHEMA)[1:])


def joint_impact_forecast(
    ratings: pl.DataFrame,
    state: pl.DataFrame,
    ages: pl.DataFrame,
    player_ids: Iterable[int],
    *,
    params: JointImpactParams | None = None,
    players: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Next season's rating of anyone who may play in it, also of players who missed this one and of newcomers.

    ``projected_rating`` covers only who played this season. A player who sat it out keeps the rating he had, aged by
    the seasons since. A newcomer gets what earlier newcomers were rated in their first season, by draft slot, age and
    height: a ridge line over every first season in ``ratings``, each counting by its possessions. The belief a
    newcomer starts the filter with (``entry_level`` and the rest) is not that number: it is set for reading his box
    score next, and is about three points too low by itself.

    Args:
        ratings: The ratings of every season so far, from :func:`nba_joint_impact` or :func:`joint_impact_season`.
        state: The belief after the last of them.
        ages: ``player_id``, ``season``, ``age``, with the newcomers' own if their age should count.
        player_ids: Who to forecast.
        params: The settings the ratings were made with. Default the league's :data:`JOINT_IMPACT_PARAMS`.
        players: ``player_id``, ``draft_pick`` and ``height_in``. Without it every newcomer gets the same rating.

    Returns:
        One row per player asked for: ``player_id``, ``season`` (the coming one), ``forecast`` in points per 100
        possessions on the scale of ``projected_rating``, and ``source``: ``"rated"``, ``"returning"`` or ``"new"``.
        ``forecast`` is null for newcomers when ``ratings`` holds a single season.

    Raises:
        ValueError: If the last season of ``ratings`` is not the season of ``state``.

    Example:
        Everyone on next season's rosters::

            rated, state = [], None
            for season in (2025, 2026):
                ratings, state = joint_impact_season(possessions[season], box_prior, ages, season, state=state)
                rated.append(ratings)
            forecast = joint_impact_forecast(pl.concat(rated), state, ages, rosters["player_id"], players=bio)

        See Also:
            * `hoopR`_ -- NBA data in R
            * `nba_api`_ -- stats.nba.com in Python

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _nba_api: https://github.com/swar/nba_api
    """
    season = int(state["season"][0])
    if ratings["season"].max() != season:
        raise ValueError(f"ratings end in {ratings['season'].max()}, the belief is from {season}")
    p = params or JOINT_IMPACT_PARAMS[str(state["league_id"][0])]
    weight = pl.col("off_poss") + pl.col("def_poss")
    ahead = _roll(state.drop("league_id"), season + 1, p).select(
        "player_id", carried=pl.col("o_skill") + pl.col("d_skill")
    )
    known = ahead.join(ratings.filter(pl.col("season") == season), on="player_id", how="left")
    level = float(known.select((pl.col("carried") * weight).sum() / weight.sum()).item())
    asked = pl.DataFrame({"player_id": pl.Series(player_ids, dtype=pl.Int64).unique(maintain_order=True)})
    return (
        asked.join(
            known.select("player_id", "carried", "projected_rating"), on="player_id", how="left", maintain_order="left"
        )
        .join(_newcomers(asked, season + 1, ratings, ages, players), on="player_id", how="left", maintain_order="left")
        .select(
            "player_id",
            pl.lit(season + 1, dtype=pl.Int64).alias("season"),
            forecast=pl.coalesce("projected_rating", pl.col("carried") - level, "first"),
            source=pl.when(pl.col("projected_rating").is_not_null())
            .then(pl.lit("rated"))
            .when(pl.col("carried").is_not_null())
            .then(pl.lit("returning"))
            .otherwise(pl.lit("new")),
        )
    )


def _newcomers(
    asked: pl.DataFrame, season: int, ratings: pl.DataFrame, ages: pl.DataFrame, players: pl.DataFrame | None
) -> pl.DataFrame:
    """``(player_id, first)``: what each player asked for would be rated, were ``season`` his first."""
    w = pl.col("off_poss") + pl.col("def_poss")
    first = (
        ratings.select(
            "player_id",
            "season",
            w=w,
            y=pl.col("joint_impact") - ((pl.col("joint_impact") * w).sum() / w.sum()).over("season"),
        )
        .filter(pl.col("season") == pl.col("season").min().over("player_id"))
        .filter(pl.col("season") > ratings["season"].min())
    )
    if first.is_empty():
        return asked.select("player_id", first=pl.lit(None, pl.Float64))
    columns = ["draft", "age", "height"] if players is not None else []

    def design(who: pl.DataFrame) -> np.ndarray:
        known = _profiles(who, ages, players).select(columns).to_numpy() if players is not None else None
        return np.ones((who.height, 1)) if known is None else np.column_stack([np.ones(who.height), known])

    x, weight = design(first.select("player_id", "season")), first["w"].to_numpy()
    left = x.T @ (x * weight[:, None]) + np.diag([0.0, *[NEWCOMER_RIDGE] * len(columns)])
    line = np.linalg.solve(left, x.T @ (weight * first["y"].to_numpy()))
    coming = asked.select("player_id", season=pl.lit(season, pl.Int64))
    return asked.select("player_id").with_columns(first=pl.Series(design(coming) @ line))


def _moved(players: pl.DataFrame | None, season: int, p: JointImpactParams) -> dict[str, list[int]]:
    """Who starts ``season`` with another team or coach, by the setting that reads it; only the settings in use."""
    out = {}
    for setting, column in (("move_speed", "moved_seasons"), ("coach_speed", "coached_seasons")):
        if getattr(p, setting) == 0:
            continue
        if players is None or column not in players.columns:
            raise ValueError(f"{setting} needs players= with {column}")
        here = players.filter(pl.col(column).list.contains(season).fill_null(False))
        out[setting] = [int(i) for i in here["player_id"].to_list()]
    return out


def _rate(
    eq: _Equations,
    box_prior: pl.DataFrame,
    ages: pl.DataFrame,
    season: int,
    state: pl.DataFrame | None,
    p: JointImpactParams,
    players: pl.DataFrame | None = None,
    played: float = 1.0,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """:func:`joint_impact_season` from the season's equations and a belief already rolled to ``season``.

    ``played`` is the share of the season's games the equations hold, for :func:`_enter`.
    """
    pids, counts, n = eq.pids, eq.counts, len(eq.pids)
    weight = counts[:n] + counts[n:]
    belief = _enter(state, pids, weight, season, ages, p, players, played)
    at: np.ndarray = np.asarray(np.searchsorted(belief["player_id"].to_numpy(), np.asarray(pids)))
    sides = [belief.select([pair[e] for pair in _STATE_PAIRS]).to_numpy()[at].T.copy() for e in (0, 1)]
    career = belief["career_poss"].to_numpy()[at] + weight
    now = _box_columns(box_prior, season, pids, "prior")
    for b, box in zip(sides, now, strict=True):
        _read_box(b, box, weight, career, p)
    between, total_var = _read_lineups(sides, eq, p)
    belief = belief.with_columns(
        pl.Series(pair[e], _put(belief[pair[e]].to_numpy(), at, sides[e][k]))
        for e in (0, 1)
        for k, pair in enumerate(_STATE_PAIRS)
    ).with_columns(career_poss=pl.Series(_put(belief["career_poss"].to_numpy(), at, career)))
    ahead = _roll(belief, season + 1, p)
    coming = (ahead["o_skill"] + ahead["d_skill"]).to_numpy()[at]
    if p.projection_share:
        then = _box_columns(box_prior, season, pids, "next")
        coming = coming + p.projection_share * sum(np.nan_to_num(b - a) for a, b in zip(now, then, strict=True))
    gained = 2.0 * p.season_var * belief.select(_speed(season - pl.col("birth_season"), p)).to_series().to_numpy()[at]
    offense, defense, next_year = (v - float(v @ weight / weight.sum()) for v in (sides[0][0], sides[1][0], coming))
    ahead_var = np.maximum(sides[0][2] + sides[1][2] + 2.0 * between, 0.0) + gained
    ratings = pl.DataFrame(
        {
            "player_id": pids,
            "season": np.full(n, season),
            "o_joint_impact": offense,
            "d_joint_impact": defense,
            "joint_impact": offense + defense,
            "joint_impact_sd": np.sqrt(total_var),
            "projected_rating": next_year,
            "projected_sd": np.sqrt(ahead_var * p.ahead_spread),
            "off_poss": counts[:n].astype(np.int64),
            "def_poss": counts[n:].astype(np.int64),
        },
        schema=JOINT_IMPACT_SCHEMA,
    ).sort(pl.col("joint_impact").round(9), "player_id", descending=[True, False])  # ties to rounding: by id
    return ratings, belief


def _box_columns(box_prior: pl.DataFrame, season: int, pids: np.ndarray, which: str) -> list[np.ndarray]:
    """The season's ``o_box_`` and ``d_box_`` columns in the order of ``pids``, NaN where there is none."""
    columns = [f"{side}_box_{which}" for side in "od"]
    if missing := [c for c in columns if c not in box_prior.columns]:
        raise ValueError(f"box_prior has no column {missing}")
    own = box_prior.filter(pl.col("season") == season).select(pl.col("player_id").cast(pl.Int64), *columns)
    if own["player_id"].n_unique() != own.height:
        raise ValueError(f"box_prior lists a player twice in {season}")
    j = pl.DataFrame({"player_id": pids}).join(own, on="player_id", how="left", maintain_order="left")
    return [j[c].cast(pl.Float64).fill_null(np.nan).to_numpy() for c in columns]


def _read_lineups(sides: list[np.ndarray], eq: _Equations, p: JointImpactParams) -> tuple[np.ndarray, np.ndarray]:
    """Update both sides in place from every possession at once.

    Returns each player's offense-defense covariance, and the variance of his total under the spreads of ``p``.
    """
    gram, rhs, variance = eq.system(p)
    n, noise = len(eq.pids), variance * p.noise_scale
    prior = np.concatenate([b[0] for b in sides])
    scale = np.sqrt(np.concatenate([b[2] for b in sides]))  # solve in prior standard deviations: well conditioned
    system = gram / noise * scale[:, None] * scale[None, :]
    system[np.diag_indices_from(system)] += 1.0
    chol, _ = cho_factor(system, lower=True, overwrite_a=True)
    fitted = prior + scale * cho_solve((chol, True), scale * (rhs - gram @ prior) / noise)
    inv = np.tril(dtrtri(chol, lower=1)[0]) * scale[None, :]
    var = (inv**2).sum(axis=0)
    between: np.ndarray = (inv[:, :n] * inv[:, n:]).sum(axis=0)
    total = var[:n] + var[n:] + 2.0 * between
    if p.belief_spread != 1.0 or p.noise_spread != 1.0:
        # with C the covariance above and V the belief's: C (belief_spread V^-1 + noise_spread X'X / noise) C
        cov = inv.T @ inv
        both = (cov[:n] + cov[n:]) / scale
        total = p.noise_spread * total + (p.belief_spread - p.noise_spread) * (both**2).sum(axis=1)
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
    return between, np.maximum(total, 0.0)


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
    players: pl.DataFrame | None = None,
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
        params: Settings to use instead of the league's :data:`JOINT_IMPACT_PARAMS`. Settings other than 0
            from ``luck_share`` on read more columns, named in :class:`JointImpactParams`.
        players: Read for the ``entry_``, ``move_speed`` and ``coach_speed`` settings only: ``player_id``,
            ``draft_pick`` (overall, null when undrafted) and ``height_in``, one row per player, for ``move_speed`` also
            ``moved_seasons``, a list of the seasons he began with another team than he ended the one before with, and
            for ``coach_speed`` ``coached_seasons``, those he began under another coach of the same team.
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
            possessions[season],
            box_prior,
            ages,
            season,
            state=state,
            league_id=league_id,
            params=params,
            players=players,
        )
        frames.append(ratings)
    out = pl.concat(frames)
    return _as_pandas(out) if return_as_pandas else out
