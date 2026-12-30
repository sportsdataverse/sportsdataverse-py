"""The blended college rating: starting values from the box, last season and who is new, then on-court results.

Every rating here is points per 100 possessions against an average Division I player, offense and defense apart
(positive defense = fewer points allowed).

**Starting values.** A player starts at ``T/5 + B . (f - team mean of f)``: his share of his team's rating, plus
what his features say about him against his teammates. The team mean is weighted by minutes, so a team's starting
values always add up to its rating. ``B`` is fitted on the stints AFTER the cutoff, by one ridge regression with
offense and defense apart, so the starting values are chosen for the job the pass rule scores. Three feature sets:

* ``box``  -- box-score rates (the features of ``mbb_box_bpm`` plus six per-possession rates). The box-only rival.
* ``P1``   -- ``box``, minutes and team strength (``P2``), last season's blended rating (returning players and Division I transfers with their own
  slopes, and the change of team strength for transfers), and flags for freshmen and everyone else new.
* ``P2``   -- minutes and team strength.

Recruiting is not in ``P1``: grades exist here for the 2025 and 2026 classes only, and both are held out.

**Blend.** ``solve_rapm_league(prior_mean=starting values)`` on the possessions seen so far. A player on the floor
without a starting value stops the run (:func:`require_prior`): the solver would start him at average.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_ncaa_rapm_league import DEFAULT_RIDGE_LAMBDA, solve_rapm_league, stack_seasons
from sportsdataverse.mbb.mbb_player_value_constants import player_per100_features

from tools.models.cbb_blended_rating.data import Season

BPM = [
    "usage", "ts_pct", "efg_pct", "ast_pct", "tov_pct", "oreb_pct", "dreb_pct", "blk_pct", "stl_pct", "ftr",
    "rim_share", "mid_share", "three_share", "pts_per100", "reb_per100", "ast_per100",
]  # fmt: skip
PER_POSS = ["steals", "blocks", "offensive_rebounds", "defensive_rebounds", "turnovers", "fouls"]
BOX_FEATURES = BPM + [f"{c}_poss" for c in PER_POSS]
LAST = ["back_o", "back_d", "moved_o", "moved_d", "moved", "moved_strength", "freshman", "new"]
MINUTES = ["share", "share_sq", "share_x_team"]
FEATURES = {"box": BOX_FEATURES, "P1": BOX_FEATURES + LAST + MINUTES, "P2": MINUTES}
GROUPS = ("returning", "transfer", "freshman", "new")

#: Box features are standardized on player-seasons with this many minutes, and clipped at ``Z_CLIP``.
MOMENT_MINUTES, Z_CLIP = 150.0, 4.0
#: "Today's settings" of the published on-court rating (ncaa-mbb-hoops-data ops/build_rapm_league.py).
TODAY_WINDOW, TODAY_LAMBDA = 3, DEFAULT_RIDGE_LAMBDA
#: The on-court-only rivals by league, and each one's weight for a season back. The plan names 0.5. The women's
#: producer uses 0.75, a harder rival in every practice season, so the women's blend has to beat both.
ON_COURT = {"mens": {"on_court_only": 0.5}, "womens": {"on_court_only": 0.5, "on_court_only_075": 0.75}}


@dataclass
class Constants:
    """Everything fitted. Frozen to JSON before a held-out season is opened."""

    moments: "dict[str, tuple[float, float]]"
    box_minutes: float = 100.0  #: a player's box rates are pulled to average by minutes / (minutes + this)
    team_lambda: float = 1000.0
    team_carry: float = 0.0  #: a team starts the season at this share of last season's rating
    blend_lambda: float = DEFAULT_RIDGE_LAMBDA
    alpha: float = 1.0
    range_scale: float = 1.0
    #: ``ON_COURT`` for the league; not fitted.
    on_court: "dict[str, float]" = field(default_factory=lambda: dict(ON_COURT["mens"]))
    #: Per rating: the share of teammates' differences that carries over to the next season (point 4).
    carry_over: "dict[str, float]" = field(default_factory=dict)
    starting: str = "P1"  #: the feature set the blend starts from; "P2" if P1 does not beat it
    coef: "dict[str, list[float]]" = field(default_factory=dict)  #: per feature set, offense block then defense


@dataclass
class Rating:
    """``players``: person_id, team, orapm, drapm (and SEs when asked for). ``info``: intercept and home court."""

    players: pl.DataFrame
    intercept: float
    hca: float


# ------------------------------------------------------------------ features


def box_rates(box: pl.DataFrame) -> pl.DataFrame:
    """Raw box features per person, over the games in ``box``."""
    total = box.group_by("person_id").agg(pl.exclude("contest_id", "game_date", "team").sum()).sort("person_id")
    keyed = total.with_row_index("player_id").with_columns(pl.lit(0).alias("season"), pl.lit(0).alias("team_id"))
    rates = player_per100_features(keyed)
    poss = pl.when(pl.col("o_poss") > 0).then(pl.col("o_poss"))
    return pl.concat([total, rates.select(BPM)], how="horizontal").select(
        "person_id",
        "minutes",
        *BPM,
        *[(100.0 * pl.col(c) / poss).fill_null(0.0).alias(f"{c}_poss") for c in PER_POSS],
    )


def box_moments(seasons: "list[Season]") -> "dict[str, tuple[float, float]]":
    """Mean and spread of each box feature over player-seasons with real minutes."""
    rates = pl.concat([box_rates(s.box) for s in seasons]).filter(pl.col("minutes") >= MOMENT_MINUTES)
    return {c: (float(rates[c].mean()), max(float(rates[c].std()), 1e-9)) for c in BOX_FEATURES}


def last_rating(history: "list[Rating]") -> pl.DataFrame:
    """Each person's most recent earlier rating; ``history`` is newest first. ``last_team_net`` is that team's."""
    parts = []
    for back, rating in enumerate(history):
        net = rating.players.group_by(pl.col("team").alias("last_team")).agg(
            pl.col("team_net").first().alias("last_team_net")
        )
        parts.append(
            rating.players.select(
                "person_id",
                pl.col("team").alias("last_team"),
                pl.col("orapm").alias("last_o"),
                pl.col("drapm").alias("last_d"),
                pl.lit(back).alias("_back"),
            ).join(net, on="last_team", how="left")
        )
    empty = {"person_id": pl.Utf8, "last_team": pl.Utf8, "last_o": pl.Float64, "last_d": pl.Float64}
    if not parts:
        return pl.DataFrame(schema={**empty, "last_team_net": pl.Float64})
    return pl.concat(parts).sort("_back", "person_id").unique("person_id", keep="first").drop("_back")


def player_features(seen: Season, team: pl.DataFrame, history: "list[Rating]", k: Constants) -> pl.DataFrame:
    """One row per person of the season with every feature, his group and his minutes so far.

    ``seen`` holds the games up to the cutoff, ``team`` the team ratings on them, ``history`` earlier seasons' final
    blended ratings, newest first. A player who has not played yet gets average box rates and no minutes.
    """
    df = (
        seen.people.join(box_rates(seen.box), on="person_id", how="left")
        .join(team, on="team", how="left")
        .join(last_rating(history), on="person_id", how="left")
        .with_columns(
            pl.col("minutes").fill_null(0.0), pl.col("team_o").fill_null(0.0), pl.col("team_d").fill_null(0.0)
        )
    )
    trust = pl.col("minutes") / (pl.col("minutes") + k.box_minutes) if k.box_minutes > 0 else pl.lit(1.0)
    z = [
        (((pl.col(c) - k.moments[c][0]) / k.moments[c][1]).clip(-Z_CLIP, Z_CLIP) * trust).fill_null(0.0).alias(c)
        for c in BOX_FEATURES
    ]
    known = pl.col("last_o").is_not_null()
    stayed, moved = known & (pl.col("last_team") == pl.col("team")), known & (pl.col("last_team") != pl.col("team"))
    net = pl.col("team_o") + pl.col("team_d")
    last_net = pl.DataFrame({"team": [], "prev_net": []}, schema={"team": pl.Utf8, "prev_net": pl.Float64})
    if history:
        last_net = history[0].players.group_by("team").agg(pl.col("team_net").first().alias("prev_net"))
    df = df.join(last_net, on="team", how="left").with_columns(*z)
    games = seen.box.group_by("team").agg(pl.col("contest_id").n_unique().alias("team_games"))
    df = df.join(games, on="team", how="left").with_columns(
        (pl.col("minutes") / (40.0 * pl.col("team_games").fill_null(1))).alias("share")
    )

    def when(flag: pl.Expr, value: "pl.Expr | float", name: str) -> pl.Expr:
        return pl.when(flag).then(value).otherwise(0.0).cast(pl.Float64).fill_null(0.0).alias(name)

    fresh = ~known & pl.col("freshman")
    return df.with_columns(
        pl.when(stayed).then(pl.lit("returning")).when(moved).then(pl.lit("transfer"))
        .when(fresh).then(pl.lit("freshman")).otherwise(pl.lit("new")).alias("group"),
        when(stayed, pl.col("last_o"), "back_o"),
        when(stayed, pl.col("last_d"), "back_d"),
        when(moved, pl.col("last_o"), "moved_o"),
        when(moved, pl.col("last_d"), "moved_d"),
        when(moved, 1.0, "moved"),
        when(moved, (pl.col("last_team_net") - pl.col("prev_net")) / 5.0, "moved_strength"),
        when(fresh, 1.0, "freshman"),
        when(~known & ~pl.col("freshman"), 1.0, "new"),
        (pl.col("share") ** 2).alias("share_sq"),
        (pl.col("share") * net / 5.0).alias("share_x_team"),
    ).sort("person_id")  # fmt: skip


def _against_team(features: pl.DataFrame, names: "list[str]") -> np.ndarray:
    """Each feature minus its minutes-weighted mean over the player's team (plain mean if nobody has played)."""
    w = pl.when(pl.col("minutes").sum().over("team") > 0).then(pl.col("minutes")).otherwise(1.0)
    centered = features.select(
        [(pl.col(c) - (pl.col(c) * w).sum().over("team") / w.sum().over("team")).alias(c) for c in names]
    )
    if centered.columns != list(names):
        raise ValueError("expected one team-relative column per feature in coefficient order")
    matrix: np.ndarray = centered.to_numpy()
    return matrix


# ------------------------------------------------------------------- ratings


def team_rating(
    stints: pl.DataFrame, k: Constants, last: "pl.DataFrame | None" = None
) -> "tuple[pl.DataFrame, float, float]":
    """Opponent-adjusted team ratings from the same possessions: ``team, team_o, team_d``, the intercept, home court.

    A team is entered as five copies of itself, so the player solver fits a fifth of the team's rating per slot.
    ``last`` is last season's result: each team starts at ``k.team_carry`` of it.
    """
    as_team = stints.with_columns(
        *[
            pl.concat_list([pl.col(team)] * 5).alias(ids)
            for ids, team in (("off_ids", "off_team"), ("def_ids", "def_team"))
        ]
    )
    start = None
    if last is not None and k.team_carry > 0:
        share = k.team_carry / 5
        start = last.select(
            pl.col("team").alias("player_id"),
            (share * pl.col("team_o")).alias("orapm_prior"),
            (share * pl.col("team_d")).alias("drapm_prior"),
        )
    fit, info = solve_rapm_league(as_team, ridge_lambda=k.team_lambda, prior_mean=start, compute_se=False)
    assert isinstance(fit, pl.DataFrame)
    out = fit.select(
        pl.col("player_id").alias("team"), (5 * pl.col("orapm")).alias("team_o"), (5 * pl.col("drapm")).alias("team_d")
    )
    return out, info["intercept"], info["hca"]


def starting_values(features: pl.DataFrame, names: "list[str]", coef: "list[float]") -> pl.DataFrame:
    """``player_id, orapm_prior, drapm_prior`` for every person in ``features``."""
    against = _against_team(features, names)
    beta: np.ndarray = np.asarray(coef, dtype=float).reshape(2, len(names))
    return features.select(
        pl.col("person_id").alias("player_id"),
        (pl.col("team_o") / 5 + pl.Series(against @ beta[0])).alias("orapm_prior"),
        (pl.col("team_d") / 5 + pl.Series(against @ beta[1])).alias("drapm_prior"),
    )


def require_prior(stints: pl.DataFrame, prior: pl.DataFrame) -> None:
    """Stop if anyone on the floor has no starting value: the solver would silently call him average."""
    floor = pl.concat([stints.select(pl.col(c).alias("player_id")) for c in ("off_ids", "def_ids")])
    ids = floor.explode("player_id", empty_as_null=False).unique()
    missing = ids.join(prior.drop_nulls(), on="player_id", how="anti")
    if missing.height:
        raise ValueError(
            f"{missing.height} players on the floor have no starting value, e.g. {missing['player_id'][0]}"
        )


def _with_team(players: pl.DataFrame, people: pl.DataFrame, team: pl.DataFrame) -> pl.DataFrame:
    return (
        players.rename({"player_id": "person_id"})
        .join(people.select("person_id", "team"), on="person_id", how="left")
        .join(team.select("team", (pl.col("team_o") + pl.col("team_d")).alias("team_net")), on="team", how="left")
    )


def team_only(features: pl.DataFrame, mu: float, hca: float) -> Rating:
    """Every player is a fifth of his team: the team-rating rival."""
    each = features.select(
        "person_id",
        "team",
        (pl.col("team_o") / 5).alias("orapm"),
        (pl.col("team_d") / 5).alias("drapm"),
        (pl.col("team_o") + pl.col("team_d")).alias("team_net"),
    )
    return Rating(each, mu, hca)


def prior_only(features: pl.DataFrame, name: str, k: Constants, mu: float, hca: float) -> Rating:
    """The starting values alone as a rating (``name="box"`` is the box-only rival)."""
    values = starting_values(features, FEATURES[name], k.coef[name])
    players = values.rename({"player_id": "person_id", "orapm_prior": "orapm", "drapm_prior": "drapm"}).join(
        features.select("person_id", "team", (pl.col("team_o") + pl.col("team_d")).alias("team_net")), on="person_id"
    )
    return Rating(players, mu, hca)


def blend(
    seen: Season, features: pl.DataFrame, team: pl.DataFrame, name: str, k: Constants, *, compute_se: bool = False
) -> Rating:
    """Starting values ``name`` updated by the on-court results in ``seen``. Everyone in ``people`` gets a rating."""
    prior = starting_values(features, FEATURES[name], k.coef[name])
    require_prior(seen.stints, prior)
    fit, info = solve_rapm_league(seen.stints, ridge_lambda=k.blend_lambda, prior_mean=prior, compute_se=compute_se)
    assert isinstance(fit, pl.DataFrame)
    # Not on the floor yet: his starting value is his rating.
    waiting = prior.join(fit, on="player_id", how="anti").select(
        "player_id",
        pl.col("orapm_prior").alias("orapm"),
        pl.col("drapm_prior").alias("drapm"),
        (pl.col("orapm_prior") + pl.col("drapm_prior")).alias("rapm_net"),
        pl.lit(0, dtype=pl.Int64).alias("off_poss"),
        pl.lit(0, dtype=pl.Int64).alias("def_poss"),
    )
    players = pl.concat([fit, waiting], how="diagonal")
    return Rating(_with_team(players, seen.people, team), info["intercept"], info["hca"])


def on_court_only(seen: Season, earlier: "list[Season]", team: pl.DataFrame, decay: float) -> Rating:
    """The published on-court rating's recipe on the games in ``seen``: three seasons, ``decay`` weight per year back.

    ``earlier`` is newest first. As published, a season without both earlier ones is fitted alone.
    """
    window = earlier[: TODAY_WINDOW - 1]
    stints = seen.stints
    if [s.season for s in window] == [seen.season - 1, seen.season - 2]:
        stints = stack_seasons({s.season: s.stints for s in (seen, *window)}, seen.season, decay)
    fit, info = solve_rapm_league(stints, ridge_lambda=TODAY_LAMBDA, compute_se=False)
    assert isinstance(fit, pl.DataFrame)
    return Rating(_with_team(fit, seen.people, team), info["intercept"], info["hca"])


# ------------------------------------------------------------------- fitting


@dataclass
class Gram:
    """Weighted normal equations of one season's later stints, so any penalty or season split is one solve."""

    xx: np.ndarray
    xy: np.ndarray


def _index(ids: pl.Series, order: "dict[str, int]") -> np.ndarray:
    return np.fromiter((order.get(p, -1) for p in ids.explode(empty_as_null=False).to_list()), np.int64).reshape(-1, 5)


def gram(later: Season, features: pl.DataFrame, names: "list[str]", mu: float, hca: float) -> Gram:
    """Regress later stints, net of both teams' ratings, on the ten players' features against their teams."""
    order = {p: i for i, p in enumerate(features["person_id"].to_list())}
    against = _against_team(features, names)
    st = later.stints
    off, dfn = _index(st["off_ids"], order), _index(st["def_ids"], order)
    if (off < 0).any() or (dfn < 0).any():
        raise ValueError("a player on the floor has no feature row")
    team_o, team_d = (features[c].to_numpy() / 5 for c in ("team_o", "team_d"))
    n = st["n_poss"].to_numpy().astype(float)
    side = np.where(st["is_home_offense"].to_numpy(), 1.0, -1.0)
    y = 100.0 * st["pts"].to_numpy() / n - (mu + hca * side + team_o[off].sum(1) - team_d[dfn].sum(1))
    x = np.hstack([against[off].sum(1), -against[dfn].sum(1)])
    # The scoring level drifts after the cutoff; centering drops it from the fit.
    x, y = x - np.average(x, axis=0, weights=n), y - np.average(y, weights=n)
    return Gram((x * n[:, None]).T @ x, x.T @ (n * y))


def ridge(grams: "list[Gram]", alpha: float) -> np.ndarray:
    if not grams:
        raise ValueError("ridge requires at least one season")
    n = grams[0].xy.size
    if any(g.xx.shape != (n, n) or g.xy.shape != (n,) for g in grams):
        raise ValueError("expected one ridge target per coefficient in every season")
    xx = sum((g.xx for g in grams), np.zeros_like(grams[0].xx))
    xy = sum((g.xy for g in grams), np.zeros_like(grams[0].xy))
    # Scale-free: each feature is penalized in units of its own spread on the floor.
    spread = np.sqrt(np.maximum(np.diag(xx), 1e-9) / max(float(np.trace(xx)) / len(xy), 1e-9))
    coefficients: np.ndarray = np.asarray(np.linalg.solve(xx + alpha * np.diag(spread**2), xy))
    return coefficients


def held_out_gain(grams: "list[Gram]", alpha: float) -> float:
    """Drop in squared error on each season from coefficients fitted on the others, summed. Higher is better."""
    gain = 0.0
    for i, g in enumerate(grams):
        b = ridge(grams[:i] + grams[i + 1 :], alpha)
        gain += float(2 * g.xy @ b - b @ g.xx @ b)
    return gain
