"""Shared opponent-adjusted power-rating engines (T7.2).

Three league-agnostic solvers, moved **verbatim** (byte-for-byte, same op
order) out of their originating per-sport modules so ``sportsdataverse``
hosts one copy instead of N divergent ones:

* :func:`opponent_adjusted_ridge` -- NFL's dense-design-matrix ridge
  (``sportsdataverse.nfl.nfl_ratings``): full offense/defense dummy encoding
  + intercept + home indicator, solved via the normal equations.
* :func:`dropped_level_ridge` -- CFB's ``model.matrix``-style ridge
  (``sportsdataverse.cfb.cfb_adjusted_epa``): drops one reference level per
  side and fits a standardized :class:`sklearn.linear_model.Ridge`. This is
  a **genuinely different algorithm** from :func:`opponent_adjusted_ridge`
  (different design encoding, different library, different regularization
  convention) despite both solving "opponent-adjusted ridge" -- it is kept
  as its own function rather than forced into one solver, per the T7.2
  no-force-unification discipline.
* :func:`iterative_opponent_adjust` -- the MBB/NBA (and, via those modules,
  WBB/WNBA) iterative opponent-adjustment fixed point: alternately re-estimates each team's
  offense/defense from its opponents' *current* adjusted ratings and a
  home-court term until convergence. Byte-identical across MBB and NBA
  today; the only difference is whether the baseline (``avg``) is the
  data's own mean (MBB) or a fitted external constant (NBA), which this
  function takes as an optional parameter so both behaviors are preserved
  exactly.

Every per-sport caller retains its own public signature, its own league
constants, and its own output column names -- only the pure numeric core
moved. See each per-sport module for the byte-for-byte migration.
"""

from __future__ import annotations

import warnings
from typing import NamedTuple

import numpy as np
import polars as pl

from sportsdataverse.errors import RatingsConvergenceWarning

__all__ = ["dropped_level_ridge", "id_text", "iterative_opponent_adjust", "opponent_adjusted_ridge"]


_RIDGE_OUTPUT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "team_id": pl.Utf8,
    "off_coef": pl.Float64,
    "def_coef": pl.Float64,
}

_ITER_SCHEMA: dict[str, pl.PolarsDataType] = {
    "team_id": pl.Utf8,
    "adj_off": pl.Float64,
    "adj_def": pl.Float64,
    "adj_net": pl.Float64,
    "raw_off": pl.Float64,
    "raw_def": pl.Float64,
    "games": pl.Int64,
}


def id_text(df: pl.DataFrame, name: str) -> pl.Expr:
    """``df[name]`` as text, through ``Int64`` when it is a float, so ``401.0`` reads ``"401"``, not ``"401.0"``.

    String and integer ids cast straight to text; a non-numeric id (``"A"``) stays as it is.

    Args:
        df: the frame the column belongs to (its dtype picks the route).
        name: the id column.

    Returns:
        A ``Utf8`` expression aliased to ``name``.
    """
    col = pl.col(name)
    # NaN is a float's "missing" too, and a strict Int64 cast refuses it: make it null first
    return (col.fill_nan(None).cast(pl.Int64) if df.schema[name].is_float() else col).cast(pl.Utf8)


#: Fewer rated teams than this and :func:`season_pace` gives the league constant: a frame of one
#: matchup is not a league, and its two teams' own mean says nothing about the season's pace.
_MIN_PACE_TEAMS = 5


def overtime_periods(schedule: pl.DataFrame) -> pl.Expr:
    """Overtimes each scheduled game played, from ESPN's ``status_period`` and ``format_regulation_periods``.

    Args:
        schedule: ESPN schedule rows.

    Returns:
        An ``Int64`` expression aliased to ``ot_periods``: 0 where either column is missing, null or NaN, and
        for a final ESPN filed with period 0. ESPN files 40 of the NBA's 2001-02 overtime games as
        regulation, so those count whole.
    """
    if not {"status_period", "format_regulation_periods"} <= set(schedule.columns):
        return pl.lit(0, dtype=pl.Int64).alias("ot_periods")
    played, regulation = (
        pl.col(c).cast(pl.Int64, strict=False) for c in ("status_period", "format_regulation_periods")
    )
    extra = played - regulation
    return extra.clip(lower_bound=0).fill_null(0).alias("ot_periods")


def regulation_possessions(game_eff: pl.DataFrame, minutes: int) -> pl.DataFrame:
    """``game_eff`` with ``poss`` scaled from the minutes played to a ``minutes``-long regulation game.

    Args:
        game_eff: ``raw_game_efficiency`` rows; without ``ot_periods`` every game counts as regulation.
        minutes: Regulation minutes (40 college and WNBA, 48 NBA). Every overtime is 5 more.

    Returns:
        The same rows with ``poss`` per ``minutes``.
    """
    if "ot_periods" not in game_eff.columns:
        return game_eff
    return game_eff.with_columns(pl.col("poss") * minutes / (minutes + 5 * pl.col("ot_periods")))


def season_pace(ratings: pl.DataFrame, column: str, fallback: float) -> float:
    """The season's average pace over the games behind ``ratings``.

    The mean of ``column`` weighted by ``games``, which is the mean possessions of the rated games themselves:
    an exhibition team's one game counts as one game, and so do the few games of each of college's ~300 rated
    teams outside Division I (a plain mean over teams is 2-3 possessions high there). As-of ratings therefore give
    the average as of their cut: no later game enters.

    Args:
        ratings: One row per team, the whole league as of one date.
        column: The pace column (``adj_tempo`` or ``adj_pace``).
        fallback: The league constant, returned when the frame has no ``games`` or fewer than five teams
            have a game and a finite pace.

    Returns:
        The average pace.
    """
    if "games" not in ratings.columns:
        return fallback
    games = pl.col("games").cast(pl.Float64)
    rated = ratings.filter(pl.col(column).cast(pl.Float64).is_finite() & games.is_finite() & (games > 0))
    if rated.height < _MIN_PACE_TEAMS:
        return fallback
    return float(np.average(rated.get_column(column).to_numpy(), weights=rated.get_column("games").to_numpy()))


def align_team_ids(
    games: pl.DataFrame,
    ratings: pl.DataFrame,
    *,
    label: str,
    cols: tuple[str, ...] = ("home_team_id", "away_team_id"),
) -> pl.DataFrame:
    """``games`` with its team-id columns in the dtype of ``ratings['team_id']``.

    The package schedules carry integer team ids and the ratings frames text ids (or the
    other way round), so a prediction or simulation that joins them is aligned here, at the
    boundary. For the default ``cols``, ESPN's ``home_id`` / ``away_id`` are renamed to the
    canonical names when those are absent. Casts, by the ratings' dtype:

    * text ratings: an integer id becomes text; a float id goes through ``Int64`` first
      (:func:`id_text`), so ``401.0`` reads ``"401"``; a categorical id is read as its text.
    * integer ratings: a text or integer id is cast strictly (``"007"`` reads 7); a float id is
      cast only when every value is whole.
    * an all-null column takes the ratings' dtype.

    Args:
        games: The frame to align (a schedule, a bracket field).
        ratings: A ratings frame with ``team_id``.
        label: The caller's name, for the error message.
        cols: The team-id columns of ``games`` to align.

    Returns:
        ``games`` with every column in ``cols`` in the ratings' dtype.

    Raises:
        ValueError: A column is missing, a canonical id column is null on a row where ESPN's
            ``home_id`` / ``away_id`` has an id, an id does not cast (a non-numeric text id
            against integer ratings, a fractional float id), or no safe cast exists between the
            dtypes.
    """
    if cols == ("home_team_id", "away_team_id"):
        games = _espn_id_names(games, label)
    want = ratings.schema["team_id"]
    exprs = []
    for col in cols:  # column by column: a missing column and a bad cast raise in column order
        if col not in games.columns:
            hint = " (nor ESPN's home_id / away_id)" if col in ("home_team_id", "away_team_id") else ""
            raise ValueError(f"{label}: games has no {col!r} column{hint}")
        expr = _id_cast(games, col, want, label)
        if expr is not None:
            exprs.append(expr)
    try:
        return games.with_columns(exprs) if exprs else games
    except pl.exceptions.InvalidOperationError as err:  # a text id that is not an integer
        raise ValueError(f"{label}: join-key dtype mismatch: a team id does not cast to {want}: {err}") from err


def _espn_id_names(games: pl.DataFrame, label: str) -> pl.DataFrame:
    """``games`` with ESPN's ``home_id`` / ``away_id`` under the canonical names, when those are absent."""
    renames = {"home_id": "home_team_id", "away_id": "away_team_id"}
    for old, new in renames.items():  # a concat can leave canonical nulls beside ESPN's ids, wholly or in part
        if old in games.columns and new in games.columns:
            gap = (games.get_column(new).is_null() & games.get_column(old).is_not_null()).sum()
            if gap:
                raise ValueError(
                    f"{label}: {new!r} is null on {gap} row(s) where {old!r} has an id (all null after a "
                    "concat?): fill it from the other column or drop one of the two"
                )
    return games.rename({o: n for o, n in renames.items() if o in games.columns and n not in games.columns})


def _check_whole_ids(ids: pl.Series, col: str, label: str) -> None:
    """Raise on a fractional float id: an id is a whole number, and a cut one would join as a different team."""
    vals = ids.fill_nan(None).drop_nulls()
    if not (vals == vals.floor()).all():
        raise ValueError(f"{label}: games[{col!r}] has a fractional team id; ids are whole numbers")


def _id_cast(games: pl.DataFrame, col: str, want: pl.DataType, label: str) -> pl.Expr | None:
    """The expression that casts ``games[col]`` to ``want`` (see :func:`align_team_ids`); ``None`` if it already is."""
    have = games.schema[col]
    if have == want:
        return None
    if have.is_float():
        _check_whole_ids(games.get_column(col), col, label)
    if have == pl.Null:
        return pl.col(col).cast(want)
    if want == pl.String:
        if have.is_integer() or have.is_float():
            return id_text(games, col)
        if isinstance(have, (pl.Categorical, pl.Enum)):
            return pl.col(col).cast(pl.String)
    elif want.is_integer():
        if have == pl.String or have.is_integer():
            return pl.col(col).cast(want, strict=True)
        if have.is_float():
            return pl.col(col).fill_nan(None).cast(want, strict=True)
    raise ValueError(f"{label}: join-key dtype mismatch: games[{col!r}] is {have} but ratings['team_id'] is {want}")


def drop_unusable_possession_rows(paired: pl.DataFrame) -> pl.DataFrame:
    """Drop game rows with unusable possessions or missing or non-finite scores.

    ESPN ships the occasional boxscore shell -- a final score with every
    shooting counter zeroed (MBB game ``310573129``, 2011-02-26; WBB game
    ``400768032``, 2015-03-10) -- which makes ``poss`` exactly ``0`` and the
    efficiency ``100 * pts / 0`` an infinity. One such row is enough to take a
    whole season down: :func:`~sportsdataverse._common.ratings.iterative_opponent_adjust`
    centers on the data's own mean, and ``mean([..., inf])`` is ``inf``, so
    every team's fixed point (not just the two teams in that game) converges to
    a non-finite rating. ``raw_o``/``raw_d`` are per-team sums that never touch
    the mean, which is why they stay finite and the failure looks selective.

    The row carries no information -- there is no possession estimate to be had
    from an all-zero box -- so it is dropped from both the efficiency and the
    tempo path, with a warning naming the games.

    A shell on ONE side only is the same defect with a quieter symptom: the
    pairwise average stays positive, so nothing goes infinite, but both teams
    are scored against half the real possessions. WBB 2018 has three such games
    (``400998743``, ``400994687``, ``400998215``) which handed a team an
    efficiency of 272 and, where both boxes were partial, 1452. So a row is
    kept only when BOTH sides' own possession estimates are positive.
    """
    if paired.height == 0:
        return paired
    usable_expr = pl.col("poss").is_not_null() & pl.col("poss").is_finite() & (pl.col("poss") > 0.0)
    for side in ("team_poss", "opp_poss"):
        if side in paired.columns:
            usable_expr = usable_expr & pl.col(side).is_not_null() & pl.col(side).is_finite() & (pl.col(side) > 0.0)
    # A box can carry possession counts before the final score arrives.
    for score in ("pts", "opp_pts"):
        if score in paired.columns:
            usable_expr = usable_expr & pl.col(score).is_finite()
    usable = paired.filter(usable_expr)
    dropped = paired.height - usable.height
    if dropped:
        games = paired.join(usable.select("game_id", "team_id"), on=["game_id", "team_id"], how="anti")[
            "game_id"
        ].unique(maintain_order=True)
        warnings.warn(
            f"raw_game_efficiency: dropped {dropped} team-game row(s) with a non-positive possession "
            f"estimate (empty boxscore) or missing score from {games.len()} game(s): {games.head(10).to_list()}",
            UserWarning,
            stacklevel=3,
        )
    return usable


def opponent_adjusted_ridge(
    plays: pl.DataFrame,
    *,
    off_col: str,
    def_col: str,
    home_col: str,
    resp_col: str,
    lam: float,
    penalize_home: bool | float = False,
    hfa_col: str | None = None,
    weight_col: str | None = None,
    home_prior: float = 0.0,
) -> tuple[pl.DataFrame, float, float]:
    """Ridge-regress ``resp_col`` on offense + defense team indicators + HFA.

    League-agnostic (column names are arguments): builds the full offense/defense-indicator +
    intercept + home design and solves the ridge normal equations ``beta = (X'WX + lam*R)^-1
    X'Wy``. Only team coefficients are penalized; the intercept (and, unless ``penalize_home``,
    the home term) is free. Moved (T7.2) from ``sportsdataverse.nfl.nfl_ratings``. Callers: NFL
    ratings, CFB adjusted EPA (via ``hfa_col``) and basketball team strength (via ``weight_col``);
    ``cfb_ratings`` uses the different :func:`dropped_level_ridge`.

    Args:
        plays: One row per play. Rows with a null ``off_col`` / ``def_col``
            / ``resp_col`` must be filtered by the caller.
        off_col: Column naming the offense (possession) team.
        def_col: Column naming the defense team.
        home_col: Column naming the home team (HFA indicator is
            ``off_col == home_col``).
        resp_col: Numeric response column (e.g. ``epa``).
        lam: Ridge penalty applied to the team coefficients.
        penalize_home: Also penalize the home-field coefficient (default False): True by ``lam``,
            a number by that penalty, pulling it toward ``home_prior``.
        hfa_col: Numeric column used as the home regressor as-is (e.g. CFB's
            ``+1`` home offense / ``0`` neutral site / ``-1`` away), in place
            of the ``off_col == home_col`` indicator, which then goes unused.
            Must not contain nulls (raises ``ValueError``).
        weight_col: Optional per-row weight ``W`` (each finite and > 0, else ``ValueError``): a
            row standing for that many identical rows, with ``resp_col`` their mean, gives the
            uncollapsed fit's coefficients.
        home_prior: The value a penalized home coefficient shrinks toward (default 0; with no
            home contrast it is the returned home coefficient).

    Returns:
        A ``(frame, intercept, home_coef)`` tuple: ``frame`` has one row per
        team (``team_id`` Utf8, ``off_coef`` / ``def_coef`` Float64);
        ``intercept`` is the league baseline; ``home_coef`` the fitted HFA
        in response units. Zero-row frame + ``(0.0, 0.0)`` on empty input.

    Example:
        Quick start (via the NFL public re-export -- its sole adopter today)::

            from sportsdataverse.nfl.nfl_ratings import opponent_adjusted_ridge
            frame, intercept, hfa = opponent_adjusted_ridge(
                plays, off_col="posteam", def_col="defteam",
                home_col="home_team", resp_col="epa", lam=200.0,
            )
            frame.sort("off_coef", descending=True).head()
    """
    if plays.height == 0:
        return pl.DataFrame(schema=_RIDGE_OUTPUT_SCHEMA), 0.0, 0.0
    off = plays[off_col].cast(pl.Utf8)
    dff = plays[def_col].cast(pl.Utf8)
    teams = sorted(set(off.to_list()) | set(dff.to_list()))
    idx = {t: i for i, t in enumerate(teams)}
    n_t, n = len(teams), plays.height
    # columns: [off_0..off_{T-1}, def_0..def_{T-1}, intercept, home]
    p = 2 * n_t + 2
    X = np.zeros((n, p), dtype=float)
    X[np.arange(n), np.array([idx[t] for t in off.to_list()])] = 1.0
    X[np.arange(n), n_t + np.array([idx[t] for t in dff.to_list()])] = 1.0
    X[:, 2 * n_t] = 1.0  # intercept
    if hfa_col is not None:
        if plays[hfa_col].null_count():
            raise ValueError(f"opponent_adjusted_ridge: {hfa_col!r} has nulls; filter or fill them before fitting")
        X[:, 2 * n_t + 1] = plays[hfa_col].cast(pl.Float64).to_numpy()
    else:
        X[:, 2 * n_t + 1] = (off == plays[home_col].cast(pl.Utf8)).to_numpy().astype(float)  # HFA (offense is home)
    P = lam * np.eye(p)
    P[2 * n_t, 2 * n_t] = 0.0  # don't penalize intercept
    P[2 * n_t + 1, 2 * n_t + 1] = lam if penalize_home is True else float(penalize_home)  # False: free HFA
    if np.ptp(X[:, 2 * n_t + 1]) == 0:
        # No home/away contrast (e.g. every game at a neutral site): the term is not
        # identified and an unpenalized zero column makes X'X singular. Fit it at 0.
        X[:, 2 * n_t + 1] = 0.0
        P[2 * n_t + 1, 2 * n_t + 1] = 1.0
    # shift after the contrast check: a constant home column is zeroed, so nothing leaks into the intercept
    y = plays[resp_col].cast(pl.Float64).to_numpy() - home_prior * X[:, 2 * n_t + 1]
    w = np.ones(n) if weight_col is None else plays[weight_col].cast(pl.Float64).fill_null(-1.0).to_numpy()
    if (~np.isfinite(w) | (w <= 0)).any():
        raise ValueError(f"opponent_adjusted_ridge: {weight_col!r} has nulls, NaNs or non-positive weights")
    beta = np.linalg.solve(X.T @ (X * w[:, None]) + P, X.T @ (w * y))
    frame = pl.DataFrame(
        {
            "team_id": teams,
            "off_coef": beta[:n_t].astype(np.float64),
            "def_coef": beta[n_t : 2 * n_t].astype(np.float64),
        }
    )
    return frame, float(beta[2 * n_t]), float(beta[2 * n_t + 1]) + home_prior


def dropped_level_ridge(clean: pl.DataFrame, ridge_lambda: float) -> tuple[pl.DataFrame, pl.DataFrame, float]:
    """Fit the offense/defense ridge on competitive plays -> (offense, defense, intercept).

    ``model.matrix``-style encoding: drops the first factor level per side
    (offense, defense) and fits a standardized :class:`sklearn.linear_model.Ridge`,
    then un-standardizes the coefficients. ``offense``/``defense`` carry one
    row per team **including the reference level**, whose effect is 0 by
    construction so its strength is the intercept; ``intercept`` is the league baseline used
    as the fallback strength for not-yet-seen teams in CFB's walk-forward
    variant. Moved verbatim (T7.2) from
    ``sportsdataverse.cfb.cfb_adjusted_epa._fit_opponent_ridge`` -- a
    genuinely different algorithm from :func:`opponent_adjusted_ridge`
    (dropped reference level + standardized sklearn fit vs. full-dummy
    manual normal equations), kept as its own function rather than forced
    into a false unification.

    Args:
        clean: Competitive-play frame with ``pos_team_id``, ``def_pos_team_id``,
            ``hfa``, ``EPA`` columns (see ``cfb_adjusted_epa._prepare``).
        ridge_lambda: Ridge penalty, PER OBSERVATION -- the sklearn penalty is
            formed as ``alpha = ridge_lambda * n_plays``. Not a glmnet lambda;
            see ``cfb_adjusted_epa._RIDGE_LAMBDA`` for why that mapping matters.

    Returns:
        ``(offense, defense, intercept)``: ``offense`` has ``team_id`` +
        ``adjmodelOff``; ``defense`` has ``team_id`` + ``adjmodelDef``;
        ``intercept`` is the fitted league baseline (float).

    Raises:
        ImportError: If ``scikit-learn`` is not installed.

    Example:
        Quick start::

            from sportsdataverse._common.ratings import dropped_level_ridge
            offense, defense, intercept = dropped_level_ridge(clean, 0.02)
    """
    try:
        from sklearn.linear_model import Ridge
    except ImportError as exc:  # pragma: no cover - optional dep guidance
        raise ImportError(
            "dropped_level_ridge requires scikit-learn. Install it with "
            "`pip install sportsdataverse[models]` (or `pip install scikit-learn`)."
        ) from exc

    off_ids = sorted(clean["pos_team_id"].drop_nulls().unique().to_list())
    def_ids = sorted(clean["def_pos_team_id"].drop_nulls().unique().to_list())
    off_dummy, def_dummy = off_ids[1:], def_ids[1:]

    pos = clean["pos_team_id"].to_numpy()
    dfn = clean["def_pos_team_id"].to_numpy()
    feats = [clean["hfa"].cast(pl.Float64).to_numpy().reshape(-1, 1)]
    feats += [(pos == t).astype(float).reshape(-1, 1) for t in off_dummy]
    feats += [(dfn == t).astype(float).reshape(-1, 1) for t in def_dummy]
    x_mat = np.hstack(feats)
    y = clean["EPA"].cast(pl.Float64).to_numpy()

    # glmnet (1/2n)RSS + lambda/2||b||^2 with internal standardization vs sklearn
    # RSS + alpha||b||^2: standardize X and scale alpha by n. Coefficients won't
    # byte-match glmnet, but the relative team strengths correlate closely.
    mu, sd = x_mat.mean(axis=0), x_mat.std(axis=0)
    sd[sd == 0] = 1.0
    model = Ridge(alpha=ridge_lambda * len(y), fit_intercept=True)
    model.fit((x_mat - mu) / sd, y)
    coef_std = model.coef_ / sd
    intercept = float(model.intercept_ - (coef_std * mu).sum())
    names = ["hfa"] + [f"pos_team_id{t}" for t in off_dummy] + [f"def_pos_team_id{t}" for t in def_dummy]
    coef = dict(zip(names, coef_std, strict=True))
    # The reference level belongs in the OUTPUT even though it has no column in
    # the design matrix: under model.matrix encoding its effect is 0 and lives in
    # the intercept, so its strength is `intercept + 0`. Emitting only the dummy
    # columns silently dropped one team per side from every fit -- and because the
    # season path joins opponent strength with fill_strength=None, that team's
    # opponents got a null adjustment and were filtered out downstream too. Which
    # team it hit was arbitrary: `sorted()` runs on the STRING id, so it is
    # whichever id sorts first lexicographically ("100" < "1005" < "101").
    offense = pl.DataFrame(
        {
            "team_id": off_ids,
            "adjmodelOff": [intercept + (coef[f"pos_team_id{t}"] if t in set(off_dummy) else 0.0) for t in off_ids],
        }
    )
    defense = pl.DataFrame(
        {
            "team_id": def_ids,
            "adjmodelDef": [intercept + (coef[f"def_pos_team_id{t}"] if t in set(def_dummy) else 0.0) for t in def_ids],
        }
    )
    return offense, defense, intercept


class _AdjustmentInputs(NamedTuple):
    """Team and game arrays aligned in first-seen team order."""

    teams: list[str]
    ti: np.ndarray
    oi: np.ndarray
    off: np.ndarray
    dfn: np.ndarray
    loc_o: np.ndarray
    loc_d: np.ndarray
    avg: float
    counts: np.ndarray
    raw_o: np.ndarray
    raw_d: np.ndarray
    w: np.ndarray
    pri_o: np.ndarray
    pri_d: np.ndarray

    def table(self, adj_o: np.ndarray, adj_d: np.ndarray) -> pl.DataFrame:
        """Restore team order and omit raw rates for prior-only teams."""
        return pl.DataFrame(
            {
                "team_id": self.teams,
                "adj_off": adj_o,
                "adj_def": adj_d,
                "adj_net": adj_o - adj_d,
                "raw_off": self.raw_o,
                "raw_def": self.raw_d,
                "games": self.counts.astype(np.int64),
            },
            schema=_ITER_SCHEMA,
        ).with_columns(pl.col("raw_off", "raw_def").fill_nan(None))


class _RatingColumns(NamedTuple):
    """Map the sport-specific column names to the shared adjustment kernel."""

    team: str
    opponent: str
    offense: str
    defense: str
    home: str
    neutral: str


def _adjustment_inputs(
    game_eff: pl.DataFrame,
    columns: _RatingColumns,
    *,
    hfa: float,
    baseline: float | None,
    prior: dict[str, tuple[float, float]] | None,
    prior_weight: float,
) -> _AdjustmentInputs:
    teams = game_eff[columns.team].unique(maintain_order=True).to_list()
    if prior is not None:
        seen = set(teams)
        teams += [t for t in prior if t not in seen]
    index = {t: i for i, t in enumerate(teams)}
    n = len(teams)
    ti = np.array([index[t] for t in game_eff[columns.team].to_list()], dtype=np.int64)
    oi = np.array([index[t] for t in game_eff[columns.opponent].to_list()], dtype=np.int64)
    off = game_eff[columns.offense].to_numpy().astype(float)
    dfn = game_eff[columns.defense].to_numpy().astype(float)
    is_home = game_eff[columns.home].to_numpy()
    neutral = game_eff[columns.neutral].to_numpy()

    half = hfa / 2.0
    loc_o = np.where(neutral, 0.0, np.where(is_home, half, -half))
    loc_d = np.where(neutral, 0.0, np.where(is_home, -half, half))
    avg = float(off.mean()) if baseline is None else float(baseline)

    counts: np.ndarray = np.bincount(ti, minlength=n).astype(float)
    with np.errstate(invalid="ignore", divide="ignore"):  # a prior-only team has no raw rate
        raw_o = np.bincount(ti, weights=off, minlength=n) / counts
        raw_d = np.bincount(ti, weights=dfn, minlength=n) / counts
    # the prior as pseudo-games: w games at avg + dev on each side, for the listed teams only
    w: np.ndarray = np.zeros(n)
    pri_o, pri_d = np.zeros(n), np.zeros(n)
    if prior is not None:
        for t, (do, dd) in prior.items():
            w[index[t]], pri_o[index[t]], pri_d[index[t]] = prior_weight, avg + do, avg + dd
    return _AdjustmentInputs(
        teams=teams,
        ti=ti,
        oi=oi,
        off=off,
        dfn=dfn,
        loc_o=loc_o,
        loc_d=loc_d,
        avg=avg,
        counts=counts,
        raw_o=raw_o,
        raw_d=raw_d,
        w=w,
        pri_o=pri_o,
        pri_d=pri_d,
    )


def _iterate_ratings(inputs: _AdjustmentInputs, max_iter: int, tol: float, label: str) -> tuple[np.ndarray, np.ndarray]:
    """Update both sides from the previous sweep, keeping the original reduction order."""
    ti, oi, avg = inputs.ti, inputs.oi, inputs.avg
    off, dfn, loc_o, loc_d = inputs.off, inputs.dfn, inputs.loc_o, inputs.loc_d
    counts, raw_o, raw_d = inputs.counts, inputs.raw_o, inputs.raw_d
    w, pri_o, pri_d = inputs.w, inputs.pri_o, inputs.pri_d
    n = len(inputs.teams)
    denom = counts + w
    adj_o = np.where(counts > 0, raw_o, pri_o)
    adj_d = np.where(counts > 0, raw_d, pri_d)
    net_step: np.ndarray = np.full(n, np.inf)
    for _ in range(max_iter):
        contrib_o = off - (adj_d[oi] - avg) - loc_o
        contrib_d = dfn - (adj_o[oi] - avg) - loc_d
        new_o = (np.bincount(ti, weights=contrib_o, minlength=n) + w * pri_o) / denom
        new_d = (np.bincount(ti, weights=contrib_d, minlength=n) + w * pri_d) / denom
        delta = max(float(np.abs(new_o - adj_o).max()), float(np.abs(new_d - adj_d).max()))
        with np.errstate(invalid="ignore"):  # an inf rate already warns from the lines above
            net_step = np.abs((new_o - new_d) - (adj_o - adj_d))
        adj_o, adj_d = new_o, new_d
        if delta < tol:
            break
    else:  # the cap came first: warn when adj_net itself has not settled, not for a level-only drift
        # ``~(step < tol)`` also counts a NaN step: a NaN cell poisons every net and never meets tol.
        moving = int((~(net_step < tol)).sum())
        if moving and max_iter > 0:
            finite = net_step[np.isfinite(net_step)]
            largest = f"{float(finite.max()):.3g}" if finite.size else "none finite"
            if finite.size < net_step.size:
                largest += f", {net_step.size - finite.size} non-finite"
            warnings.warn(
                f"iterative_opponent_adjust: adj_net still moving after {max_iter} iterations for {moving}"
                f" of {n} teams (largest last change {largest}, tol {tol:g}); returning"
                " the last iterate" + (f" ({label})" if label else ""),
                RatingsConvergenceWarning,
                stacklevel=3,
            )

    return adj_o, adj_d


def iterative_opponent_adjust(
    game_eff: pl.DataFrame,
    *,
    team_col: str,
    opp_col: str,
    off_col: str,
    def_col: str,
    home_col: str,
    neutral_col: str,
    hfa: float,
    baseline: float | None = None,
    max_iter: int = 100,
    tol: float = 1e-4,
    prior: dict[str, tuple[float, float]] | None = None,
    prior_weight: float = 0.0,
    label: str = "",
) -> pl.DataFrame:
    """Iterative opponent-adjustment fixed point for one group of game rows.

    Initializes ``adj_off = raw_off`` / ``adj_def = raw_def``, then
    repeatedly recomputes each team's rating from its games with the
    opponent's *current* adjusted rating and a home-court adjustment
    removed, until the largest change is below ``tol``. Moved verbatim
    (T7.2) from the identical inner ``_adjust_one_season`` loops in
    ``sportsdataverse.mbb.mbb_team_ratings`` and
    ``sportsdataverse.nba.nba_team_ratings`` (and, via those modules,
    WBB/WNBA) -- the two were byte-identical except for column names and
    where the baseline average comes from, which is why ``baseline`` is
    optional here: pass ``None`` to compute it as the data's own mean
    (MBB's behavior) or an explicit float to use a fitted external
    constant (NBA's behavior). Callers group by season (or whatever the
    per-league unit is) before calling this once per group.

    Args:
        game_eff: One row per (game, team) with ``team_col``, ``opp_col``,
            ``off_col``, ``def_col``, ``home_col`` (boolean), ``neutral_col``
            (boolean). Already restricted to one rating group (e.g. season).
        team_col: Column naming the team.
        opp_col: Column naming the opponent.
        off_col: Column with the team's own-side per-game rate/efficiency.
        def_col: Column with the team's against-side per-game rate/efficiency.
        home_col: Boolean column, True when ``team_col`` is the home side.
        neutral_col: Boolean column, True for a neutral-site game.
        hfa: Home-court/field edge, split ``+-hfa/2``.
        baseline: League-average baseline to adjust and converge toward. If
            ``None`` (default), computed as the data's own ``off_col`` mean.
        max_iter: Maximum fixed-point iterations.
        tol: Convergence tolerance on the largest rating change.
        prior: Optional ``team -> (off_dev, def_dev)``: a preseason prior for each team, as
            deviations from the league average. Each listed team's rating is pulled toward
            ``avg + dev`` as if it had played ``prior_weight`` extra games at exactly that rating,
            so the fixed point shrinks toward the prior instead of trusting a few games. A team
            in ``prior`` with no game yet is returned at its prior (``games`` 0, raw rates null);
            a team not in ``prior`` is not shrunk.
        prior_weight: Pseudo-games of prior per listed team (0 turns the prior off).
        label: Optional context the convergence warning ends with, such as ``"season 2024"``.

    Raises:
        ValueError: If ``game_eff`` is empty and a prior is given without ``baseline`` (the
            league average the prior's deviations are from).

    Warns:
        RatingsConvergenceWarning: If ``max_iter`` iterations end with some team's ``adj_net`` still
            changing by ``tol`` or more; the ratings returned are then the last iterate. A run that
            stops at the cap with only the common level of ``adj_off`` / ``adj_def`` still moving
            (the same shift on every team's two sides, which leaves ``adj_net`` alone) does not
            warn: that level never settles when ``baseline`` differs from the data's own mean. A group
            of teams that plays only itself and splits into two sides (an All-Star game between two
            teams, a knockout bracket) flips its nets every sweep, so it warns for that group's teams;
            a larger count means other teams have not settled either.

    Returns:
        One row per team: ``team_id, adj_off, adj_def, adj_net, raw_off,
        raw_def, games``. Empty input with no prior returns that schema with zero rows.

    Example:
        Quick start::

            from sportsdataverse._common.ratings import iterative_opponent_adjust
            out = iterative_opponent_adjust(
                game_eff, team_col="team_id", opp_col="opp_team_id",
                off_col="off_eff", def_col="def_eff", home_col="is_home",
                neutral_col="neutral_site", hfa=3.0,
            )
    """
    prior = prior if prior and prior_weight > 0 else None
    if game_eff.height == 0 and prior is not None and baseline is None:
        raise ValueError("iterative_opponent_adjust: a prior with no games needs an explicit baseline")
    if game_eff.height == 0 and prior is None:
        return pl.DataFrame(schema=_ITER_SCHEMA)
    columns = _RatingColumns(team_col, opp_col, off_col, def_col, home_col, neutral_col)
    inputs = _adjustment_inputs(game_eff, columns, hfa=hfa, baseline=baseline, prior=prior, prior_weight=prior_weight)
    adj_o, adj_d = _iterate_ratings(inputs, max_iter, tol, label)
    return inputs.table(adj_o, adj_d)
