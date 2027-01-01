"""Basketball opponent-adjustment ledger: each game's share of a team's season AdjEM.

Track B1 of the basketball opponent-adjustment track (pre-registered 2026-11-26), the
MBB / WBB twin of the CFB ``cfb_team_adjustment_ledger``. At the fixed point of
:func:`sportsdataverse.mbb.mbb_team_ratings.adjust_efficiency` a team's season rating
is the plain mean of one term per game::

    game_adj_o  = off_eff - (opp_adj_d - league_avg) - home_o
    game_adj_d  = def_eff - (opp_adj_o - league_avg) - home_d
    game_adj_em = game_adj_o - game_adj_d
                = (off_eff - def_eff) + opp_adj_em - home_term

so ``contribution_* = game_adj_* / games`` sums over a team's games to its
``adj_o`` / ``adj_d`` / ``adj_em`` exactly (to the solver's tolerance, 1e-12 here).

``loo_influence`` is how far the team's season AdjEM would move without the game
(``adj_em`` minus the AdjEM of a rerun without it). It comes from a second, independent
route: AdjEM alone solves a graph-Laplacian system (one equation per team, the home edge
and the box margins on the right-hand side, the league mean dropping out). Dropping a
game takes one edge out of that graph, a rank-one change, so each leave-one-game-out
rerun is a Sherman-Morrison update of the Laplacian's pseudo-inverse (a full solve for a
game whose removal splits the graph), not a fixed-point run.
The test suite gates both routes against each other on the 2024-25 men's season.

The ratings are the no-prior season ratings (``adj_o`` / ``adj_d`` / ``adj_em`` of
:func:`~sportsdataverse.mbb.mbb_team_ratings.mbb_team_ratings`), solved to 1e-12 rather
than the 1e-4 those ratings stop at; the two differ by at most about 4e-4 AdjEM.
"""

from __future__ import annotations

import numpy as np
import numpy.typing as _npt
import pandas as pd
import polars as pl
from scipy.sparse import coo_matrix
from scipy.sparse.csgraph import connected_components

from sportsdataverse.mbb.mbb_prediction_constants import get_constants
from sportsdataverse.mbb.mbb_team_ratings import (
    _league_loaders,
    _normalize_schedule,
    adjust_efficiency,
    raw_game_efficiency,
)

#: One row per (season, game, team) of :func:`adjustment_ledger`.
LEDGER_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64(),
    "game_id": pl.Utf8(),
    "date": pl.Date(),
    "team_id": pl.Utf8(),
    "opp_team_id": pl.Utf8(),
    "is_home": pl.Boolean(),
    "neutral_site": pl.Boolean(),
    "poss": pl.Float64(),
    "off_eff": pl.Float64(),
    "def_eff": pl.Float64(),
    "league_avg": pl.Float64(),
    "home_term": pl.Float64(),
    "opp_adj_o": pl.Float64(),
    "opp_adj_d": pl.Float64(),
    "opp_adj_em": pl.Float64(),
    "game_adj_o": pl.Float64(),
    "game_adj_d": pl.Float64(),
    "game_adj_em": pl.Float64(),
    "games": pl.Int64(),
    "weight": pl.Float64(),
    "contribution_o": pl.Float64(),
    "contribution_d": pl.Float64(),
    "contribution_em": pl.Float64(),
    "adj_o": pl.Float64(),
    "adj_d": pl.Float64(),
    "adj_em": pl.Float64(),
    "loo_influence": pl.Float64(),
}


def laplacian_adj_em(team: np.ndarray, opp: np.ndarray, margin: np.ndarray, n: int) -> tuple[np.ndarray, np.ndarray]:
    """AdjEM of every team from the graph-Laplacian form of the fixed point.

    With ``margin = off_eff - def_eff - home_term`` per (game, team) row, the fixed
    point ``adj_em_t = mean(margin + adj_em_opp)`` is ``L @ adj_em = b`` with ``L`` the
    schedule graph's Laplacian (games per team on the diagonal, minus games against each
    opponent off it) and ``b`` each team's summed margins. ``L`` is singular once per
    connected group of teams; each group's level is pinned at a games-weighted mean of zero,
    where the fixed point leaves it when every game has its two mirrored rows (a group that
    splits into two sides, such as two teams that only played each other, makes the fixed point
    oscillate; this route still returns the pinned solution).

    Args:
        team: Row team index (0..n-1).
        opp: Row opponent index.
        margin: ``off_eff - def_eff - home_term`` per row.
        n: Number of teams.

    Returns:
        ``(adj_em, played)``: AdjEM per team, and a mask of the teams with a game
        (a team with none gets 0 and ``played`` False).
    """
    deg: np.ndarray = np.bincount(team, minlength=n).astype(float)
    played = deg > 0
    lap = np.zeros((n, n))
    np.add.at(lap, (team, team), 1.0)
    np.add.at(lap, (team, opp), -1.0)
    rhs = np.bincount(team, weights=margin, minlength=n)
    adjacency = coo_matrix((np.ones(team.size), (team, opp)), shape=(n, n))
    _, label = connected_components(adjacency, directed=False)
    for c in np.unique(label[played]):
        d = np.where(label == c, deg, 0.0)
        lap += np.outer(d, d)  # pins the group's games-weighted mean at 0
    idle = np.flatnonzero(~played)
    lap[idle, idle] = 1.0
    return np.linalg.solve(lap, rhs), played


def _loo_influence(sub: pl.DataFrame) -> _npt.NDArray[np.float64]:
    """AdjEM minus AdjEM without each game, in input row order. A team's sole game stays NaN."""
    teams = sorted(set(sub["team_id"].to_list()) | set(sub["opp_team_id"].to_list()))
    index = {t: i for i, t in enumerate(teams)}
    ti = np.array([index[t] for t in sub["team_id"].to_list()], dtype=np.int64)
    oi = np.array([index[t] for t in sub["opp_team_id"].to_list()], dtype=np.int64)
    margin = sub["off_eff"].to_numpy() - sub["def_eff"].to_numpy() - sub["home_term"].to_numpy()
    n = len(teams)
    full, _ = laplacian_adj_em(ti, oi, margin, n)
    deg: np.ndarray = np.bincount(ti, minlength=n).astype(float)
    lap = np.zeros((n, n))
    np.add.at(lap, (ti, ti), 1.0)
    np.add.at(lap, (ti, oi), -1.0)
    rhs = np.bincount(ti, weights=margin, minlength=n)
    _, label = connected_components(coo_matrix((np.ones(ti.size), (ti, oi)), shape=(n, n)), directed=False)
    pinv = np.linalg.pinv(lap)
    base = pinv @ rhs
    gid = sub["game_id"].to_numpy()
    out: _npt.NDArray[np.float64] = np.full(sub.height, np.nan, dtype=np.float64)
    order = np.argsort(gid, kind="stable")
    starts = np.flatnonzero(np.r_[True, gid[order][1:] != gid[order][:-1]])
    for rows in np.split(order, starts[1:]):
        a, b = rows  # two mirrored rows per game (_check_two_sided)
        i, j = ti[a], ti[b]
        # Dropping the game takes one edge out of the Laplacian: L' = L - u u^T, u = e_i - e_j.
        # Sherman-Morrison on the pseudo-inverse holds while the edge is not a bridge.
        w = pinv[:, i] - pinv[:, j]
        denom = 1.0 - (w[i] - w[j])
        d_new = deg.copy()
        d_new[i] -= 1.0
        d_new[j] -= 1.0
        comp = label == label[i]
        if denom < 1e-9:  # a bridge: the game is the only link between two parts of the graph
            if min(deg[i], deg[j]) == 1:
                # A team's only game. Its edge cancels out of every other team's equation (its
                # margin is the mirror of the other side's), so the rest of the solution only
                # re-levels; the lone team has no rating left.
                # (Two teams that only played each other leave nothing to re-level: both stay NaN.)
                if d_new[comp].sum() > 0:
                    shift = (d_new[comp] @ full[comp]) / d_new[comp].sum()
                    eligible = rows[d_new[ti[rows]] > 0]
                    out[eligible] = shift
                continue
            keep = gid != gid[a]
            v, played = laplacian_adj_em(ti[keep], oi[keep], margin[keep], n)
            out[rows] = np.where(played[ti[rows]], full[ti[rows]] - v[ti[rows]], np.nan)
            continue
        r_new = rhs.copy()
        r_new[i] -= margin[a]
        r_new[j] -= margin[b]
        v = base - margin[a] * pinv[:, i] - margin[b] * pinv[:, j] + w * (w @ r_new) / denom
        v = v - (d_new[comp] @ v[comp]) / d_new[comp].sum()  # the fixed point's level: weighted mean 0
        out[a], out[b] = full[i] - v[i], full[j] - v[j]
    return out


def _check_two_sided(game_eff: pl.DataFrame) -> None:
    """Raise unless every game has two mirrored rows, the shape the decomposition needs.

    Each ``(season, game_id)`` must have exactly two rows whose ``team_id`` / ``opp_team_id``
    swap, whose ``off_eff`` is the other row's ``def_eff``, that agree on ``neutral_site``, and,
    off a neutral court, exactly one ``is_home`` row, with no null or non-finite value in those
    columns. A one-sided or mislabeled game does not
    break the solver loudly: it shifts every rating and the per-game terms stop adding up.
    """
    keys = ["season", "game_id"]
    # Reject repeated team entries before a self-join can multiply the bad rows.
    if game_eff.select(*keys, "team_id").is_duplicated().any():
        raise ValueError("adjustment_ledger: duplicate game-team entries are not two mirrored rows")
    pairs = game_eff.join(
        game_eff.select(
            *keys,
            pl.col("team_id").alias("opp_team_id"),
            pl.col("opp_team_id").alias("team_id"),
            pl.col("def_eff").alias("mirror_def_eff"),
            pl.col("is_home").alias("mirror_is_home"),
            pl.col("neutral_site").alias("mirror_neutral"),
        ),
        on=[*keys, "team_id", "opp_team_id"],
        how="left",
    ).with_columns(pl.len().over(keys).alias("rows"))
    bad = pairs.filter(
        pl.any_horizontal(pl.col("is_home", "neutral_site", "off_eff", "def_eff").is_null())
        | ~pl.col("off_eff").is_finite()
        | ~pl.col("def_eff").is_finite()
        | (pl.col("rows") != 2)
        | pl.col("mirror_def_eff").is_null()
        | ((pl.col("off_eff") - pl.col("mirror_def_eff")).abs() > 1e-9)
        | (pl.col("neutral_site") != pl.col("mirror_neutral"))
        | (~pl.col("neutral_site") & (pl.col("is_home") == pl.col("mirror_is_home")))
    )
    if bad.height:
        games = bad.get_column("game_id").unique().sort().head(5).to_list()
        raise ValueError(
            f"adjustment_ledger: {bad.get_column('game_id').n_unique()} game(s) are not two mirrored rows"
            f" (one row each side, off_eff = the other's def_eff, one home side off a neutral court, no"
            f" null or non-finite value),"
            f" e.g. {games}"
        )


def _check_no_isolated_pairs(game_eff: pl.DataFrame) -> None:
    """Raise if two teams played only each other in a season: their fixed point never settles.

    Their two ratings swap sides every iteration (an early-season slate can hold such a pair),
    so no number of iterations makes the per-game terms add up.
    """
    opps = game_eff.group_by("season", "team_id").agg(
        pl.col("opp_team_id").n_unique().alias("k"), pl.col("opp_team_id").first()
    )
    single = opps.filter(pl.col("k") == 1)
    lone = single.join(
        single.select("season", pl.col("team_id").alias("opp_team_id"), pl.col("opp_team_id").alias("team_id")),
        on=["season", "team_id", "opp_team_id"],
        how="semi",
    )
    if lone.height:
        pairs = lone.filter(pl.col("team_id") < pl.col("opp_team_id")).select("season", "team_id", "opp_team_id")
        raise ValueError(
            f"adjustment_ledger: {lone.height // 2} pair(s) of teams played only each other, which the opponent"
            f" adjustment cannot rate (drop their games), e.g. (season, team, opponent) {pairs.head(5).rows()}"
        )


def main_schedule_group(game_eff: pl.DataFrame) -> pl.DataFrame:
    """Each season's games among its largest group of teams linked by the schedule.

    Teams with no chain of games to the rest (a few small schools in a full season, most of the field
    in its first days) have no rating on the same scale, and :func:`adjustment_ledger` refuses a
    season that holds them. A game always lies inside one group, so the teams kept keep all of theirs.

    Args:
        game_eff: Output of :func:`~sportsdataverse.mbb.mbb_team_ratings.raw_game_efficiency`.

    Returns:
        ``game_eff`` without the rows of the smaller groups, in its original order. Groups of equal
        size are broken by the lowest ``team_id``.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_adjustment_ledger import adjustment_ledger, main_schedule_group
            from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency
            ledger = adjustment_ledger(main_schedule_group(raw_game_efficiency(sched, box)))
    """
    keep = []
    for (season,), sub in game_eff.group_by("season", maintain_order=True):
        teams = pl.concat([sub.get_column("team_id"), sub.get_column("opp_team_id")]).unique().sort()
        index = {t: i for i, t in enumerate(teams)}
        i = np.array([index[t] for t in sub.get_column("team_id")])
        j = np.array([index[t] for t in sub.get_column("opp_team_id")])
        n = len(index)
        _, label = connected_components(coo_matrix((np.ones(len(i)), (i, j)), shape=(n, n)), directed=False)
        # labels run in order of each group's lowest team, so argmax breaks a tie by team_id
        main = label == np.bincount(label).argmax()
        keep.append(pl.DataFrame({"season": [season] * int(main.sum()), "team_id": teams.filter(pl.Series(main))}))
    if not keep:
        return game_eff
    members = pl.concat(keep).with_columns(pl.col("season").cast(game_eff.schema["season"]))
    return game_eff.join(members, on=["season", "team_id"], how="semi", maintain_order="left")


def adjustment_ledger(
    game_eff: pl.DataFrame,
    *,
    league: str = "mens",
    tol: float = 1e-12,
    max_iter: int = 20000,
    loo: bool = True,
) -> pl.DataFrame:
    """Per (game, team): the game's term in the team's season AdjO / AdjD / AdjEM.

    Each season is solved on its own with
    :func:`~sportsdataverse.mbb.mbb_team_ratings.adjust_efficiency` (no prior) at
    ``tol``; the per-game terms are then read at that fixed point (see the module
    docstring for the formulas), so per team ``sum(contribution_em) == adj_em``.

    Args:
        game_eff: Output of :func:`~sportsdataverse.mbb.mbb_team_ratings.raw_game_efficiency`.
        league: ``"mens"`` / ``"womens"`` -- selects the home-court constant.
        tol: Convergence tolerance of the season solve (the sums hold to about this).
        max_iter: Iteration cap of the season solve.
        loo: Fill ``loo_influence`` (one rank-one update per game; about 4 s for a full
            men's season). ``False`` leaves it null.

    Raises:
        ValueError: A game is not two mirrored rows (see :func:`_check_two_sided`), two teams
            played only each other, or a season's contributions miss its AdjO / AdjD / AdjEM by
            1e-6 or more (the solve did not settle).

    Returns:
        One row per (season, game_id, team_id) in :data:`LEDGER_SCHEMA`. ``home_term`` is
        the home edge on the net (``+hfa`` home, ``-hfa`` away, 0 neutral), split
        ``+-hfa/2`` between the offense and defense terms. ``weight`` is ``1 / games``.
        ``loo_influence`` is null for a team whose only game it is. Where removing a game would
        leave two teams that only played each other, their influence is read from the pinned
        solution (:func:`laplacian_adj_em`), which a fixed-point rerun cannot reach. Empty input
        returns the schema with zero rows.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_adjustment_ledger import adjustment_ledger
            from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency
            ledger = adjustment_ledger(raw_game_efficiency(sched, box))
    """
    if game_eff.height == 0:
        return pl.DataFrame(schema=LEDGER_SCHEMA)
    _check_two_sided(game_eff)
    _check_no_isolated_pairs(game_eff)
    hfa = get_constants(league).rating_edge
    frames = []
    for season in game_eff.get_column("season").unique().sort().to_list():
        sub = game_eff.filter(pl.col("season") == season)
        avg = float(sub.get_column("off_eff").mean())
        rated = adjust_efficiency(sub, league=league, tol=tol, max_iter=max_iter).select(
            "team_id", "adj_o", "adj_d", "adj_em", "games"
        )
        opp = rated.select(
            pl.col("team_id").alias("opp_team_id"),
            pl.col("adj_o").alias("opp_adj_o"),
            pl.col("adj_d").alias("opp_adj_d"),
            pl.col("adj_em").alias("opp_adj_em"),
        )
        half = pl.when(pl.col("neutral_site")).then(0.0).when(pl.col("is_home")).then(hfa / 2).otherwise(-hfa / 2)
        led = (
            sub.join(opp, on="opp_team_id", how="left", validate="m:1")
            .join(rated, on="team_id", how="left", validate="m:1")
            .with_columns(league_avg=pl.lit(avg), home_term=2.0 * half)
            .with_columns(
                game_adj_o=pl.col("off_eff") - (pl.col("opp_adj_d") - avg) - pl.col("home_term") / 2,
                game_adj_d=pl.col("def_eff") - (pl.col("opp_adj_o") - avg) + pl.col("home_term") / 2,
                weight=1.0 / pl.col("games"),
            )
            .with_columns(game_adj_em=pl.col("game_adj_o") - pl.col("game_adj_d"))
            .with_columns(
                (pl.col(f"game_adj_{s}") * pl.col("weight")).alias(f"contribution_{s}") for s in ("o", "d", "em")
            )
        )
        # The decomposition holds only at the fixed point: a solve that stopped short (or input
        # the checks above missed) would publish terms that do not add up, so refuse it.
        # adj_o / adj_d are checked too: a season split into separate groups with different
        # efficiency levels settles AdjEM but leaves the offense / defense level swinging.
        # A NaN residual counts as a miss (polars' max skips NaN).
        residual = led.group_by("team_id").agg(
            (pl.col(f"contribution_{x}").sum() - pl.col(f"adj_{x}").first()).abs().alias(x) for x in ("o", "d", "em")
        )
        worst = residual.select(pl.max_horizontal(pl.col("o", "d", "em").fill_nan(np.inf))).to_series().max()
        if worst is None or not worst < 1e-6:
            raise ValueError(
                f"adjustment_ledger: season {season} contributions miss the season AdjO / AdjD / AdjEM by"
                f" {worst} (limit 1e-6): the solve did not settle. Raise max_iter for a slowly mixing schedule;"
                f" a season split into separate groups of teams, or a group that splits into two sides, never settles"
            )
        led = led.with_columns(
            loo_influence=pl.Series(_loo_influence(led)).fill_nan(None) if loo else pl.lit(None, dtype=pl.Float64)
        )
        frames.append(led.select(list(LEDGER_SCHEMA)).cast(LEDGER_SCHEMA))
    return pl.concat(frames).sort("season", "team_id", "date", "game_id")


def _season_team_names(schedule: pl.DataFrame) -> pl.DataFrame:
    """One display name per (season, team_id): the one on the team's latest game that has one."""
    sides = [
        schedule.select(
            pl.col("season").cast(pl.Int64),
            pl.col("date"),
            pl.col("game_id").cast(pl.Int64),
            pl.col(f"{side}_team_id").cast(pl.Int64).cast(pl.Utf8).alias("team_id"),
            pl.col(f"{side}_display_name").cast(pl.Utf8).alias("team"),
        )
        for side in ("home", "away")
    ]
    return (
        pl.concat(sides)
        .drop_nulls(["team_id", "team"])
        .sort("date", "game_id", nulls_last=False)
        .unique(["season", "team_id"], keep="last", maintain_order=True)
        .select("season", "team_id", "team")
    )


def mbb_adjustment_ledger(
    seasons: int | list[int],
    *,
    league: str = "mens",
    loo: bool = True,
    main_group: bool = False,
    team_names: bool = False,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Load a season's schedule and team box and build its :func:`adjustment_ledger`.

    Args:
        seasons: A season (e.g. ``2025`` = 2024-25) or list of seasons.
        league: ``"mens"`` / ``"womens"``.
        loo: Fill ``loo_influence`` (a few seconds per men's season).
        main_group: Rate only each season's main schedule group (:func:`main_schedule_group`). Some
            seasons hold a few teams with no schedule link to the rest and raise without it.
        team_names: Append the display names ``team`` and ``opponent`` from the schedule.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        One row per (season, game_id, team_id) in :data:`LEDGER_SCHEMA`, plus ``team`` and
        ``opponent`` with ``team_names=True`` (null where the schedule has no name).

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_adjustment_ledger import mbb_adjustment_ledger
            ledger = mbb_adjustment_ledger(2025, team_names=True)
            ledger.filter(pl.col("team_id") == "248").sort("loo_influence")

        The published tables, already built::

            from sportsdataverse.mbb import load_mbb_team_adjustment_ledger
            ledger = load_mbb_team_adjustment_ledger(2025)
    """
    seasons_list = [seasons] if isinstance(seasons, int) else list(seasons)
    load_schedule, load_team_box = _league_loaders(league)
    schedule = _normalize_schedule(load_schedule(seasons_list))
    eff = raw_game_efficiency(schedule, load_team_box(seasons_list))
    if main_group:
        eff = main_schedule_group(eff)
    out = adjustment_ledger(eff, league=league, loo=loo)
    if team_names:
        names = _season_team_names(schedule)
        out = out.join(names, on=["season", "team_id"], how="left", validate="m:1").join(
            names.rename({"team_id": "opp_team_id", "team": "opponent"}),
            on=["season", "opp_team_id"],
            how="left",
            validate="m:1",
        )
    return out.to_pandas() if return_as_pandas else out


__all__ = ["LEDGER_SCHEMA", "adjustment_ledger", "laplacian_adj_em", "main_schedule_group", "mbb_adjustment_ledger"]
