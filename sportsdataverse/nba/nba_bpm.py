"""Faithful BPM 2.0 (Box Plus/Minus) — published-coefficient box-score player value."""

from __future__ import annotations

from typing import Literal as _Literal
from typing import overload as _overload

import pandas as _pd
import polars as pl

from sportsdataverse._common.possessions import PRO_FT_POSSESSION_WEIGHT, TS_FT_WEIGHT
from sportsdataverse.nba.nba_box_logs import box_features
from sportsdataverse.nba.nba_model_validation import RatingsFit

# Published BPM 2.0 coefficients.
# position-varying cols are (pos1_PG, pos5_C); *_role cols are (role1_Creator, role5_Receiver).
BPM2_COEFFICIENTS: dict[str, dict[str, tuple[float, float]]] = {
    "base": {
        "pts": (0.860, 0.860),
        "fg3m": (0.389, 0.389),
        "ast": (0.580, 1.034),
        "tov": (-0.964, -0.964),
        "orb": (0.613, 0.181),
        "drb": (0.116, 0.181),
        "stl": (1.369, 1.008),
        "blk": (1.327, 0.703),
        "pf": (-0.367, -0.367),
        "fga_role": (-0.560, -0.780),
        "fta_role": (-0.246, -0.343),
    },
    "offense": {
        "pts": (0.605, 0.605),
        "fg3m": (0.477, 0.477),
        "ast": (0.476, 0.476),
        "tov": (-0.579, -0.882),
        "orb": (0.606, 0.422),
        "drb": (-0.112, 0.103),
        "stl": (0.177, 0.294),
        "blk": (0.725, 0.097),
        "pf": (-0.439, -0.439),
        "fga_role": (-0.330, -0.472),
        "fta_role": (-0.145, -0.208),
    },
}
# position regression on % of team stats (min-weighted); blended with 50 min listed position
BPM2_POSITION_REG: dict[str, float] = {
    "intercept": 2.130,
    "pct_trb": 8.668,
    "pct_stl": -2.486,
    "pct_pf": 0.992,
    "pct_ast": -3.536,
    "pct_blk": 1.667,
}
# offensive-role regression on % of team AST + % of team threshold-points
BPM2_ROLE_REG: dict[str, float] = {"intercept": 6.00, "pct_ast": -6.642, "pct_threshold_pts": -8.544}

# baseline pts per adjusted (true) shot attempt used by the shooting-context step
# (calibrated to reproduce the B-Ref 2016-17 LeBron worked example 34.9 -> 30.4)
SHOOTING_BASELINE: float = 1.00
# shooting-efficiency threshold: 0.33 pts/TSA below team average (offensive-role "threshold points")
THRESHOLD_MARGIN: float = 0.33
_LISTED_BLEND_MIN: float = 50.0  # 50 minutes of listed position blended into the estimate

#: Canonical per-player output schema shared by both granularity modes of :func:`nba_bpm`
#: (``"game"`` mode additionally prefixes a ``game_id`` column).
_BPM_SEASON_SCHEMA: dict[str, type] = {
    "player_id": pl.Int64,
    "obpm": pl.Float64,
    "dbpm": pl.Float64,
    "bpm": pl.Float64,
    "min": pl.Float64,
    "gp": pl.Int64,
}

_VALID_BPM_GRANULARITY: tuple[str, str] = ("season", "game")


def _clamp(expr: pl.Expr, lo: float = 1.0, hi: float = 5.0) -> pl.Expr:
    return expr.clip(lo, hi)


def _estimate_position(shares: pl.DataFrame, listed: pl.DataFrame) -> pl.DataFrame:
    """Estimate each player's position (1-5) from % of team stats, blended with 50 min of
    listed position, then recursively shifted so the minute-weighted team mean is 3.0, clamped.

    Args:
        shares: player_id, team_id, min, and pct_trb/pct_stl/pct_pf/pct_ast/pct_blk (min-weighted
            % of team totals).
        listed: player_id, position_num (from ``nba_player_positions``).

    Returns:
        Frame player_id, position_num (Float64, in [1,5]).
    """
    c = BPM2_POSITION_REG
    raw = (
        shares.join(listed, on="player_id", how="left")
        .with_columns(pl.col("position_num").fill_null(3.0))
        .with_columns(
            (
                c["intercept"]
                + c["pct_trb"] * pl.col("pct_trb")
                + c["pct_stl"] * pl.col("pct_stl")
                + c["pct_pf"] * pl.col("pct_pf")
                + c["pct_ast"] * pl.col("pct_ast")
                + c["pct_blk"] * pl.col("pct_blk")
            ).alias("reg_pos")
        )
        .with_columns(
            # blend regression with 50 min of listed position (min-weighted)
            (
                (pl.col("reg_pos") * pl.col("min") + pl.col("position_num") * _LISTED_BLEND_MIN)
                / (pl.col("min") + _LISTED_BLEND_MIN)
            ).alias("blended")
        )
    )
    # recursive team-sum-to-3.0 with clamping (iterate: shift by team-mean deviation, clamp)
    return _recursive_team_center(raw, "blended", "position_num", target=3.0)


def _recursive_team_center(df: pl.DataFrame, col: str, out: str, *, target: float, iters: int = 100) -> pl.DataFrame:
    """Add a per-team constant so the min-weighted team mean of ``col`` equals ``target``,
    re-clamping to [1,5] each pass (recursive because clamping perturbs the mean).

    Exits early when the max per-team absolute deviation of the min-weighted mean from ``target``
    is below 1e-9.  If the roster geometry makes the constraint infeasible (e.g. four of five
    players are true 5.0 centers), the iteration converges to the closest feasible point without
    raising — this mirrors B-Ref's own algorithm behavior.
    """
    work = df.select(["player_id", "team_id", "min", col]).rename({col: "_v"})
    for _ in range(iters):
        team_mean = work.group_by("team_id").agg(
            ((pl.col("_v") * pl.col("min")).sum() / pl.col("min").sum()).alias("_m")
        )
        # early-exit: if every team's weighted mean is already at target, stop before mutating
        max_dev = (team_mean["_m"] - target).abs().max()
        if max_dev is not None and max_dev < 1e-9:
            break
        work = (
            work.join(team_mean, on="team_id").with_columns(_clamp(pl.col("_v") + (target - pl.col("_m")))).drop("_m")
        )
    return work.select("player_id", pl.col("_v").alias(out))


def _estimate_role(shares: pl.DataFrame) -> pl.DataFrame:
    """Estimate offensive role (1 Creator .. 5 Receiver) from % of team AST + threshold points, clamped.

    Args:
        shares: player_id, pct_ast, pct_threshold_pts.

    Returns:
        Frame player_id, role_num (Float64, in [1,5]).
    """
    c = BPM2_ROLE_REG
    return shares.select(
        "player_id",
        _clamp(
            c["intercept"] + c["pct_ast"] * pl.col("pct_ast") + c["pct_threshold_pts"] * pl.col("pct_threshold_pts")
        ).alias("role_num"),
    )


# ---------------------------------------------------------------------------
# Raw BPM computation (Task 3) — position/role-interpolated coefficients
# ---------------------------------------------------------------------------

_POS_STATS = ["pts", "fg3m", "ast", "tov", "orb", "drb", "stl", "blk", "pf"]


def _interp(pair: tuple[float, float], scale: float) -> float:
    """Interpolate a (value_at_1, value_at_5) coefficient pair at ``scale`` in [1,5].

    Args:
        pair: ``(lo, hi)`` — coefficient value at position/role 1 and 5 respectively.
        scale: Player's position (1–5) or role (1–5) value at which to interpolate.

    Returns:
        Linearly interpolated coefficient.
    """
    lo, hi = pair
    return lo + (hi - lo) * (scale - 1.0) / 4.0


def _bpm_from_table(
    feats: pl.DataFrame,
    table: dict[str, tuple[float, float]],
    positions: pl.DataFrame,
    roles: pl.DataFrame,
    out: str,
) -> pl.DataFrame:
    """Compute one BPM component (offense or base total) for each player.

    Each position-varying stat coefficient is interpolated at the player's ``position_num``;
    the role-varying ``fga_role``/``fta_role`` coefficients are interpolated at ``role_num``.

    Args:
        feats: per-player per-100 stats (must include ``player_id``, all ``_POS_STATS``,
            ``fga``, ``fta``; ``pts`` must be shooting-context-adjusted already).
        table: one of the ``BPM2_COEFFICIENTS`` sub-dicts (``"base"`` or ``"offense"``).
        positions: player_id, position_num.
        roles: player_id, role_num.
        out: name of the output column.

    Returns:
        Frame with ``player_id`` and ``out`` (Float64).
    """
    j = (
        feats.join(positions, on="player_id", how="left")
        .join(roles, on="player_id", how="left")
        .with_columns(
            pl.col("position_num").fill_null(3.0),
            pl.col("role_num").fill_null(3.0),
        )
    )

    def _contrib(row_pos: float, row_role: float, r: dict[str, object]) -> float:
        total = 0.0
        for s in _POS_STATS:
            total += _interp(table[s], row_pos) * float(r[s])  # type: ignore[arg-type]
        total += _interp(table["fga_role"], row_role) * float(r["fga"])  # type: ignore[arg-type]
        total += _interp(table["fta_role"], row_role) * float(r["fta"])  # type: ignore[arg-type]
        return total

    vals = [_contrib(float(row["position_num"]), float(row["role_num"]), row) for row in j.iter_rows(named=True)]
    return j.select("player_id").with_columns(pl.Series(out, vals, dtype=pl.Float64))


def _raw_bpm(feats: pl.DataFrame, positions: pl.DataFrame, roles: pl.DataFrame) -> pl.DataFrame:
    """Raw (pre-team-adjustment) OBPM + total BPM from per-100 features + position/role.

    ``feats`` must carry shooting-context-adjusted ``pts`` and the other per-100 stats in
    ``_POS_STATS`` + ``fga``/``fta``. Returns ``player_id``, ``raw_obpm``, ``raw_bpm``.

    Args:
        feats: per-player per-100 stats (``player_id``, ``pts`` already adjusted, ``fg3m``,
            ``ast``, ``tov``, ``orb``, ``drb``, ``stl``, ``blk``, ``pf``, ``fga``, ``fta``).
        positions: player_id, position_num (Float64, [1,5]) from ``_estimate_position``.
        roles: player_id, role_num (Float64, [1,5]) from ``_estimate_role``.

    Returns:
        Frame with ``player_id``, ``raw_obpm`` (Float64), ``raw_bpm`` (Float64).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba.nba_bpm import _raw_bpm

            feats = pl.DataFrame({
                "player_id": [23], "pts": [30.4], "fg3m": [2.2], "ast": [11.5],
                "tov": [5.4], "orb": [1.7], "drb": [9.7], "stl": [1.6],
                "blk": [0.8], "pf": [2.4], "fga": [24.0], "fta": [9.5],
            })
            positions = pl.DataFrame({"player_id": [23], "position_num": [2.30]})
            roles = pl.DataFrame({"player_id": [23], "role_num": [1.0]})
            out = _raw_bpm(feats, positions, roles)
            print(out["raw_bpm"][0])   # ≈ 18.7

        See Also:
            * `Basketball-Reference BPM 2.0`_ — published coefficient table and methodology
            * `hoopR`_ — R companion package

        .. _Basketball-Reference BPM 2.0: https://www.basketball-reference.com/about/bpm2.html
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    total = _bpm_from_table(feats, BPM2_COEFFICIENTS["base"], positions, roles, "raw_bpm")
    off = _bpm_from_table(feats, BPM2_COEFFICIENTS["offense"], positions, roles, "raw_obpm")
    return total.join(off, on="player_id")


# ---------------------------------------------------------------------------
# Task 4: team shares, team adjustment, shooting-context, and public nba_bpm
# ---------------------------------------------------------------------------


def _team_shares(player_logs: pl.DataFrame, team_logs: pl.DataFrame) -> pl.DataFrame:
    """Per-player % of team TRB/STL/PF/AST/BLK + threshold-points share (min-weighted totals).

    Args:
        player_logs: Per-player-per-game box lines with ``player_id``, ``team_id``, ``min``,
            ``reb``, ``stl``, ``pf``, ``ast``, ``blk``, ``pts``, ``fga``, ``fta``.
        team_logs: Per-team-per-game lines with ``team_id``, ``reb``, ``stl``, ``pf``,
            ``ast``, ``blk``, ``pts``, ``fga``, ``fta``.

    Returns:
        Frame with ``player_id``, ``team_id``, ``min``, ``pct_trb``, ``pct_stl``,
        ``pct_pf``, ``pct_ast``, ``pct_blk``, ``pct_threshold_pts``.
    """
    pl_agg = player_logs.group_by("player_id").agg(
        pl.col("team_id").first(),
        pl.col("min").sum().alias("min"),
        *[pl.col(s).sum().alias(s) for s in ["reb", "stl", "pf", "ast", "blk", "pts", "fga", "fta"]],
    )
    team_tot = team_logs.group_by("team_id").agg(
        *[pl.col(s).sum().alias(f"team_{s}") for s in ["reb", "stl", "pf", "ast", "blk", "pts", "fga", "fta"]]
    )
    j = pl_agg.join(team_tot, on="team_id", how="left")
    tsa = pl.col("fga") + TS_FT_WEIGHT * pl.col("fta")
    team_tsa = pl.col("team_fga") + TS_FT_WEIGHT * pl.col("team_fta")
    team_pps = pl.col("team_pts") / team_tsa  # team avg pts / true-shot-attempt
    thr_pts = pl.col("pts") - (team_pps - THRESHOLD_MARGIN) * tsa  # points above threshold
    return j.with_columns(
        (pl.col("reb") / pl.col("team_reb")).alias("pct_trb"),
        (pl.col("stl") / pl.col("team_stl")).alias("pct_stl"),
        (pl.col("pf") / pl.col("team_pf")).alias("pct_pf"),
        (pl.col("ast") / pl.col("team_ast")).alias("pct_ast"),
        (pl.col("blk") / pl.col("team_blk")).alias("pct_blk"),
        (thr_pts / pl.col("team_pts")).alias("pct_threshold_pts"),
    ).select(["player_id", "team_id", "min", "pct_trb", "pct_stl", "pct_pf", "pct_ast", "pct_blk", "pct_threshold_pts"])


def _team_adjust(raw: pl.DataFrame, team_margin: pl.DataFrame, ptm: pl.DataFrame) -> pl.DataFrame:
    """BPM 2.0 team adjustment: one constant for BPM, a separate one for OBPM.

    BPM 2.0 sets each team adjustment so the players' ratings, weighted by %Min (minutes / (team minutes / 5), five
    slots that sum to 5), add up to the team's rating: ``(team rating - sum(raw * %Min)) / 5``.
    That is a minute-weighted team MEAN of ``rating / 5``. BPM is fit to the team's net rating
    per 100 and OBPM, separately, to the team's offensive rating relative to the league;
    DBPM is BPM - OBPM, so it lands on the defensive rating relative to the league.

    Args:
        raw: Frame with ``player_id``, ``raw_bpm``, ``raw_obpm``.
        team_margin: Frame with ``team_id``, ``margin`` (net rating per 100) and ``o_margin``
            (offensive rating per 100 minus the league's).
        ptm: Frame with ``player_id``, ``team_id``, ``min`` (total minutes per player).

    Returns:
        Frame with ``player_id``, ``obpm``, ``bpm`` (team-adjusted).
    """
    j = raw.join(ptm, on="player_id")  # ptm: player_id, team_id, min

    def wmean(c: str) -> pl.Expr:
        return ((pl.col(c) * pl.col("min")).sum() / pl.col("min").sum()).alias(f"cur_{c}")

    const = (
        j.group_by("team_id")
        .agg(wmean("raw_bpm"), wmean("raw_obpm"))
        .join(team_margin, on="team_id")
        .select(
            "team_id",
            (pl.col("margin") / 5 - pl.col("cur_raw_bpm")).alias("k"),
            (pl.col("o_margin") / 5 - pl.col("cur_raw_obpm")).alias("k_o"),
        )
    )
    return (
        j.join(const, on="team_id")
        .with_columns(
            (pl.col("raw_bpm") + pl.col("k")).alias("bpm"),
            (pl.col("raw_obpm") + pl.col("k_o")).alias("obpm"),
        )
        .select(["player_id", "obpm", "bpm"])
    )


_ORTG_COLS = ("pts", "fga", "oreb", "tov", "fta")


def _league_ortg(team_logs: pl.DataFrame) -> float:
    """League points per 100 possessions over ``team_logs`` (the box possession estimate).

    Raises:
        ValueError: If a team row has a null or non-finite total: dropping its points but keeping its
            possessions (or a NaN reference) would shift every other team's OBPM.
    """
    tl = team_logs.select(pl.col(c).cast(pl.Float64) for c in _ORTG_COLS)
    if not tl.select(pl.all_horizontal(pl.col(c).is_finite().fill_null(False) for c in _ORTG_COLS).all()).item():
        raise ValueError(
            f"team_logs has null or non-finite {list(_ORTG_COLS)} totals; the league offensive rating needs them all"
        )
    poss = tl["fga"].sum() - tl["oreb"].sum() + tl["tov"].sum() + PRO_FT_POSSESSION_WEIGHT * tl["fta"].sum()
    return float(tl["pts"].sum() / poss * 100) if poss else 0.0


def _nba_bpm_one(
    player_logs: pl.DataFrame,
    team_logs: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    team_adjust: bool = True,
    league_ortg: float | None = None,
) -> pl.DataFrame:
    """Season-mode BPM 2.0 core (single frame in, single frame out — no game looping).

    ``granularity="game"`` calls it once per game_id, so the position/role/team-adjustment logic
    lives once. ``league_ortg`` is the league offensive rating the OBPM adjustment is relative
    to; ``None`` takes it from ``team_logs`` (right for a season, wrong for one game, where it
    would be the two teams' average). See :func:`nba_bpm` for the public entry point.
    """
    # box_features returns oreb/dreb; _raw_bpm expects orb/drb — rename at the boundary
    feats_raw = box_features(player_logs, team_logs)
    feats_renamed = feats_raw.rename({"oreb": "orb", "dreb": "drb"})

    shares = _team_shares(player_logs, team_logs)
    positions_est = _estimate_position(shares, positions)
    roles = _estimate_role(shares)

    tl = (
        team_logs.group_by("team_id")
        .agg(
            pl.col("pts").sum().alias("tp"),
            (pl.col("fga").sum() + TS_FT_WEIGHT * pl.col("fta").sum()).alias("ttsa"),
            pl.col("plus_minus").sum().alias("pm"),
            (
                pl.col("fga").sum()
                - pl.col("oreb").sum()
                + pl.col("tov").sum()
                + PRO_FT_POSSESSION_WEIGHT * pl.col("fta").sum()
            ).alias("poss"),
        )
        .with_columns(
            (SHOOTING_BASELINE - pl.col("tp") / pl.col("ttsa")).alias("pps_delta"),
            (pl.col("pm") / pl.col("poss") * 100).alias("margin"),
        )
    )
    # season mode with no season_id groups: the logs are one season and season type by contract
    lg_ortg = (_league_ortg(team_logs) if league_ortg is None else league_ortg) if team_adjust else 0.0
    # offense relative to the league; margin - o_margin is the defense's, so DBPM follows it
    tl = tl.with_columns((pl.col("tp") / pl.col("poss") * 100 - lg_ortg).alias("o_margin"))
    feats_adj = (
        feats_renamed.join(shares.select(["player_id", "team_id"]), on="player_id")
        .join(tl.select(["team_id", "pps_delta"]), on="team_id")
        .with_columns(
            (pl.col("pts") + pl.col("pps_delta") * (pl.col("fga") + TS_FT_WEIGHT * pl.col("fta"))).alias("pts")
        )
    )

    raw = _raw_bpm(feats_adj, positions_est, roles)
    ptm = shares.select(["player_id", "team_id", "min"])

    if team_adjust:
        adj = _team_adjust(raw, tl.select(["team_id", "margin", "o_margin"]), ptm)
    else:
        adj = raw.select("player_id", pl.col("raw_obpm").alias("obpm"), pl.col("raw_bpm").alias("bpm"))

    return (
        adj.join(feats_raw.select(["player_id", "min", "gp"]), on="player_id")
        .with_columns((pl.col("bpm") - pl.col("obpm")).alias("dbpm"))
        .select(
            pl.col("player_id").cast(_BPM_SEASON_SCHEMA["player_id"]),
            pl.col("obpm").cast(_BPM_SEASON_SCHEMA["obpm"]),
            pl.col("dbpm").cast(_BPM_SEASON_SCHEMA["dbpm"]),
            pl.col("bpm").cast(_BPM_SEASON_SCHEMA["bpm"]),
            pl.col("min").cast(_BPM_SEASON_SCHEMA["min"]),
            pl.col("gp").cast(_BPM_SEASON_SCHEMA["gp"]),
        )
    )


@_overload
def nba_bpm(
    player_logs: pl.DataFrame,
    team_logs: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    team_adjust: bool = True,
    granularity: str = "season",
    league_ortg: float | None = None,
    return_as_pandas: _Literal[False] = False,
) -> pl.DataFrame: ...


@_overload
def nba_bpm(
    player_logs: pl.DataFrame,
    team_logs: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    team_adjust: bool = True,
    granularity: str = "season",
    league_ortg: float | None = None,
    return_as_pandas: _Literal[True],
) -> _pd.DataFrame: ...


@_overload
def nba_bpm(
    player_logs: pl.DataFrame,
    team_logs: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    team_adjust: bool = True,
    granularity: str = "season",
    league_ortg: float | None = None,
    return_as_pandas: bool,
) -> pl.DataFrame | _pd.DataFrame: ...


def nba_bpm(
    player_logs: pl.DataFrame,
    team_logs: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    team_adjust: bool = True,
    granularity: str = "season",
    league_ortg: float | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | _pd.DataFrame:
    """Faithful BPM 2.0 per player, at season or single-game granularity.

    Team adjustment (BPM 2.0): a
    team's %Min-weighted ratings (five slots) sum to its rating, so its minute-weighted mean
    ``bpm`` is its net rating per 100 / 5, and its minute-weighted ``obpm`` is (its offensive
    rating - the league's) / 5, a separate constant. ``dbpm = bpm - obpm`` then averages (the
    league's offensive rating - the team's defensive rating) / 5, positive for a good defense, so
    league minute-weighted obpm and dbpm each sit near 0 (2025-26
    NBA -0.001 / -0.006, 2025 WNBA +0.005 / +0.013). Team ratings are raw per-100 box margins, not
    the schedule-adjusted ones Basketball-Reference uses. A traded player's minutes count with
    the first team he appears for in the logs. Before #1148 every player took ``net - team mean``
    on both bpm and obpm: a team-mean target of the full net rating, five times BPM 2.0's, and
    all of the adjustment on offense, so dbpm stayed raw (2025-26 regular season, minute-weighted:
    league obpm -2.94 / dbpm +2.90, 97% of players with dbpm > 0; Michael Porter
    Jr. -8.97 / +2.26, now +2.22 / -0.95). On 2024-25 the fix lifts agreement with
    Basketball-Reference's BPM from corr 0.708 / MAE 3.83 to 0.945 / 0.65 (500+ minutes).

    Args:
        player_logs: per-player-per-game box lines (``nba_box_logs``'s ``player``);
            must carry ``game_id`` when ``granularity="game"``.
        team_logs: per-team-per-game lines incl. ``plus_minus`` (``nba_box_logs``'s ``team``);
            must carry ``game_id`` when ``granularity="game"``.
        positions: listed positions (``nba_player_positions``): player_id, position_num.
        team_adjust: apply the team adjustment (True) or return raw box-BPM (False).
        granularity: ``"season"`` (default) aggregates every row in ``player_logs``/
            ``team_logs`` into one row per player. ``"game"`` runs the exact same
            pipeline independently per ``game_id`` (position/role are estimated
            game-native, mirroring ``NbaBpmModel``'s existing fold-native design)
            and returns one row per (game_id, player_id) with a leading ``game_id``
            column; ``gp`` is always 1 in this mode.
        league_ortg: The league offensive rating (points per 100) the OBPM adjustment is relative
            to. ``None`` (default) takes it from ``team_logs``: per ``season_id`` when that
            column is there (stats.nba.com's season_id also encodes the season type, so regular
            season and playoffs stay apart), else over all of ``team_logs``, which must then be
            one season and season type. Pass it when ``team_logs`` is not a whole league, for
            example one game scored on its own.
        return_as_pandas: return pandas instead of polars.

    Returns:
        ``"season"``: frame with ``player_id``, ``obpm``, ``dbpm``, ``bpm``, ``min``,
        ``gp`` (Int64 player_id/gp, Float64 obpm/dbpm/bpm/min).
        ``"game"``: the same columns prefixed with ``game_id`` (Utf8), one row
        per (game_id, player_id). Empty (that schema) input -> zero-row frame
        with the same schema; never raises on empty.

    Raises:
        ValueError: If ``granularity`` is not ``"season"``/``"game"``, or if
            ``granularity="game"`` is requested but ``player_logs`` has no
            ``game_id`` column.

    Example:
        Season BPM (residential IP)::

            from sportsdataverse.nba import nba_bpm, nba_box_logs, nba_player_positions
            logs = nba_box_logs("2023-24"); pos = nba_player_positions("2023-24")
            bpm = nba_bpm(logs["player"], logs["team"], pos)
            print(bpm.sort("bpm", descending=True).head())

        Per-game BPM::

            bpm_game = nba_bpm(logs["player"], logs["team"], pos, granularity="game")
            print(bpm_game.filter(pl.col("game_id") == "0022300001").sort("bpm", descending=True))

        Raw (no team adjustment)::

            bpm_raw = nba_bpm(logs["player"], logs["team"], pos, team_adjust=False)

        Pandas output::

            bpm_pd = nba_bpm(logs["player"], logs["team"], pos, return_as_pandas=True)

        See Also:
            * `Basketball-Reference BPM 2.0`_ — published coefficient table and methodology
            * `hoopR`_ — R companion package

        .. _Basketball-Reference BPM 2.0: https://www.basketball-reference.com/about/bpm2.html
        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    if granularity not in _VALID_BPM_GRANULARITY:
        raise ValueError(f"granularity must be one of {_VALID_BPM_GRANULARITY}, got {granularity!r}")

    if granularity == "season":
        out = _nba_bpm_one(player_logs, team_logs, positions, team_adjust=team_adjust, league_ortg=league_ortg)
    else:
        out = _nba_bpm_by_game(player_logs, team_logs, positions, team_adjust=team_adjust, league_ortg=league_ortg)
    return out.to_pandas() if return_as_pandas else out


def _nba_bpm_by_game(
    player_logs: pl.DataFrame,
    team_logs: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    team_adjust: bool,
    league_ortg: float | None,
) -> pl.DataFrame:
    """``nba_bpm(granularity="game")``: score each ``game_id`` on its own, game_id leading."""
    if "game_id" not in player_logs.columns:
        raise ValueError("player_logs must carry a game_id column for granularity='game'")

    game_ids = player_logs["game_id"].unique().to_list()
    frames: list[pl.DataFrame] = []
    # one game's two teams are not the league: each game takes its season's league rating
    by_season = league_ortg is None and "season_id" in team_logs.columns
    if not team_adjust:
        lg_ortg: dict = {None: 0.0}  # unused: raw BPM has no team reference
    elif by_season:
        lg_ortg = {s: _league_ortg(g) for (s,), g in team_logs.group_by("season_id")}
    else:
        lg_ortg = {None: _league_ortg(team_logs) if league_ortg is None else league_ortg}
    for gid in game_ids:
        pl_g = player_logs.filter(pl.col("game_id") == gid)
        tl_g = team_logs.filter(pl.col("game_id") == gid)
        if pl_g.is_empty() or tl_g.is_empty():
            continue
        lg = lg_ortg[tl_g["season_id"][0] if by_season and team_adjust else None]
        scored = _nba_bpm_one(pl_g, tl_g, positions, team_adjust=team_adjust, league_ortg=lg)
        frames.append(scored.with_columns(pl.lit(gid).cast(pl.Utf8).alias("game_id")))

    if not frames:
        return pl.DataFrame(schema={"game_id": pl.Utf8, **_BPM_SEASON_SCHEMA})
    return pl.concat(frames, how="diagonal_relaxed").select("game_id", *_BPM_SEASON_SCHEMA.keys())


class NbaBpmModel:
    """A ``RatingsModel`` scoring a fold via faithful BPM 2.0.

    Scores a fold via faithful BPM 2.0; position/role are estimated **fold-native**
    (recomputed over the fold's games) in v1 — a full-season-position refinement is a
    documented follow-up. ``fit_ratings`` restricts the box rate + team margin to the
    fold's games (the leakage guard).

    Design note: position/role are recomputed inside ``nba_bpm`` over the fold in v1 for
    simplicity (fold-native); the spec's "position over full season" refinement is a
    documented follow-up if faithfulness testing shows fold-position drift matters.

    Args:
        player_logs: Per-player-per-game box lines (same schema as ``nba_bpm``).
        team_logs: Per-team-per-game lines including ``plus_minus``.
        positions: Listed positions (``player_id``, ``position_num``) from
            ``nba_player_positions``.
        team_adjust: Apply the team adjustment (``True``) or return raw box-BPM
            (``False``).

    Example:
        Validate BPM head-to-head with RAPM and SPM::

            from sportsdataverse.nba import NbaBpmModel
            from sportsdataverse.nba.nba_model_validation import validate_model
            model = NbaBpmModel(logs["player"], logs["team"], positions)
            report = validate_model(model, season_frames, model_name="bpm")
    """

    def __init__(
        self,
        player_logs: pl.DataFrame,
        team_logs: pl.DataFrame,
        positions: pl.DataFrame,
        *,
        team_adjust: bool = True,
    ) -> None:
        self._player_logs = player_logs
        self._team_logs = team_logs
        self._positions = positions
        self._team_adjust = team_adjust

    def fit_ratings(self, possessions: pl.DataFrame) -> RatingsFit:
        """Score the fold's players via BPM 2.0, restricted to the fold's game_ids.

        Args:
            possessions: The fold's possession+lineup frame.  Only the ``game_id``
                values it contains are used to filter ``player_logs`` and
                ``team_logs`` (the leakage guard).

        Returns:
            ``RatingsFit`` with ``o_ratings`` (OBPM) and ``d_ratings`` (DBPM) keyed
            by player_id.  Returns empty dicts when no box data covers the fold's games.
        """
        game_ids = possessions["game_id"].unique().to_list()
        pl_fold = self._player_logs.filter(pl.col("game_id").is_in(game_ids))
        tl_fold = self._team_logs.filter(pl.col("game_id").is_in(game_ids))
        if pl_fold.is_empty():
            return RatingsFit(o_ratings={}, d_ratings={})
        scored = nba_bpm(pl_fold, tl_fold, self._positions, team_adjust=self._team_adjust)
        o = {int(p): float(v) for p, v in zip(scored["player_id"], scored["obpm"], strict=True)}
        d = {int(p): float(v) for p, v in zip(scored["player_id"], scored["dbpm"], strict=True)}
        return RatingsFit(o_ratings=o, d_ratings=d)
