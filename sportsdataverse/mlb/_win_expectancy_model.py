"""Win expectancy from run distributions, by backward induction over half-innings.

:func:`sportsdataverse.mlb.mlb_win_expectancy.mlb_win_expectancy` and
:func:`sportsdataverse.baseball.college_run_expectancy.college_baseball_wpa` score each plate appearance
(PA) here. The model is the one Tango, Lichtman & Dolphin use in *The Book*: how many runs a half-inning
still yields from each of the 24 base-out states, and nothing else about the state of the game.

* The last half-innings are worth the result; every earlier state is the average of what follows it, over
  the runs its half still scores.
* Both halves share one run distribution, so the teams are equal: a game starts at 0.5, a tie after the
  last scheduled inning is worth 0.5, and there is no home-field advantage.
* An unusual state (three on, none out, down five in the 8th) is as well measured as any other, because only
  the base-out state is counted from data. A table of observed wins by inning, score, base and out has fewer
  than 20 PAs a season in most of its cells, and differencing such cells gives swings of half a win for a
  pop out.
"""

from __future__ import annotations


import numpy as np
import polars as pl

BASE_STATES = ("___", "1__", "_2_", "__3", "12_", "1_3", "_23", "123")
MAX_RUNS = 15  # the last count is "15 or more"; no MLB half-inning of 2015-2026 reached it
_MAX_DIFF = 30
_DIFFS = np.arange(-_MAX_DIFF, _MAX_DIFF + 1)
_REGULATION = 9
_OPEN = 0  # bases empty, none out
_OPEN_RUNNER = BASE_STATES.index("_2_") * 3  # runner on 2nd, none out

# Both constants are fitted by tools/fit_mlb_run_distribution_prior.py.
# How many PAs the prior below counts for in each base-out state. Held-out log loss over the 2015-2026
# seasons is flat past it: 0.840463 per PA here, 0.840499 at 10,000, 0.841807 at 100.
MLB_PRIOR_WEIGHT = 30_000.0
# PAs of the 2015-2026 MLB regular seasons by runs scored from the PA to the end of its half (0 to 15 or more).

_MLB_RUN_COUNTS: tuple[tuple[int, ...], ...] = (
    (358147, 72439, 34336, 16199, 7293, 3143, 1320, 578, 221, 103, 49, 16, 5, 4, 1, 0),  # ___ 0 out
    (299798, 34788, 14091, 5795, 2166, 850, 335, 130, 41, 13, 9, 2, 0, 0, 0, 0),  # ___ 1 out
    (264768, 13769, 4328, 1404, 482, 127, 37, 19, 4, 2, 0, 1, 0, 0, 0, 0),  # ___ 2 out
    (68622, 19287, 15334, 7842, 3885, 1725, 705, 336, 140, 65, 30, 11, 2, 2, 1, 0),  # 1__ 0 out
    (105658, 16167, 13147, 5726, 2256, 909, 353, 143, 52, 18, 11, 1, 0, 0, 0, 0),  # 1__ 1 out
    (128595, 8447, 6899, 2278, 738, 230, 70, 31, 6, 3, 0, 1, 0, 0, 0, 0),  # 1__ 2 out
    (11548, 9718, 4316, 2223, 1022, 464, 223, 100, 33, 26, 7, 3, 2, 0, 0, 0),  # _2_ 0 out
    (28744, 11306, 4748, 2091, 830, 356, 152, 47, 13, 11, 2, 0, 0, 0, 0, 0),  # _2_ 1 out
    (48393, 8936, 3071, 1056, 341, 88, 39, 13, 4, 0, 0, 0, 0, 0, 0, 0),  # _2_ 2 out
    (546, 1803, 500, 246, 130, 48, 26, 14, 3, 1, 2, 0, 1, 0, 0, 0),  # __3 0 out
    (4999, 7201, 1525, 699, 281, 104, 40, 27, 6, 1, 2, 1, 0, 0, 0, 0),  # __3 1 out
    (18838, 4802, 1251, 437, 131, 43, 22, 11, 1, 1, 0, 0, 0, 0, 0, 0),  # __3 2 out
    (10968, 6187, 4374, 3746, 2019, 926, 413, 195, 88, 42, 14, 10, 1, 1, 1, 0),  # 12_ 0 out
    (29376, 7942, 5356, 4621, 1956, 809, 331, 121, 46, 16, 10, 1, 0, 0, 0, 0),  # 12_ 1 out
    (47883, 6425, 3364, 2949, 949, 280, 86, 35, 6, 4, 2, 1, 0, 0, 0, 0),  # 12_ 2 out
    (1497, 4137, 1667, 1420, 702, 336, 160, 69, 21, 14, 7, 0, 2, 0, 0, 0),  # 1_3 0 out
    (7857, 8094, 2620, 1984, 881, 414, 146, 68, 27, 11, 2, 1, 0, 0, 0, 0),  # 1_3 1 out
    (22302, 4428, 1764, 1452, 489, 146, 54, 26, 5, 3, 0, 0, 0, 0, 0, 0),  # 1_3 2 out
    (929, 1454, 1766, 837, 489, 211, 85, 46, 31, 10, 7, 3, 0, 0, 0, 0),  # _23 0 out
    (4453, 3770, 3146, 1362, 695, 309, 113, 50, 13, 5, 7, 1, 0, 0, 0, 0),  # _23 1 out
    (11195, 775, 2126, 734, 269, 100, 29, 11, 2, 0, 0, 0, 0, 0, 0, 0),  # _23 2 out
    (1103, 1952, 1580, 1175, 1011, 490, 271, 135, 53, 23, 9, 4, 2, 2, 1, 0),  # 123 0 out
    (5813, 4527, 2766, 1771, 1647, 742, 291, 102, 42, 19, 8, 0, 0, 0, 0, 0),  # 123 1 out
    (14886, 2148, 2382, 1132, 1108, 322, 114, 43, 12, 5, 0, 0, 0, 0, 0, 0),  # 123 2 out
)


def state_index(states: pl.DataFrame) -> np.ndarray[tuple[int], np.dtype[np.int64]]:
    """Row index into the 24 base-out states (``base * 3 + outs``); -1 where the state is not one of them."""
    base = states["base_state"].replace_strict(
        {b: i for i, b in enumerate(BASE_STATES)}, default=None, return_dtype=pl.Int64
    )
    outs = states["outs_start"].cast(pl.Int64)
    valid = base.is_not_null() & outs.is_between(0, 2).fill_null(False)
    row = base.fill_null(0).to_numpy() * 3 + outs.fill_null(0).to_numpy()
    indices: np.ndarray[tuple[int], np.dtype[np.int64]] = np.where(valid.to_numpy(), row, -1)
    return indices


def run_counts(states: pl.DataFrame) -> np.ndarray:
    """PAs by base-out state (24 rows) and runs from the PA to the end of its half (0 to 15 or more).

    The bottom of the last scheduled inning and of every extra inning is left out: a walk-off cuts it short.
    ``states`` needs ``inning``, ``half``, ``scheduled_innings``, ``base_state``, ``outs_start`` and
    ``runs_rest_of_inning``.
    """
    whole = states.filter(
        ~((pl.col("half") == "bottom") & (pl.col("inning") >= pl.col("scheduled_innings")))
        & pl.col("runs_rest_of_inning").is_not_null()
    )
    counts = np.zeros((len(BASE_STATES) * 3, MAX_RUNS + 1))
    idx = state_index(whole)
    runs = np.clip(whole["runs_rest_of_inning"].to_numpy(), 0, MAX_RUNS)
    np.add.at(counts, (idx[idx >= 0], runs[idx >= 0]), 1.0)
    return counts


def run_distributions(counts: np.ndarray, prior: np.ndarray, prior_weight: float) -> np.ndarray:
    """P(runs to the end of the half | base-out state): ``counts`` plus ``prior_weight`` PAs of ``prior``."""
    if not prior_weight > 0:
        raise ValueError(f"prior_weight must be positive, got {prior_weight}")
    share = prior / prior.sum(axis=1, keepdims=True)
    out: np.ndarray = (counts + prior_weight * share) / (counts.sum(axis=1, keepdims=True) + prior_weight)
    return out


def win_expectancy_grid(
    dist: np.ndarray, scheduled_innings: int
) -> np.ndarray[tuple[int, int, int, int], np.dtype[np.float64]]:
    """P(home wins) as ``[level, half, base-out state, score difference + 30]``; half 0 is the top.

    Level ``i`` below ``scheduled_innings`` has ``i`` innings after it. The two levels beyond are extra
    innings, played without and with an automatic runner on 2nd.
    """
    runs = np.arange(MAX_RUNS + 1)
    after_top = np.clip(_DIFFS[:, None] - runs, -_MAX_DIFF, _MAX_DIFF) + _MAX_DIFF
    after_bottom = np.clip(_DIFFS[:, None] + runs, -_MAX_DIFF, _MAX_DIFF) + _MAX_DIFF
    decided = np.where(_DIFFS > 0, 1.0, np.where(_DIFFS < 0, 0.0, 0.5))
    grid: np.ndarray[tuple[int, int, int, int], np.dtype[np.float64]] = np.empty(
        (scheduled_innings + 2, 2, dist.shape[0], _DIFFS.size), dtype=np.float64
    )
    for level in range(scheduled_innings + 2):
        last = level == 0 or level >= scheduled_innings
        opening = _OPEN_RUNNER if level == scheduled_innings + 1 else _OPEN
        end_bottom = decided if last else grid[level - 1, 0, _OPEN]
        grid[level, 1] = dist @ end_bottom[after_bottom].T
        grid[level, 0] = dist @ grid[level, 1, opening][after_top].T
    return grid


def _automatic_runner(states: pl.DataFrame) -> pl.Series:
    """Whether the PA's game opens its extra half-innings with a runner on 2nd."""
    half = ["game_id", "inning", "half"]
    opens = (
        (pl.col("at_bat_index") == pl.col("at_bat_index").min().over(half))
        & (pl.col("inning") > pl.col("scheduled_innings"))
        & (pl.col("base_state") == "_2_")
    )
    return states.select(opens.any().over("game_id").fill_null(False).alias("auto"))["auto"]


def add_home_win_exp(
    states: pl.DataFrame,
    *,
    scheduled: pl.DataFrame | None = None,
    default_innings: int = _REGULATION,
    prior_weight: float = MLB_PRIOR_WEIGHT,
) -> pl.DataFrame:
    """``states`` in its own row order with ``home_win_exp`` before each PA (null for an unknown state).

    Args:
        states: One row per PA: ``game_id``, ``inning``, ``half``, ``at_bat_index``, ``base_state``,
            ``outs_start``, ``score_diff`` (home - away) and ``runs_rest_of_inning``.
        scheduled: ``game_id`` (same dtype) and ``scheduled_innings``, one row per game, for games not
            scheduled for ``default_innings``. A game missing here gets the default.
        default_innings: Innings a game is scheduled for.
        prior_weight: PAs of evidence the MLB 2015-2026 run distribution counts for in each base-out state.
    """
    if scheduled is None:
        work = states.with_columns(pl.lit(default_innings, dtype=pl.Int64).alias("scheduled_innings"))
    else:
        work = states.join(
            scheduled.select("game_id", pl.col("scheduled_innings").cast(pl.Int64)),
            on="game_id",
            how="left",
            maintain_order="left",
        ).with_columns(pl.col("scheduled_innings").fill_null(default_innings))
    dist = run_distributions(run_counts(work), np.array(_MLB_RUN_COUNTS, dtype=float), prior_weight)
    auto = _automatic_runner(work).to_numpy()
    known = (work["inning"].is_not_null() & work["score_diff"].is_not_null()).to_numpy()
    inning = work["inning"].fill_null(1).to_numpy()
    innings = work["scheduled_innings"].to_numpy()
    half = (work["half"] == "bottom").to_numpy().astype(np.int64)
    diff = np.clip(work["score_diff"].fill_null(0).to_numpy(), -_MAX_DIFF, _MAX_DIFF).astype(np.int64) + _MAX_DIFF
    state = state_index(work)
    we = np.full(work.height, np.nan)
    for n in np.unique(innings):
        grid = win_expectancy_grid(dist, int(n))
        rows = (innings == n) & (state >= 0) & known
        level = np.where(inning <= n, n - np.maximum(inning, 1), n + auto)
        we[rows] = grid[level[rows], half[rows], state[rows], diff[rows]]
    return states.with_columns(pl.Series("home_win_exp", we, dtype=pl.Float64).fill_nan(None))
