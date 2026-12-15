"""NFL team breakdowns (success rate, down and half splits), shrunk for display; none is opponent-adjusted yet.

The NFL twin of :func:`sportsdataverse.cfb.cfb_adjusted_breakdowns`: the same breakdowns, opponent fit, plays rule
and display shrinkage, on an nflverse-schema frame whose columns are mapped onto the ones the college function
reads (the mapping :func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger` uses, plus the slice flags below). Only the
publication table is the NFL's own: which breakdowns are published, whether adjusted (tier A) or raw with shrinkage
(tier B), and each ``k``, were fitted by ``tools/fit_nfl_adjusted_breakdowns.py`` on NFL regular seasons 2014-2023
with the college keep rule applied unchanged (it was frozen before any NFL season was scored); 2024-2025 is the
holdout, reported only. Over 17-game seasons no breakdown passes the adjusted tier, so every published one is raw
with shrinkage and every ``_adj`` column is null. Not refit: the plays rule (garbage time by the college
score-margin rule) and the opponent fit, both as :func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger` applies them,
so the fit's all-plays EPA, published or not, equals the ledger's (a test holds them equal). That fit's ridge
penalty is the college ``_ADJ_EPA_LAMBDA``, so the tier verdict is conditional on it.

Slice flags, as the college play-by-play defines them:

* success: ``epa > 0``; explosive: a pass with ``epa >= 2.4`` or a run with ``epa >= 1.8`` (an EPA rule, not yards, kept
  from the college definition so a breakdown means the same thing in both leagues);
* early downs: ``down`` 1-2; late downs: 3-4; standard down: first down, second and under 8, third or fourth and
  under 5; passing down: the rest of the downs 2-4;
* red zone: ``yardline_100 <= 20``; quarters: ``qtr`` (overtime is period 5 and falls in no quarter slice);
* pass / rush: ``play_type`` ``"pass"`` (sacks included) / ``"run"`` (scrambles included: nflverse codes a
  scramble a run, and :func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger` rates it as one).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse.cfb.cfb_adjusted_breakdowns import Side, _kept_plays, _published_breakdowns
from sportsdataverse.nfl.nfl_adjusted_epa import _nfl_plays

if TYPE_CHECKING:
    from collections.abc import Sequence

    import pandas as pd

__all__ = ["nfl_adjusted_breakdowns"]

# (metric, side) -> (tier, k). Fitted by tools/fit_nfl_adjusted_breakdowns.py on NFL regular seasons 2014-2023
# (the frozen college rule); comments: split-half reliability (Spearman-Brown) raw -> adjusted, 2014-2023 mean, and
# the 2024-2025 holdout. The committed split-half table is tests/fixtures/nfl_adjusted_breakdowns/. No NFL breakdown
# clears the adjusted tier (every train season's adjusted reliability >= .50 and a mean gain >= .03): over 17 games
# the opponent adjustment does not pay for itself on a slice, so all 17 published (metric, side) pairs are raw-tier.
# The other 23 pairs (red zone, quarters 1-3, iso PPP, most defensive slices) fall short of raw reliability .40.
_PUBLISHED: dict[tuple[str, Side], tuple[Literal["adj", "raw"], float]] = {
    ("epa_all", "off"): ("raw", 357.0),  # 0.729 -> 0.718; holdout 0.703 -> 0.706
    ("epa_all", "def"): ("raw", 867.2),  # 0.490 -> 0.549; holdout 0.450 -> 0.438
    ("success_all", "off"): ("raw", 361.4),  # 0.728 -> 0.729; holdout 0.735 -> 0.759
    ("success_all", "def"): ("raw", 976.7),  # 0.444 -> 0.536; holdout 0.563 -> 0.631
    ("epa_early_down", "off"): ("raw", 399.4),  # 0.649 -> 0.646; holdout 0.693 -> 0.716
    ("epa_early_down", "def"): ("raw", 951.8),  # 0.401 -> 0.458; holdout 0.590 -> 0.601
    ("epa_standard_down", "off"): ("raw", 488.3),  # 0.546 -> 0.575; holdout 0.607 -> 0.622
    ("epa_first_half", "off"): ("raw", 382.5),  # 0.554 -> 0.555; holdout 0.610 -> 0.565
    ("epa_pass", "off"): ("raw", 262.7),  # 0.684 -> 0.682; holdout 0.657 -> 0.635
    ("success_pass", "off"): ("raw", 214.5),  # 0.723 -> 0.713; holdout 0.691 -> 0.701
    ("epa_rush", "off"): ("raw", 404.0),  # 0.495 -> 0.533; holdout 0.500 -> 0.553
    ("success_rush", "off"): ("raw", 381.2),  # 0.491 -> 0.557; holdout 0.571 -> 0.615
    ("success_rush", "def"): ("raw", 446.5),  # 0.467 -> 0.482; holdout 0.460 -> 0.506
    ("epa_passing_down", "off"): ("raw", 258.6),  # 0.505 -> 0.543; holdout 0.417 -> 0.438
    ("explosive_rate", "off"): ("raw", 1108.3),  # 0.456 -> 0.443; holdout 0.573 -> 0.588
    ("success_late_down", "off"): ("raw", 187.7),  # 0.491 -> 0.476; holdout 0.543 -> 0.560
    ("epa_q4", "off"): ("raw", 281.9),  # 0.452 -> 0.414; holdout 0.415 -> 0.242
}

_EXTRA_REQUIRED = ("ydstogo", "yardline_100")


def _breakdown_plays(plays: pl.DataFrame | pd.DataFrame) -> pl.DataFrame:
    """An nflverse frame mapped onto every column :func:`cfb_adjusted_breakdowns` reads."""
    df = plays if isinstance(plays, pl.DataFrame) else pl.from_pandas(plays)
    if "posteam" not in df.columns:
        raise KeyError("nfl_adjusted_breakdowns: plays must be nflverse-schema (posteam, defteam, epa, ...)")
    missing = [c for c in _EXTRA_REQUIRED if c not in df.columns]
    if missing:
        raise KeyError(f"nfl_adjusted_breakdowns: plays are missing required columns {missing}")
    down, togo = pl.col("down"), pl.col("ydstogo")
    standard = (down == 1) | ((down == 2) & (togo < 8)) | (down.is_in([3, 4]) & (togo < 5))
    # a pandas frame carries down as float (it has nulls), which polars 2's is_in will not compare with ints
    return (
        _nfl_plays(df)
        .with_columns(down.cast(pl.Int64))
        .with_columns(
            EPA_success=pl.col("EPA") > 0,
            EPA_explosive=((pl.col("pass") == 1) & (pl.col("EPA") >= 2.4))
            | ((pl.col("rush") == 1) & (pl.col("EPA") >= 1.8)),
            standard_down=standard.cast(pl.Int8),
            passing_down=(down.is_in([2, 3, 4]) & ~standard).cast(pl.Int8),
            rz_play=(pl.col("yardline_100") <= 20).cast(pl.Int8),
        )
    )


@overload
def nfl_adjusted_breakdowns(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    metrics: Sequence[str] | None = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def nfl_adjusted_breakdowns(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    metrics: Sequence[str] | None = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def nfl_adjusted_breakdowns(
    plays: pl.DataFrame | pd.DataFrame,
    *,
    metrics: Sequence[str] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Season NFL team breakdowns, raw and shrunk toward the league mean for display; every ``_adj`` is null.

    :func:`sportsdataverse.cfb.cfb_adjusted_breakdowns` on an NFL frame: each breakdown is a slice of the pass and
    run plays that are not garbage time by the score-margin rule and a response (EPA, the success flag or the
    explosive flag), put through the opponent fit of :func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger`, then shrunk
    toward the league mean by ``n / (n + k)`` with the NFL's own fitted ``k``. Breakdowns published raw carry a null
    ``_adj``. In-sample and descriptive: the fit uses the whole frame.

    Args:
        plays: One NFL season of nflverse-schema play-by-play (``nfl_model_pbp``, ``load_nfl_pbp``), polars or
            pandas, with only the season types to rate (nfl-data rates the regular season). Needs the columns
            :func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger` reads (``game_id``, ``posteam``, ``defteam``,
            ``home_team``, ``epa``, ``qtr``, ``score_differential``, ``play_type``, ``down`` and ``neutral_site``
            or ``location``) plus ``ydstogo`` and ``yardline_100``.
        metrics: Breakdown names to return, in that order (default: every published one). Each name covers both
            sides that are published for it.
        return_as_pandas: Return a pandas ``DataFrame`` instead of polars.

    Returns:
        One row per team rated in any requested breakdown: ``team_id`` and ``pos_team`` (both the nflverse
        abbreviation), then for each published breakdown and side (``off`` = the team's offense, ``def`` = its
        defense) ``<metric>_<side>_raw``, ``_adj`` (null when published raw), ``_shrunk`` (the display value),
        ``_n`` (plays) and ``_rank`` (on ``_shrunk``; offense highest first, defense lowest first).
        Empty until some team has two games: the opponent fit rates only a team with two or more.

    Raises:
        KeyError: If ``plays`` is not nflverse-schema or is missing a required column.
        ValueError: If a name in ``metrics`` is not a published NFL breakdown.

    Example:
        Quick start::

            import polars as pl
            import sportsdataverse.nfl as nfl
            pbp = nfl.load_nfl_pbp(seasons=[2024]).filter(pl.col("season_type") == "REG")
            bd = nfl.nfl_adjusted_breakdowns(pbp)
            bd.sort("success_all_off_rank").select("pos_team", "success_all_off_shrunk").head()

    See Also:
        * `nflfastR`_ -- the per-play EPA these breakdowns slice.

    .. _nflfastR: https://www.nflfastr.com
    """
    out = _published_breakdowns(_kept_plays(_breakdown_plays(plays)), metrics, _PUBLISHED, "nfl_adjusted_breakdowns")
    return out.to_pandas() if return_as_pandas else out
