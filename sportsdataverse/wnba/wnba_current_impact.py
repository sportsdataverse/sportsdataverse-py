"""WNBA current impact (NM-0407): the NBA filter with constants fitted on WNBA regular seasons.

The model is :mod:`sportsdataverse.nba.nba_current_impact` unchanged (a box prior v2 expectation plus a
Kalman-filtered deviation from it). What is the WNBA's own:

* **Box prior.** Each season's :class:`~sportsdataverse.nba.nba_box_prior.BoxPriorModel` is trained on WNBA
  seasons only (``tools/fit_box_prior_v2.py --league wnba``: career RAPM target at the WNBA plain-RAPM
  penalty, walk-forward from 2006), on features padded by :data:`WNBA_BOX_PRIOR_PAD_POSS`.
* **Filter SDs.** Fitted by ``tools/fit_current_impact.py --league wnba`` on WNBA 2007-2013 (28-day forward
  error), gated on 2014-2026; the fit and gate are in ``tests/fixtures/wnba_current_impact``. The NBA SDs
  (fit on NBA 2007-2013) are not reused.
* **First-season noise.** :data:`WNBA_CURRENT_IMPACT_NOISE_VAR_FALLBACK`.

The level SD (a diffuse start, pinned by one day of games; the level itself starts at 1.0 points per
possession, near the WNBA's) and the 365-day prior window (one WNBA season and its off-season at any date)
carry over from the NBA module as a priori choices: neither was fitted there either. So do the box prior's
season half-life (4), ridge alpha (1.0) and age center (27), which the NBA chose a priori too
(``docs/docs/architecture/model-lineage.md``); the WNBA box-prior gate in ``tests/fixtures/
wnba_box_prior_v2`` is what checks them on WNBA data (``tests/tools/test_fit_wnba_current_impact.py``).

Two fitted shocks do not help on the gate seasons (``ablations_vs_current`` in the fixture's report): without
the season shock the 2014-2026 error is 0.34 bp lower (95% -0.98..+0.36, the filter better in 3 of 13
seasons), and without drift 0.006 bp lower (95% -0.011..-0.001). Both are far inside the filter's 7.77 bp
margin and are kept as fitted: the gate is not refit on.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Sequence

import pandas as pd
import polars as pl

from sportsdataverse.nba.nba_box_prior import BoxPriorModel
from sportsdataverse.nba.nba_rapm import _possessions_league
from sportsdataverse.nba.nba_current_impact import (
    CURRENT_IMPACT_LEVEL_SD,
    CURRENT_IMPACT_PRIOR_WINDOW_DAYS,
    CurrentImpactParams,
    _date,
    current_impact_prior,
    nba_current_impact,
)
from sportsdataverse.nba.nba_stat_memory import StatMemory

#: Possessions of box-rate padding toward league average (:func:`~sportsdataverse.nba.nba_box_prior.box_prior_features`
#: ``pad_poss``). The NBA's 1,000 is "a quarter season of a rotation player": a quarter of the half of a
#: team's possessions a rotation player is on court for, 0.125 x about 8,000 NBA team-season possessions.
#: The same rule on the WNBA: 0.125 x 2,605, the mean regular-season offensive possessions per team-season
#: over 1997-2026 (possession counts only, no points; ``wnba_stats/possessions`` of wehoop-wnba-stats-data
#: at ``8ec9d5f``), rounded to 325. Chosen a priori by that rule, not tuned on the gate.
WNBA_BOX_PRIOR_PAD_POSS: float = 325.0
#: Variance of a possession's points for the input's first season (the filter starts in 2006, so only
#: 2006 uses it; every later season uses the previous one's). Chosen a priori inside the 1.15 (1998) to
#: 1.40 (2018) range of WNBA regular seasons (2005: 1.18, 2006: 1.22): the variance of ``points`` over the
#: full-lineup regular-season possessions of wehoop-wnba-stats-data ``wnba_stats/possessions`` at
#: ``8ec9d5f``, every season in ``noise_var_by_season`` of ``tests/fixtures/wnba_current_impact/meta.json``.
#: Not fitted.
WNBA_CURRENT_IMPACT_NOISE_VAR_FALLBACK: float = 1.2

#: SD (per 100 possessions) of a new player's deviation from her box prior, on offense and on defense.
#: Fitted by ``tools/fit_current_impact.py --league wnba`` (28-day forward error, WNBA regular seasons
#: 2007-2013; Nelder-Mead stopped at its 80-evaluation cap, as the NBA fit did, on a surface flat to 1e-6 in
#: MSE, so the team SD and the drift below are weakly identified). The NBA's is 0.983: a WNBA box prior
#: misses a new player by more (fewer possessions per season to learn the box model from).
WNBA_CURRENT_IMPACT_ENTRY_SD: float = 1.661
#: SD (per 100) added to every returning player's deviation at a new season. Fitted as above (NBA 0.417).
WNBA_CURRENT_IMPACT_SEASON_SD: float = 0.526
#: SD (per 100) added to a player's deviation at a team change. Fitted as above (NBA 0.026).
WNBA_CURRENT_IMPACT_TEAM_SD: float = 0.183
#: SD (per 100) the deviation drifts per square-root day. Fitted as above (NBA 0.0115).
WNBA_CURRENT_IMPACT_DRIFT_SD: float = 0.00455

#: The WNBA filter settings: the fitted SDs above, the NBA's a priori level SD, the WNBA first-season noise.
WNBA_CURRENT_IMPACT_PARAMS = CurrentImpactParams(
    entry_sd=WNBA_CURRENT_IMPACT_ENTRY_SD,
    season_sd=WNBA_CURRENT_IMPACT_SEASON_SD,
    team_sd=WNBA_CURRENT_IMPACT_TEAM_SD,
    drift_sd=WNBA_CURRENT_IMPACT_DRIFT_SD,
    level_sd=CURRENT_IMPACT_LEVEL_SD,
    noise_var_fallback=WNBA_CURRENT_IMPACT_NOISE_VAR_FALLBACK,
)

#: Each box stat's memory on WNBA seasons, for :func:`~sportsdataverse.nba.nba_stat_memory.stat_line`: the same fit
#: as the NBA's (``tools/fit_stat_memory.py --league wnba``) on WNBA regular seasons 2007-2013. Each stat is in the
#: form that forecast 2011-2013 better after being tuned on 2007-2010, and beat a tuned 365-day window in all three
#: of those seasons. No season after 2013 was read. Not used by the published rating.
WNBA_STAT_MEMORY: dict[str, StatMemory] = {
    "pts": StatMemory("kalman", 129.8, drift=2.119e-07, season=0.001341, team=0.001108),
    "fga": StatMemory("kalman", 108.5, drift=4.787e-06, season=0.000922, team=0.001936),
    "fg3a": StatMemory("kalman", 30.33, drift=8.453e-06, season=1.74e-07, team=0.0009432),
    "fta": StatMemory("kalman", 239.8, drift=1.233e-06, season=0.0006769, team=8.363e-08),
    "ast": StatMemory("kalman", 91.05, drift=1.797e-06, season=0.0001477, team=0.000498),
    "oreb": StatMemory("decay", 109.5, half_life=1466, season=0.5776, team=1),
    "tov": StatMemory("decay", 319.1, half_life=543.6, season=0.8369, team=0.6162),
    "dreb": StatMemory("kalman", 149.2, drift=9.193e-07, season=7.654e-05, team=0.0004917),
    "stl": StatMemory("decay", 421.1, half_life=510.4, season=0.9792, team=1),
    "blk": StatMemory("kalman", 133.7, drift=1.182e-06, season=3.53e-07, team=1.043e-17),
    "pf": StatMemory("decay", 130.3, half_life=869.1, season=0.6558, team=1),
    "fg3_pct": StatMemory("kalman", 157.6, drift=4.352e-20, season=5.234e-20, team=7.237e-14),
    "mpg": StatMemory("decay", 0.5238, half_life=75.02, season=0.9972, team=0.2388),
}

#: The rating filter's shock and drift SDs when its prior is built on :data:`WNBA_STAT_MEMORY` lines, fitted on
#: 2007-2013 as ``tools/fit_current_impact.py`` fits the published ones. Not used by the published rating: scored once
#: on 2014-2026, its gain over that rating was not certain (0.73 bp of squared error, 95% -0.25 to 1.70).
WNBA_STAT_MEMORY_PARAMS: CurrentImpactParams = CurrentImpactParams(
    entry_sd=1.5818981656162834,
    season_sd=0.513058324378779,
    team_sd=0.031206789519128444,
    drift_sd=0.005624849257601564,
    noise_var_fallback=WNBA_CURRENT_IMPACT_NOISE_VAR_FALLBACK,
)

__all__ = [
    "WNBA_BOX_PRIOR_PAD_POSS",
    "WNBA_CURRENT_IMPACT_DRIFT_SD",
    "WNBA_CURRENT_IMPACT_ENTRY_SD",
    "WNBA_CURRENT_IMPACT_NOISE_VAR_FALLBACK",
    "WNBA_CURRENT_IMPACT_PARAMS",
    "WNBA_CURRENT_IMPACT_SEASON_SD",
    "WNBA_CURRENT_IMPACT_TEAM_SD",
    "WNBA_STAT_MEMORY",
    "WNBA_STAT_MEMORY_PARAMS",
    "wnba_current_impact",
    "wnba_current_impact_prior",
]


def wnba_current_impact_prior(
    player_logs: pl.DataFrame,
    team_logs: pl.DataFrame,
    possessions: pl.DataFrame,
    bio: pl.DataFrame,
    model: BoxPriorModel,
    as_of: dt.date | str,
    *,
    window_days: int = CURRENT_IMPACT_PRIOR_WINDOW_DAYS,
    line: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """The WNBA box prior v2 as of a date, from the box lines of the window before it.

    :func:`~sportsdataverse.nba.nba_current_impact.current_impact_prior` at :data:`WNBA_BOX_PRIOR_PAD_POSS`.

    Args:
        player_logs: Per-player-game box lines (``leaguegamelog`` ``P``, league ``10``) with ``game_id`` and
            ``game_date``.
        team_logs: Per-team-game lines (``leaguegamelog`` ``T``).
        possessions: Possession+lineup rows of the same games (``game_id``, ``points``, the lineups).
        bio: ``player_id``, ``age``, ``height_in``, ``position_num`` for the season of ``as_of``.
        model: The WNBA :class:`~sportsdataverse.nba.nba_box_prior.BoxPriorModel` for that season (trained
            by ``tools/fit_box_prior_v2.py --league wnba`` on other seasons only).
        as_of: The date the prior is for.
        window_days: Days of box lines to score.
        line: The players' filtered box line as of ``as_of``
            (:func:`~sportsdataverse.nba.nba_stat_memory.stat_line` at :data:`WNBA_STAT_MEMORY`), used instead of
            the window's rates. ``model`` must be trained on features built from such lines.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        :data:`~sportsdataverse.nba.nba_current_impact.CURRENT_IMPACT_PRIOR_SCHEMA`: one row per player on
        court in the window, ``o_prior`` / ``d_prior`` per 100 (``d`` positive = good defense).

    Raises:
        ValueError: If the possessions are not WNBA games (``game_id`` prefix ``10``), ``game_id`` has a
            different dtype in the logs and the possessions, or the window has games but none of their
            possessions.

    See Also:
        :func:`~sportsdataverse.nba.nba_current_impact.current_impact_prior`, the NBA's (at its own padding).
        :func:`wnba_current_impact`, which reads these priors.
        wehoop, the R package for the same WNBA data: https://wehoop.sportsdataverse.org

    Example:
        A prior for opening night 2026 from the 2025 box lines::

            from sportsdataverse.wnba import wnba_current_impact_prior
            prior = wnba_current_impact_prior(player_logs, team_logs, poss, bio, model_2026, "2026-05-08")
    """
    _require_wnba(possessions)
    # An out-of-window correction must not invalidate an earlier snapshot.
    day = _date(as_of)
    dates = pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date()
    window = player_logs.filter((dates >= day - dt.timedelta(days=window_days)) & (dates < day))
    return current_impact_prior(
        _player_records(window, "game_id"),
        team_logs,
        possessions,
        bio,
        model,
        as_of,
        window_days=window_days,
        pad_poss=WNBA_BOX_PRIOR_PAD_POSS,
        line=line,
        return_as_pandas=return_as_pandas,
    )


def wnba_current_impact(
    possessions: pl.DataFrame,
    priors: pl.DataFrame,
    as_of: dt.date | str | Sequence[dt.date | str],
    *,
    params: CurrentImpactParams | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """WNBA current impact: each player's expected offense / defense impact per 100 as of a date.

    :func:`~sportsdataverse.nba.nba_current_impact.nba_current_impact` at :data:`WNBA_CURRENT_IMPACT_PARAMS`,
    from games dated strictly before the date only.

    Gate (``tools/fit_current_impact.py --league wnba``, WNBA regular seasons 2014-2026, 28-day forward
    error): +7.77 bp of MSE against the season-to-date rating (season-cluster bootstrap 95% +6.22..+9.48),
    better in 13 of 13 seasons; +2.71 bp (95% +0.98..+4.58, 10 of 13) against the season-to-date rating at the
    window prior; +4.76 bp 84 or more days into a season.

    Args:
        possessions: Possession+lineup rows with ``game_id``, ``game_date``, ``season``, ``points``,
            ``offense_team_id``, ``defense_team_id``, ``off_player_1..5``, ``def_player_1..5``, from the
            first season the filter should learn from (regular season: the fit used ``102`` games).
        priors: Prior rows, e.g. one :func:`wnba_current_impact_prior` per week; a game uses the latest
            ``prior_date`` on or before its date.
        as_of: One date or several (one pass of the filter serves all of them).
        params: The shock and decay SDs (default :data:`WNBA_CURRENT_IMPACT_PARAMS`).
        return_as_pandas: Return a ``pandas.DataFrame`` instead of polars.

    Returns:
        :data:`~sportsdataverse.nba.nba_current_impact.CURRENT_IMPACT_SCHEMA`, one row per date and player
        seen before it: ``o_current_impact`` / ``d_current_impact`` / ``current_impact`` (per 100, ``d``
        positive = good defense), the prior in force, the season-to-date possessions, the last game date,
        the prior weights, and the posterior SDs ``o_current_impact_sd`` / ``d_current_impact_sd`` /
        ``current_impact_sd`` (per 100; the model's own, a floor on the error).

    Raises:
        ValueError: If ``as_of`` holds no date, or the possessions are not WNBA games.

    See Also:
        :func:`~sportsdataverse.nba.nba_current_impact.nba_current_impact`, the same filter at the NBA's SDs.
        :func:`wnba_current_impact_prior`, the weekly priors it reads.
        wehoop, the R package for the same WNBA data: https://wehoop.sportsdataverse.org

    Example:
        Ratings on two 2026 dates from weekly priors and possessions since 2006::

            from sportsdataverse.wnba import wnba_current_impact
            cur = wnba_current_impact(possessions, priors, ["2026-06-15", "2026-08-01"])
    """
    _require_wnba(possessions)
    days = [_date(as_of)] if isinstance(as_of, (str, dt.date)) else [_date(d) for d in as_of]
    if not days:
        raise ValueError("as_of must hold at least one date")
    # The filter selects priors by calendar day, including the snapshot date.
    available = priors.with_columns(pl.col("prior_date").cast(pl.Utf8).str.slice(0, 10).str.to_date()).filter(
        pl.col("prior_date") <= max(days)
    )
    return nba_current_impact(
        possessions,
        _player_records(available, "prior_date"),
        days,
        params=WNBA_CURRENT_IMPACT_PARAMS if params is None else params,
        return_as_pandas=return_as_pandas,
    )


def _player_records(frame: pl.DataFrame, partition: str) -> pl.DataFrame:
    """Remove exact replays and refuse conflicting records before weighting."""
    if frame.is_empty():
        return frame
    records = frame.unique(maintain_order=True)
    if records.select(partition, "player_id").is_duplicated().any():
        raise ValueError(f"Conflicting WNBA player records for one {partition}")
    return records


def _require_wnba(possessions: pl.DataFrame) -> None:
    """Empty input passes: the shared functions return their typed empty frames for it."""
    if possessions.height and (lg := _possessions_league(possessions)) != "10":
        raise ValueError(f"league {lg} possessions: the WNBA constants apply to WNBA games only")
