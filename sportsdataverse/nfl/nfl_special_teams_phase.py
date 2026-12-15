"""NFL special teams by phase: punts, kickoffs and both returns as shrunk EPA per opportunity, plus FG makes over expected.

The NFL twin of :func:`sportsdataverse.cfb.cfb_special_teams_phase`: the same phases, signs, garbage-time rule,
shrinkage and FG beta-binomial, on an nflverse-schema frame mapped onto the columns the college function reads.
nflverse already follows the college convention on kickoffs (``posteam`` is the receiving team and ``epa`` is from
its side), so the mapping is a rename. A play is a punt, kickoff or field goal by its ``play_type``, so a penalty
that wiped the kick out (``play_type`` ``"no_play"``) is not an opportunity.

It reads play-by-play rather than nfl-data's per-game ``adv_st_team`` sums because those carry neither the score
margin at the snap (the garbage-time rule) nor a make probability per field-goal attempt.

``k`` per phase and ``kappa`` are the NFL's own, fitted by ``tools/fit_nfl_special_teams_phase.py`` on NFL regular
seasons 2014-2023 with the college fitter's split-half and moment rules; 2024-2025 is the holdout, reported only.
Kickoffs and kick returns fail the pre-registered shrunk-vs-raw gate and are still in ``st_epa_per_game``, as the
college board keeps its failing kick returns: the gate asks whether shrinking beats the raw value, not whether a
phase carries signal, and kick returns' ``k`` of 933 opportunities keeps their per-game term near zero. The
garbage-time rule is the college one, as :func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger` applies it.

nflverse leaves ``fg_make_prob`` null on about 9% of field-goal attempts (2024: 103 of 1,166), and they are not a
random 9%: made 79.6% against 84.7% and 3.5 yards longer on average, so a kicker with many of them is rated on their
shorter kicks. They are left out, as in the college board.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse.cfb.cfb_special_teams_phase import _frame, _special_teams_table

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nfl_special_teams_phase"]

# Fitted by tools/fit_nfl_special_teams_phase.py on NFL regular seasons 2014-2023 (opportunities). Comments:
# split-half reliability (Spearman-Brown) raw -> shrunk, 2014-2023 mean, then the 2024-2025 holdout. Kickoffs and
# kick returns fail the shrunk >= raw gate on the train seasons, as kick returns do in CFB; they are published the
# same way, and their large ``k`` says how little a team's season of returns tells apart from the league mean.
_K_PHASE: dict[str, float] = {
    "punt": 154.1,  # .275 -> .299; holdout .394 -> .415
    "kickoff": 159.3,  # .239 -> .232; holdout .010 -> -.138
    "punt_return": 211.5,  # .182 -> .216; holdout .138 -> .182
    "kick_return": 933.1,  # .019 -> .010; holdout -.026 -> -.027
}
# Beta-binomial prior strength (attempts) for FG makes over expected, same fitter and seasons. Year-over-year
# correlation of the kicker value: .035 on 2014-2023 pairs (raw .063), -.063 on the pairs ending in 2024-2025 (raw
# .012); with the season league mean removed it is .104 / .194 (raw .058 / -.001).
_FG_KAPPA = 170.0

_REQUIRED = (
    "game_id",
    "posteam",
    "defteam",
    "epa",
    "play_type",
    "field_goal_result",
    "fg_make_prob",
    "kicker_player_id",
    "qtr",
    "score_differential",
)


def _st_plays(plays: pl.DataFrame | pd.DataFrame) -> pl.DataFrame:
    """An nflverse frame mapped onto (and validated against) the columns :func:`cfb_special_teams_phase` reads."""
    df = plays if isinstance(plays, pl.DataFrame) else pl.from_pandas(plays)
    missing = [c for c in _REQUIRED if c not in df.columns]
    if missing:
        raise KeyError(f"nfl_special_teams_phase: plays are missing required columns {missing}")
    kind = pl.col("play_type")
    return _frame(
        df.select(
            game_id=pl.col("game_id").cast(pl.Utf8),
            pos_team=pl.col("posteam"),
            pos_team_id=pl.col("posteam"),
            def_pos_team_id=pl.col("defteam"),
            EPA=pl.col("epa").cast(pl.Float64),
            punt=(kind == "punt").fill_null(False),
            kickoff_play=(kind == "kickoff").fill_null(False),
            fg_attempt=(kind == "field_goal").fill_null(False),
            fg_made=(pl.col("field_goal_result") == "made").fill_null(False),
            fg_make_prob=pl.col("fg_make_prob").cast(pl.Float64),
            fg_kicker_player_id=pl.col("kicker_player_id").cast(pl.Utf8),
            period=pl.col("qtr"),
            pos_score_diff_start=pl.col("score_differential"),
        )
    )


@overload
def nfl_special_teams_phase(
    plays: pl.DataFrame | pd.DataFrame, *, return_as_pandas: Literal[False] = ...
) -> pl.DataFrame: ...


@overload
def nfl_special_teams_phase(plays: pl.DataFrame | pd.DataFrame, *, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


def nfl_special_teams_phase(
    plays: pl.DataFrame | pd.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Season NFL special-teams value per team by phase (punt, kickoff, punt return, kick return) and FG makes over expected.

    :func:`sportsdataverse.cfb.cfb_special_teams_phase` on an NFL frame, with the NFL's own fitted ``k`` per phase and
    FG prior. Each phase is EPA per opportunity from the side of the team being rated (the kicking team for punts and
    kickoffs, the returning team for returns) on kicks outside garbage time by the score-margin rule, shrunk toward
    the phase's league mean by ``n / (n + k)``; ``st_epa_per_game`` sums the four phases' per-game values. Field goals
    are makes over expected per attempt (``made - fg_make_prob``), each kicker shrunk with a beta-binomial prior and
    combined per team by attempts. No opponent adjustment. In-sample and descriptive.

    Args:
        plays: One NFL season of nflverse-schema play-by-play with a field-goal make probability (``nfl_model_pbp``),
            polars or pandas, every play type, with only the season types to rate (nfl-data rates the regular
            season). Needs ``game_id``, ``posteam``, ``defteam``, ``epa``, ``play_type``, ``field_goal_result``,
            ``fg_make_prob``, ``kicker_player_id``, ``qtr`` and ``score_differential``. An attempt with no
            ``fg_make_prob`` is not rated.
        return_as_pandas: Return a pandas ``DataFrame`` instead of polars.

    Returns:
        One row per team, keyed by the nflverse abbreviation in both ``team_id`` and ``pos_team``: ``games``, then
        for each phase ``<phase>_n``, ``<phase>_epa_raw``, ``<phase>_epa_shrunk``, ``<phase>_epa_per_game`` and
        ``<phase>_rank`` (highest first); ``st_epa_per_game`` and ``st_rank``; ``fg_att``, ``fg_moe_raw``,
        ``fg_moe_shrunk`` and ``fg_rank``. The columns of :func:`sportsdataverse.cfb.cfb_special_teams_phase`.

    Raises:
        KeyError: If ``plays`` is missing a required column.

    Example:
        Quick start (``nfl_model_pbp`` carries ``fg_make_prob``; the nflverse ``load_nfl_pbp`` does not)::

            import polars as pl
            import sportsdataverse.nfl as nfl
            pbp = nfl.load_nfl_model_pbp(seasons=[2024]).filter(pl.col("season_type") == "REG")
            st = nfl.nfl_special_teams_phase(pbp)
            st.sort("st_rank").select("pos_team", "st_epa_per_game", "punt_epa_shrunk", "fg_moe_shrunk").head()

    See Also:
        * `nflfastR`_ -- the per-play EPA these phases sum.

    .. _nflfastR: https://www.nflfastr.com
    """
    out = _special_teams_table(_st_plays(plays), _K_PHASE, _FG_KAPPA)
    return out.to_pandas() if return_as_pandas else out
