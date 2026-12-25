"""CFB special teams by phase: punts, kickoffs and both returns as shrunk EPA per opportunity, plus FG makes over expected.

Every phase is EPA per opportunity measured from the kicking team's side, on the punt and kickoff plays that are not
garbage time by the score-margin rule :func:`cfb_adjusted_epa` uses. Kickoff rows carry the receiving team as
``pos_team``, so their EPA is negated for the kicking team. The two return phases are reported from the returning
team's side (the negative of the kicking team's value), so every phase reads higher = better.

Per phase and team: ``raw`` = the mean per opportunity, ``m`` = the league mean of the phase that season,
``shrunk = m + n / (n + k) * (raw - m)`` with ``n`` the team's opportunities and ``k`` a frozen signal-to-noise
penalty per phase. The per-game value is the shrunk deviation times the team's opportunities per game, and the
special-teams total is the sum of the four phases' per-game values. There is no opponent adjustment: special teams
carry almost no opponent signal.

Field goals are not EPA here. Each kicker's makes over expected per attempt (``fg_made - fg_make_prob``) is shrunk
toward the season's league mean with a beta-binomial prior of strength ``kappa`` attempts; a team's value is the
attempt-weighted mean of its kickers'. The play-by-play carries ``fg_make_prob`` on fourth down only, so an attempt on
an earlier down (6 to 9% of them, mostly in the last seconds of a half) is scored here with the bundled field-goal model that
fills the column. The league mean is not 0 (makes ran 2.6 points above the model in 2025), so read a value against the
other teams of its season.

``k`` per phase (split-half signal-to-noise, ratio of sums) and ``kappa`` (beta-binomial moments) were fitted on
2014-2023 FBS-vs-FBS games by ``tools/fit_cfb_special_teams_phase.py``; see the model-lineage page.
"""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse.cfb.cfb_adjusted_epa import _GARBAGE_MARGIN_COL, _rank
from sportsdataverse.cfb.cfb_opponent_adjust import flag_garbage_time

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["cfb_special_teams_phase"]

PHASES = ("punt", "kickoff", "punt_return", "kick_return")

# Fitted by tools/fit_cfb_special_teams_phase.py on 2014-2023 (opportunities). Comments: split-half reliability
# (Spearman-Brown) raw -> shrunk, 2014-2023 mean, then the 2024-2025 holdout. Kick returns are the one phase whose
# shrunk value is less reliable than its raw value on the train seasons (driven by 2020).
_K_PHASE: dict[str, float] = {
    "punt": 62.7,  # .408 -> .413; holdout .205 -> .299
    "kickoff": 155.4,  # .245 -> .279; holdout .341 -> .307
    "punt_return": 216.7,  # .158 -> .193; holdout .197 -> .211
    "kick_return": 123.5,  # .260 -> .251; holdout .173 -> .195
}
# Beta-binomial prior strength (attempts) for FG makes over expected, same fitter and seasons. Year-over-year
# correlation of the kicker value: .129 on 2014-2023 pairs (raw .103), .232 on the pairs ending in 2024-2025 (raw
# .059); with the season league mean removed it is .165 / .160 (raw .105 / .054). Every attempt is rated: one tried
# before fourth down is scored by the bundled model (see _fill_make_prob).
_FG_KAPPA = 99.1

_REQUIRED = (
    "game_id",
    "pos_team",
    "pos_team_id",
    "def_pos_team_id",
    "EPA",
    "punt",
    "kickoff_play",
    "fg_attempt",
    "fg_made",
    "fg_make_prob",
    "fg_kicker_player_id",
    "period",
    _GARBAGE_MARGIN_COL,
)

# What the bundled field-goal model reads; needed only when an attempt has no fg_make_prob.
_FG_SPOT, _FG_SEASON = "start.yardsToEndzone", "season"

# phase -> (row flag, team column, sign on EPA): the sign puts the value on that team's side.
_PHASE_ROWS = {
    "punt": ("punt", "pos_team_id", 1.0),
    "punt_return": ("punt", "def_pos_team_id", -1.0),
    "kickoff": ("kickoff_play", "def_pos_team_id", -1.0),
    "kick_return": ("kickoff_play", "pos_team_id", 1.0),
}


def _id(name: str, df: pl.DataFrame) -> pl.Expr:
    """String id; a float column (pandas with nulls) goes through Int64 first so ``123.0`` does not become ``"123.0"``."""
    col = pl.col(name)
    return (col.cast(pl.Int64) if df.schema[name].is_float() else col).cast(pl.Utf8)


def _frame(plays: pl.DataFrame | pd.DataFrame) -> pl.DataFrame:
    """Validated polars frame with string ids."""
    df = pl.from_pandas(plays) if not isinstance(plays, pl.DataFrame) else plays
    missing = [c for c in _REQUIRED if c not in df.columns]
    if missing:
        raise KeyError(f"cfb_special_teams_phase: plays is missing required columns {missing}")
    return df.with_columns(
        game_id=_id("game_id", df),
        pos_team_id=_id("pos_team_id", df),
        def_pos_team_id=_id("def_pos_team_id", df),
        fg_kicker_player_id=_id("fg_kicker_player_id", df),
    )


def _fill_make_prob(df: pl.DataFrame) -> pl.DataFrame:
    """``df`` with ``fg_make_prob`` filled on the field goals the play-by-play leaves unscored (downs 1 to 3).

    The bundled model reads the spot and the season, the same inputs as on fourth down. Without those columns or the
    model the attempts stay null and unrated, with a warning; one with no usable spot stays unrated too.
    """
    from sportsdataverse.cfb.cfb_fourth_down import _fg_make_prob

    unscored = (pl.col("fg_attempt") == True) & pl.col("fg_make_prob").is_null()
    todo = df.with_row_index("_i").filter(unscored)
    if todo.is_empty():
        return df
    why = [c for c in (_FG_SPOT, _FG_SEASON) if c not in df.columns]
    if not why:
        todo = todo.select(
            "_i", yards_to_goal=pl.col(_FG_SPOT).cast(pl.Float64), season=pl.col(_FG_SEASON).cast(pl.Float64)
        ).filter(pl.col("yards_to_goal").is_between(1, 99) & pl.col("season").is_finite())
        if todo.is_empty():
            return df
        made = pl.Series(_fg_make_prob(todo.drop("_i").to_pandas())).fill_nan(None)
        if made.null_count() == 0:
            return df.with_columns(fg_make_prob=df["fg_make_prob"].cast(pl.Float64).scatter(todo["_i"], made))
        why = ["the bundled field-goal model"]
    warnings.warn(
        f"cfb_special_teams_phase: {todo.height} field goals without fg_make_prob (tried before fourth down) stay "
        f"unrated; missing: {', '.join(why)}",
        stacklevel=3,
    )
    return df


def _kept(df: pl.DataFrame) -> pl.DataFrame:
    """Punt, kickoff and FG rows with EPA and both teams that are not garbage time by the score-margin rule."""
    st = df.filter(
        pl.col("EPA").is_not_null()
        & pl.col("pos_team_id").is_not_null()
        & pl.col("def_pos_team_id").is_not_null()
        & ((pl.col("punt") == True) | (pl.col("kickoff_play") == True) | (pl.col("fg_attempt") == True))
    )
    flagged = flag_garbage_time(
        st.with_columns(_abs_margin=pl.col(_GARBAGE_MARGIN_COL).abs()), margin_col="_abs_margin"
    )
    return flagged.filter(pl.col("garbage_time") == False).drop("_abs_margin", "garbage_time")


def _phase_plays(kept: pl.DataFrame) -> pl.DataFrame:
    """Long frame (phase, game_id, team_id, v): one row per opportunity, ``v`` on that team's side."""
    return pl.concat(
        [
            kept.filter(pl.col(flag) == True).select(
                phase=pl.lit(phase), game_id="game_id", team_id=pl.col(team), v=sign * pl.col("EPA")
            )
            for phase, (flag, team, sign) in _PHASE_ROWS.items()
        ]
    )


def _phase_values(units: pl.DataFrame) -> pl.DataFrame:
    """(phase, team_id, raw, n, m): mean per opportunity, opportunities, and the phase's league mean."""
    m = units.group_by("phase").agg(m=pl.col("v").mean())
    return units.group_by("phase", "team_id").agg(raw=pl.col("v").mean(), n=pl.len()).join(m, on="phase")


def _fg_attempts(kept: pl.DataFrame) -> pl.DataFrame:
    """(kicker_id, team_id, d, p): FG attempts with a make probability and a kicker; ``d = made - p``."""
    return kept.filter(
        (pl.col("fg_attempt") == True)
        & pl.col("fg_make_prob").is_not_null()
        & pl.col("fg_kicker_player_id").is_not_null()
    ).select(
        kicker_id="fg_kicker_player_id",
        team_id="pos_team_id",
        d=pl.col("fg_made").cast(pl.Float64) - pl.col("fg_make_prob"),
        p="fg_make_prob",
    )


def _fg_kicker_values(attempts: pl.DataFrame, kappa: float) -> pl.DataFrame:
    """Per kicker and team: attempts ``n``, raw makes over expected per attempt, the league mean ``mu``, shrunk."""
    mu = float(attempts["d"].mean()) if attempts.height else 0.0
    n = pl.col("n").cast(pl.Float64)
    return (
        attempts.group_by("kicker_id", "team_id")
        .agg(n=pl.len(), raw=pl.col("d").mean(), v=(pl.col("p") * (1 - pl.col("p"))).sum(), dsum=pl.col("d").sum())
        .with_columns(mu=pl.lit(mu))
        .with_columns(shrunk=pl.col("mu") + n / (n + kappa) * (pl.col("raw") - pl.col("mu")))
    )


@overload
def cfb_special_teams_phase(
    plays: pl.DataFrame | pd.DataFrame, *, return_as_pandas: Literal[False] = ...
) -> pl.DataFrame: ...


@overload
def cfb_special_teams_phase(plays: pl.DataFrame | pd.DataFrame, *, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


def cfb_special_teams_phase(
    plays: pl.DataFrame | pd.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Season special-teams value per team by phase (punt, kickoff, punt return, kick return) and FG makes over expected.

    Each phase is EPA per opportunity from the side of the team being rated (the kicking team for punts and
    kickoffs, the returning team for returns), on punt and kickoff plays outside garbage time by the score-margin
    rule. The displayed value is shrunk toward the phase's league mean by ``n / (n + k)``; the per-game value is
    that shrunk deviation times the team's opportunities per game, and ``st_epa_per_game`` sums the four phases.
    Field goals are rated as makes over expected per attempt (``fg_made - fg_make_prob``), each kicker shrunk with a
    beta-binomial prior and combined per team by attempts. No opponent adjustment. In-sample and descriptive.

    Args:
        plays: A cfbfastR-schema play-by-play frame (polars or pandas), one season, every play type (the punt,
            kickoff and FG rows are selected here) with ``game_id``, ``pos_team``, ``pos_team_id``,
            ``def_pos_team_id``, ``EPA``, ``punt``, ``kickoff_play``, ``fg_attempt``, ``fg_made``,
            ``fg_make_prob``, ``fg_kicker_player_id``, ``period`` and ``pos_score_diff_start``. With ``season`` and
            ``start.yardsToEndzone`` the field goals tried before fourth down, which have no ``fg_make_prob``, are
            rated too; without them they are left out, with a warning.
        return_as_pandas: Return a pandas ``DataFrame`` instead of polars.

    Returns:
        One row per team on either side of a kept punt or kickoff or with a rated FG attempt: ``team_id``,
        ``pos_team``, ``games`` (games in ``plays``), then for each phase ``<phase>_n`` (opportunities),
        ``<phase>_epa_raw`` (mean EPA per opportunity), ``<phase>_epa_shrunk`` (the display value),
        ``<phase>_epa_per_game`` (shrunk deviation from the league mean per game) and ``<phase>_rank`` (on
        ``_shrunk``, highest first); ``st_epa_per_game`` and ``st_rank``; ``fg_att``, ``fg_moe_raw``,
        ``fg_moe_shrunk`` and ``fg_rank``. A phase with no opportunities is null and adds 0 to the total.

    Raises:
        KeyError: If ``plays`` is missing a required column.

    Example:
        Quick start (``plays``: one season of play-by-play, every play type)::

            import sportsdataverse.cfb as cfb
            plays = cfb.load_cfb_pbp(seasons=2025)
            st = cfb.cfb_special_teams_phase(plays)
            st.sort("st_rank").select("pos_team", "st_epa_per_game", "punt_epa_shrunk", "fg_moe_shrunk").head()

    See Also:
        * `cfbfastR`_ -- the R package for the CFB play-by-play this reads.

    .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    out = _special_teams_table(_fill_make_prob(_frame(plays)), _K_PHASE, _FG_KAPPA)
    return out.to_pandas() if return_as_pandas else out


def _special_teams_table(df: pl.DataFrame, k_phase: dict[str, float], fg_kappa: float) -> pl.DataFrame:
    """The season table for a validated frame (:func:`_frame`) and one league's ``k`` per phase and FG ``kappa``."""
    kept = _kept(df)
    games = (
        pl.concat([df.select(team_id="pos_team_id", g="game_id"), df.select(team_id="def_pos_team_id", g="game_id")])
        .drop_nulls()
        .group_by("team_id")
        .agg(games=pl.col("g").n_unique().cast(pl.UInt32))
    )
    names = (
        df.select(team_id="pos_team_id", pos_team=pl.col("pos_team").cast(pl.Utf8))
        .drop_nulls()
        .unique("team_id", keep="first", maintain_order=True)
    )
    values = _phase_values(_phase_plays(kept))
    fg = _fg_kicker_values(_fg_attempts(kept), fg_kappa)
    rated = pl.concat([values.select("team_id"), fg.select("team_id")]).unique()
    out = rated.join(names, on="team_id", how="left").join(games, on="team_id", how="left").sort("team_id")
    g = pl.col("games").cast(pl.Float64)
    for phase in PHASES:
        k = k_phase[phase]
        n = pl.col("n").cast(pl.Float64)
        dev = n / (n + k) * (pl.col("raw") - pl.col("m"))
        v = values.filter(pl.col("phase") == phase).select(
            "team_id", pl.col("n").alias(f"{phase}_n"), pl.col("raw").alias(f"{phase}_epa_raw"), m="m", dev=dev
        )
        out = (
            out.join(v, on="team_id", how="left")
            .with_columns(
                (pl.col("m") + pl.col("dev")).alias(f"{phase}_epa_shrunk"),
                (pl.col("dev") * pl.col(f"{phase}_n").cast(pl.Float64) / g).alias(f"{phase}_epa_per_game"),
            )
            .drop("m", "dev")
            .with_columns(_rank(f"{phase}_epa_shrunk", descending=True).alias(f"{phase}_rank"))
        )
    total = pl.sum_horizontal(pl.col(f"{p}_epa_per_game").fill_null(0.0) for p in PHASES)
    team_fg = fg.group_by("team_id").agg(
        fg_att=pl.col("n").sum(),
        fg_moe_raw=pl.col("dsum").sum() / pl.col("n").sum(),
        fg_moe_shrunk=(pl.col("shrunk") * pl.col("n")).sum() / pl.col("n").sum(),
    )
    out = (
        out.with_columns(st_epa_per_game=total)
        .with_columns(st_rank=_rank("st_epa_per_game", descending=True))
        .join(team_fg, on="team_id", how="left")
        .with_columns(fg_att=pl.col("fg_att").cast(pl.UInt32), fg_rank=_rank("fg_moe_shrunk", descending=True))
    )
    return out
