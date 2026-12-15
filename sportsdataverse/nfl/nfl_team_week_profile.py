"""NFL team-week profile: offense and defense efficiency and tendencies, game by game and season to date.

One row per (game, team, side). ``side == "off"`` rows describe the team's offense; ``side == "def"`` rows describe
what its defense allowed (the same plays seen from the other side), so a matchup is one team's ``off`` row against
its opponent's ``def`` row.

Every metric comes in three columns:

* ``<metric>``: that game's value;
* ``<metric>_std``: the season to date ENTERING the game, from the team's games in strictly earlier weeks (sums of
  numerators over sums of denominators, never an average of averages); null in a team's first game. This is the
  column a pre-game consumer reads: it holds no play from the game itself or later (the per-play ``epa``,
  ``wp``, ``xpass`` and ``cpoe`` are model outputs, and those models' training seasons may include this one);
* ``<metric>_std_rank``: the rank of ``_std`` among that week's rows of the same side (teams on a bye have no
  row, so a week ranks only the teams that play it, and a postseason week only its 2-12 teams; ties share the
  lower rank), 1 = best for
  efficiency (offense highest, defense lowest; field position: offense starting closest to the end zone) and
  1 = highest for tendencies.

Plays are scrimmage plays: ``play_type`` ``"pass"`` or ``"run"`` with an ``epa`` and a ``down`` (kneels, spikes, kicks, two-point tries and penalties with no play are not), the plays
:func:`nfl_adjusted_epa_ledger` rates. Tendencies (``neutral_*``) are on neutral-script
plays only: win probability at the snap (``wp``, the offense's pre-snap model value) between 0.20 and 0.80 and more
than two minutes left in the half. A pass is a dropback (``qb_dropback``: passes, sacks and scrambles, though
nflverse's ``play_type`` calls a scramble a ``"run"``), the split ``xpass`` predicts; a run is a designed run.
Explosive: a dropback gaining 20 or more yards, a designed run 10 or more.
``xpass`` is nflfastR's model and runs a little above the dropback rate (2024 neutral snaps: 59.0% expected,
57.4% thrown), so the league's ``neutral_proe`` centers slightly below zero; compare teams, not the level.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

import polars as pl

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nfl_team_week_profile"]

#: neutral script: win probability at the snap in this band, and more than this many seconds left in the half
NEUTRAL_WP = (0.20, 0.80)
NEUTRAL_HALF_SECONDS = 120

_REQUIRED = (
    "season",
    "week",
    "season_type",
    "game_id",
    "play_id",
    "posteam",
    "defteam",
    "play_type",
    "epa",
    "success",
    "down",
    "yards_gained",
    "cpoe",
    "wp",
    "half_seconds_remaining",
    "game_seconds_remaining",
    "fixed_drive",
    "yardline_100",
    "xpass",
    "qb_dropback",
    "shotgun",
    "no_huddle",
)

# a dropback (pass, sack or scramble: nflverse codes a scramble play_type "run") is a pass, the rest designed
# runs: the split xpass predicts. A null qb_dropback falls back on play_type.
_PASS = pl.col("qb_dropback").cast(pl.Float64).fill_null((pl.col("play_type") == "pass").cast(pl.Float64)) == 1
_RUN = (pl.col("play_type") == "run") & ~_PASS
_NEUTRAL = pl.col("wp").is_between(*NEUTRAL_WP) & (pl.col("half_seconds_remaining") > NEUTRAL_HALF_SECONDS)
_ALL = pl.lit(True)

# metric -> (play mask, per-play value, higher is better for the OFFENSE; None for a tendency: rank 1 = highest).
# The rate is the mean of the value over the masked plays where it is not null.
_METRICS: dict[str, tuple[pl.Expr, pl.Expr, bool | None]] = {
    "epa_per_play": (_ALL, pl.col("epa"), True),
    "success_rate": (_ALL, pl.col("success"), True),
    "early_down_epa": (pl.col("down") <= 2, pl.col("epa"), True),
    "early_down_success_rate": (pl.col("down") <= 2, pl.col("success"), True),
    "pass_epa": (_PASS, pl.col("epa"), True),
    "pass_success_rate": (_PASS, pl.col("success"), True),
    "explosive_pass_rate": (_PASS, (pl.col("yards_gained") >= 20).cast(pl.Float64), True),
    "rush_epa": (_RUN, pl.col("epa"), True),
    "rush_success_rate": (_RUN, pl.col("success"), True),
    "explosive_rush_rate": (_RUN, (pl.col("yards_gained") >= 10).cast(pl.Float64), True),
    "cpoe": (_PASS, pl.col("cpoe"), True),
    "neutral_epa_per_play": (_NEUTRAL, pl.col("epa"), True),
    "neutral_success_rate": (_NEUTRAL, pl.col("success"), True),
    "neutral_pass_rate": (_NEUTRAL, _PASS.cast(pl.Float64), None),
    "neutral_proe": (_NEUTRAL, _PASS.cast(pl.Float64) - pl.col("xpass"), None),
    "neutral_shotgun_rate": (_NEUTRAL, pl.col("shotgun").cast(pl.Float64), None),
    "neutral_no_huddle_rate": (_NEUTRAL, pl.col("no_huddle").cast(pl.Float64), None),
    "neutral_seconds_per_play": (_NEUTRAL, pl.col("_secs"), None),
}
# per-drive metrics: (per-drive value, higher is better for the offense)
_DRIVE_METRICS: dict[str, tuple[pl.Expr, bool]] = {
    "epa_per_drive": (pl.col("_drive_epa"), True),
    "drive_start_yardline_100": (pl.col("_drive_start"), False),
}
_KEYS = ("season", "week", "season_type", "game_id", "team", "opponent", "side")


def _scrimmage(plays: pl.DataFrame) -> pl.DataFrame:
    """Scrimmage plays with the snap-to-snap seconds of a play that follows another in the same drive."""
    return (
        plays.filter(
            pl.col("play_type").is_in(["pass", "run"])
            & (_PASS | _RUN)
            & pl.col("epa").is_not_null()
            & pl.col("posteam").is_not_null()
            & pl.col("down").is_not_null()
        )
        .with_columns(pl.col("game_id").cast(pl.Utf8), pl.col("success", "cpoe", "xpass").cast(pl.Float64))
        .sort("game_id", "play_id")
        .with_columns(
            _secs=(pl.col("game_seconds_remaining").shift(1) - pl.col("game_seconds_remaining"))
            .over("game_id", "fixed_drive")
            .cast(pl.Float64)
        )
        # a clock that runs backwards is a source error (1 of 19,679 neutral snaps in 2024), not a pace
        .with_columns(_secs=pl.when(pl.col("_secs") >= 0).then(pl.col("_secs")))
    )


def _game_sums(sc: pl.DataFrame) -> pl.DataFrame:
    """Per (game, team, side): numerator and denominator of every metric, plays and drives."""
    parts = []
    for side, team, opp in (("off", "posteam", "defteam"), ("def", "defteam", "posteam")):
        drives = (
            sc.group_by("game_id", "posteam", "defteam", "fixed_drive")
            .agg(_drive_epa=pl.col("epa").sum(), _drive_start=pl.col("yardline_100").first())
            .group_by("game_id", team)
            .agg(
                drives=pl.len(),
                **{f"{m}__num": v.sum() for m, (v, _) in _DRIVE_METRICS.items()},
                # each its own denominator: a drive whose first snap has no spot has no start
                **{f"{m}__den": v.is_not_null().sum() for m, (v, _) in _DRIVE_METRICS.items()},
            )
        )
        agg = []
        for m, (mask, value, _) in _METRICS.items():
            v = pl.when(mask).then(value)
            agg += [v.sum().alias(f"{m}__num"), v.is_not_null().sum().alias(f"{m}__den")]
        parts.append(
            sc.group_by("season", "week", "season_type", "game_id", team, opp)
            .agg(pl.len().alias("plays"), *agg)
            .join(drives, on=["game_id", team], how="left")
            .rename({team: "team", opp: "opponent"})
            .with_columns(side=pl.lit(side))
        )
    return pl.concat(parts)


def _rate(num: str, den: str) -> pl.Expr:
    return pl.when(pl.col(den) > 0).then(pl.col(num) / pl.col(den))


def _profile(sums: pl.DataFrame) -> pl.DataFrame:
    """Game values, season to date entering each game (strictly earlier weeks), and that week's league ranks."""
    names = [*_METRICS, *_DRIVE_METRICS]
    counts = ["plays", *[f"{m}__{p}" for m in names for p in ("num", "den")]]
    group = ["season", "team", "side"]
    # season to date is a running sum over weeks: a repeated week (a game twice in the input) would leak one
    # copy into the other's _std, so it is refused
    repeated = sums.filter(sums.select(*group, "week").is_duplicated())
    if repeated.height:
        raise ValueError(f"nfl_team_week_profile: a team plays twice in one week: {repeated.row(0, named=True)}")
    s = sums.sort(*group, "week").with_columns(
        games_std=pl.int_range(pl.len()).over(group).cast(pl.UInt32),
        **{f"{c}_std": pl.col(c).cum_sum().shift(1).over(group) for c in counts},
    )
    higher = {m: hb for m, (_, _, hb) in _METRICS.items()} | {m: hb for m, (_, hb) in _DRIVE_METRICS.items()}
    exprs: list[pl.Expr] = [_rate("plays_std", "games_std").alias("plays_per_game_std")]
    for m in names:
        exprs += [_rate(f"{m}__num", f"{m}__den").alias(m), _rate(f"{m}__num_std", f"{m}__den_std").alias(f"{m}_std")]
    s = s.with_columns(exprs)
    week = ["season", "week", "side"]
    ranks = []
    for m in names:
        hb = higher[m]
        col = pl.col(f"{m}_std")
        if hb is None:
            rank = col.rank(method="min", descending=True)
        else:
            # offense: higher is better when hb; defense: the reverse
            best_high = pl.lit(hb) == (pl.col("side") == "off")
            rank = pl.when(best_high).then(col.rank(method="min", descending=True)).otherwise(col.rank(method="min"))
        ranks.append(rank.over(week).cast(pl.UInt32).alias(f"{m}_std_rank"))
    s = s.with_columns(ranks)
    cols = [*_KEYS, "plays", "drives", "games_std", "plays_per_game_std"]
    for m in names:
        cols += [m, f"{m}_std", f"{m}_std_rank"]
    return s.select(cols).sort("season", "week", "game_id", "side", "team")


@overload
def nfl_team_week_profile(
    plays: pl.DataFrame | pd.DataFrame, *, return_as_pandas: Literal[False] = ...
) -> pl.DataFrame: ...


@overload
def nfl_team_week_profile(plays: pl.DataFrame | pd.DataFrame, *, return_as_pandas: Literal[True]) -> pd.DataFrame: ...


def nfl_team_week_profile(
    plays: pl.DataFrame | pd.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Per team-game offense and defense profile: efficiency and neutral-script tendencies, with season to date and ranks.

    Builds the offense-vs-defense matchup table (each offense against the opposing defense): per game and side,
    EPA and success overall, on early downs, passing and rushing; explosive pass and run rates (by yards: 20+ passing, 10+
    rushing, not :func:`nfl_adjusted_breakdowns`' EPA rule); CPOE; EPA per drive
    and drive starting field position; and the neutral-script tendencies (pass rate, pass rate over expected,
    shotgun and no-huddle rates, seconds per play) and neutral EPA and success. Each metric also carries its season
    to date entering the game (strictly earlier weeks only, so no play from the game or later reaches it) and that week's
    league rank. See the module docstring for the definitions.

    Args:
        plays: One NFL season of nflverse-schema play-by-play (``nfl_model_pbp``), polars or pandas, every play type
            and season type wanted (season to date runs through the postseason weeks). Needs ``season``, ``week``,
            ``season_type``, ``game_id``, ``play_id``, ``posteam``, ``defteam``, ``play_type``, ``epa``,
            ``success``, ``down``, ``yards_gained``, ``cpoe``, ``wp``, ``half_seconds_remaining``,
            ``game_seconds_remaining``, ``fixed_drive``, ``yardline_100``, ``xpass``, ``qb_dropback``,
            ``shotgun`` and ``no_huddle``.
        return_as_pandas: Return a pandas ``DataFrame`` instead of polars.

    Returns:
        One row per (game, team, side), sorted by ``season``, ``week``, ``game_id``, ``side``, ``team``: the keys
        ``season``, ``week``, ``season_type``, ``game_id``, ``team`` and ``opponent`` (nflverse abbreviations),
        ``side`` (``"off"`` or ``"def"``); ``plays`` and ``drives`` in the game; ``games_std`` (games before this
        one) and ``plays_per_game_std``; then ``<metric>``, ``<metric>_std`` and ``<metric>_std_rank`` for
        ``epa_per_play``, ``success_rate``, ``early_down_epa``, ``early_down_success_rate``, ``pass_epa``,
        ``pass_success_rate``, ``explosive_pass_rate``, ``rush_epa``, ``rush_success_rate``,
        ``explosive_rush_rate``, ``cpoe``, ``neutral_epa_per_play``, ``neutral_success_rate``,
        ``neutral_pass_rate``, ``neutral_proe``, ``neutral_shotgun_rate``, ``neutral_no_huddle_rate``,
        ``neutral_seconds_per_play``, ``epa_per_drive`` and ``drive_start_yardline_100``.

    Raises:
        KeyError: If ``plays`` is missing a required column.
        ValueError: If a team plays twice in one week of the input (a game included twice).

    Example:
        A week's matchups: each offense against the defense it faces, entering the game::

            import polars as pl
            import sportsdataverse.nfl as nfl
            pbp = nfl.load_nfl_model_pbp(seasons=[2024])
            prof = nfl.nfl_team_week_profile(pbp)
            wk = prof.filter(pl.col("week") == 10)
            off = wk.filter(pl.col("side") == "off").select("game_id", "team", "opponent", "epa_per_play_std_rank")
            dfn = wk.filter(pl.col("side") == "def").select(
                "game_id", opponent="team", def_rank="epa_per_play_std_rank"
            )
            off.join(dfn, on=["game_id", "opponent"])

    See Also:
        * `nflfastR`_ -- the per-play EPA, success, CPOE and expected pass rate this reads.

    .. _nflfastR: https://www.nflfastr.com
    """
    df = plays if isinstance(plays, pl.DataFrame) else pl.from_pandas(plays)
    missing = [c for c in _REQUIRED if c not in df.columns]
    if missing:
        raise KeyError(f"nfl_team_week_profile: plays are missing required columns {missing}")
    repeated = df.filter(df.select("game_id", "play_id").is_duplicated())
    if repeated.height:
        # a game given twice with the same ids would be summed into one game, doubling it
        raise ValueError(
            f"nfl_team_week_profile: repeated (game_id, play_id) plays, e.g. {repeated.row(0, named=True)['game_id']}"
        )
    out = _profile(_game_sums(_scrimmage(df)))
    return out.to_pandas() if return_as_pandas else out
