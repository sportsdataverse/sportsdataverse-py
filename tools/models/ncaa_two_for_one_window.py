"""Can college 2-for-1s be flagged? The floor and window method of ``nba_two_for_one_window.py``, on NCAA clocks.

Run (the published ``ncaa_{mbb,wbb}_pbp`` releases in one folder; ``--pro`` adds the NBA / WNBA comparison
rows, read from the ``{nba,wnba}_stats_{possessions,schedules}`` releases)::

    uv run python tools/models/ncaa_two_for_one_window.py <ncaa_pbp_dir> [--pro]

Possessions are built from every play-by-play row (``poss_num``; the possessions release leaves out those
with an unknown lineup), Division I against Division I, outside garbage time. Only periods before the last
regulation one count: the men's first half, the women's quarters 1-3 (or first half, through 2014-15). In a
men's second half within 10 points a first shot with 20 seconds left is followed by another possession 80% of the
time against 22% in the first half (2019-20 to 2025-26): late fouling, not a 2-for-1. 2009-10 is left out: its release
has about 10 possessions a game (the parse left player names in the event type).

Regimes (``REGIMES``): men's 35-second clock (2011-2015, ending years), men's and women's 30 seconds split
at 2020, the first season both reset the clock to 20 after an offensive rebound, and the women's halves
(2011-2015). Written beside this file:

* ``ncaa_two_for_one_window.csv``, two curves in 1-second bins per regime, as in the NBA script:
  ``extra_by_first_shot`` and ``go_by_change`` (``rate``, the ``natural`` rate of an ordinary possession
  with the same time, and ``excess`` = rate minus natural, the hurry; ``excess_near`` is the excess against
  possessions starting 60-120 s before the period's end). With ``--pro``, the NBA and WNBA too (quarters 1-3).
* ``ncaa_two_for_one_summary.csv``, one row per league, regime and season (null: pooled): clock checks
  (``clock_null``, the share of rows with no readable clock; ``whole_tens``, the share of first shots at 10-109 s whose clock ends in 0, 0.10 when
  nothing is rounded), the ``floor`` (a season row gives that season's own; every ``hurry`` uses the
  regime's pooled one), and ``hurry`` with its 90% interval from 1,000 resamples of whole
  games: the excess pooled over the window the NBA's would scale to, ``(floor + 6, floor + 19]``.
  The ordinary rate is held fixed, which on pro seasons made the interval about 1% too narrow (``hurry_near`` 5%).
  ``hurry_near`` uses possessions starting 60-120 s before the period's end as the ordinary ones.
  ``window_lo`` / ``window_hi`` are the NBA rule's window on the pooled curve, null when there is none.

* ``ncaa_two_for_one_teams.csv``, 2021-22 to 2025-26: each team's ``hurry`` against its own ordinary
  possessions (so a fast team does not count as hurrying), with ``z``, its distance from the league mean in
  binomial standard errors. Teams with at least ``TEAM_MIN`` window possessions over the five seasons.

Result: the NBA rule does not transfer to college. The clocks are good enough and the floor is there (36 s for
the men's 30-second clock, 34-35 for the women's, 41 for the men's 35; the 20-second reset did not move it),
but no 1-second bin of any regime reaches ``EXCESS_MIN``, where the NBA's peaks above 0.25, so the rule gives
no window. ``sportsdataverse.mbb.ncaa_two_for_one_flags`` moves the NBA's to these floors instead and marks what
teams did, not what they meant. That is not "college teams never do it": against the nearer
baseline the men's hurry since 2019-20 is 0.039, with every second from 45 to 52 between 0.040 and 0.054
(``excess_near``), it has grown since 2011, and one team a league stands out (St. Thomas's men, Creighton's
women) after correcting for about 360 teams and for ``z`` spreading wider than chance (standard deviations 1.3
and 1.2). Nor is the rule a clean line between leagues: on its own data the WNBA, which uses the NBA's window,
gets only (41, 42], so its flag rests on weaker evidence.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_loaders import load_nba_stats_possessions, load_nba_stats_schedules
from sportsdataverse.nba.nba_possession_flags import TWO_FOR_ONE_GO_FLOOR, _after_opponent
from sportsdataverse.wnba.wnba_loaders import load_wnba_stats_possessions, load_wnba_stats_schedules

if TYPE_CHECKING or __package__:
    from .nba_two_for_one_window import EXCESS_MIN, MID, pick_floor
    from .release_season import release_season
else:  # Standalone script
    from nba_two_for_one_window import EXCESS_MIN, MID, pick_floor
    from release_season import release_season

#: (league, regime) -> (ending years, shot clock, last regulation period)
REGIMES: dict[tuple[str, str], tuple[range, int, int]] = {
    ("mens", "35s"): (range(2011, 2016), 35, 2),
    ("mens", "30s"): (range(2016, 2020), 30, 2),
    ("mens", "30s_reset20"): (range(2020, 2027), 30, 2),
    ("womens", "30s_halves"): (range(2011, 2016), 30, 2),
    ("womens", "30s_quarters"): (range(2016, 2020), 30, 4),
    ("womens", "30s_quarters_reset20"): (range(2020, 2027), 30, 4),
}
CODE = {"mens": "mbb", "womens": "wbb"}
NEAR = (60.0, 120.0)
#: the NBA window, (33, 46], measured from its floor of 27
SCALED = (6.0, 19.0)
TEAM_SEASONS = range(2022, 2027)
TEAM_MIN = 30
N_BOOT = 1000
PBP_COLS = [
    "contest_id", "season", "period", "clock", "home", "away", "home_espn_team_id", "away_espn_team_id",
    "event_team", "event_type", "event_result", "poss_num", "poss_team", "is_garbage_time",
]  # fmt: skip


def seconds() -> pl.Expr:
    """``MM:SS`` as seconds left in the period; null when it does not parse."""
    parts = pl.col("clock").str.split(":")
    mins, secs = (parts.list.get(i, null_on_oob=True).cast(pl.Float64, strict=False) for i in (0, 1))
    return mins * 60 + secs


def possessions(pbp: pl.DataFrame) -> pl.DataFrame:
    """One row per ``poss_num``: the change clock, the offense's first shot and whether the ball comes back.

    The clocks follow ``add_two_for_one_flags``: the change clock is the previous possession's last event,
    or a period's first possession's own first event.
    """
    shot = pl.col("event_result").is_in(["made", "missed"]) & (pl.col("event_type") != "Free Throw")
    # the parse gives the possession to the shooter's team: true of every shot of 2010-11 to 2025-26
    has_ball = pl.col("event_team").eq_missing(pl.col("poss_team"))
    other = pbp.filter(shot & pl.col("poss_team").is_not_null() & ~has_ball).height
    if other:
        raise ValueError(f"{other} shots are by a team that does not have the possession")
    d1 = pl.all_horizontal(
        pl.col(c).cast(pl.Utf8).fill_null("").str.len_chars() > 0 for c in ("home_espn_team_id", "away_espn_team_id")
    )
    p = (
        pbp.filter(pl.col("poss_num").is_not_null() & pl.col("poss_team").is_not_null())
        .with_columns(seconds().alias("_sec"), d1.alias("is_d1_game"))
        .group_by("contest_id", "poss_num", maintain_order=True)
        .agg(
            pl.col("season", "period", "home", "away", "is_d1_game").first(),
            pl.col("poss_team").first().alias("offense_team_id"),
            pl.col("_sec").first().alias("_start"),
            pl.col("_sec").last().alias("_end"),
            pl.col("_sec").filter(shot).first().alias("first_shot_clock"),
            pl.col("is_garbage_time").any(),
        )
        .rename({"contest_id": "game_id", "poss_num": "possession_number"})
        .sort("game_id", "possession_number")
    )
    side = ["game_id", "period"]
    p = p.with_columns(
        pl.coalesce(pl.col("_end").shift(1).over(side), pl.col("_start")).alias("change_clock"),
        pl.when(pl.col("offense_team_id") == pl.col("home"))
        .then(pl.col("away"))
        .otherwise(pl.col("home"))
        .alias("defense_team_id"),
        pl.lit(0).alias("points"),  # _after_opponent totals points too; only the ball coming back is read
    ).with_row_index("_row")
    back = _after_opponent(p, pl.col("change_clock") > 0).select("_row", pl.col("_back").alias("extra_possession"))
    return p.join(back, on="_row", how="left").drop("_row", "_start", "points")


def early(p: pl.DataFrame, last: int) -> pl.DataFrame:
    """Possessions of Division I games in the periods before the last regulation one, outside garbage time."""
    return p.filter((pl.col("period") < last) & pl.col("is_d1_game") & (pl.col("is_garbage_time") == False))  # noqa: E712


def extra_curve(p: pl.DataFrame) -> pl.DataFrame:
    return (
        p.drop_nulls("first_shot_clock")
        .group_by(pl.col("first_shot_clock").floor().alias("bin"))
        .agg(pl.len().alias("n"), pl.col("extra_possession").mean().alias("rate"))
        .sort("bin")
    )


def floor_of(p: pl.DataFrame, shot_clock: int) -> float:
    """The NBA script's change point, its candidates and range moved with the shot clock (candidates widened)."""
    curve = extra_curve(p).with_columns(pl.lit(None, dtype=pl.Int64).alias("season"))
    cands = tuple(float(f) for f in range(shot_clock - 2, shot_clock + 12))
    return pick_floor(curve, floors=cands, step_range=(shot_clock - 8.0, shot_clock + 16.0))


def with_natural(p: pl.DataFrame, floor: float, base: tuple[float, float] = MID) -> pl.DataFrame:
    """``go``, the ``natural`` chance of a first shot as early, from possessions starting in ``base``, and the gap."""
    mid = p.filter((pl.col("change_clock") > base[0]) & (pl.col("change_clock") <= base[1]))
    took = np.sort((mid["change_clock"] - mid["first_shot_clock"]).drop_nulls().to_numpy())
    spare = (p["change_clock"] - floor).to_numpy() + 1e-9
    return p.with_columns(
        (pl.col("first_shot_clock") >= floor).fill_null(False).cast(pl.Float64).alias("go"),
        pl.Series("natural", np.searchsorted(took, spare, side="right") / mid.height),
    ).with_columns((pl.col("go") - pl.col("natural")).alias("excess"))


def go_curve(p: pl.DataFrame, floor: float) -> pl.DataFrame:
    return (
        with_natural(p, floor)
        .with_columns(with_natural(p, floor, NEAR)["excess"].alias("excess_near"))
        .group_by(pl.col("change_clock").ceil().alias("bin"))
        .agg(pl.len().alias("n"), pl.col("go").mean().alias("rate"), pl.col("natural", "excess", "excess_near").mean())
        .sort("bin")
    )


def window_of(go: pl.DataFrame, floor: float) -> tuple[float, float] | None:
    """The NBA rule's window, the run of bins around the peak at ``EXCESS_MIN`` or more: None when the peak is below."""
    near = go.filter(pl.col("bin").is_between(floor + 1, floor + 30)).sort("bin")
    hit = near.filter(pl.col("excess") >= EXCESS_MIN)["bin"].to_list()
    if not hit:
        return None
    peak = near["bin"][near["excess"].arg_max()]
    lo = hi = peak
    while lo - 1 in hit:
        lo -= 1
    while hi + 1 in hit:
        hi += 1
    return lo - 1, hi


def hurry(p: pl.DataFrame, floor: float, base: tuple[float, float] = MID) -> dict[str, float]:
    """Mean excess over the scaled window, with a whole-game bootstrap interval."""
    w = with_natural(p, floor, base).filter(
        (pl.col("change_clock") > floor + SCALED[0]) & (pl.col("change_clock") <= floor + SCALED[1])
    )
    g = w.group_by("game_id").agg(pl.col("excess").sum().alias("a"), pl.len().alias("b")).sort("game_id")
    a, b = g["a"].to_numpy(), g["b"].to_numpy().astype(float)
    rng = np.random.default_rng(0)
    reps = []
    for _ in range(N_BOOT):
        i = rng.integers(0, len(a), len(a))
        reps.append(a[i].sum() / b[i].sum())
    lo, hi = np.quantile(reps, [0.05, 0.95])
    return {"n": w.height, "games": g.height, "go_rate": w["go"].mean(), "hurry": a.sum() / b.sum(), "lo": lo, "hi": hi}


def team_hurry(p: pl.DataFrame, floor: float) -> pl.DataFrame:
    """``hurry`` per team against its own ordinary possessions, and ``z`` from the league mean."""
    rows = []
    for (team,), d in p.group_by(["offense_team_id"]):
        if d.filter(pl.col("change_clock").is_between(*MID, closed="right")).is_empty():
            continue
        w = with_natural(d, floor).filter(
            (pl.col("change_clock") > floor + SCALED[0]) & (pl.col("change_clock") <= floor + SCALED[1])
        )
        if w.height >= TEAM_MIN:
            var = (w["natural"] * (1 - w["natural"])).mean()
            rows.append(
                {"team": team, "n": w.height, "go_rate": w["go"].mean(), "hurry": w["excess"].mean(), "var": var}
            )
    t = pl.DataFrame(rows)
    mean = (t["hurry"] * t["n"]).sum() / t["n"].sum()
    return (
        t.with_columns(((pl.col("hurry") - mean) / (pl.col("var") / pl.col("n")).sqrt()).alias("z"))
        .drop("var")
        .sort("z", "team", descending=[True, False])
    )


def summary_row(
    league: str, regime: str, season: int | None, p: pl.DataFrame, floor: float, **more: float | None
) -> dict:
    near = hurry(p, floor, NEAR)
    return {
        "league": league, "regime": regime, "season": season, "floor": floor, **hurry(p, floor),
        "hurry_near": near["hurry"], "near_lo": near["lo"], "near_hi": near["hi"], **more,
    }  # fmt: skip


def curve_rows(league: str, regime: str, name: str, curve: pl.DataFrame) -> pl.DataFrame:
    head = (pl.lit(league).alias("league"), pl.lit(regime).alias("regime"), pl.lit(name).alias("curve"))
    return curve.filter(pl.col("bin").is_between(10, 90)).select(*head, pl.all())


def pro_frame(league: str, season: int) -> pl.DataFrame:
    """A pro season in the same shape: regular season, quarters 1-3, outside garbage time."""
    cols = ["game_id", "period", "change_clock", "first_shot_clock", "is_garbage_time"]
    if league == "nba":  # these loaders take the season's START year, the WNBA ones its year
        d, s = (
            release_season(load_nba_stats_possessions, season - 1),
            release_season(load_nba_stats_schedules, season - 1),
        )
    else:
        d, s = release_season(load_wnba_stats_possessions, season), release_season(load_wnba_stats_schedules, season)
    d = d.select(cols)
    regular = s.filter(pl.col("season_type") == "regular-season").select("game_id").unique()
    return d.join(regular, on="game_id", how="semi").filter(
        (pl.col("period") < 4) & (pl.col("is_garbage_time") == False)  # noqa: E712
    )


def main(ncaa: Path, pro: bool) -> None:
    curves, rows, teams = [], [], []
    for (league, regime), (seasons, shot_clock, last) in REGIMES.items():
        frames, checks = [], []
        for season in seasons:
            pbp = pl.read_parquet(ncaa / f"ncaa_{CODE[league]}_pbp_{season}.parquet", columns=PBP_COLS)
            p = possessions(pbp)
            tens = p.filter(pl.col("first_shot_clock").is_between(10, 109))["first_shot_clock"]
            checks.append(
                {"clock_null": pbp.select(seconds().is_null().mean()).item(), "whole_tens": (tens % 10 == 0).mean()}
            )
            frames.append(early(p, last))
        pooled = pl.concat(frames)
        floor = floor_of(pooled, shot_clock)
        go = go_curve(pooled, floor)
        curves += [curve_rows(league, regime, "extra_by_first_shot", extra_curve(pooled))]
        curves += [curve_rows(league, regime, "go_by_change", go)]
        window = dict(zip(("window_lo", "window_hi"), window_of(go, floor) or (None, None), strict=True))
        mean = {k: float(np.mean([c[k] for c in checks])) for k in checks[0]}
        rows.append(summary_row(league, regime, None, pooled, floor, **mean, **window))
        for season, p, chk in zip(seasons, frames, checks, strict=True):
            rows.append({**summary_row(league, regime, season, p, floor, **chk), "floor": floor_of(p, shot_clock)})
        if seasons[-1] == TEAM_SEASONS[-1]:
            recent = pooled.filter(pl.col("season").is_in(list(TEAM_SEASONS)))
            teams.append(team_hurry(recent, floor).select(pl.lit(league).alias("league"), pl.all()))
        print(league, regime, "floor", floor, "window", window_of(go, floor), flush=True)
    for league in ("nba", "wnba") if pro else ():
        frames = [pro_frame(league, s) for s in range(2016, 2027)]
        pooled = pl.concat(frames)
        go = go_curve(pooled, TWO_FOR_ONE_GO_FLOOR)
        curves.append(curve_rows(league, "24s", "go_by_change", go))
        window = dict(zip(("window_lo", "window_hi"), window_of(go, TWO_FOR_ONE_GO_FLOOR) or (None, None), strict=True))
        rows.append(summary_row(league, "24s", None, pooled, TWO_FOR_ONE_GO_FLOOR, **window))
        rows += [summary_row(league, "24s", s, p, TWO_FOR_ONE_GO_FLOOR) for s, p in zip(range(2016, 2027), frames)]
    here = Path(__file__)
    pl.concat(curves, how="diagonal_relaxed").write_csv(here.with_suffix(".csv"), float_precision=5)
    pl.concat(teams).write_csv(here.with_name("ncaa_two_for_one_teams.csv"), float_precision=5)
    out = pl.DataFrame(rows, infer_schema_length=None)
    out.write_csv(here.with_name("ncaa_two_for_one_summary.csv"), float_precision=5)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="College 2-for-1 floors and windows, from the published play-by-play.")
    ap.add_argument("ncaa", type=Path, metavar="ncaa_pbp_dir", help="folder of ncaa_{mbb,wbb}_pbp_<season>.parquet")
    ap.add_argument("--pro", action="store_true", help="add the NBA / WNBA comparison rows, from the releases")
    args = ap.parse_args()  # also refuses the old second folder, which would otherwise drop the pro rows unnoticed
    main(args.ncaa, args.pro)
