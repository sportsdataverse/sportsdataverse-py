"""Possessions in the 2-for-1 window that end before any shot: should they count as ``went``?

The flag (:func:`~sportsdataverse.nba.nba_possession_flags.add_two_for_one_flags`) calls a possession
``went`` on its first shot, so an early turnover or foul trip is ``other``. This measures what moving
those that end at or above ``GO_FLOOR`` (an *early end*) into ``went`` would change, and whether the
data can tell a team that was going from one that was not.

Run (reads the published ``{nba,wnba}_stats_{possessions,schedules}`` releases)::

    uv run python tools/models/nba_two_for_one_early_ends.py

Regular seasons, with ``two_for_one_summary``'s filter (no garbage time; period 4 and overtime within
10 points). Written beside this file as ``nba_two_for_one_early_ends.csv``, long form
(``league, season, measure, n, value, lo, hi``; season null is the pooled 2015-16 to 2025-26 span, the
calibration's own). Intervals are 90%, from 1,000 resamples of whole games (team ranks and the
team-level correlations resample teams' whole seasons).

* ``n_*``: window possessions by what happened. ``early_tov`` / ``early_trip``: no shot, the possession over with
  27 or more seconds left, on a turnover or on free throws (an early end that was neither raises: there are none in
  any season). ``gap_noshot`` / ``gap_shot``: over, or first shot, between 24 and 27 s and the end above 24. The
  early ones are the candidates, the gap ones stay ``other`` either way.
* ``extra_*`` and ``net_*``: ``P(extra_possession)`` and mean ``sequence_net`` of each group.
* ``go_rate`` / ``go_rate_early`` and ``extra_went`` / ``extra_went_early``: today's rule and the rule
  that counts early ends as ``went``. ``net_diff*``: the summary's clock-matched went minus held under
  today's rule, the early-end rule, and with no-shot possessions out of both sides (``_shots_only``).
  ``net_diff_split`` divides the early ends between the two choices at each second's own go rate. Pooled only, the
  other ``SCENARIOS``: both as ``held``, only turnovers as ``went``, and the two treated in opposite ways.
* ``rank_*``: the two rules' team orders within a season (Spearman, mean and largest move), on go rate
  and on the went extra-possession rate. ``rank_go_noise_move`` is the mean move from resampling each
  team's own games under today's rule: how far luck alone shifts a team.
* ``{tov,trip,go}_obs``, ``_mid`` and ``_near``: the share of window possessions that ended early on a
  turnover, on free throws, or went, beside the share of ordinary possessions that did the same within
  the same number of seconds. ``_mid`` possessions started 2-10 minutes before a period's end, ``_near``
  ones 60-120 seconds before it, where the foul bonus is closer to the window's. Both sides are periods
  1-3. ``_excess_mid`` / ``_excess_near`` is the difference. ``trip_obs_late`` is period 4 and overtime,
  where a trailing team fouls on purpose.
* ``tov_rate_ratio`` / ``trip_rate_ratio``: the window's early ends over the number expected at the ordinary
  rate for the seconds each possession was exposed (``n`` is that expected number, rounded down; see :func:`expected`).
* ``used_tov`` / ``used_went``: mean seconds used by an early turnover, and before a went's first shot.
* ``team_corr_*``: across team-seasons, the go rate against the rate of all early ends, and of early turnovers.

Result: they stay ``other``, because whether the team was going cannot be read from the row. Together they fit
some hurry: in periods 1-3 early turnovers come at 1.51 times the ordinary rate (WNBA 1.21) and early trips at
1.72 (1.48, where the foul bonus may be part of it), so some probably were tries to go. But most match the
ordinary rate, and no row says which kind it is. Early ends are 18% of NBA window possessions (19% WNBA).
Counting them as ``went`` would lift every go rate (NBA 0.68 to 0.74, WNBA 0.51 to 0.61) and move a team 1.3
places on average, against 3.7 from luck; the WNBA's margin is thinner, 1.2 against 1.9. Leaving them out
matters for ``net_diff``, 0.52 today (WNBA 0.56), and how much depends on which of them were going. With all
of them as ``went``, or split by each second's go rate, it is 0.42 (0.44); with all as ``held``, 0.48 (0.49);
with no-shot possessions out of both sides, 0.48 (0.51). Those are scenarios, not bounds: a turnover averages
-0.64 net and a trip +1.16, so treating the two differently takes it from -0.01 (-0.06), turnovers went and
trips held, to 0.90 (0.95), the reverse. The rates above don't settle which one is right.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import polars as pl
from release_season import release_season

from sportsdataverse.nba.nba_loaders import load_nba_stats_possessions, load_nba_stats_schedules
from sportsdataverse.nba.nba_possession_flags import (
    TWO_FOR_ONE_GO_FLOOR,
    TWO_FOR_ONE_SHOT_CLOCK,
    two_for_one_summary,
)
from sportsdataverse.wnba.wnba_loaders import load_wnba_stats_possessions, load_wnba_stats_schedules

SEASONS = {"nba": range(1997, 2027), "wnba": range(2006, 2027)}
POOL = range(2016, 2027)
MID = (120.0, 600.0)
NEAR = (60.0, 120.0)
N_BOOT = 1000
CI = 0.90
COLS = [
    "game_id", "period", "possession_number", "offense_team_id", "defense_team_id", "start_seconds_remaining",
    "end_seconds_remaining", "points", "fta", "tov", "is_garbage_time", "seconds_to_first_shot", "change_clock",
    "first_shot_clock", "two_for_one", "extra_possession", "sequence_points", "sequence_points_allowed",
    "sequence_net", "margin_at_change",
]  # fmt: skip
GROUPS = ("went", "held", "early_tov", "early_trip", "gap_noshot", "gap_shot")
EARLY = ("early_tov", "early_trip")
#: what each early end is called under a scenario; a group not named keeps its published label (``other``)
SCENARIOS = {
    "early": {"early_tov": "went", "early_trip": "went"},
    "both_held": {"early_tov": "held", "early_trip": "held"},
    "tov_went": {"early_tov": "went"},
    "tov_went_trip_held": {"early_tov": "went", "early_trip": "held"},
    "tov_held_trip_went": {"early_tov": "held", "early_trip": "went"},
}


def season_frame(league: str, season: int) -> pl.DataFrame:
    """Every regular-season possession, with ``group`` set in the window the summary keeps."""
    if league == "nba":  # these loaders take the season's START year, the WNBA ones its year
        d, sched = (
            release_season(load_nba_stats_possessions, season - 1),
            release_season(load_nba_stats_schedules, season - 1),
        )
    else:
        d, sched = (
            release_season(load_wnba_stats_possessions, season),
            release_season(load_wnba_stats_schedules, season),
        )
    if d.schema["game_id"] != sched.schema["game_id"]:
        raise TypeError("game_id dtype differs between possessions and schedule")
    regular = sched.filter(pl.col("season_type") == "regular-season").select("game_id").unique()
    no_shot, end = pl.col("first_shot_clock").is_null(), pl.col("end_seconds_remaining")
    late_ok = (pl.col("period") < 4) | (pl.col("margin_at_change").abs() <= 10)
    live = pl.col("is_garbage_time") == False  # noqa: E712
    other = pl.col("two_for_one") == "other"
    early = other & no_shot & (end >= TWO_FOR_ONE_GO_FLOOR)
    neither = d.filter(early & (pl.col("tov") == 0) & (pl.col("fta") == 0)).height
    if neither:
        raise ValueError(f"{league} {season}: {neither} early ends are neither a turnover nor a foul trip")
    return (
        d.select(COLS)
        .join(regular, on="game_id", how="semi")
        .with_columns(
            pl.lit(season).alias("season"),
            pl.when((late_ok & live).fill_null(False)).then(
                pl.when(early & (pl.col("tov") > 0))
                .then(pl.lit("early_tov"))
                .when(early)
                .then(pl.lit("early_trip"))
                .when(other & no_shot)
                .then(pl.lit("gap_noshot"))
                .when(other)
                .then(pl.lit("gap_shot"))
                .otherwise(pl.col("two_for_one"))
            ).alias("group"),
        )
    )  # fmt: skip


def game_boot(w: pl.DataFrame, num: pl.Expr, den: pl.Expr, seed: int = 0) -> tuple[float, float, float, int]:
    """``sum(num) / sum(den)`` with a whole-game bootstrap interval, and the denominator's count."""
    g = w.group_by("game_id").agg(num.cast(pl.Float64).sum().alias("a"), den.cast(pl.Float64).sum().alias("b"))
    g = g.sort("game_id")  # the resamples draw games by position
    a, b = g["a"].to_numpy(), g["b"].to_numpy()
    if b.sum() == 0:
        return np.nan, np.nan, np.nan, 0
    rng = np.random.default_rng(seed)
    m = rng.multinomial(len(a), np.full(len(a), 1 / len(a)), N_BOOT)
    with np.errstate(invalid="ignore", divide="ignore"):
        reps = (m @ a) / (m @ b)
    lo, hi = np.nanquantile(reps, [(1 - CI) / 2, (1 + CI) / 2])
    return a.sum() / b.sum(), lo, hi, int(b.sum())


def natural(d: pl.DataFrame, w: pl.DataFrame) -> pl.DataFrame:
    """``w`` plus, per baseline, the chance of each early outcome within the seconds above ``GO_FLOOR``."""
    ordinary = d.filter((pl.col("period") < 4) & (pl.col("is_garbage_time") == False))  # noqa: E712
    spare = (w["change_clock"] - TWO_FOR_ONE_GO_FLOOR).to_numpy() + 1e-9
    cols = []
    for tag, (lo, hi) in (("mid", MID), ("near", NEAR)):
        b = ordinary.filter((pl.col("change_clock") > lo) & (pl.col("change_clock") <= hi)).with_columns(
            (pl.col("change_clock") - pl.col("end_seconds_remaining")).alias("used")
        )
        no_shot = b.filter(pl.col("seconds_to_first_shot").is_null())
        times = {
            "tov": no_shot.filter(pl.col("tov") > 0)["used"],
            "trip": no_shot.filter((pl.col("tov") == 0) & (pl.col("fta") > 0))["used"],
            "go": b["seconds_to_first_shot"].drop_nulls(),
        }
        cols += [
            pl.Series(f"{k}_{tag}", np.searchsorted(np.sort(v.to_numpy()), spare, side="right") / b.height)
            for k, v in times.items()
        ]
    return w.with_columns(cols)


def expected(d: pl.DataFrame, w: pl.DataFrame) -> pl.DataFrame:
    """``w`` plus each early end's expected count at the ordinary (``NEAR``) rate for the seconds it was exposed.

    A team that shoots early is exposed to a turnover for fewer seconds, so equal shares can hide a higher
    rate. The ordinary rate is per whole second since the change of possession, among possessions still
    going; a window possession is exposed up to its first shot, its end or ``GO_FLOOR``, whichever is first.
    """
    lived = pl.coalesce("seconds_to_first_shot", pl.col("change_clock") - pl.col("end_seconds_remaining"))
    b = d.filter(
        (pl.col("period") < 4)
        & (pl.col("is_garbage_time") == False)  # noqa: E712
        & (pl.col("change_clock") > NEAR[0])
        & (pl.col("change_clock") <= NEAR[1])
    ).with_columns(lived.clip(0).floor().cast(pl.Int64).alias("u"))
    no_shot = pl.col("seconds_to_first_shot").is_null()
    kinds = {"tov": no_shot & (pl.col("tov") > 0), "trip": no_shot & (pl.col("tov") == 0) & (pl.col("fta") > 0)}
    secs = np.arange(0, 60)
    u = b["u"].to_numpy()
    at_risk = np.array([(u >= s).sum() for s in secs])
    spare = (w["change_clock"] - TWO_FOR_ONE_GO_FLOOR).to_numpy()
    used = w.select(lived.clip(0)).to_series().to_numpy()
    # a possession still going at the floor is exposed for part of that second only
    second = np.minimum(used, spare).astype(int).clip(0, 59)
    part = np.where(used > spare, spare - second, 1.0)
    cols = []
    for k, hit in kinds.items():
        n = np.bincount(b.filter(hit)["u"].clip(0, 59).to_numpy(), minlength=60)
        rate = n / np.maximum(at_risk, 1)
        before = np.concatenate([[0.0], np.cumsum(rate)])
        cols.append(pl.Series(f"{k}_expected", before[second] + part * rate[second]))
    return w.with_columns(cols)


def relabel(d: pl.DataFrame, rule: str) -> pl.DataFrame:
    """The published flag under another rule: one of ``SCENARIOS``, ``shots_only`` or ``today`` (unchanged)."""
    if rule in SCENARIOS:
        choice = pl.col("group").replace_strict(SCENARIOS[rule], default=None, return_dtype=pl.Utf8)
        return d.with_columns(pl.coalesce(choice, "two_for_one").alias("two_for_one"))
    if rule == "shots_only":
        held_no_shot = (pl.col("two_for_one") == "held") & pl.col("first_shot_clock").is_null()
        return d.with_columns(
            pl.when(held_no_shot).then(pl.lit("other")).otherwise(pl.col("two_for_one")).alias("two_for_one")
        )
    if rule != "today":
        raise ValueError(f"unknown rule {rule!r}")
    return d


def net_diff_row(d: pl.DataFrame, rule: str) -> tuple:
    s = two_for_one_summary(relabel(d, rule), by=(), n_boot=N_BOOT, ci=CI)
    est = [s[c].item() for c in ("net_diff", "net_diff_lo", "net_diff_hi")]
    return f"net_diff_{rule}", s["n_went"].item() + s["n_held"].item(), *est


def split_diff(w: pl.DataFrame) -> tuple[float, float, float, int]:
    """Went minus held with each change-clock bin's early ends divided between them at that bin's go rate.

    Same bins and weights as ``two_for_one_summary``; the early ends enter at their mean, so nothing is drawn.
    """
    kind = pl.when(pl.col("group").is_in(EARLY)).then(pl.lit("early")).otherwise(pl.col("group"))
    c = (
        w.select("game_id", pl.col("change_clock").ceil().cast(pl.Int64).alias("b"), kind.alias("k"), "sequence_net")
        .filter(pl.col("k").is_in(["went", "held", "early"]))
        .group_by("game_id", "b", "k")
        .agg(pl.col("sequence_net").sum().alias("s"), pl.len().alias("n"))
        .sort("game_id", "b", "k")
    )
    games, bins = c["game_id"].unique().sort().to_list(), c["b"].unique().sort().to_list()
    gi = {g: i for i, g in enumerate(games)}
    at = {(b, k): i for i, (b, k) in enumerate((b, k) for b in bins for k in ("went", "held", "early"))}
    total, count = np.zeros((len(games), len(at))), np.zeros((len(games), len(at)))
    for g, b, k, s, n in c.iter_rows():
        total[gi[g], at[b, k]], count[gi[g], at[b, k]] = s, n
    draws = np.random.default_rng(0).multinomial(len(games), np.full(len(games), 1 / len(games)), N_BOOT)
    weights = np.vstack([np.ones(len(games)), draws])
    s, n = (m.reshape(len(weights), len(bins), 3) for m in (weights @ total, weights @ count))
    with np.errstate(invalid="ignore", divide="ignore"):
        go = n[:, :, 0] / (n[:, :, 0] + n[:, :, 1])
        mean = [(s[:, :, i] + p * s[:, :, 2]) / (n[:, :, i] + p * n[:, :, 2]) for i, p in ((0, go), (1, 1 - go))]
        diff = mean[0] - mean[1]
    size = np.where(np.isnan(diff), 0.0, n.sum(axis=2))
    est = (np.nan_to_num(diff) * size).sum(axis=1) / size.sum(axis=1)
    lo, hi = np.quantile(est[1:], [(1 - CI) / 2, (1 + CI) / 2])
    return float(est[0]), lo, hi, int(count.sum())


def team_rows(w: pl.DataFrame) -> pl.DataFrame:
    g = pl.col("group")
    return (
        w.group_by("season", "offense_team_id")
        .agg(
            pl.len().alias("n"),
            (g == "went").sum().alias("went"),
            (g == "held").sum().alias("held"),
            g.is_in(EARLY).sum().alias("early"),
            (g == "early_tov").sum().alias("tov"),
            pl.col("extra_possession").filter(g == "went").mean().alias("x_went"),
            pl.col("extra_possession").filter((g == "went") | g.is_in(EARLY)).mean().alias("x_early"),
        )
        .with_columns(
            (pl.col("went") / (pl.col("went") + pl.col("held"))).alias("go"),
            ((pl.col("went") + pl.col("early")) / (pl.col("went") + pl.col("held") + pl.col("early"))).alias(
                "go_early"
            ),
            (pl.col("early") / pl.col("n")).alias("early_rate"),
            (pl.col("tov") / pl.col("n")).alias("tov_rate"),
        )
        .sort("season", "offense_team_id")
    )


def rank_rows(t: pl.DataFrame) -> dict[str, float]:
    """Within a season: how the two rules order the teams."""
    out = {}
    for a, b, name in (("go", "go_early", "go"), ("x_went", "x_early", "extra")):
        r = t.with_columns(pl.col(a).rank().alias("ra"), pl.col(b).rank().alias("rb"))
        mv = (r["ra"] - r["rb"]).abs()
        out[f"rank_{name}_spearman"] = float(np.corrcoef(r["ra"], r["rb"])[0, 1])
        out[f"rank_{name}_mean_move"] = float(mv.mean())
        out[f"rank_{name}_max_move"] = float(mv.max())
    return out


def noise_move(w: pl.DataFrame, reps: int = 200) -> float:
    """Mean places a team's go-rate rank moves when its own games are resampled (one season)."""
    g = (
        w.group_by("offense_team_id", "game_id")
        .agg((pl.col("group") == "went").sum().alias("a"), pl.col("group").is_in(["went", "held"]).sum().alias("b"))
        .sort("offense_team_id", "game_id")
    )
    rng = np.random.default_rng(0)
    draws, point = [], []
    for _, x in g.group_by("offense_team_id", maintain_order=True):
        a, b = x["a"].to_numpy().astype(float), x["b"].to_numpy().astype(float)
        m = rng.multinomial(len(a), np.full(len(a), 1 / len(a)), reps)
        draws.append((m @ a) / (m @ b))
        point.append(a.sum() / b.sum())

    def rank(v: np.ndarray) -> np.ndarray:
        return pl.Series(v).rank().to_numpy()

    base, d = rank(np.array(point)), np.array(draws)
    return float(np.mean([np.abs(rank(d[:, i]) - base).mean() for i in range(reps)]))


def corr_boot(t: pl.DataFrame, x: str, y: str) -> tuple[float, float, float, int]:
    """Correlation of two team-season rates, each centered on its season, resampling franchises."""
    c = t.with_columns((pl.col(v) - pl.col(v).mean().over("season")).alias(v) for v in (x, y))
    teams = c["offense_team_id"].unique().sort().to_list()
    part = [c.filter(pl.col("offense_team_id") == k).select(x, y).to_numpy() for k in teams]
    rng = np.random.default_rng(0)
    reps = []
    for _ in range(N_BOOT):
        m = np.vstack([part[i] for i in rng.integers(0, len(part), len(part))])
        reps.append(np.corrcoef(m.T)[0, 1])
    lo, hi = np.quantile(reps, [(1 - CI) / 2, (1 + CI) / 2])
    return float(np.corrcoef(c[x], c[y])[0, 1]), lo, hi, t.height


def measures(d: pl.DataFrame, w: pl.DataFrame) -> list[tuple]:
    """``(measure, n, value, lo, hi)`` for one season, or the pooled span."""
    g = pl.col("group")
    rows: list[tuple[str, int, float, float | None, float | None]] = []
    early = g.is_in(EARLY)
    one = pl.col("game_id").is_not_null()
    w13 = w.filter(pl.col("period") < 4)

    def add(name: str, num: pl.Expr, den: pl.Expr, frame: pl.DataFrame = w) -> None:
        est, lo, hi, n = game_boot(frame, num, den)
        rows.append((name, n, est, lo, hi))

    for k in GROUPS:
        rows.append((f"n_{k}", w.height, float((w["group"] == k).sum()), None, None))
        is_k = g == k
        add(f"share_{k}", is_k, one)
        add(f"extra_{k}", is_k & pl.col("extra_possession"), is_k)
        add(f"net_{k}", pl.when(is_k).then(pl.col("sequence_net")).otherwise(0), is_k)
    add("share_early", early, one)
    add("extra_early", early & pl.col("extra_possession"), early)
    add("go_rate", g == "went", g.is_in(["went", "held"]))
    add("go_rate_early", (g == "went") | early, g.is_in(["went", "held", *EARLY]))
    add("extra_went_early", ((g == "went") | early) & pl.col("extra_possession"), (g == "went") | early)
    for k, hit in (("tov", "early_tov"), ("trip", "early_trip"), ("go", "went")):
        add(f"{k}_obs", g == hit, one, w13)
        for tag in ("mid", "near"):
            add(f"{k}_{tag}", pl.col(f"{k}_{tag}"), one, w13)
            add(f"{k}_excess_{tag}", (g == hit).cast(pl.Float64) - pl.col(f"{k}_{tag}"), one, w13)
    for k in ("tov", "trip"):
        add(f"{k}_rate_ratio", g == f"early_{k}", pl.col(f"{k}_expected"), w13)
    add("trip_obs_late", g == "early_trip", one, w.filter(pl.col("period") >= 4))
    add("used_tov", (pl.col("change_clock") - pl.col("end_seconds_remaining")) * (g == "early_tov"), g == "early_tov")
    add("used_went", pl.col("seconds_to_first_shot").fill_null(0) * (g == "went"), g == "went")
    for rule in ("today", "early", "shots_only"):
        rows.append(net_diff_row(d, rule))
    est, lo, hi, n = split_diff(w)
    rows.append(("net_diff_split", n, est, lo, hi))
    return rows


def league_rows(league: str) -> list[tuple]:
    out, pool_d, pool_w, teams, noise = [], [], [], [], []
    for season in SEASONS[league]:
        d = season_frame(league, season)
        w = expected(d, natural(d, d.filter(pl.col("group").is_not_null())))
        out += [(league, season, *r) for r in measures(d, w)]
        t = team_rows(w)
        teams.append(t)
        out += [(league, season, k, t.height, v, None, None) for k, v in rank_rows(t).items()]
        noise.append((season, noise_move(w)))
        out.append((league, season, "rank_go_noise_move", t.height, noise[-1][1], None, None))
        if season in POOL:
            periods = w.select("game_id", "period").unique()
            pool_d.append(d.join(periods, on=["game_id", "period"], how="semi"))
            pool_w.append(w)
    out += [(league, None, *r) for r in measures(pl.concat(pool_d), pl.concat(pool_w))]
    out += [(league, None, *net_diff_row(pl.concat(pool_d), rule)) for rule in SCENARIOS if rule != "early"]
    t = pl.concat(teams).filter(pl.col("season").is_in(list(POOL)))
    for y in ("early_rate", "tov_rate"):
        out.append((league, None, f"team_corr_go_{y}", *(lambda r: (r[3], r[0], r[1], r[2]))(corr_boot(t, "go", y))))
    per = pl.concat(
        [pl.DataFrame([{"season": s, **rank_rows(x)}]) for (s,), x in t.group_by(["season"], maintain_order=True)]
    )
    out += [(league, None, k, t.height, float(per[k].mean()), None, None) for k in per.columns if k != "season"]
    moves = [v for s, v in noise if s in POOL]
    out.append((league, None, "rank_go_noise_move", t.height, float(np.mean(moves)), None, None))
    return out


if __name__ == "__main__":
    # No options: this refuses the old folder argument, which would otherwise be ignored and the tables rewritten.
    argparse.ArgumentParser(description=__doc__.splitlines()[0]).parse_args()
    rows = [r for lg in ("nba", "wnba") for r in league_rows(lg)]
    schema = {"league": pl.Utf8, "season": pl.Int64, "measure": pl.Utf8, "n": pl.Int64} | dict.fromkeys(
        ("value", "lo", "hi"), pl.Float64
    )
    res = pl.DataFrame(rows, schema=schema, orient="row")
    res.write_csv(Path(__file__).with_suffix(".csv"), float_precision=5)
    with pl.Config(tbl_rows=-1):
        print(res.filter(pl.col("season").is_null()).select("league", "measure", "n", "value", "lo", "hi"))
    assert TWO_FOR_ONE_SHOT_CLOCK == 24.0
