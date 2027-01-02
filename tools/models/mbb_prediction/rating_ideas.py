"""Three changes to the college team ratings, tested against today's settings (ACC-2026-0467).

The pass rule and every choice left to the fit were written down before the first run:

* **Seasons.** Fit and choose on 2012 to 2022 without 2021; one check on 2023 to 2026.
* **Idea A** (men, women): the defense's rating reads the opponent's three-point makes as a mix of the real makes and the
  makes expected from its rate in its other games to date.
* **Idea B** (men, women): the margin past a blowout line counts half, and the preseason prior fades by possessions.
* **Idea C** (women): a shorter prior, a correction for lopsided non-conference games and a refitted temperature.
* **Measure.** Log loss of the pregame win probability per game, the idea minus today's settings on the same games,
  clustered by date. The check needs its whole 99% range below zero, no season worse by more than 0.001, and a margin error no
  more than 0.02 points worse.

Ideas A and B change the size of the rating, so ``em_scale`` moves with it, by the ratio of two least-squares slopes (the idea's
over today's) on the same earlier seasons. ``hfa``, ``margin_sd`` and the temperature stay as shipped, so an idea cannot win only
because its constants were fitted again.

Stages, in order (``--dir`` holds the cache; the JSON files sit next to this script)::

    uv run python tools/models/mbb_prediction/rating_ideas.py parity --league mbb --season 2020
    uv run python tools/models/mbb_prediction/rating_ideas.py fit                  # -> rating_ideas_frozen.json
    (commit rating_ideas_frozen.json)
    uv run python tools/models/mbb_prediction/rating_ideas.py check                # -> rating_ideas_check.json, once
    uv run python tools/models/mbb_prediction/rating_ideas.py net                  # -> rating_ideas_net.json

``check`` refuses to run unless the frozen file is committed and unmodified, and refuses a second pass.

Result (December 26, 2026). B and C failed the check. A passed it for men (-0.00093, 99% range -0.00143 to -0.00044) and women
(-0.00201, -0.00318 to -0.00084), but with A in every rating the NET estimate falls under its 2025 agreement gate in both leagues,
because the real NET has no three-point adjustment. Nothing is adopted. A for game forecasts only, with the NET estimate left as it is,
would be a new decision; games of 2027 after the freeze commit are its only fair test.
"""

from __future__ import annotations

import argparse
import datetime
import importlib
import json
import math
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import minimize_scalar
from scipy.stats import norm

from sportsdataverse.mbb import mbb_rating_sources
from sportsdataverse.mbb.mbb_college_season import college_teams, normalize_college_schedule, split_season
from sportsdataverse.mbb.mbb_prediction_constants import PREGAME_PROB_CALIBRATION, PRESEASON_PRIOR, get_constants
from sportsdataverse.mbb.mbb_team_ratings import (
    _league_loaders,
    _normalize_schedule,
    preseason_prior,
    raw_game_efficiency,
)

HERE = Path(__file__).resolve().parent
FROZEN = HERE / "rating_ideas_frozen.json"
CHECKED = HERE / "rating_ideas_check.json"
NET = HERE / "rating_ideas_net.json"

LEAGUES = {"mbb": "mens", "wbb": "womens"}
FIT = (2012, 2013, 2014, 2015, 2016, 2017, 2018, 2019, 2020, 2022)
#: The first two fit seasons only fit constants; the rest are each predicted from the seasons before them.
SCORED = FIT[2:]
CHECK = (2023, 2024, 2025, 2026)

MIXES = (0.25, 0.5, 0.75, 1.0)
LINES = (15, 20, 25)
FADES = {"same": 1.0, "fast": 0.5}
WEIGHTS = (1.0, 1.5, 2.0, 2.5, 3.0)
LOPSIDED = 15.0
Z99 = 2.5758293035489004
Z95 = 1.959963984540054
MAX_SEASON_LOSS = 0.001
MAX_MAE_LOSS = 0.02
EPS = 1e-12

A_OPTIONS = tuple(f"A{int(100 * m)}" for m in MIXES)
B_OPTIONS = tuple(f"B{line}_{fade}" for line in LINES for fade in FADES)
W_OPTIONS = tuple(f"W{w}" for w in WEIGHTS if w != 3.0)


# ------------------------------------------------------------------------------------------ data
@dataclass
class Season:
    """One season's inputs: every scheduled game, the rated team-games and the Division I teams."""

    schedule: pl.DataFrame  # normalize_college_schedule rows
    eff: pl.DataFrame  # raw_game_efficiency rows plus pts, opp_pts, opp_tpa, opp_tpm; the pregame walk's input
    prior_eff: pl.DataFrame  # the same over split_season's played games; next season's prior is built from it
    teams: pl.DataFrame


def _with_threes(eff: pl.DataFrame, box: pl.DataFrame) -> pl.DataFrame:
    """``eff`` plus each side's points and the opponent's three-point attempts and makes (null when the box has none)."""
    line = box.select(
        pl.col("game_id").cast(pl.Int64).cast(pl.Utf8),
        pl.col("team_id").cast(pl.Int64).cast(pl.Utf8),
        pl.col("team_score").cast(pl.Float64).alias("pts"),
        pl.col("three_point_field_goals_attempted").cast(pl.Float64).alias("tpa"),
        pl.col("three_point_field_goals_made").cast(pl.Float64).alias("tpm"),
    ).unique(["game_id", "team_id"], keep="first", maintain_order=True)
    opp = line.rename({"team_id": "opp_team_id", "pts": "opp_pts", "tpa": "opp_tpa", "tpm": "opp_tpm"})
    out = eff.join(
        line.select("game_id", "team_id", "pts"), on=["game_id", "team_id"], how="left", validate="m:1"
    ).join(opp, on=["game_id", "opp_team_id"], how="left", validate="m:1")
    assert out.height == eff.height and out["pts"].null_count() == 0
    return out


def load_season(lg: str, season: int, cache: Path) -> Season:
    """The season's released schedule and filled team box, read once and cached under ``cache``."""
    names = ("schedule", "eff", "prior_eff", "teams")
    paths = {n: cache / f"{lg}_{season}_{n}.parquet" for n in names}
    if not all(p.exists() for p in paths.values()):
        # The filled rows carry only what the ratings read; idea A also needs the three-point counts.
        mbb_rating_sources._STATS.update(tpa="three_point_field_goals_attempted", tpm="three_point_field_goals_made")
        threes = ("three_point_field_goals_attempted", "three_point_field_goals_made")
        engine = importlib.import_module(
            "sportsdataverse.mbb.mbb_team_ratings"
        )  # the package exports a function by this name
        setattr(engine, "_FILL_SUMS", tuple(dict.fromkeys((*getattr(engine, "_FILL_SUMS"), *threes))))
        load_schedule, load_box = _league_loaders(LEAGUES[lg])
        raw, box = load_schedule([season]), load_box([season])
        sched = normalize_college_schedule(raw)
        frames = {
            "schedule": sched,
            "eff": _with_threes(raw_game_efficiency(_normalize_schedule(raw), box), box),
            "prior_eff": _with_threes(raw_game_efficiency(split_season(sched)[0], box), box),
            "teams": college_teams(sched),
        }
        cache.mkdir(parents=True, exist_ok=True)
        for n, frame in frames.items():
            frame.write_parquet(paths[n])
    return Season(**{n: pl.read_parquet(paths[n]) for n in names})


def shrink_attempts(lg: str, cache: Path) -> float:
    """``K``: the attempts of league-average shooting that a team's three-point rate is shrunk with.

    ``rate * (1 - rate) / (variance of true team rates)``, the variance by the method of moments on each fit season's team
    totals and averaged over the seasons. It uses no game result.
    """
    between, within = [], []
    for s in FIT:
        t = (
            load_season(lg, s, cache)
            .eff.drop_nulls(["opp_tpa", "opp_tpm"])
            .group_by("opp_team_id")
            .agg(pl.col("opp_tpa").sum().alias("n"), pl.col("opp_tpm").sum().alias("m"))
            .filter(pl.col("n") > 0)
        )
        n, m = t["n"].to_numpy(), t["m"].to_numpy()
        total, rate = n.sum(), m.sum() / n.sum()
        noise = rate * (1 - rate)
        spread = float((n * (m / n - rate) ** 2).sum())
        between.append((spread - (len(n) - 1) * noise) / (total - (n**2).sum() / total))
        within.append(noise)
    return float(np.mean(within) / np.mean(between))


# --------------------------------------------------------------------------------------- ratings
def luck_shift(tpa: np.ndarray, tpm: np.ndarray, shooter: np.ndarray, n: int, k: float) -> np.ndarray:
    """Points to add to what a defense allowed so the opponent's threes fall at the rate expected of it.

    The expected rate is the opponent's own in its other games in the arrays, shrunk toward the league's by ``k`` attempts.
    """
    known = np.isfinite(tpa) & np.isfinite(tpm)
    a, m = np.where(known, tpa, 0.0), np.where(known, tpm, 0.0)
    if a.sum() == 0:
        return np.zeros(len(a))
    team_a, team_m = np.bincount(shooter, weights=a, minlength=n), np.bincount(shooter, weights=m, minlength=n)
    p = (team_m[shooter] - m + k * m.sum() / a.sum()) / (team_a[shooter] - a + k)
    points: np.ndarray = 3.0 * (a * p - m)
    return points


def halved_margin(pts: np.ndarray, opp: np.ndarray, line: float) -> tuple[np.ndarray, np.ndarray]:
    """Both sides' points with half the margin past ``line`` taken away, split evenly between the two teams."""
    margin = pts - opp
    cut = np.sign(margin) * np.maximum(np.abs(margin) - line, 0.0) / 4.0
    return pts - cut, opp + cut


def solve(
    ti: np.ndarray, oi: np.ndarray, off: np.ndarray, dfn: np.ndarray, loc: np.ndarray, w: np.ndarray,
    pri_o: np.ndarray, pri_d: np.ndarray, prior_avg: float, max_iter: int = 100, tol: float = 1e-4,
) -> tuple[np.ndarray, np.ndarray]:  # fmt: skip
    """``iterative_opponent_adjust`` on plain arrays, with a prior weight per team. Unrated teams come back NaN.

    ``parity`` holds it to the shipped projection on real seasons.
    """
    n = len(w)
    counts: np.ndarray = np.bincount(ti, minlength=n).astype(float)
    avg = float(off.mean()) if len(off) else prior_avg
    denom = counts + w
    live = denom > 0
    safe = np.where(live, denom, 1.0)
    games = np.maximum(counts, 1.0)
    adj_o = np.where(counts > 0, np.bincount(ti, weights=off, minlength=n) / games, avg + pri_o)
    adj_d = np.where(counts > 0, np.bincount(ti, weights=dfn, minlength=n) / games, avg + pri_d)
    for _ in range(max_iter):
        new_o = (np.bincount(ti, weights=off - (adj_d[oi] - avg) - loc, minlength=n) + w * (avg + pri_o)) / safe
        new_d = (np.bincount(ti, weights=dfn - (adj_o[oi] - avg) + loc, minlength=n) + w * (avg + pri_d)) / safe
        delta = max(np.abs((new_o - adj_o)[live]).max(), np.abs((new_d - adj_d)[live]).max())
        adj_o, adj_d = new_o, new_d
        if delta < tol:
            break
    return np.where(live, adj_o, np.nan), np.where(live, adj_d, np.nan)


def _changed(eff: pl.DataFrame, option: str, k: float) -> pl.DataFrame:
    """``eff`` over a whole season with ``option``'s change to the efficiencies, for the next season's prior."""
    if option[0] not in "AB" or eff.height == 0:
        return eff
    poss = eff["poss"].to_numpy()
    if option[0] == "A":
        codes = {t: i for i, t in enumerate(eff["opp_team_id"].unique().sort().to_list())}
        shooter = np.array([codes[t] for t in eff["opp_team_id"].to_list()])
        shift = luck_shift(eff["opp_tpa"].to_numpy(), eff["opp_tpm"].to_numpy(), shooter, len(codes), k)
        return eff.with_columns(pl.Series("def_eff", eff["def_eff"].to_numpy() + int(option[1:]) * shift / poss))
    pts, opp = halved_margin(eff["pts"].to_numpy(), eff["opp_pts"].to_numpy(), float(option[1:].split("_")[0]))
    return eff.with_columns(pl.Series("off_eff", 100.0 * pts / poss), pl.Series("def_eff", 100.0 * opp / poss))


def rate_season(lg: str, season: int, options: tuple[str, ...], k: float, cache: Path) -> pl.DataFrame:
    """Every finished Division I game of ``season`` with the home rating minus the away rating before it, per option.

    ``today`` is the shipped configuration, and ``raw`` the plain season-to-date margin per 100 possessions (0 for a team with no
    game yet), the simpler method today's ratings are also compared with.
    """
    league = LEAGUES[lg]
    c, weight = get_constants(league), PRESEASON_PRIOR[league].weight
    cur, prev = load_season(lg, season, cache), load_season(lg, season - 1, cache)
    eff = cur.eff.sort("date", "game_id", "team_id")
    d1 = set(cur.teams["team_id"].to_list())
    sched = cur.schedule
    ids = sorted({*eff["team_id"], *eff["opp_team_id"], *sched["home_team_id"], *sched["away_team_id"], *d1})
    code = {t: i for i, t in enumerate(ids)}
    n = len(ids)

    def codes(s: pl.Series) -> np.ndarray:
        indices: np.ndarray = np.array([code[t] for t in s.to_list()], dtype=np.int64)
        return indices

    ti, oi = codes(eff["team_id"]), codes(eff["opp_team_id"])
    poss, pts, opp = (eff[x].to_numpy() for x in ("poss", "pts", "opp_pts"))
    tpa, tpm = (eff[x].cast(pl.Float64).fill_null(float("nan")).to_numpy() for x in ("opp_tpa", "opp_tpm"))
    home, neutral = eff["is_home"].to_numpy(), eff["neutral_site"].to_numpy()
    loc = np.where(neutral, 0.0, np.where(home, c.hfa / 2.0, -c.hfa / 2.0))
    day = eff["date"].to_numpy()

    prior: dict[str, tuple[np.ndarray, np.ndarray, np.ndarray, float]] = {}
    for option in ("today", *options):
        built = preseason_prior(_changed(prev.prior_eff, option, k), cur.teams, prev.teams, league=league)
        has, o, d = np.zeros(n), np.zeros(n), np.zeros(n)
        at = codes(built["team_id"])
        has[at], o[at], d[at] = 1.0, built["off_dev"].to_numpy(), built["def_dev"].to_numpy()
        prior[option] = (has, o, d, float(built["prior_avg"][0]))

    games = sched.filter(
        (pl.col("completed") == True)  # noqa: E712
        & pl.col("home_score").is_not_null()
        & (pl.col("home_score") != pl.col("away_score"))
        & pl.col("home_team_id").is_in(sorted(d1))
        & pl.col("away_team_id").is_in(sorted(d1))
    ).with_columns(pl.col("neutral_site").fill_null(False), pl.col("conference_competition").fill_null(False))
    hi, ai, when = codes(games["home_team_id"]), codes(games["away_team_id"]), games["date"].to_numpy()
    gap = {o: np.full(games.height, np.nan) for o in ("today", "raw", *options)}
    for date in np.unique(when):
        m = int(np.searchsorted(day, date, side="left"))
        at = np.flatnonzero(when == date)
        t, o_, ps, l_ = ti[:m], oi[:m], poss[:m], loc[:m]
        count, used = np.bincount(t, minlength=n), np.bincount(t, weights=ps, minlength=n)
        off, dfn = 100.0 * pts[:m] / ps, 100.0 * opp[:m] / ps
        plain = np.bincount(t, weights=off - dfn, minlength=n) / np.maximum(count, 1)
        gap["raw"][at] = plain[hi[at]] - plain[ai[at]]
        shift = 100.0 * luck_shift(tpa[:m], tpm[:m], o_, n, k) / ps
        for option in ("today", *options):
            has, po, pd_, avg = prior[option]
            w, off_, dfn_ = has * weight, off, dfn
            if option[0] == "A":
                dfn_ = dfn + int(option[1:]) / 100.0 * shift
            elif option[0] == "B":
                line, fade = option[1:].split("_")
                a, b = halved_margin(pts[:m], opp[:m], float(line))
                off_, dfn_ = 100.0 * a / ps, 100.0 * b / ps
                # the prior counts as a number of possessions: that many games at the team's own pace so far
                pace = np.where(count > 0, used / np.maximum(count, 1), c.avg_tempo)
                w = has * weight * FADES[fade] * c.avg_tempo / pace
            elif option[0] == "W":
                w = has * float(option[1:])
            ro, rd = solve(t, o_, off_, dfn_, l_, w, po, pd_, avg)
            em = ro - rd
            gap[option][at] = em[hi[at]] - em[ai[at]]
    return (
        games.select(
            "season", "game_id", "date", "season_type", "neutral_site", "conference_competition",
            (pl.col("home_score") - pl.col("away_score")).cast(pl.Float64).alias("margin"),
        )
        .with_columns(pl.Series(o, v) for o, v in gap.items())
        .filter(pl.col("today").is_not_nan())
    )  # fmt: skip


# ---------------------------------------------------------------------------------------- scoring
def log_loss(p: np.ndarray, y: np.ndarray) -> np.ndarray:
    """Per-game log loss of a home win probability."""
    p = np.clip(p, EPS, 1 - EPS)
    loss: np.ndarray = -(y * np.log(p) + (1 - y) * np.log(1 - p))
    return loss


def by_date(d: np.ndarray, date: np.ndarray) -> tuple[float, float]:
    """Mean of ``d`` and its CR1 standard error with games clustered by date."""
    _, inv = np.unique(date, return_inverse=True)
    mean = float(d.mean())
    s = np.bincount(inv, weights=d - mean)
    return mean, math.sqrt(len(s) / (len(s) - 1) * float((s**2).sum())) / len(d)


@dataclass
class Games:
    """Arrays of rated games, all seasons together."""

    frame: pl.DataFrame
    league: str

    def __post_init__(self) -> None:
        f, c = self.frame, get_constants(self.league)
        self.margin = f["margin"].to_numpy()
        self.y = (self.margin > 0).astype(float)
        self.season = f["season"].to_numpy()
        self.date = f["date"].to_numpy()
        self.edge = np.where(f["neutral_site"].to_numpy(), 0.0, c.hfa)
        self.nonconf = ~f["conference_competition"].to_numpy() & (f["season_type"].to_numpy() == 2)
        self.scale, self.sd, self.k = c.em_scale, c.margin_sd, PREGAME_PROB_CALIBRATION[self.league]

    def pick(self, seasons: tuple[int, ...]) -> Games:
        return Games(self.frame.filter(pl.col("season").is_in(list(seasons))), self.league)

    def gap(self, option: str) -> np.ndarray:
        values: np.ndarray = self.frame[option].to_numpy()
        return values

    def slope(self, option: str) -> float:
        """Least-squares points of margin (beyond home court) per point of rating gap."""
        g = self.gap(option)
        return float((g * (self.margin - self.edge)).sum() / (g**2).sum())

    def expected(self, option: str, ratio: float = 1.0) -> np.ndarray:
        margin: np.ndarray = self.scale * ratio * self.gap(option) + self.edge
        return margin

    def prob(self, margin: np.ndarray, k: float | None = None) -> np.ndarray:
        probability: np.ndarray = norm.cdf((self.k if k is None else k) * margin / self.sd)
        return probability

    def loss(self, margin: np.ndarray, k: float | None = None) -> np.ndarray:
        return log_loss(self.prob(margin, k), self.y)


def past_line(margin: np.ndarray) -> np.ndarray:
    """The part of an expected margin past :data:`LOPSIDED` points, with its sign."""
    excess: np.ndarray = np.sign(margin) * np.maximum(np.abs(margin) - LOPSIDED, 0.0)
    return excess


def _best_k(g: Games, margin: np.ndarray) -> float:
    found = minimize_scalar(lambda k: g.loss(margin, k).mean(), bounds=(0.5, 2.0), method="bounded")
    return round(float(found.x), 4)


def fit_swap(g: Games, option: str) -> dict[str, float | str]:
    """Ideas A and B: only the rating's scale follows the change."""
    return {"option": option, "scale_ratio": round(g.slope(option) / g.slope("today"), 5)}


def fit_women(g: Games) -> dict[str, float | str]:
    """Idea C, in the written order: prior weight, non-conference correction, temperature."""
    ratio = {o: round(g.slope(o) / g.slope("today"), 5) for o in ("today", *W_OPTIONS)}
    option = min(ratio, key=lambda o: g.loss(g.expected(o, ratio[o])).mean())
    margin = g.expected(option, ratio[option])
    x = past_line(margin)[g.nonconf]
    c = round(float((x * (g.margin - margin)[g.nonconf]).sum() / (x**2).sum()), 5)
    k = _best_k(g, margin + np.where(g.nonconf, c * past_line(margin), 0.0))
    return {"option": option, "scale_ratio": ratio[option], "correction": c, "k": k}


def fit_raw(g: Games) -> dict[str, float | str]:
    """The simpler method: raw margin per 100 with its own slope and temperature."""
    ratio = g.slope("raw") / g.scale
    return {"option": "raw", "scale_ratio": round(ratio, 5), "k": _best_k(g, g.expected("raw", ratio))}


def predict(g: Games, fitted: dict[str, float | str]) -> tuple[np.ndarray, np.ndarray]:
    """``(expected margin, home win probability)`` under one fitted version."""
    margin = g.expected(str(fitted["option"]), float(fitted["scale_ratio"]))
    if "correction" in fitted:
        margin = margin + np.where(g.nonconf, float(fitted["correction"]) * past_line(margin), 0.0)
    return margin, g.prob(margin, float(fitted["k"]) if "k" in fitted else None)


def compare(g: Games, fitted: dict[str, float | str], z: float) -> dict[str, object]:
    """The version minus today's settings on ``g``: log loss with its range, each season, and margin error."""
    margin, p = predict(g, fitted)
    base = g.expected("today")
    d = log_loss(p, g.y) - g.loss(base)
    mean, se = by_date(d, g.date)
    mae, mae_base = np.abs(margin - g.margin), np.abs(base - g.margin)
    return {
        "games": len(d),
        "log_loss_today": round(float(g.loss(base).mean()), 5),
        "log_loss": round(float(log_loss(p, g.y).mean()), 5),
        "change": round(mean, 6),
        "se": round(se, 6),
        "range": [round(mean - z * se, 6), round(mean + z * se, 6)],
        "by_season": {str(s): round(float(d[g.season == s].mean()), 6) for s in np.unique(g.season)},
        "margin_mae_today": round(float(mae_base.mean()), 4),
        "margin_mae_change": round(float((mae - mae_base).mean()), 5),
    }


# ----------------------------------------------------------------------------------------- stages
def _options(lg: str) -> tuple[str, ...]:
    return (*A_OPTIONS, *B_OPTIONS, *(W_OPTIONS if lg == "wbb" else ()))


def _rated(lg: str, seasons: tuple[int, ...], options: tuple[str, ...], k: float, cache: Path) -> Games:
    frames = []
    for s in seasons:
        path = cache / f"rated_{lg}_{s}.parquet"
        if not path.exists():
            rate_season(lg, s, options, k, cache).write_parquet(path)
            print(f"rated {lg} {s}", flush=True)
        frames.append(pl.read_parquet(path))
    return Games(pl.concat(frames), LEAGUES[lg])


def _versions(lg: str) -> dict[str, dict[str, Callable[[Games], dict[str, float | str]]]]:
    def swap(option: str) -> Callable[[Games], dict[str, float | str]]:
        return lambda g: fit_swap(g, option)

    out = {"A": {o: swap(o) for o in A_OPTIONS}, "B": {o: swap(o) for o in B_OPTIONS}}
    if lg == "wbb":
        out["C"] = {"C": fit_women}
    return out


def fit(cache: Path) -> dict[str, object]:
    """Choose each idea's version by forward chaining on the fit seasons, then fit its final numbers on all of them."""
    out: dict[str, object] = {"fit_seasons": list(FIT), "scored_seasons": list(SCORED), "check_seasons": list(CHECK)}
    for lg in LEAGUES:
        k = round(shrink_attempts(lg, cache), 1)
        g = _rated(lg, FIT, _options(lg), k, cache)
        tests = {s: g.pick((s,)) for s in SCORED}
        earlier = {s: g.pick(tuple(x for x in FIT if x < s)) for s in SCORED}
        base = np.concatenate([tests[s].loss(tests[s].expected("today")) for s in SCORED])
        dates = np.concatenate([tests[s].date for s in SCORED])
        ideas: dict[str, object] = {}
        for idea, versions in _versions(lg).items():
            chained, change = {}, {}
            for name, fitter in versions.items():
                p = [log_loss(predict(tests[s], fitter(earlier[s]))[1], tests[s].y) for s in SCORED]
                d = np.concatenate(p) - base
                mean, se = by_date(d, dates)
                change[name] = mean
                chained[name] = {
                    "change": round(mean, 6),
                    "se": round(se, 6),
                    "by_season": {
                        str(s): round(float((q - tests[s].loss(tests[s].expected("today"))).mean()), 6)
                        for s, q in zip(SCORED, p, strict=True)
                    },
                }
            best = min(change, key=lambda name: change[name])
            ideas[idea] = {"chosen": best, "final": versions[best](g), "chained": chained}
        out[lg] = {
            "shrink_attempts": k,
            "games": int(sum(t.frame.height for t in tests.values())),
            "log_loss_today": round(float(base.mean()), 5),
            "ideas": ideas,
            "raw": fit_raw(g),
        }
    return out


def _committed(path: Path) -> bool:
    show = ["git", "ls-files", "--error-unmatch", path.name]
    clean = ["git", "diff", "--quiet", "HEAD", "--", path.name]
    return all(subprocess.run(c, cwd=path.parent, capture_output=True).returncode == 0 for c in (show, clean))


def check(cache: Path) -> dict[str, object]:
    """The one pass over the check seasons, with the committed versions."""
    frozen = json.loads(FROZEN.read_text())
    out: dict[str, object] = {
        "seasons": list(CHECK),
        "range": "99%",
        "rule": {"season": MAX_SEASON_LOSS, "mae": MAX_MAE_LOSS},
    }
    for lg in LEAGUES:
        f = frozen[lg]
        options = tuple(o for v in f["ideas"].values() if (o := v["final"]["option"]) != "today")
        g = _rated(lg, CHECK, options, f["shrink_attempts"], cache)
        ideas = {}
        for idea, v in f["ideas"].items():
            r = compare(g, v["final"], Z99)
            passed = {
                "range_below_zero": r["range"][1] < 0,  # type: ignore[index]
                "no_season_worse": max(r["by_season"].values()) <= MAX_SEASON_LOSS,  # type: ignore[attr-defined]
                "margin_error": r["margin_mae_change"] <= MAX_MAE_LOSS,  # type: ignore[operator]
            }
            ideas[idea] = {"version": v["chosen"], **r, "rule": passed, "passed": all(passed.values())}
        out[lg] = {"ideas": ideas, "raw_against_today": compare(g, f["raw"], Z95)}
    return out


def net_agreement(cache: Path) -> dict[str, object]:
    """Step 5: how closely the ratings follow the real NET with idea A in every rating, against today's.

    The same inputs and measure as ``tests/mbb/test_mbb_college_season.py`` (Spearman, end of 2024 and of 2025), whose
    floors are the gates. The committed boxes there have no three-point counts, so those come from ``cache``.
    """
    from sportsdataverse.mbb.mbb_college_season import season_inputs
    from sportsdataverse.mbb.mbb_prediction_constants import spearman_corr

    fixtures = Path(__file__).resolve().parents[3] / "tests" / "fixtures"
    engine = importlib.import_module("sportsdataverse.mbb.mbb_team_ratings")
    shipped = engine.raw_game_efficiency
    frozen = json.loads(FROZEN.read_text())
    # The women's 2025 floor was 0.9935 until 2027-01-02, when five team ids in the women's 2025 oracle were
    # corrected (tests/fixtures/bb_college_season/README.md): every women's 2025 agreement rose by 0.0035, the
    # floor with it, and the verdict did not move (idea A 0.99253 against 0.9935 before, 0.99604 against 0.9970 now).
    gates = {"mbb": {2024: 0.994, 2025: 0.9961}, "wbb": {2024: 0.995, 2025: 0.9970}}
    out: dict[str, object] = {}
    for lg in LEAGUES:
        threes = pl.concat(
            [
                load_season(lg, s, cache).eff.select("game_id", "team_id", "opp_tpa", "opp_tpm")
                for s in (2023, 2024, 2025)
            ]
        )
        option, k = frozen[lg]["ideas"]["A"]["final"]["option"], frozen[lg]["shrink_attempts"]

        def changed(schedule: pl.DataFrame, box: pl.DataFrame) -> pl.DataFrame:
            eff = shipped(schedule, box)
            known = eff.join(threes, on=["game_id", "team_id"], how="left", validate="1:1", maintain_order="left")
            assert known["opp_tpa"].null_count() == 0
            return _changed(known, option, k).select(eff.columns)

        season = fixtures / "bb_college_season"
        first = (
            pl.read_parquet(season / f"{lg}_schedule_2024.parquet"),
            pl.read_parquet(fixtures / f"{lg}_prediction" / "team_box_2024.parquet"),
        )
        second = tuple(pl.read_parquet(season / f"{lg}_{x}_2025.parquet") for x in ("schedule", "team_box"))
        years: dict[str, object] = {}
        for year, (sched, box), prior in ((2024, first, None), (2025, second, first)):
            real = pl.read_parquet(season / f"{lg}_warrennolan_{year}.parquet").select("team_id", "net_rank")
            found = {}
            for name, fn in (("today", shipped), ("idea_a", changed)):
                setattr(engine, "raw_game_efficiency", fn)
                try:
                    r = season_inputs(
                        sched, box, league=LEAGUES[lg], ineligible=None, prior_season=prior, net_method="blend"
                    ).resume
                finally:
                    setattr(engine, "raw_game_efficiency", shipped)
                r = r.join(real, on="team_id")
                found[name] = round(spearman_corr(r["net_estimate_rank"].to_numpy(), r["net_rank"].to_numpy()), 5)
            floor = gates[lg][year]
            years[str(year)] = {**found, "gate": floor, "passed": found["idea_a"] >= floor}
        out[lg] = years
    return out


def parity(lg: str, season: int, cache: Path) -> float:
    """Largest gap between ``today``'s win probability and the shipped projection's over one season."""
    from sportsdataverse.mbb.mbb_pregame_projection import mbb_pregame_projections

    league = LEAGUES[lg]
    g = Games(rate_season(lg, season, (), 1.0, cache), league)
    shipped = mbb_pregame_projections(season, league=league).select(
        pl.col("game_id").cast(pl.Utf8), pl.col("rated_home_prob"), pl.col("prior_games")
    )
    j = g.frame.select("game_id").join(shipped, on="game_id", how="left", validate="1:1", maintain_order="left")
    assert j["rated_home_prob"].null_count() == 0 and (j["prior_games"] == PRESEASON_PRIOR[league].weight).all()
    worst = float(np.abs(j["rated_home_prob"].to_numpy() - g.prob(g.expected("today"))).max())
    print(f"{lg} {season}: {j.height} games, largest probability gap {worst:.2e}")
    return worst


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("stage", choices=("parity", "fit", "check", "net"))
    ap.add_argument("--dir", type=Path, default=Path("rating_ideas_cache"))
    ap.add_argument("--league", choices=list(LEAGUES), default="mbb")
    ap.add_argument("--season", type=int, default=2020)
    args = ap.parse_args()
    if args.stage == "parity":
        if parity(args.league, args.season, args.dir) > 1e-9:
            sys.exit("today's settings here differ from the shipped projection")
        return
    if args.stage == "fit":
        if FROZEN.exists():
            sys.exit(f"{FROZEN.name} exists: the choices are already frozen")
        target, result = FROZEN, fit(args.dir)
    elif args.stage == "net":
        target, result = NET, net_agreement(args.dir)
    else:
        if CHECKED.exists():
            sys.exit("the check seasons have been scored; they are scored once")
        if not _committed(FROZEN):
            sys.exit(f"commit {FROZEN.name} before the check")
        target, result = CHECKED, check(args.dir)
    result = {"written": datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%MZ"), **result}
    target.write_text(json.dumps(result, indent=1) + "\n")
    print(target)


if __name__ == "__main__":
    main()
