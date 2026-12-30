"""Does a box prior help the three-season college RAPM, and is its gate 5(b) the right one? (ACC-2026-0236)

``check.py`` asked whether the standard errors of a box-prior RAPM are honest once the prior's own error is added.
This script settles the two questions it left open: how gate 5(b) should be read when three seasons are pooled, and
whether the box prior still beats the same pooled fit without it on a season nobody has scored.

Rule, written before any number below was computed
--------------------------------------------------
**Seasons that may be used.** The 2026-09-02 comparison scored 2016 to 2025 and chose its settings on 2014 and 2015.
``check.py`` used up men 2017, 2019, 2022, 2024 and women 2022, 2024 for coverage. The blended college rating used up
2023 to 2026 (box score plus on-court is close to the same question). 2010 has complete lineups for 28% (men) and 29%
(women) of possessions, under the producers' 65% floor, so a three-season fit starts at 2013. That leaves:

* accuracy: **2013**, men and women, and nothing else;
* coverage: men 2013, 2014, 2015, 2016, 2018, 2020, 2021; women 2013 to 2021.

The code was tried on two used-up seasons only: men 2014 (accuracy) and men 2017 (coverage, 0.942 / 0.960 / 0.947 where
``check.py`` had 0.941 / 0.959 / 0.946 before the producers linked misspelled names).

**Settings.** The producers' frozen ones (three seasons, weight 0.5 a year for men and 0.75 for women, ridge 1000, the
box model fitted on the three seasons before, shrink 100 for men and 0 for women). Nothing is chosen here. For 2013 the
box model has two seasons to learn from, not three. ``pooled`` is the three-season fit, ``pooled_spm`` the same fit
with the box prior. The one-season ``spm`` failed ``check.py`` and is reported, never passed.

**1. Gate 5(b): which possessions?** The gate asks that Spearman(possessions, ``rapm_net_se``) be at most -0.80, to
catch a standard error that does not follow the data behind it. It reads the season's possessions, but a pooled
standard error follows the decay-weighted possessions of all three seasons. For a one-season fit the two are the same
number. Which one to read is decided by what each catches, on men only (they pass today either way, so nothing is
unblocked by the choice), on 2013, 2015, 2017, 2019 and 2021, with three broken standard errors:

* ``one_season``: the errors of the season's own fit put on the pooled ratings;
* ``short_window``: the errors of a fit that lost its oldest season;
* ``shuffled``: a random quarter of the players' errors mixed among themselves (seed 236).

Read the **fit's possessions** if, over those 15 cases, they flag more than the season's do, miss none the season's
flag, and pass all five correct fits. Otherwise **keep the season's**. The limit stays -0.80 either way. The choice is
then applied, unchanged, to the women's ``pooled`` fits of 2013 to 2026 and to ``pooled_spm``. (The gate compares a
fit with its own data, never with a game, so reading it on 2023 to 2026 uses up nothing.)

*Added after a review of the rule and before any output was opened.* The broken errors are read against the possessions
of the right three seasons. A gate that took them from whatever design was solved would shrink with a lost season and
see nothing, so the fit's possessions may be used only when they are counted from the three seasons the estimator is
meant to have. ``one_season`` follows the season's possessions by construction, so the season's reading cannot be
expected to catch it: that blindness is the question being asked, and the cases cannot show the opposite one.

**2. Accuracy, 2013.** Hold out a quarter of the games (``contest_id % 4``), fit on the rest plus the two earlier
seasons, predict each held-out game's margin from who was on the floor; repeat for all four quarters, so every game is
predicted once. The box prior reads the fitted games only. ``pooled_spm`` passes in a league if

* its mean absolute error is below ``pooled``'s and the 95% range of the paired difference (2,000 resamples of games)
  is below zero;
* its Spearman with the next season's one-season rating is not below ``pooled``'s;
* men only: team strength still agrees with Torvik at 0.93 or better (Torvik has no women's ratings before 2021).

**3. Standard errors.** ``pooled_spm`` with ``prior_variance=True``: sampling-SE coverage of offense, defense and net
all inside [0.92, 0.98] in every season listed, the producers' gate 5(d) unchanged; and gate 5(b) as decided in part 1.
*Added with the note above:* that gate's other half, posterior coverage of net at least 0.95, counts too; and both
halves share one box model, so its own error is not seen here. *Added after parts 1 and 2 were known:* ``--part rest``
reads gates 5(a) to 5(c), which use no game as a test, on the seasons coverage leaves out. It is reported and decides
nothing.

**Verdict, per league.** The box prior is *ready to propose* only if 2 and 3 both pass. Whatever the result, no default,
producer gate or published file changes here: that is a republish and the owner's decision. ``sigma2`` is reported so a
gate 5(a) band can be derived, because an estimator without one cannot publish. A failed part is recorded as failed and
not scored again on these seasons; the next fair season for accuracy is 2027, once it is over.

Result, 2026-12-26: the box prior is *ready to propose* for men and women, and gate 5(b) stays as it is
------------------------------------------------------------------------------------------------------
Producer data: ncaa-mbb-hoops-data a3eb076, ncaa-wbb-hoops-data da196e3. Numbers in ``compare_*.json`` beside this file.

**1. Gate 5(b) keeps reading the season's possessions.** Each reading flags the same 5 of 15 broken errors (the
shuffled ones), so the fit's possessions did not earn the change. Neither reading catches ``one_season`` or
``short_window`` at -0.80. The season's reading even scores ``one_season`` better than the right errors in all five
seasons (-0.90 to -0.96 against -0.88 to -0.89). On the fit's possessions the right errors run from -0.96 to -0.98 and
``one_season`` from -0.85 to -0.89, so a second, tighter limit there could catch it (but not ``short_window``, which
overlaps the right errors). That would be a new gate and needs its own rule. Women's three-season fit *without* a prior
still fails 5(b), in 2020, 2021 and 2024 (-0.796, -0.795, -0.791), and stays unpublished.

**2. Accuracy, 2013.** Average miss on a held-out game's margin, in points, and Spearman with the next season:

=======  ======  ============  ============  ============  ==============  ===========================
league   games   ``flat``      ``spm``       ``pooled``    ``pooled_spm``  ``pooled_spm`` - ``pooled``
=======  ======  ============  ============  ============  ==============  ===========================
men      5,341   8.81 / 0.373  8.73 / 0.409  8.73 / 0.381  8.67 / 0.414    -0.059 (-0.086, -0.031)
women    5,108   9.63 / 0.461  9.43 / 0.496  9.41 / 0.480  9.28 / 0.507    -0.123 (-0.168, -0.078)
=======  ======  ============  ============  ============  ==============  ===========================

Men's agreement with Torvik is 0.984 either way. It is one season, so the range says nothing about how seasons differ,
and the gain is small: under 1.5% of the average miss.

**3. Standard errors.** All 16 seasons pass. Over them, coverage of offense is 0.932 to 0.943, of defense 0.956 to
0.965, of net 0.940 to 0.954; gate 5(b) is -0.879 to -0.888 for men and -0.824 to -0.852 for women. The offense errors
are still a little narrow (the spread of z is 1.06 to 1.09, where 1 is right).

**The other seasons, read after the verdict.** With the prior and its error, every season from 2013 to 2026 passes gates
5(b) and 5(c): 5(b) is at worst -0.861 for men (2026) and -0.822 for women (2024), so the women's three-season fit
clears it with the prior and not without. ``sigma2`` runs from 12,600 to 13,341 for men and 11,695 to 12,380 for women;
the producers' rule (12.5% either side, rounded to 1,000) gives [11000, 15000] and [10000, 14000], the bands their
other fits already have. Torvik was read on 2013 only.

Usage::

    uv run python -m tools.models.cbb_rapm_prior_se.compare --league mbb --producer <ncaa-mbb-hoops-data> --part gate
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_ncaa_rapm_league import (
    aggregate_stints,
    possession_deciles,
    season_slice,
    solve_rapm_league,
    split_half_se_check,
    stack_seasons,
    team_aggregate,
)
from tools.models.cbb_rapm_prior_se.check import COLS, SHRINK_K, _producer, jackknife_prior_se

HERE = Path(__file__).resolve().parent
ACCURACY_SEASON = 2013
FOLDS = 4
FAULT_SEASONS = (2013, 2015, 2017, 2019, 2021)
COVERAGE_SEASONS = {"mbb": (2013, 2014, 2015, 2016, 2018, 2020, 2021), "wbb": tuple(range(2013, 2022))}
POOLED_GATE_SEASONS = tuple(range(2013, 2027))
SHUFFLE_SHARE, SHUFFLE_SEED = 0.25, 236


def fit_exposure(design: pl.DataFrame) -> pl.DataFrame:
    """Decay-weighted possessions behind each player's estimate: ``player_id``, ``fit_poss``.

    For a one-season design (no ``fit_weight``) this is the season's offensive plus defensive possessions.
    """
    w = pl.col("fit_weight") if "fit_weight" in design.columns else pl.lit(1.0)
    sides = [
        design.select(pl.col(c).alias("player_id"), (pl.col("n_poss") * w).alias("w")).explode(
            "player_id", empty_as_null=False
        )
        for c in ("off_ids", "def_ids")
    ]
    return pl.concat(sides).group_by("player_id").agg(pl.col("w").sum().alias("fit_poss"))


def gate_5b(players: pl.DataFrame, exposure: pl.DataFrame, se: str = "rapm_net_se") -> dict[str, float]:
    """Spearman of ``se`` with the season's possessions and with the possessions behind the fit."""
    j = players.join(exposure, on="player_id", how="inner")
    if j.height != players.height:
        raise RuntimeError("a rated player has no possessions in the design")
    season = pl.col("off_poss") + pl.col("def_poss")
    return {
        "season": float(j.select(pl.corr(season, se, method="spearman")).item()),
        "fit": float(j.select(pl.corr("fit_poss", se, method="spearman")).item()),
    }


def decide_gate(cases: list[dict[str, Any]], ceiling: float) -> dict[str, Any]:
    """Part 1's rule over the men's cases: ``{"season": .., "fit": .., "correct": .., "faults": {..}}`` per season."""
    flags = {
        k: {(c["season_year"], f) for c in cases for f, v in c["faults"].items() if not v[k] <= ceiling}
        for k in ("season", "fit")
    }
    passes = all(c["correct"]["fit"] <= ceiling for c in cases)
    use_fit = passes and len(flags["fit"]) > len(flags["season"]) and flags["season"] <= flags["fit"]
    return {
        "read": "fit" if use_fit else "season",
        "correct_fits_pass_on_fit": passes,
        "flagged": {k: len(v) for k, v in flags.items()},
        "flagged_by_season_only": sorted(f"{y} {f}" for y, f in flags["season"] - flags["fit"]),
        "cases": sum(len(c["faults"]) for c in cases),
    }


def _checked_bridge(bridge: pl.DataFrame) -> pl.DataFrame:
    """Roster IDs identify a person within a single season."""
    keys = bridge.select("season", "player_id", "person_id")
    if any(keys.null_count().row(0)) or keys.n_unique(["season", "player_id"]) != keys.height:
        raise ValueError("person bridge needs a unique, complete (season, player_id) to person_id mapping")
    return bridge


class Panel:
    """One league's person-keyed possessions, box scores and frozen settings, read through the producer's own code."""

    def __init__(self, lg: str, root: Path) -> None:
        self.lg = lg
        self.brl, self.stab = _producer(root)
        self.names = list(self.stab._BOX_COUNTS)
        self.bridge = _checked_bridge(self.brl.person_bridge(lg))
        self._res: dict[int, pl.DataFrame | None] = {}
        self._base: dict[int, pl.DataFrame] = {}

    def res(self, season: int) -> pl.DataFrame | None:
        """Person-keyed possessions, or None under the producers' usable-possession floor."""
        if season not in self._res:
            got = self.brl.resolve_season(self.lg, season, self.bridge)
            ok = got is not None and got["usable_fraction"] >= self.brl.USABLE_FRACTION_FLOOR
            self._res[season] = self.brl.to_person(got["resolved"], self.bridge, season) if ok else None
            for old in [s for s in self._res if s < season - 3]:
                del self._res[old]
        return self._res[season]

    def need(self, season: int) -> pl.DataFrame:
        got = self.res(season)
        if got is None:
            raise SystemExit(f"{self.lg} {season}: under the usable-possession floor")
        return got

    def base(self, season: int) -> pl.DataFrame:
        """The one-season flat fit: what the box model learns from and the next-season target."""
        if season not in self._base:
            self._base[season] = self.stab._fit(aggregate_stints(self.need(season)))[0]
        return self._base[season]

    def spm(self, season: int) -> dict:
        prior = {s: self.base(s) for s in range(season - 3, season) if self.res(s) is not None}
        required = {"player_id", "orapm", "drapm", "off_poss", "def_poss"}
        for year, players in prior.items():
            missing = required.difference(players.columns)
            if missing:
                raise ValueError(f"{self.lg} {year}: missing prior columns {sorted(missing)}")
        fitted = self.stab.fit_spm(self.lg, season, self.bridge, prior)
        if not isinstance(fitted, dict) or fitted.get("seasons") != sorted(prior):
            raise ValueError(f"{self.lg} {season}: box model must use the selected earlier seasons")
        return fitted

    def design(self, season: int, now: pl.DataFrame, half: int | None = None, years: int | None = None) -> pl.DataFrame:
        """``now``'s stints stacked on the earlier seasons' (their ``half`` of the games when given)."""
        back = (years or self.brl.MULTI_YEAR_WINDOW) - 1
        old = {s: self.need(s) for s in range(season - back, season)}
        if half is not None:
            old = {s: r.filter(pl.col("contest_id") % 2 == half) for s, r in old.items()}
        parts = {**{s: aggregate_stints(r) for s, r in old.items()}, season: now}
        return stack_seasons(parts, season, self.brl.DECAY[self.lg])

    def prior(self, season: int, spm: dict, part: pl.DataFrame, stints: pl.DataFrame, se: bool) -> pl.DataFrame:
        """The box prior of ``part``'s games only, with its jackknife error when ``se``."""
        ids = part["contest_id"].unique()
        exposure = self.stab._exposure(stints)
        feats = self.stab.box_features(self.lg, season, self.bridge, set(ids.to_list()))
        out = self.stab.spm_prior(spm, feats, exposure, SHRINK_K[self.lg])
        if not isinstance(out, pl.DataFrame) or not {"player_id", "orapm_prior", "drapm_prior"}.issubset(out.columns):
            raise ValueError(f"{self.lg} {season}: incomplete box prior columns")
        if not se:
            return out
        key = self.bridge.filter(pl.col("season") == season).select("player_id", "person_id")
        box = (
            pl.read_parquet(self.brl._data_file(self.lg, "player_box", season))
            .select(pl.col("contest_id").cast(pl.Int64, strict=False), "player_id", "mins", "o_poss", *self.names)
            .filter(pl.col("contest_id").is_in(ids.implode()))
            .join(key, on="player_id", how="inner")
        )
        err = jackknife_prior_se(box, self.names, spm, exposure, SHRINK_K[self.lg])
        return out.join(err, on="player_id", how="left")


def pooled_fit(p: Panel, season: int, years: int | None = None) -> tuple[pl.DataFrame, pl.DataFrame, dict]:
    """The pooled fit without a prior, cut to the season's players, with its design and solver info."""
    st = aggregate_stints(p.need(season))
    x = p.design(season, st, years=years)
    players, info = solve_rapm_league(x)
    return season_slice(players, st), x, info


def fault_case(p: Panel, season: int) -> dict[str, Any]:
    """Gate 5(b) on one correct pooled fit and on the three broken standard errors."""
    good, x, _ = pooled_fit(p, season)
    exposure = fit_exposure(x)
    flat, _ = solve_rapm_league(aggregate_stints(p.need(season)))
    short, _, _ = pooled_fit(p, season, years=2)
    good = good.sort("player_id")
    se = good["rapm_net_se"].to_numpy().copy()
    rng = np.random.default_rng(SHUFFLE_SEED)
    hit = rng.choice(len(se), int(len(se) * SHUFFLE_SHARE), replace=False)
    se[hit] = se[rng.permutation(hit)]

    def swapped(other: pl.DataFrame) -> pl.DataFrame:
        out = good.drop("rapm_net_se").join(other.select("player_id", "rapm_net_se"), on="player_id", how="inner")
        if out.height != good.height:
            raise RuntimeError("the broken fit rates other players")
        return out

    return {
        "season_year": season,
        "n_players": good.height,
        "correct": gate_5b(good, exposure),
        "faults": {
            "one_season": gate_5b(swapped(flat), exposure),
            "short_window": gate_5b(swapped(short), exposure),
            "shuffled": gate_5b(good.with_columns(pl.Series("rapm_net_se", se)), exposure),
        },
    }


def accuracy(p: Panel, season: int) -> dict[str, Any]:
    """Part 2: four held-out quarters of one season, the next-season Spearman, and the Torvik check."""
    now = p.need(season)
    spm = p.spm(season)
    games: dict[str, list[pl.DataFrame]] = {}

    def fits(part: pl.DataFrame) -> dict[str, tuple[pl.DataFrame, dict]]:
        st = aggregate_stints(part)
        x = p.design(season, st)
        prior = p.prior(season, spm, part, st, se=False)
        return {
            "flat": p.stab._fit(st),
            "spm": p.stab._fit(st, prior),
            "pooled": p.stab._fit(x),
            "pooled_spm": p.stab._fit(x, prior),
        }

    for k in range(FOLDS):
        out = pl.col("contest_id") % FOLDS == k
        test = p.stab.game_stints(now.filter(out))
        for name, (players, info) in fits(now.filter(~out)).items():
            games.setdefault(name, []).append(p.stab.predict_games(test, players, info))
    err = {n: pl.concat(g).sort("contest_id") for n, g in games.items()}
    ids = err["pooled"]["contest_id"]
    if ids.n_unique() != ids.len() or any(not e["contest_id"].equals(ids) for e in err.values()):
        raise RuntimeError("the versions did not predict the same games once each")
    full = fits(now)
    st = aggregate_stints(now)
    poss, nxt = p.stab._exposure(st), p.base(season + 1)
    res: dict[str, Any] = {"season": season, "n_games": ids.len(), "box_model_seasons": spm["seasons"], "versions": {}}
    for name, e in err.items():
        c2 = p.stab.next_season_corr(full[name][0], nxt, poss)
        rated = season_slice(full[name][0], st)
        torvik = p.brl.torvik_rho(p.lg, season, team_aggregate(st, rated))
        res["versions"][name] = {
            "mae": float(e["abs_err"].mean()),
            "next_season_spearman": c2["overall"],
            "next_season_n": c2["n"],
            "torvik_spearman": None if isinstance(torvik, str) else torvik[1],
        }
    for a, b in (("pooled_spm", "pooled"), ("pooled_spm", "flat"), ("spm", "flat"), ("pooled", "flat")):
        d = (err[a]["abs_err"] - err[b]["abs_err"]).to_numpy()
        res[f"{a}_vs_{b}"] = {"mean": float(d.mean()), "ci": list(p.stab.cluster_bootstrap(d))}
    v, old = res["versions"]["pooled_spm"], res["versions"]["pooled"]
    floor = p.brl.SPEARMAN_FLOOR["mbb"] if p.lg == "mbb" else None
    res["checks"] = accuracy_checks(res["pooled_spm_vs_pooled"]["ci"], v, old, floor)
    res["pass"] = all(res["checks"].values())
    return res


def accuracy_checks(ci: list[float], new: dict, old: dict, torvik_floor: float | None) -> dict[str, bool]:
    """Part 2's rule: ``ci`` is the range of the new version's error minus the old one's."""
    checks = {
        "error_lower": ci[1] < 0,
        "next_season_not_lower": new["next_season_spearman"] >= old["next_season_spearman"],
    }
    if torvik_floor is not None:
        checks["torvik"] = new["torvik_spearman"] is not None and new["torvik_spearman"] >= torvik_floor
    return checks


def in_band(cov: dict[str, float], band: tuple[float, float]) -> bool:
    """Every rating's coverage inside the producers' band; a missing number is outside it."""
    return all(band[0] <= v <= band[1] for v in cov.values())


def box_fit(
    p: Panel, season: int, spm: dict, part: pl.DataFrame, half: int | None = None
) -> tuple[pl.DataFrame, pl.DataFrame, dict]:
    """``pooled_spm`` with the prior's error, cut to the season's players, with its design and solver info."""
    st = aggregate_stints(part)
    x = p.design(season, st, half)
    players, info = solve_rapm_league(x, prior_mean=p.prior(season, spm, part, st, se=True), prior_variance=True)
    return season_slice(players, st), x, info


def box_gate(p: Panel, season: int) -> dict[str, Any]:
    """The statistics of gates 5(a), 5(b) and 5(c) for ``pooled_spm`` on the full season."""
    players, x, info = box_fit(p, season, p.spm(season), p.need(season))
    dec = possession_deciles(players)["median_rapm_net_se"]
    return {
        "season": season,
        "gate_5b": gate_5b(players, fit_exposure(x)),
        "sigma2": info["sigma2"],
        "top_decile_se_lower": bool(dec[-1] < dec[0]),
    }


def coverage(p: Panel, season: int) -> dict[str, Any]:
    """Part 3: split-half coverage and gate statistics of ``pooled_spm`` with the prior's error added."""
    now, spm = p.need(season), p.spm(season)

    def refit(part: pl.DataFrame, half: int) -> tuple[pl.DataFrame, dict]:
        players, _, info = box_fit(p, season, spm, part, half)
        return players, info

    _, s = split_half_se_check(now, refit=refit)
    cov = {c: s[f"coverage_sampling_{c}"] for c in COLS}
    return {
        "n_players": s["n_players"],
        "coverage": cov,
        "coverage_pass": in_band(cov, p.brl.SE_SAMPLING_COVERAGE_BAND),
        "z_sd": {c: s[f"z_sd_sampling_{c}"] for c in COLS},
        "posterior_coverage_net": s["coverage_rapm_net"],
        **box_gate(p, season),
    }


def verdict(gate: dict, acc: dict, cov: list[dict], ceiling: float, posterior_floor: float) -> dict[str, Any]:
    """The rule's verdict for one league from the three saved parts; ``gate`` is the men's file."""
    read = gate["decision"]["read"]
    out = {
        "gate_5b_reads": read,
        "accuracy": acc["pass"],
        "coverage_misses": [
            r["season"] for r in cov if not (r["coverage_pass"] and r["posterior_coverage_net"] >= posterior_floor)
        ],
        "gate_5b_misses": [r["season"] for r in cov if not r["gate_5b"][read] <= ceiling],
    }
    out["ready_to_propose"] = bool(acc["pass"] and not out["coverage_misses"] and not out["gate_5b_misses"])
    return out


def _save(lg: str, part: str, rows: Any) -> None:
    path = HERE / f"compare_{lg}_{part}.json"
    path.write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8", newline="\n")


def main() -> int:
    ap = argparse.ArgumentParser(description="Gate 5(b) and the box prior on the three-season college RAPM")
    ap.add_argument("--league", choices=tuple(COVERAGE_SEASONS), required=True)
    ap.add_argument("--producer", type=Path, required=True, help="checkout of ncaa-{mbb,wbb}-hoops-data")
    ap.add_argument("--part", choices=("gate", "accuracy", "coverage", "rest", "verdict"), required=True)
    a = ap.parse_args()
    p = Panel(a.league, a.producer.resolve())
    if a.part == "verdict":
        saved = [
            json.loads((HERE / f"compare_{n}.json").read_text(encoding="utf-8"))
            for n in ("mbb_gate", f"{a.league}_accuracy", f"{a.league}_coverage")
        ]
        if tuple(r["season"] for r in saved[2]) != COVERAGE_SEASONS[a.league]:
            raise SystemExit("the coverage file does not hold the rule's seasons")
        res = verdict(saved[0], saved[1], saved[2], p.brl.SE_SPEARMAN_CEILING, p.brl.SE_POSTERIOR_COVERAGE_FLOOR)
        _save(a.league, a.part, res)
        print(json.dumps(res, indent=1))
        return 0
    if a.part == "accuracy":
        res = accuracy(p, ACCURACY_SEASON)
        _save(a.league, a.part, res)
        print(json.dumps(res, indent=1))
        return 0
    if a.part == "gate" and a.league == "mbb":
        cases = [fault_case(p, s) for s in FAULT_SEASONS]
        res = {"decision": decide_gate(cases, p.brl.SE_SPEARMAN_CEILING), "cases": cases}
        _save(a.league, a.part, res)
        print(json.dumps(res, indent=1))
        return 0
    rows = []
    done = COVERAGE_SEASONS[a.league]
    rest = tuple(s for s in POOLED_GATE_SEASONS if s not in done)
    for season in {"gate": POOLED_GATE_SEASONS, "coverage": done, "rest": rest}[a.part]:
        if a.part == "gate":
            players, x, info = pooled_fit(p, season)
            rows.append({"season": season, "gate_5b": gate_5b(players, fit_exposure(x)), "sigma2": info["sigma2"]})
        else:
            rows.append((coverage if a.part == "coverage" else box_gate)(p, season))
        _save(a.league, a.part, rows)
        print(json.dumps(rows[-1]), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
