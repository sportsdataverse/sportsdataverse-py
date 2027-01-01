"""Score every rating on the same games and pick each recipe's settings walk-forward.

Two scores, both the squared error of each floor's margin per 100, weighted by possessions (``score.game_errors``):
``feb`` rates on games through February 1 and scores the rest of the season; ``next`` rates on a whole season and
scores the next one. Each is also taken with the shooters' three-point luck out of the outcome.
"""

from __future__ import annotations

import csv
import itertools
import json
import sys
from functools import lru_cache
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import nnls

from tools.models.cbb_pro_recipes.engine import (
    FACTORS,
    League,
    Later,
    carry_stats,
    errors,
    game_possessions,
    later_games,
    load,
    luck,
)
from tools.models.cbb_pro_recipes.recipes import FACTOR_LAMBDAS, PAD3

SCORED = (2015, 2016, 2017, 2018, 2019, 2020, 2022)
UNSEEN = (2020, 2022)  #: scored seasons after the last one the remembered stats were set on
TUNING = (2013, 2014, 2015, 2016, 2017, 2018, 2019, 2020, 2022)  #: 2021 was short: never tuned on, never scored
DRAWS, SEED, SEASONS_NEEDED = 2000, 20261231, 5


@lru_cache(maxsize=4)
def _resamples(games: int) -> np.ndarray:
    """How often each game is drawn in each resample (the same resamples for every comparison)."""
    rng = np.random.default_rng(SEED)
    drawn: np.ndarray = np.stack(
        [np.bincount(rng.integers(0, games, games), minlength=games) for _ in range(DRAWS)]
    ).astype(np.float32)
    return drawn


def difference(a: np.ndarray, b: np.ndarray, n: np.ndarray) -> tuple[float, float, float]:
    """Error of ``a`` minus ``b`` per possession with a 95% range from resampling whole games."""
    d = a - b
    times = _resamples(len(d))
    draws = (times @ d) / (times @ n)
    lo, hi = np.quantile(draws, [0.025, 0.975])
    return float(d.sum() / n.sum()), float(lo), float(hi)


class Scores:
    """Every version's squared error per game. ``feb[name][season]`` and ``next[name][scored season]``."""

    def __init__(self, inputs: Path, runs: Path, years: list[int]) -> None:
        self.lg: League = load(inputs, list(range(2011, 2023)))
        self.runs, self.years = runs, years
        self.index = {p: i for i, p in enumerate(self.lg.ids)}
        self.feb: dict[str, dict[int, tuple[np.ndarray, np.ndarray]]] = {}
        self.later: dict[int, Later] = {}
        self.following: dict[int, Later] = {}
        self.beta: dict[tuple[str, int, str], np.ndarray] = {}
        self.following_errors: dict[str, dict[int, tuple[np.ndarray, np.ndarray]]] = {}
        self.split_errors: dict[str, dict[int, tuple[np.ndarray, np.ndarray]]] = {}
        self.newcomer: dict[str, dict[int, tuple[np.ndarray, np.ndarray]]] = {}
        self.picked: dict[str, dict[tuple[int, str], str]] = {}
        for t in years:
            a = self.lg.seasons[t]
            k3 = luck(self.lg, t, a.cut, ft=False, k=PAD3, seen=False)
            self.later[t] = later_games(self.lg, t, a.cut, k3)
            nxt = t + 1
            if nxt in self.lg.seasons:
                b = self.lg.seasons[nxt]
                # Shooters' rates as known when the rating was made.
                k3 = luck(self.lg, nxt, int(a.day.max()), ft=False, k=PAD3, seen=False)
                self.following[t] = later_games(self.lg, nxt, None, k3, level=t)
                assert len(b.n) > 0
            self._read(t)

    def _read(self, t: int) -> None:
        for path in sorted(self.runs.glob(f"*_{t}.npz")):
            z = np.load(path)
            for name, beta in zip(z["names"], z["beta"], strict=True):
                version, when = str(name).split("|")
                self.add(version, t, when, beta.astype(float))
        for path in sorted(self.runs.glob(f"*_{t}_*.parquet")):
            version, when = path.stem.rsplit(f"_{t}_", 1)
            df = pl.read_parquet(path).filter(pl.col("person_id").is_in(self.lg.ids))
            beta = np.zeros(self.lg.size)
            who = np.array([self.index[p] for p in df["person_id"]])
            beta[who], beta[who + self.lg.people] = df["orapm"].to_numpy(), df["drapm"].to_numpy()
            level = 2 * self.lg.people + 2 * list(self.lg.seasons).index(t)
            beta[level], beta[level + 1] = df["mu"][0], df["hca"][0]
            self.add(version, t, when, beta)

    def add(self, version: str, t: int, when: str, beta: np.ndarray) -> None:
        self.beta[version, t, when] = beta
        if when == "feb" and not version.startswith("factor:"):
            lt = self.later[t]
            self.feb.setdefault(version, {})[t] = (errors(lt, beta), errors(lt, beta, luck_free=True))

    # ------------------------------------------------- walk-forward choice

    def choose(self, options: list[str], t: int) -> str:
        """The option with the least error over the tuning seasons before ``t``."""
        past = [y for y in TUNING if y < t and y in self.years]
        return min(options, key=lambda o: sum(self.feb[o][y][0].sum() for y in past))

    def family(self, name: str, options: list[str]) -> None:
        """Register ``name``: at each season, the option chosen on earlier seasons."""
        for t in self.years:
            if t < SCORED[0] - 1:
                continue
            # For next season's games the choice may use the season that just ended.
            self.pick(name, t, "feb", self.choose(options, t))
            self.pick(name, t, "end", self.choose(options, t + 1))

    def pick(self, name: str, t: int, when: str, option: str) -> None:
        self.picked.setdefault(name, {})[t, when] = option
        if (option, t, when) in self.beta:
            self.add(name, t, when, self.beta[option, t, when])

    def factors(self, name: str) -> None:
        """Register the added-up factor ratings with the penalties chosen on earlier seasons."""
        combos = list(itertools.product(range(len(FACTOR_LAMBDAS)), repeat=len(FACTORS)))
        size = len(FACTORS) * len(FACTOR_LAMBDAS)
        cols = np.array([[i * len(FACTOR_LAMBDAS) + j for i, j in enumerate(c)] for c in combos])
        names = [f"factor:{f}/{lam:g}" for f in FACTORS for lam in FACTOR_LAMBDAS]
        gram, cross = {}, {}
        for t in [y for y in TUNING if y in self.years]:
            lt = self.later[t]
            tail = np.zeros(self.lg.size)
            tail[2 * self.lg.people :] = self.beta["plain/1000/0.5", t, "feb"][2 * self.lg.people :]
            p = np.column_stack([lt.f @ self._players(n, t, "feb") for n in names])
            rest = lt.margin - lt.f @ tail
            gram[t], cross[t] = (p / lt.n[:, None]).T @ p, (p / lt.n[:, None]).T @ rest
        assert gram[self.years[0]].shape == (size, size)

        def best(t: int) -> np.ndarray:
            past = [y for y in gram if y < t]
            g, c = sum(gram[y] for y in past), sum(cross[y] for y in past)
            loss = [g[np.ix_(i, i)].sum() - 2 * c[i].sum() for i in cols]
            result: np.ndarray = cols[int(np.argmin(loss))]
            return result

        for t in self.years:
            if t < SCORED[0] - 1:
                continue
            for when, upto in (("feb", t), ("end", t + 1)):
                chosen = best(upto)
                beta = sum(self._players(names[i], t, when) for i in chosen)
                beta = np.asarray(beta)
                beta[2 * self.lg.people :] = self.beta["plain/1000/0.5", t, when][2 * self.lg.people :]
                self.picked.setdefault(name, {})[t, when] = "+".join(names[i].split(":")[1] for i in chosen)
                self.add(name, t, when, beta)

    def stack(self, name: str, members: list[str]) -> None:
        """Register one fixed mix of ratings: weights (none below zero) fitted on the February scores of earlier seasons."""
        tail = 2 * self.lg.people
        gram, cross = {}, {}
        for t in [y for y in TUNING if y in self.years and all((m, y, "feb") in self.beta for m in members)]:
            lt, own = self.later[t], np.zeros(self.lg.size)
            own[tail:] = self.beta["plain/1000/0.5", t, "feb"][tail:]
            p = np.column_stack([lt.f @ self._players(m, t, "feb") for m in members])
            w = p / lt.n[:, None]
            gram[t], cross[t] = w.T @ p, w.T @ (lt.margin - lt.f @ own)
        for t in self.years:
            for when, upto in (("feb", t), ("end", t + 1)):
                past = [y for y in gram if y < upto]
                if not past or not all((m, t, when) in self.beta for m in members):
                    continue
                root = np.linalg.cholesky(np.sum([gram[y] for y in past], axis=0))
                weights, _ = nnls(root.T, np.linalg.solve(root, np.sum([cross[y] for y in past], axis=0)))
                beta = np.sum([c * self._players(m, t, when) for c, m in zip(weights, members, strict=True)], axis=0)
                beta[tail:] = self.beta["plain/1000/0.5", t, when][tail:]
                self.picked.setdefault(name, {})[t, when] = ", ".join(
                    f"{m} {c:.2f}" for c, m in zip(weights, members, strict=True)
                )
                self.add(name, t, when, beta)

    def _players(self, name: str, t: int, when: str) -> np.ndarray:
        b = self.beta[name, t, when].copy()
        b[2 * self.lg.people :] = 0.0
        return b

    # ---------------------------------------------------------- comparisons

    def next_errors(self, version: str) -> dict[int, tuple[np.ndarray, np.ndarray]]:
        """Next-season errors by scored season, with one carry-over factor fitted on earlier pairs of seasons.

        A version's first pair of seasons has no earlier one, so it is not scored.
        """
        if version in self.following_errors:
            return self.following_errors[version]
        out: dict[int, tuple[np.ndarray, np.ndarray]] = {}
        stats = {
            t: carry_stats(self.following[t], self.beta[version, t, "end"])
            for t in self.years
            if t in self.following and (version, t, "end") in self.beta and t + 1 != 2021
        }
        for t in stats:
            if t + 1 not in SCORED:
                continue
            past = [y for y in stats if y < t]
            if not past:  # nothing earlier to fit the factor on: not scored
                continue
            scale = sum(stats[y][1] for y in past) / sum(stats[y][0] for y in past)
            lt, b = self.following[t], self.beta[version, t, "end"]
            out[t + 1] = (errors(lt, b, scale=scale), errors(lt, b, scale=scale, luck_free=True))
        self.following_errors[version] = out
        return out

    def split(self, t: int, beta: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """The players' part of ``beta`` as season ``t``'s team level (shared by five) and each player's gap to it."""
        a, people, teams = self.lg.seasons[t], self.lg.people, self.lg.teams
        level, tail = np.zeros(len(beta)), 2 * people
        for rows, team, shift in ((a.off, a.off_team, 0), (a.dfn, a.def_team, people)):
            total = np.bincount(team, a.n * beta[rows + shift].sum(1), teams)
            level[a.who + shift] = (total / np.maximum(np.bincount(team, a.n, teams), 1))[a.team] / 5
        gap = beta - level
        gap[tail:] = 0.0
        return level, gap

    def two_factor_errors(self, version: str) -> dict[int, tuple[np.ndarray, np.ndarray]]:
        """As ``next_errors``, with separate carry-over factors for a team's level and its players' gaps (supporting only)."""
        if version in self.split_errors:
            return self.split_errors[version]
        parts, gram, cross = {}, {}, {}
        for t in self.years:
            if t not in self.following or (version, t, "end") not in self.beta or t + 1 == 2021:
                continue
            lt, beta = self.following[t], self.beta[version, t, "end"]
            own = np.zeros(len(beta))
            own[2 * self.lg.people :] = beta[2 * self.lg.people :]
            p = np.column_stack([lt.f @ part for part in self.split(t, beta)])
            w, rest = p / lt.n[:, None], lt.margin - lt.f @ own
            parts[t], gram[t], cross[t] = (p, rest), w.T @ p, w.T @ rest
        out: dict[int, tuple[np.ndarray, np.ndarray]] = {}
        for t, (p, rest) in parts.items():
            if t + 1 not in SCORED:
                continue
            past = [y for y in parts if y < t]
            if not past:
                continue
            square, right = (np.sum([m[y] for y in past], axis=0) for m in (gram, cross))
            factors = np.linalg.lstsq(square, right, rcond=1e-9)[0]  # a team-only rating has no gaps
            lt, left = self.following[t], rest - p @ factors
            real, free = (np.bincount(lt.game, 1e4 * r**2 / lt.n, lt.n_games) for r in (left, left - lt.luck))
            out[t + 1] = (real, free)
            self.picked.setdefault(f"{version} carry-over, team and gap", {})[t, "end"] = ", ".join(
                f"{x:.2f}" for x in factors
            )
        self.split_errors[version] = out
        return out

    def newcomer_errors(self, version: str) -> dict[int, tuple[np.ndarray, np.ndarray]]:
        """As ``two_factor_errors``, with newcomers at a share of their team and a level of their own (supporting only).

        A newcomer is anyone without possessions in the rated season. The team is the version's own, so a version whose
        zero sits elsewhere isn't charged for it. Five numbers, fitted on earlier pairs of seasons.
        """
        if version in self.newcomer:
            return self.newcomer[version]
        people, parts, gram, cross = self.lg.people, {}, {}, {}
        for t in self.years:
            if t not in self.following or (version, t, "end") not in self.beta or t + 1 == 2021:
                continue
            a, b, lt = self.lg.seasons[t], self.lg.seasons[t + 1], self.following[t]
            beta = self.beta[version, t, "end"]
            own = np.zeros(len(beta))
            own[2 * people :] = beta[2 * people :]
            old: np.ndarray = np.zeros(people, bool)
            old[a.who] = True
            level, gap = self.split(t, beta)
            gap[: 2 * people] *= np.tile(old, 2)  # an older rating of someone who sat out counts for no version
            new = b.who[~old[b.who]]
            team, start = b.team[~old[b.who]], np.zeros(len(beta))
            offense, defense = np.zeros(len(beta)), np.zeros(len(beta))
            for shift in (0, people):
                strength = np.zeros(self.lg.teams)
                strength[a.team] = level[a.who + shift]
                start[new + shift] = strength[team]
            offense[new], defense[new + people] = 1.0, 1.0
            p = np.column_stack([lt.f @ v for v in (level, gap, start, offense, defense)])
            w, rest = p / lt.n[:, None], lt.margin - lt.f @ own
            parts[t], gram[t], cross[t] = (p, rest), w.T @ p, w.T @ rest
        out: dict[int, tuple[np.ndarray, np.ndarray]] = {}
        for t, (p, rest) in parts.items():
            if t + 1 not in SCORED:
                continue
            past = [y for y in parts if y < t]
            if not past:
                continue
            square, right = (np.sum([m[y] for y in past], axis=0) for m in (gram, cross))
            fit = np.linalg.lstsq(square, right, rcond=1e-9)[0]
            lt, left = self.following[t], rest - p @ fit
            real, free = (np.bincount(lt.game, 1e4 * r**2 / lt.n, lt.n_games) for r in (left, left - lt.luck))
            out[t + 1] = (real, free)
            self.picked.setdefault(f"{version} newcomers", {})[t, "end"] = ", ".join(f"{x:.2f}" for x in fit)
        self.newcomer[version] = out
        return out

    def compare(self, a: str, b: str, only: tuple[int, ...] = SCORED) -> dict[str, object]:
        row: dict[str, object] = {"version": a, "rival": b, "seasons": " ".join(map(str, only))}
        feb = {v: self.feb[v] for v in (a, b)}
        nxt = {v: self.next_errors(v) for v in (a, b)}
        two = {v: self.two_factor_errors(v) for v in (a, b)}
        new = {v: self.newcomer_errors(v) for v in (a, b)}
        after = {t + 1: f for t, f in self.following.items()}
        for score, got, games in (
            ("feb", feb, self.later),
            ("next", nxt, after),
            ("next_two", two, after),
            ("next_new", new, after),
        ):
            years = [y for y in only if y in got[a] and y in got[b]]
            if not years:
                continue
            for i, suffix in ((0, ""), (1, "_luckfree")):
                x, y = (np.concatenate([got[v][s][i] for s in years]) for v in (a, b))
                n = np.concatenate([game_possessions(games[s]) for s in years])
                d, lo, hi = difference(x, y, n)
                wins = sum(got[a][s][i].sum() < got[b][s][i].sum() for s in years)
                row |= {f"{score}{suffix}": d, f"{score}{suffix}_lo": lo, f"{score}{suffix}_hi": hi, f"{score}{suffix}_won": f"{wins}/{len(years)}"}  # fmt: skip
        return row


def families(names: list[str]) -> dict[str, list[str]]:
    """The recipes as tuned families of settings. Ablations carry their own names and count as versions tried."""

    def like(*parts: str) -> list[str]:
        return [n for n in names if n.split("/")[0] == parts[0] and all(p in n.split("/")[1:] for p in parts[1:])]

    got = {
        "ROLE": like("role", "luck1"),
        "ROLE no luck step": like("role", "luck0"),
        "ROLE + minutes": like("role_min", "luck1"),
        "SKILL": like("skill", "luck0"),
        "SKILL + luck step": like("skill", "luck1"),
        "SKILL one season": like("skill", "luck0", "0"),
        "SKILL + minutes": like("skill_min", "luck0"),
        "MEMORY": like("memory", "luck0"),
        "MEMORY + minutes": like("memory_min", "luck0"),
        "CHAIN": like("chain"),
        "PLAIN tuned": like("plain"),
        "PLAIN luck": like("plain_luck"),
    }
    return {k: v for k, v in got.items() if v}


def scored(inputs: Path, runs: Path) -> tuple[Scores, list[str]]:
    """Read every run, register the tuned recipes, the factor ratings and the fixed mixes. Returns the recipe names too."""
    years = sorted({int(p.stem.rsplit("_", 1)[1]) for p in runs.glob("ratings_*.npz")})
    sc = Scores(inputs, runs, years)
    fam = families(list(sc.feb))
    for name, options in fam.items():
        sc.family(name, options)
    sc.factors("FACTOR")
    parts = [n for n in ("ROLE + minutes", "SKILL + minutes", "onoff", "CHAIN") if n in sc.feb]
    stacks = {"STACK": parts}
    if "MEMORY + minutes" in sc.feb:
        stacks["STACK with memory"] = ["MEMORY + minutes" if n == "SKILL + minutes" else n for n in parts]
    if "blended_refit" in sc.feb:
        stacks["STACK with blended"] = [*parts, "blended_refit"]
    for name, members in stacks.items():
        sc.stack(name, members)
    return sc, [*fam, "FACTOR", *stacks]


def main(argv: list[str]) -> None:
    """``INPUTS RUNS OUT``: writes ``scores.csv`` and ``picked.json`` under ``OUT``."""
    inputs, runs, out = Path(argv[0]), Path(argv[1]), Path(argv[2])
    out.mkdir(parents=True, exist_ok=True)
    sc, fam = scored(inputs, runs)
    pairs = []
    parent = {"ROLE": "box_role", "ROLE no luck step": "box_role", "ROLE + minutes": "box_role_min", "SKILL": "box_skill",
              "SKILL + luck step": "box_skill", "SKILL one season": "box_skill", "SKILL + minutes": "box_skill_min",
              "floor": "box_skill", "onoff": "box_skill", "CHAIN": "box_skill", "STACK": "SKILL + minutes",
              "MEMORY": "box_memory", "MEMORY + minutes": "box_memory_min", "STACK with memory": "STACK"}  # fmt: skip
    singles = [
        "team",
        "box_role",
        "box_role_min",
        "box_skill",
        "box_skill_min",
        "box_memory",
        "box_memory_min",
        "floor",
        "onoff",
        "blended_refit",
        "blended_frozen",
    ]
    everyone = [*fam, *[s for s in singles if s in sc.feb]]
    for v in everyone:
        for rival in dict.fromkeys(["plain/1000/0.5", parent.get(v), "blended_refit", "blended_frozen"]):
            if rival and rival in sc.feb and rival != v:
                pairs.append(sc.compare(v, rival))
    if "ROLE" in fam:
        pairs += [
            sc.compare("ROLE", "ROLE no luck step"),
            sc.compare("box_role", "box_skill"),
            sc.compare("SKILL", "ROLE"),
        ]
    swaps = [("MEMORY", "SKILL"), ("MEMORY + minutes", "SKILL + minutes"), ("STACK with memory", "STACK")]
    for v, rival in [x for x in swaps if x[0] in fam]:
        pairs += [sc.compare(v, rival), sc.compare(v, rival, UNSEEN)]  # the settings of the memory saw 2012 to 2019
    keys = list(dict.fromkeys(k for r in pairs for k in r))
    with (out / "scores.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, keys)
        w.writeheader()
        w.writerows(pairs)
    picked = {n: {f"{t}|{w}": o for (t, w), o in v.items()} for n, v in sc.picked.items()}
    (out / "picked.json").write_text(json.dumps(picked, indent=1))
    for r in pairs:
        print(f"{r['version']:>20} - {r['rival']:<16}", *[
            f"{s} {r[s]:+7.2f} ({r[s + '_lo']:+.2f},{r[s + '_hi']:+.2f}) {r[s + '_won']}" for s in ("feb", "next", "next_two", "next_new", "feb_luckfree") if s in r
        ], sep="  ")  # fmt: skip


if __name__ == "__main__":
    main(sys.argv[1:])
