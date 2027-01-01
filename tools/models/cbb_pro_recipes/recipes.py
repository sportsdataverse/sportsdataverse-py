"""The pro recipes on college data, walk-forward: everything used to rate season ``t`` is fitted on earlier seasons.

Ratings made here (our own names):

* ``role``    -- role-padded box prior, then luck-adjusted RAPM of the season
* ``skill``   -- box model on recency-weighted career skills, then RAPM over decayed seasons
* ``memory``  -- ``skill`` with every stat from a table of remembered stats, when the inputs have one
* ``floor``   -- box part plus on-court results with courtmates and their other courtmates
* ``onoff``   -- box part plus luck-adjusted on/off, pulled in by minutes
* ``chain``   -- RAPM of the season, started at last season's own rating, the box part and class
* ``factor``  -- RAPM by shooting, free throws, turnovers and rebounds, each with its own penalty, added up
* ``plain``   -- RAPM over decayed seasons from zero (``plain/1000/0.5`` is the published recipe)
"""

from __future__ import annotations

import pickle
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from scipy.sparse import csr_matrix, diags

from tools.models.cbb_pro_recipes import box as bx
from tools.models.cbb_pro_recipes.engine import (
    FACTORS,
    League,
    Team,
    load,
    luck,
    moment,
    normal,
    solve,
    team_ratings,
)

#: Attempts of league-average shooting added to a shooter's record (fitted on 2012 to 2014, both leagues).
PAD3, PADFT = 200.0, 25.0
SETTING_SEASONS = (2012, 2013, 2014)
TARGET_LAMBDA = 3000.0  #: penalty on a player's own part while the weights are fitted
LAMBDAS = (3000.0, 10000.0, 30000.0, 100000.0)
DECAYS = (0.0, 0.25, 0.5, 0.75)
MAX_BACK = 4


@dataclass
class Look:
    """One rating date: season ``s`` through ``day`` (``None``: all of it)."""

    s: int
    day: int | None
    team: Team


def last_day(lg: League, k: Look) -> int:
    return int(lg.seasons[k.s].day.max()) if k.day is None else k.day


def season_points(lg: League, s: int, day: int, share3: float, shareft: float) -> np.ndarray:
    """Points per stint of season ``s`` with that share of three-point and free-throw luck taken out."""
    key = ("points", s, day, share3, shareft)
    if key not in lg.cache:
        y = lg.seasons[s].resp["pts"].copy()
        if share3:
            y -= share3 * _luck(lg, s, day, False)
        if shareft:
            y -= shareft * _luck(lg, s, day, True)
        lg.cache[key] = y
    return lg.cache[key]  # type: ignore[return-value]


def _luck(lg: League, s: int, day: int, ft: bool) -> np.ndarray:
    key = ("luck", s, day, ft)
    if key not in lg.cache:
        lg.cache[key] = luck(lg, s, day, ft=ft, k=PADFT if ft else PAD3, seen=True)
    return lg.cache[key]  # type: ignore[return-value]


def stacked(lg: League, k: Look, decay: float, share3: float, shareft: float) -> tuple[csr_matrix, np.ndarray]:
    """Normal equations of the season so far plus up to four earlier ones, each year back at ``decay``."""
    now = last_day(lg, k)
    g = normal(lg, k.s, k.day)
    r = moment(lg, k.s, k.day, season_points(lg, k.s, now, share3, shareft))
    for back in range(1, MAX_BACK + 1):
        q = k.s - back
        if decay and q in lg.seasons:
            w = decay**back
            g = g + w * normal(lg, q, None)
            r = r + w * moment(lg, q, None, season_points(lg, q, int(lg.seasons[q].day.max()), share3, shareft))
    return g, r


# --------------------------------------------------------- on-court parts


def on_court(lg: League, k: Look, share: float) -> tuple[np.ndarray, np.ndarray]:
    """On/off inputs for everyone in season ``s``, offense and defense apart, less the team where that applies.

    Columns: his team's results with him on, his courtmates' results without him, their other courtmates' results,
    his team's results with him off; each opponent- and site-adjusted, pulled to the team by possessions. Two blocks:
    three inputs (on, mates, mates of mates) and the on-minus-off difference.
    """
    a = lg.seasons[k.s]
    now = last_day(lg, k)
    keep = a.day <= now
    n = a.n * keep
    y = 100.0 * season_points(lg, k.s, now, share, share) / a.n - k.team.mu - k.team.hca * a.side
    out = []
    for five, mine, adj in (
        (a.off, a.off_team, y + k.team.d[a.def_team]),
        (a.dfn, a.def_team, k.team.o[a.off_team] - y),
    ):
        rows = len(a.n)
        p = csr_matrix((np.ones(5 * rows), (np.repeat(np.arange(rows), 5), five.ravel())), shape=(rows, lg.people))
        pairs_n = (p.T @ diags(n) @ p).tocoo()
        pairs_y = (p.T @ diags(n * adj) @ p).tocsr()
        i, j, nij = pairs_n.row, pairs_n.col, pairs_n.data
        yij = np.asarray(pairs_y[i, j]).ravel()
        poss = np.bincount(five.ravel(), np.repeat(n, 5), lg.people)
        total = np.bincount(five.ravel(), np.repeat(n * adj, 5), lg.people)
        team_n, team_y = np.bincount(mine, n, lg.teams), np.bincount(mine, n * adj, lg.teams)
        other = (i != j) & (nij > 0)
        i, j, nij, yij = i[other], j[other], nij[other], yij[other]
        team_of: np.ndarray = np.zeros(lg.people, int)
        team_of[a.who] = a.team
        level = np.divide(team_y, team_n, out=np.zeros_like(team_y), where=team_n > 0)[team_of]
        pull = 300.0
        on = (total + pull * level) / (poss + pull)
        # A courtmate without him: pulled to the team where they always played together.
        without = (total[j] - yij + pull * level[j]) / (poss[j] - nij + pull)
        weight = np.maximum(np.bincount(i, nij, lg.people), 1e-9)
        mates = np.bincount(i, nij * without, lg.people) / weight
        mates2 = np.bincount(i, nij * mates[j], lg.people) / weight
        seen = poss > 0
        mates, mates2 = np.where(seen, mates, level), np.where(seen, mates2, level)
        off_n, off_y = team_n[team_of] - poss, team_y[team_of] - total
        off = (off_y + pull * level) / (off_n + pull)
        out.append(np.column_stack([on - level, mates - level, mates2 - level, on - off])[a.who])
    return out[0], out[1]


# ------------------------------------------------------------- the walk


class Walk:
    """Prepares every look and the walk-forward box parts of one league; :meth:`rate` solves one look."""

    def __init__(self, root: Path, seasons: list[int], looks: list[int], share: float = 1.0) -> None:
        self.lg = load(root, seasons)
        self.k = bx.fit_settings(self.lg, list(SETTING_SEASONS))
        self.looks: dict[tuple[int, str], Look] = {}
        last: Team | None = None
        for s in seasons:
            self.looks[s, "feb"] = Look(
                s, self.lg.seasons[s].cut, team_ratings(self.lg, s, self.lg.seasons[s].cut, last)
            )
            last = team_ratings(self.lg, s, None, last)
            self.looks[s, "end"] = Look(s, None, last)
        self.seasons, self.targets, self.share = seasons, looks, share
        self.x: dict[tuple[str, int, str], np.ndarray] = {}
        self.terms: dict[tuple[str, int, float], bx.Terms] = {}

    def inputs(self, kind: str, s: int, when: str) -> np.ndarray:
        """Box model inputs against teammates. ``kind``: role, skill or memory, each also with ``_min``."""
        key = (kind, s, when)
        if key not in self.x:
            lg, k = self.lg, self.looks[s, when]
            how = {"role": bx.role_padded, "skill": bx.skills, "memory": bx.remembered}[kind.removesuffix("_min")]
            stats = how(lg, s, k.day, self.k)
            x = bx.features(lg, s, k.day, stats, minutes=kind.endswith("_min"), team=k.team)
            self.x[key] = bx.against_team(lg, s, k.day, x)
        return self.x[key]

    def fifth(self, s: int, when: str) -> np.ndarray:
        """Everyone at a fifth of his team, as a coefficient vector."""
        a, k = self.lg.seasons[s], self.looks[s, when]
        b = np.zeros(self.lg.size)
        b[a.who], b[a.who + self.lg.people] = k.team.o[a.team] / 5, k.team.d[a.team] / 5
        level = 2 * self.lg.people + 2 * self.seasons.index(s)
        b[level], b[level + 1] = k.team.mu, k.team.hca
        return b

    def split(self, b: np.ndarray, s: int) -> np.ndarray:
        who = self.lg.seasons[s].who
        result: np.ndarray = np.column_stack([b[who], b[who + self.lg.people]])
        return result

    def box_models(self, t: int, kinds: tuple[str, ...], share: float) -> dict[str, bx.BoxModel]:
        """Box models for season ``t``, from the possessions of every earlier season."""
        out = {}
        for kind in kinds:
            terms = []
            for q in [q for q in self.seasons if q < t]:
                key = (kind, q, share)
                if key not in self.terms:
                    lg, x = self.lg, self.inputs(kind, q, "end")
                    points = season_points(lg, q, int(lg.seasons[q].day.max()), share, share)
                    self.terms[key] = bx.possession_terms(
                        lg, q, lg.seasons[q].who, (x, x), self.fifth(q, "end"), TARGET_LAMBDA, points
                    )
                terms.append(self.terms[key])
            out[kind] = bx.BoxModel(np.column_stack(bx.weights(terms, len(terms[0].score) // 2)))
        return out

    def box_part(self, kind: str, s: int, when: str, model: bx.BoxModel) -> np.ndarray:
        return bx.apply_box(self.lg, s, self.inputs(kind, s, when), self.looks[s, when].team, model)


def recentre(w: Walk, b: np.ndarray, s: int, when: str) -> np.ndarray:
    """Shift each team so its minutes-weighted players add up to the team's rating."""
    lg, a, k = w.lg, w.lg.seasons[s], w.looks[s, when]
    gap = bx.against_team(lg, s, k.day, w.split(b - w.fifth(s, when), s))
    out = w.fifth(s, when)
    out[a.who] += gap[:, 0]
    out[a.who + lg.people] += gap[:, 1]
    return out


def rate_season(w: Walk, t: int) -> dict[tuple[str, str], np.ndarray]:
    """Every rating and setting of season ``t`` at February 1 and at the end: ``(version, when) -> coefficients``."""
    lg, out = w.lg, {}
    zero = np.zeros(lg.size)
    kinds: tuple[str, ...] = ("role", "role_min", "skill", "skill_min")
    if lg.memory is not None:
        kinds += ("memory", "memory_min")
    models = {**w.box_models(t, kinds[:2], 1.0), **w.box_models(t, kinds[2:], 0.0)}
    past = [q for q in w.seasons if q < t]
    # On-court recipes: weights of the box part's gap and the on-court inputs of one season, from the possessions of
    # the season before and the one after it, never its own (the results would be weighed against themselves).
    stage: dict[str, list[bx.Terms]] = {"floor": [], "onoff": []}
    part = {q: w.box_part("skill", q, "end", models["skill"]) for q in past}
    for q in past:
        gap = w.split(part[q] - w.fifth(q, "end"), q)
        o, d = on_court_cached(w, q, "end")
        for r in (q - 1, q + 1):
            if r not in past:
                continue
            both = np.isin(lg.seasons[q].who, lg.seasons[r].who)
            who = lg.seasons[q].who[both]
            offset, fifth = part[r].copy(), w.fifth(r, "end")
            offset[who], offset[who + lg.people] = fifth[who], fifth[who + lg.people]
            points = season_points(lg, r, int(lg.seasons[r].day.max()), 1.0, 1.0)
            for name, cols in (("floor", slice(0, 3)), ("onoff", slice(3, 4))):
                x = tuple(np.column_stack([gap[both, i], side[both][:, cols]]) for i, side in ((0, o), (1, d)))
                stage[name].append(bx.possession_terms(lg, r, who, (x[0], x[1]), offset, TARGET_LAMBDA, points))
    fits = {n: bx.weights(v, len(v[0].score) // 2) for n, v in stage.items()}
    for when in ("feb", "end"):
        k = w.looks[t, when]
        parts = {kind: w.box_part(kind, t, when, models[kind]) for kind in kinds}
        for kind, b in parts.items():
            out[f"box_{kind}", when] = b
        out["team", when] = w.fifth(t, when)
        o, d = on_court_cached(w, t, when)
        gap = w.split(parts["skill"] - w.fifth(t, when), t)
        who = lg.seasons[t].who
        for name, cols in (("floor", slice(0, 3)), ("onoff", slice(3, 4))):
            b = w.fifth(t, when)
            b[who] += np.column_stack([gap[:, 0], o[:, cols]]) @ fits[name][0]
            b[who + lg.people] += np.column_stack([gap[:, 1], d[:, cols]]) @ fits[name][1]
            out[name, when] = recentre(w, b, t, when)
        for share in (0.0, 1.0):
            g, rhs = stacked(lg, k, 0.0, share, share)
            for lam in LAMBDAS:
                for kind in ("role", "role_min"):
                    out[f"{kind}/{lam:g}/luck{share:g}", when] = solve(g, rhs, lam, parts[kind], lg.people)
        for decay in DECAYS:
            for share in (0.0, 1.0):
                g, rhs = stacked(lg, k, decay, share, share)
                if share == 0.0:
                    for lam in (1000.0, *LAMBDAS[:3]):
                        out[f"plain/{lam:g}/{decay:g}", when] = solve(g, rhs, lam, zero, lg.people)
                else:
                    out[f"plain_luck/1000/{decay:g}", when] = solve(g, rhs, 1000.0, zero, lg.people)
                for lam in LAMBDAS:
                    for kind in kinds[2:] if share == 0.0 else ("skill", "skill_min"):
                        out[f"{kind}/{lam:g}/{decay:g}/luck{share:g}", when] = solve(
                            g, rhs, lam, parts[kind], lg.people
                        )
        factor_parts(w, k, when, out)
    return out


CHAIN_LAMBDAS = (3000.0, 10000.0, 30000.0, 100000.0)


def chain_inputs(
    w: Walk, s: int, when: str, part: np.ndarray, last: np.ndarray | None
) -> tuple[np.ndarray, np.ndarray]:
    """Starting-value inputs of the chain by side: the box part, last season's rating if any, class year, height."""
    lg, a, k = w.lg, w.lg.seasons[s], w.looks[s, when]
    share = w.split(w.fifth(s, when), s)
    gap = w.split(part, s) - share
    before: np.ndarray = np.zeros(lg.people, bool)
    if s - 1 in lg.seasons:
        before[lg.seasons[s - 1].who] = True
    known = before[a.who] if last is not None else np.zeros(len(a.who), bool)
    year = np.where(np.isnan(a.class_year), 0, a.class_year)
    h = np.where(np.isnan(a.height), np.nanmedian(a.height), a.height)
    flags = np.column_stack(
        [~known, known & (year == 2), known & (year == 3), known & (year == 4), ~known & (year == 1)]
    )
    sides = []
    for side in (0, 1):
        past = np.where(known, (w.split(last, s)[:, side] if last is not None else 0.0) - share[:, side], 0.0)
        x = np.column_stack([gap[:, side], past, flags, (h - h.mean()) / h.std()])
        sides.append(bx.against_team(lg, s, k.day, x.astype(float)))
    return sides[0], sides[1]


def chain(w: Walk, lam: float, targets: list[int]) -> dict[int, dict[tuple[str, str], np.ndarray]]:
    """Season after season: RAPM of the season started at a fitted mix of last season's chain rating and the box part.

    The mix for season ``t`` is fitted on the possessions of each earlier season (never the season the last rating
    came from).
    """
    lg = w.lg
    out: dict[int, dict[tuple[str, str], np.ndarray]] = {}
    finals: dict[int, np.ndarray] = {}
    rows: list[bx.Terms] = []
    for t in range(2012, max(targets) + 1):
        models = w.box_models(t, ("skill",), 0.0)
        last = finals.get(t - 1)
        part = {when: w.box_part("skill", t, when, models["skill"]) for when in ("feb", "end")}
        x = {when: chain_inputs(w, t, when, part[when], last) for when in part}
        for when in ("feb", "end"):
            start = part[when]
            if rows:
                coef = bx.weights(rows, len(rows[0].score) // 2)
                add = np.column_stack([x[when][side] @ coef[side] for side in (0, 1)])
                start = w.fifth(t, when)
                start[lg.seasons[t].who] += add[:, 0]
                start[lg.seasons[t].who + lg.people] += add[:, 1]
            g, r = stacked(lg, w.looks[t, when], 0.0, 0.0, 0.0)
            got = solve(g, r, lam, start, lg.people)
            if t in targets:
                out.setdefault(t, {})[f"chain/{lam:g}", when] = got
                out[t][f"chain_start/{lam:g}", when] = start
        finals[t] = got
        if last is not None:  # the first season has no last rating: it only starts the chain
            points = season_points(lg, t, 0, 0.0, 0.0)
            rows.append(
                bx.possession_terms(lg, t, lg.seasons[t].who, x["end"], w.fifth(t, "end"), TARGET_LAMBDA, points)
            )
    return out


def on_court_cached(w: Walk, s: int, when: str) -> tuple[np.ndarray, np.ndarray]:
    key = ("on_court", s, when)
    if key not in w.lg.cache:
        w.lg.cache[key] = on_court(w.lg, w.looks[s, when], 1.0)
    return w.lg.cache[key]  # type: ignore[return-value]


FACTOR_LAMBDAS = (300.0, 1000.0, 3000.0, 10000.0, 30000.0)


def factor_parts(w: Walk, k: Look, when: str, out: dict[tuple[str, str], np.ndarray]) -> None:
    """One RAPM per factor and penalty, three seasons at half weight a year as published. They add up to points."""
    lg = w.lg
    zero = np.zeros(lg.size)
    g = normal(lg, k.s, k.day)
    seasons = [(k.s, k.day, 1.0)] + [(k.s - b, None, 0.5**b) for b in (1, 2) if k.s - b in lg.seasons]
    for q, _, weight in seasons[1:]:
        g = g + weight * normal(lg, q, None)
    for f in FACTORS:
        r = sum(weight * moment(lg, q, day, lg.seasons[q].resp[f]) for q, day, weight in seasons)
        for lam in FACTOR_LAMBDAS:
            out[f"factor:{f}/{lam:g}", when] = solve(g, np.asarray(r), lam, zero, lg.people)


def save(path: Path, got: dict[tuple[str, str], np.ndarray]) -> None:
    names = sorted(got)
    np.savez(
        path, names=np.array(["|".join(n) for n in names]), beta=np.stack([got[n] for n in names]).astype(np.float32)
    )


def main(argv: list[str]) -> None:
    """``python -m tools.models.cbb_pro_recipes.recipes INPUTS OUT (chain PENALTY | SEASON...)``: save ratings.

    People and coefficients are indexed over all of 2011 to 2022, so files of different runs line up.
    """
    root, out = Path(argv[0]), Path(argv[1])
    out.mkdir(parents=True, exist_ok=True)
    seasons = list(range(2011, 2023))
    began = time.time()
    if argv[2] == "chain":
        targets = list(range(2013, 2023))
        lam = float(argv[3])
        for t, got in chain(Walk(root, seasons, targets), lam, targets).items():
            save(out / f"chain_{lam:g}_{t}.npz", got)
        print("chain", lam, round(time.time() - began), "s", flush=True)
        return
    targets = [int(v) for v in argv[2:]]
    w = Walk(root, seasons, targets)
    (out / "settings.pkl").write_bytes(pickle.dumps(w.k))
    for t in targets:
        save(out / f"ratings_{t}.npz", rate_season(w, t))
        print(t, round(time.time() - began), "s", flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
