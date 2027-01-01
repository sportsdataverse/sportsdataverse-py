"""Box-score parts of the recipes: each stat as a padded skill, offensive roles, and the box model.

* **Skills** (estimated skills): every stat is a recency-weighted rate over a player's whole career so far,
  pulled toward the average of players of his class year and height by a stat-specific number of possessions or
  attempts. Half-lives and paddings are fitted per stat to predict the rest of the season.
* **Roles** (role padding): the season's own rates, pulled toward the average of the player's role. Roles are
  soft clusters of playing style and height, learned on earlier seasons.
* **Box model**: many-season RAPM regressed on the padded stats, player against teammates, so a team's players always
  add up to the team's rating.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
from scipy.sparse import csr_matrix
from sklearn.cluster import KMeans

from tools.models.cbb_pro_recipes.engine import League, Team, moment, normal

RATES = ("rim", "mid", "three", "fta", "tov", "ast", "oreb", "dreb", "stl", "blk", "pf")
SHOTS = ("p2", "p3", "pft")
STATS = RATES + SHOTS
HALF_LIVES = (30.0, 60.0, 120.0, 250.0, 500.0, 1000.0, 1e9)
PADS = {**{s: (12.5, 25.0, 50.0, 100.0, 200.0, 400.0, 800.0, 1600.0) for s in RATES},
        **{s: (12.5, 25.0, 50.0, 100.0, 200.0, 400.0, 800.0, 1600.0) for s in SHOTS}}  # fmt: skip
N_ROLES, ROLE_MINUTES = 8, 300.0


def parts(box: dict[str, np.ndarray]) -> tuple[np.ndarray, np.ndarray]:
    """Numerator and denominator of every stat for each box row, in the order of :data:`STATS`."""
    made2 = box["field_goals_made"] - box["three_point_field_goals_made"]
    att2 = np.maximum(box["field_goals_attempted"] - box["fga_three"], made2)
    ft_made = np.clip(
        box["points"] - 2 * box["field_goals_made"] - box["three_point_field_goals_made"], 0, box["free_throws_attempted"]
    )  # fmt: skip
    poss = box["o_poss"]
    num = [box[c] for c in ("fga_rim", "fga_mid", "fga_three", "free_throws_attempted", "turnovers", "assists",
                            "offensive_rebounds", "defensive_rebounds", "steals", "blocks", "fouls")]  # fmt: skip
    num += [made2, box["three_point_field_goals_made"], ft_made]
    den = [poss] * len(RATES) + [att2, box["fga_three"], box["free_throws_attempted"]]
    return np.column_stack(num), np.column_stack(den)


def totals(
    lg: League, s: int, day: int | None, half_life: float, *, career: bool
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Weighted numerators, denominators and plain minutes of season ``s`` per person, through ``day``."""
    key = ("totals", s, day, half_life, career)
    if key not in lg.cache:
        now = int(lg.seasons[s].box["day"].max()) if day is None else day
        num, den = np.zeros((lg.people, len(STATS))), np.zeros((lg.people, len(STATS)))
        minutes: np.ndarray = np.zeros(lg.people)
        for q in [y for y in lg.seasons if (y <= s if career else y == s)]:
            b = lg.seasons[q].box
            keep = b["day"] <= now
            w = 0.5 ** ((now - b["day"]) / half_life) * keep
            a, c = _parts(lg, q)
            for j in range(len(STATS)):
                num[:, j] += np.bincount(b["who"], w * a[:, j], lg.people)
                den[:, j] += np.bincount(b["who"], w * c[:, j], lg.people)
            if q == s:
                minutes = np.bincount(b["who"], keep * b["minutes"], lg.people)
        lg.cache[key] = (num, den, minutes)
    return lg.cache[key]  # type: ignore[return-value]


def _parts(lg: League, q: int) -> tuple[np.ndarray, np.ndarray]:
    key = ("parts", q)
    if key not in lg.cache:
        lg.cache[key] = parts(lg.seasons[q].box)
    return lg.cache[key]  # type: ignore[return-value]


def group_means(lg: League, s: int, num: np.ndarray, den: np.ndarray) -> np.ndarray:
    """Each person's starting point: the average of his class year and height third, per stat (season ``s`` people)."""
    a = lg.seasons[s]
    h = np.where(np.isnan(a.height), np.nanmedian(a.height), a.height)
    third = np.digitize(h, np.quantile(h, [1 / 3, 2 / 3]))
    year = np.where(np.isnan(a.class_year), 0, a.class_year).astype(int)
    out = np.tile(num[a.who].sum(0) / np.maximum(den[a.who].sum(0), 1e-9), (lg.people, 1))
    for g in np.unique(third * 10 + year):
        who = a.who[third * 10 + year == g]
        n, d = num[who].sum(0), den[who].sum(0)
        if d.min() > 2000:
            out[who] = n / d
    result: np.ndarray = out
    return result


def pad(num: np.ndarray, den: np.ndarray, mean: np.ndarray, pads: np.ndarray) -> np.ndarray:
    result: np.ndarray = (num + pads * mean) / (den + pads)
    return result


# ---------------------------------------------------------------- fitting


@dataclass
class SkillSettings:
    half_life: np.ndarray
    skill_pad: np.ndarray
    role_pad: np.ndarray
    centers: np.ndarray
    center: np.ndarray
    spread: np.ndarray
    log: dict[str, list[float]]


def style(lg: League, s: int, rates: np.ndarray) -> np.ndarray:
    """What roles are made of: the eleven per-possession rates and height."""
    a = lg.seasons[s]
    h = np.full(lg.people, np.nanmedian(a.height))
    h[a.who] = np.where(np.isnan(a.height), np.nanmedian(a.height), a.height)
    result: np.ndarray = np.column_stack([rates[:, : len(RATES)], h])
    return result


def role_means(
    lg: League, s: int, num: np.ndarray, den: np.ndarray, rates: np.ndarray, k: SkillSettings
) -> tuple[np.ndarray, np.ndarray]:
    """Each person's role average per stat, and his (soft) role shares. ``rates``: padded rates used as style."""
    z = (style(lg, s, rates) - k.center) / k.spread
    d2 = ((z[:, None, :] - k.centers[None]) ** 2).sum(2)
    share = np.exp(-0.5 * (d2 - d2.min(1, keepdims=True)))
    share /= share.sum(1, keepdims=True)
    who = lg.seasons[s].who
    means = (share[who].T @ num[who]) / np.maximum(share[who].T @ den[who], 1e-9)
    return share @ means, share


def fit_settings(lg: League, seasons: list[int], seed: int = 0) -> SkillSettings:
    """Half-life and padding of every stat, and the role centers, all from ``seasons`` (rate to February 1, predict after)."""
    J = len(STATS)
    half, skill_pad, role_pad = np.zeros(J), np.zeros(J), np.zeros(J)
    log: dict[str, list[float]] = {}
    looks = []
    for s in seasons:
        cut = lg.seasons[s].cut
        full_n, full_d, _ = totals(lg, s, None, 1e9, career=False)
        seen_n, seen_d, _ = totals(lg, s, cut, 1e9, career=False)
        looks.append((s, cut, full_n - seen_n, full_d - seen_d))

    def loss(pred: np.ndarray, n: np.ndarray, d: np.ndarray) -> np.ndarray:
        """Squared error of the later rate, weighted by later possessions or attempts, for every stat."""
        result: np.ndarray = (np.where(d >= 1, d, 0.0) * (n / np.maximum(d, 1.0) - pred) ** 2).sum(0)
        return result

    grid = np.array([PADS[name] for name in STATS])  # one row per stat
    best = np.full(J, np.inf)
    for h in HALF_LIVES:
        for i in range(grid.shape[1]):
            err = np.zeros(J)
            for s, cut, n, d in looks:
                a, b, _ = totals(lg, s, cut, h, career=True)
                err += loss(pad(a, b, group_means(lg, s, a, b), grid[:, i]), n, d)
            won = err < best
            best[won], half[won], skill_pad[won] = err[won], h, grid[won, i]
    for j, name in enumerate(STATS):
        log[name] = [float(best[j])]
    k = SkillSettings(half, skill_pad, role_pad, np.zeros((1, 1)), np.zeros(1), np.ones(1), log)
    z = []
    for s in seasons:
        a, b, minutes = totals(lg, s, None, 1e9, career=False)
        st = style(lg, s, pad(a, b, group_means(lg, s, a, b), skill_pad))
        z.append(st[minutes >= ROLE_MINUTES])
    pool = np.vstack(z)
    k.center, k.spread = pool.mean(0), pool.std(0)
    k.centers = KMeans(N_ROLES, n_init=10, random_state=seed).fit((pool - k.center) / k.spread).cluster_centers_
    role, flat = np.full(J, np.inf), np.full(J, np.inf)
    for i in range(grid.shape[1]):
        by_role, by_group = np.zeros(J), np.zeros(J)
        for s, cut, n, d in looks:
            a, b, _ = totals(lg, s, cut, 1e9, career=False)
            base = group_means(lg, s, a, b)
            m, _ = role_means(lg, s, a, b, pad(a, b, base, skill_pad), k)
            by_role += loss(pad(a, b, m, grid[:, i]), n, d)
            by_group += loss(pad(a, b, base, grid[:, i]), n, d)
        won = by_role < role
        role[won], role_pad[won] = by_role[won], grid[won, i]
        flat = np.minimum(flat, by_group)
    for j, name in enumerate(STATS):
        log[name] += [float(role[j]), float(flat[j])]  # career skill, role padding, class and height padding
    return k


def skills(lg: League, s: int, day: int | None, k: SkillSettings) -> np.ndarray:
    """Every stat at its own half-life and padding, over the career so far."""
    out = np.zeros((lg.people, len(STATS)))
    for h in np.unique(k.half_life):
        a, b, _ = totals(lg, s, day, h, career=True)
        col = k.half_life == h
        out[:, col] = pad(a, b, group_means(lg, s, a, b), k.skill_pad)[:, col]
    return out


#: The columns of a table of remembered stats, in the order of :data:`STATS` up to the two-point rate.
REMEMBERED = ("rima", "mida", "tpa", "fta", "tov", "ast", "orb", "drb", "stl", "blk", "pf", "rim_pct", "mid_pct", "tp_pct", "ft_pct")  # fmt: skip


def remembered(lg: League, s: int, day: int | None, k: SkillSettings) -> np.ndarray:
    """Every stat from ``lg.memory`` as it stood after the last game through ``day``; :func:`skills` for anyone not in it."""
    assert lg.memory is not None
    out = skills(lg, s, day, k).copy()
    who, when, rates = lg.memory[s]
    keep = np.ones(len(when), bool) if day is None else when <= day
    if not keep.any():
        return out
    who, rates = who[keep], rates[keep]  # sorted by person and day: the last row of each person is the latest
    last = np.flatnonzero(np.r_[who[1:] != who[:-1], True])
    got = {c: rates[last, j] for j, c in enumerate(REMEMBERED)}
    two = got["rima"] + got["mida"]
    p2 = (got["rima"] * got["rim_pct"] + got["mida"] * got["mid_pct"]) / np.maximum(two, 1e-9)
    out[who[last]] = np.column_stack([rates[last, : len(RATES)], p2, got["tp_pct"], got["ft_pct"]])
    return out


def role_padded(lg: League, s: int, day: int | None, k: SkillSettings) -> np.ndarray:
    a, b, _ = totals(lg, s, day, 1e9, career=False)
    m, _ = role_means(lg, s, a, b, pad(a, b, group_means(lg, s, a, b), k.skill_pad), k)
    return pad(a, b, m, k.role_pad)


# --------------------------------------------------------------- box model


def features(lg: League, s: int, day: int | None, stats: np.ndarray, *, minutes: bool, team: Team) -> np.ndarray:
    """Model inputs for everyone in season ``s``: the stats, shooting value, use and their product; or with minutes."""
    a = lg.seasons[s]
    x = stats[a.who]
    _, _, mins = totals(lg, s, day, 1e9, career=False)
    m = mins[a.who]
    w = m / max(m.sum(), 1.0)
    c = {n: x[:, j] for j, n in enumerate(STATS)}
    avg = {n: float(w @ c[n]) for n in STATS}
    two = c["rim"] + c["mid"]
    value = (
        2 * (c["p2"] - avg["p2"]) * two + 3 * (c["p3"] - avg["p3"]) * c["three"] + (c["pft"] - avg["pft"]) * c["fta"]
    )
    use = two + c["three"] + 0.44 * c["fta"] + c["tov"]
    cols = [x, value[:, None], (use * value)[:, None], (use**2)[:, None]]
    if minutes:
        games = np.zeros(lg.teams)
        b = a.box
        keep = np.ones(len(b["day"]), bool) if day is None else b["day"] <= day
        team_of = np.full(lg.people, -1)
        team_of[a.who] = a.team
        pairs = np.unique(np.column_stack([team_of[b["who"][keep]], b["game"][keep]]), axis=0)
        np.add.at(games, pairs[:, 0], 1)
        share = m / (40.0 * np.maximum(games[a.team], 1))
        net = (team.o + team.d)[a.team] / 5
        cols.append(np.column_stack([share, share**2, share * net]))
    result: np.ndarray = np.hstack(cols)
    return result


def against_team(lg: League, s: int, day: int | None, x: np.ndarray) -> np.ndarray:
    """Each column less its minutes-weighted average over the player's team."""
    a = lg.seasons[s]
    _, _, mins = totals(lg, s, day, 1e9, career=False)
    m = mins[a.who]
    m = np.where(np.bincount(a.team, m, lg.teams)[a.team] > 0, m, 1.0)
    w = np.bincount(a.team, m, lg.teams)
    mean = np.column_stack(
        [np.bincount(a.team, m * x[:, j], lg.teams) / np.maximum(w, 1e-9) for j in range(x.shape[1])]
    )
    result: np.ndarray = x - mean[a.team]
    return result


@dataclass
class BoxModel:
    coef: np.ndarray  #: inputs by (offense, defense)


def apply_box(lg: League, s: int, x: np.ndarray, team: Team, model: BoxModel) -> np.ndarray:
    """A full coefficient vector with the box rating of everyone in season ``s`` (others 0), level and home court."""
    a = lg.seasons[s]
    out = np.zeros(lg.size)
    own = x @ model.coef
    out[a.who] = team.o[a.team] / 5 + own[:, 0]
    out[a.who + lg.people] = team.d[a.team] / 5 + own[:, 1]
    level = 2 * lg.people + 2 * list(lg.seasons).index(s)
    out[level], out[level + 1] = team.mu, team.hca
    return out


@dataclass
class Terms:
    """What one season's possessions say about the weights of player inputs: ``info @ weights = score``."""

    info: np.ndarray
    score: np.ndarray


def possession_terms(
    lg: League,
    s: int,
    who: np.ndarray,
    x: tuple[np.ndarray, np.ndarray],
    offset: np.ndarray,
    lam: float,
    points: np.ndarray,
) -> Terms:
    """Weights of inputs read straight off the possessions of season ``s``, not off a RAPM that was pulled in first.

    Every rating is ``offset + inputs @ weights + own``, where ``own`` is the player's own part with penalty ``lam``.
    ``own`` is solved out, so the weights carry none of its shrinkage (a RAPM target does, above all in college,
    where careers are short). ``x`` holds the offense and defense inputs of ``who``.
    """
    p, q = x[0].shape[1], x[1].shape[1]
    z = np.zeros((lg.size, p + q))
    z[who, :p], z[who + lg.people, p:] = x
    g = normal(lg, s, None)
    gz = g @ z
    rest = moment(lg, s, None, points) - g @ offset
    pen = np.full(lg.size, 1e-3)
    pen[: 2 * lg.people] = lam
    own = _solve_many(g, np.column_stack([gz, rest]), pen)
    return Terms(z.T @ gz - gz.T @ own[:, :-1], z.T @ rest - gz.T @ own[:, -1])


def _solve_many(g: csr_matrix, r: np.ndarray, pen: np.ndarray, rtol: float = 1e-6) -> np.ndarray:
    """``(G + diag(pen)) b = r`` for many right sides at once, by conjugate gradients."""
    inv = 1.0 / (g.diagonal() + pen)[:, None]
    b = np.zeros_like(r)
    left = r.copy()
    y = inv * left
    d = y.copy()
    rho = (left * y).sum(0)
    goal = rtol * np.linalg.norm(r, axis=0) + 1e-300
    for _ in range(2000):
        ad = g @ d + pen[:, None] * d
        step = rho / np.maximum((d * ad).sum(0), 1e-300)
        b += step * d
        left -= step * ad
        if (np.linalg.norm(left, axis=0) <= goal).all():
            result: np.ndarray = b
            return result
        y = inv * left
        new = (left * y).sum(0)
        d = y + new / np.maximum(rho, 1e-300) * d
        rho = new
    raise RuntimeError("the solver stopped early")


def weights(terms: list[Terms], p: int, alpha: float = 1e-3) -> tuple[np.ndarray, np.ndarray]:
    """The offense and defense weights from several seasons' terms, with a slight ridge."""
    info, score = sum(t.info for t in terms), sum(t.score for t in terms)
    got = np.linalg.solve(info + alpha * np.diag(np.diag(info)), score)
    return got[:p], got[p:]
