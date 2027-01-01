"""The remodeled college rating: team strength, starting values, then lineup results.

Ratings are points per 100 possessions against an average Division I player, offense and defense apart (positive
defense = fewer points allowed). The shape is the published blended rating's (``cbb_blended_rating.model``):

1. **Team strength** from this season's possessions, pulled toward a share of last season's (:func:`team_fit`).
2. **Starting values**: a fifth of the team's rating plus what a player's features say about him against his teammates
   (:func:`features`, :func:`centered`). Slopes are fitted on the games after February 1 of earlier seasons.
3. **Lineup results** move everyone away from his starting value, as far as the possessions support (:func:`player_fit`).

What changed, each tested alone and then again with the others in place:

* a career id that links more transfers and returning players;
* no home advantage on neutral courts;
* a quarter of three-point luck taken out while a season is under way (:func:`responses`), none once it is over;
* new inputs: last season's rating minus the starting value he had then, his team's results with him on the floor,
  height, and newcomers by team strength;
* last season's possessions at three quarters weight in the lineup step, and a lineup penalty a third as large.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

import numpy as np
import polars as pl
from scipy.linalg import cho_factor, cho_solve
from scipy.sparse import csr_matrix, diags, vstack
from scipy.sparse.linalg import cg

from tools.models.cbb_blended_rating.model import BOX_FEATURES, LAST, MINUTES, Z_CLIP, box_rates
from tools.models.cbb_rating_remodel.inputs import Array, Flags, Ints, Stints

MISS = ("miss_o", "miss_d")
ON_FLOOR = ("on_o", "on_d")
HEIGHT = ("height", "height_sq")
NEWCOMERS = ("freshman_x_team", "new_x_team")
FEATURES = (*BOX_FEATURES, *LAST, *MINUTES, *MISS, *ON_FLOOR, *HEIGHT, *NEWCOMERS)
#: What only last season's rating can tell, and what only playing time can tell: left out of the plain RAPM with a box
#: score prior, which says nothing about a player that his box score and lineups don't.
BOX_PRIOR_ONLY = tuple(f for f in FEATURES if f not in {*LAST[:4], *MINUTES, *MISS})
#: On-floor results are standardized on players with this many minutes.
ON_FLOOR_MINUTES, ON_FLOOR_CLIP = 150.0, 5.0


@dataclass(frozen=True)
class Settings:
    """Everything chosen. ``on_floor`` holds padding in possessions and the weight of a season back, per side."""

    moments: dict[str, tuple[float, float]]  #: mean and spread of the box rates
    box_minutes: float
    team_lambda: float
    team_carry: float
    rating_lambda: float
    alpha: float
    on_floor: dict[str, tuple[float, float]]
    use: tuple[str, ...] = FEATURES
    luck_share: float = 0.25  #: share of three-point luck removed through February 1
    home_lambda: float = 1e4  #: pull of the home edge toward zero in the team step
    earlier: tuple[float, ...] = (0.75,)  #: weight of the possessions one season back, two seasons back, ...
    look_back: int = 2  #: seasons a "last rating" may be old
    start_error: float = 0.0  #: variance of a full season's net starting value, from odd against even games


@dataclass
class Team:
    """Team ratings of one fit, in the order of ``Stints.teams``."""

    o: Array
    d: Array
    level: float
    home: float


@dataclass
class Fit:
    """Player ratings of one season in the order of ``Stints.people``, and what the next season needs of them."""

    o: Array
    d: Array
    start_o: Array
    start_d: Array
    level: float
    home: float
    team: Team
    stints: Stints
    minutes: Array
    se: Array | None = None
    home_everywhere: bool = False  #: a rival that gives the home edge on neutral courts too
    at: dict[str, int] = field(default_factory=dict)  #: person id -> position

    def __post_init__(self) -> None:
        self.at = {c: i for i, c in enumerate(self.stints.people)}


def responses(s: Stints, share: float, *, early: bool) -> Array:
    """Points with ``share`` of three-point luck removed: made threes replaced by the shooters' usual rate."""
    usual = s.chance_feb if early else s.chance_all
    adjusted: Array = s.pts + share * 3.0 * (usual - s.threes)
    return adjusted


def team_design(s: Stints, rows: Flags) -> csr_matrix:
    """One row a stint in ``rows``: its offense, minus its defense, the home edge and the level."""
    teams, count = len(s.teams), int(rows.sum())
    i = np.arange(count)
    design: csr_matrix = csr_matrix(
        (
            np.r_[np.ones(count), -np.ones(count), s.edge[rows], np.ones(count)],
            (
                np.tile(i, 4),
                np.r_[
                    s.off_team[rows], teams + s.def_team[rows], np.full(count, 2 * teams), np.full(count, 2 * teams + 1)
                ],
            ),
        ),
        (count, 2 * teams + 2),
    )
    return design


def team_pull(s: Stints, k: Settings) -> Array:
    """A team is five players, each a fifth of it: the same pull as ``team_lambda`` on every one of them."""
    pull: Array = np.r_[np.full(2 * len(s.teams), k.team_lambda / 25.0), k.home_lambda, 1e-6]
    return pull


def team_fit(s: Stints, rows: Flags, pts: Array, k: Settings, last: Fit | None) -> Team:
    """Team offense and defense on ``rows``, pulled toward ``team_carry`` of last season's."""
    teams, n = len(s.teams), s.n[rows]
    y = 100.0 * pts[rows] / n
    x = team_design(s, rows)
    start = np.zeros(2 * teams + 2)
    if last is not None:
        old = {t: j for j, t in enumerate(last.stints.teams)}
        for j, t in enumerate(s.teams):
            if t in old:
                start[j] = k.team_carry * last.team.o[old[t]]
                start[teams + j] = k.team_carry * last.team.d[old[t]]
    lhs = (x.T @ x.multiply(n[:, None])).toarray() + np.diag(team_pull(s, k))
    z = start + np.linalg.solve(lhs, x.T @ (n * (y - x @ start)))
    o, d = z[:teams], z[teams : 2 * teams]
    played = np.bincount(s.off_team[rows], n, teams)
    mid_o, mid_d = float(o @ played / played.sum()), float(d @ played / played.sum())
    return Team(o - mid_o, d - mid_d, float(z[-1]) + mid_o - mid_d, float(z[-2]))


#: Box rates as z scores, minutes, and the share of his team's minutes.
Box = tuple[dict[str, Array], Array, Array]


def _box(s: Stints, k: Settings, *, early: bool) -> Box:
    """Box rates as padded z scores, minutes, and the share of his team's minutes."""
    box = s.box
    if early:
        box = box.filter(pl.col("game_date") <= pl.date(s.season, 2, 1))
    people = pl.DataFrame({"person_id": s.people, "team": [s.teams[t] for t in s.team]})
    rates = people.join(box_rates(box), on="person_id", how="left", maintain_order="left")
    minutes = rates["minutes"].fill_null(0.0).to_numpy().astype(np.float64)
    trust = minutes / (minutes + k.box_minutes)
    out = {}
    for c in BOX_FEATURES:
        mean, spread = k.moments[c]
        raw = rates[c].cast(pl.Float64).fill_null(float("nan")).to_numpy()
        out[c] = np.nan_to_num(np.clip((raw - mean) / spread, -Z_CLIP, Z_CLIP)) * trust
    games = box.group_by("team").agg(pl.col("contest_id").n_unique().alias("games"))
    played = people.join(games, on="team", how="left", maintain_order="left")["games"].fill_null(1).to_numpy()
    return out, minutes, minutes / (40.0 * played)


def _positions(ids: np.ndarray, at: dict[str, int]) -> Ints:
    return np.fromiter((at.get(c, -1) for c in ids), np.int64, len(ids))


def _floor_totals(s: Stints, rows: Flags) -> dict[str, tuple[Array, Array]]:
    """Points and possessions of each player's team with him on the floor, per side."""
    size = len(s.people)
    return {
        name: (
            np.bincount(ids[rows].ravel(), np.repeat(s.pts[rows], 5), size),
            np.bincount(ids[rows].ravel(), np.repeat(s.n[rows], 5), size),
        )
        for name, ids in (("on_o", s.off), ("on_d", s.dfn))
    }


def _on_floor(s: Stints, k: Settings, past: list[Fit], minutes: Array, rows: Flags) -> dict[str, Array]:
    """Team points per possession with him on the floor, earlier seasons at less weight, padded, as z scores."""
    out = {}
    now = _floor_totals(s, rows)
    for name in ON_FLOOR:
        pad, memory = k.on_floor[name]
        points, poss = now[name]
        over, weight = points - points.sum() / poss.sum() * poss, poss.copy()
        for back, old in enumerate(past[:3], start=1):
            p, q = _floor_totals(old.stints, np.ones(len(old.stints.n), dtype=bool))[name]
            j = _positions(s.people, old.at)
            known = j >= 0
            over[known] += memory**back * (p - p.sum() / q.sum() * q)[j[known]]
            weight[known] += memory**back * q[j[known]]
        value = over / (weight + pad)
        regular = value[minutes >= ON_FLOOR_MINUTES]
        spread = float(regular.std()) if len(regular) else 0.0
        out[name] = (
            np.clip((value - regular.mean()) / spread, -ON_FLOOR_CLIP, ON_FLOOR_CLIP)
            if spread > 1e-9
            else np.zeros(len(value))
        )
    return out


def features(
    s: Stints, k: Settings, team: Team, past: list[Fit], *, early: bool, box: Box | None = None
) -> tuple[dict[str, Array], Array]:
    """Every feature by name, before teammates are taken off, and minutes. ``past`` is newest first.

    ``box`` stands in for :func:`_box` where a version has box rates of its own.
    """
    f, minutes, share = _box(s, k, early=early) if box is None else box
    f = dict(f)
    size = len(s.people)
    last = {c: np.zeros(size) for c in ("o", "d", "start_o", "start_d", "net")}
    known: Flags = np.zeros(size, dtype=bool)
    team_then: np.ndarray = np.full(size, "", dtype=object)
    for old in past[: k.look_back]:
        j = _positions(s.people, old.at)
        new = (j >= 0) & ~known
        for c in ("o", "d", "start_o", "start_d"):
            last[c][new] = getattr(old, c)[j[new]]
        last["net"][new] = (old.team.o + old.team.d)[old.stints.team[j[new]]]
        team_then[new] = np.array(old.stints.teams, dtype=object)[old.stints.team[j[new]]]
        known |= new
    team_now = np.array(s.teams, dtype=object)[s.team]
    stayed, moved = known & (team_then == team_now), known & (team_then != team_now)
    net = (team.o + team.d)[s.team]
    before = dict(zip(past[0].stints.teams, past[0].team.o + past[0].team.d)) if past else {}
    net_before = np.array([before.get(t, np.nan) for t in team_now], dtype=np.float64)
    fresh, new_here = ~known & s.freshman, ~known & ~s.freshman
    f.update(
        back_o=last["o"] * stayed,
        back_d=last["d"] * stayed,
        moved_o=last["o"] * moved,
        moved_d=last["d"] * moved,
        moved=moved.astype(np.float64),
        moved_strength=np.nan_to_num((last["net"] - net_before) / 5.0) * moved,
        freshman=fresh.astype(np.float64),
        new=new_here.astype(np.float64),
        share=share,
        share_sq=share**2,
        share_x_team=share * net / 5.0,
        miss_o=(last["o"] - last["start_o"]) * known,
        miss_d=(last["d"] - last["start_d"]) * known,
        height=s.height,
        height_sq=s.height**2,
        freshman_x_team=fresh * net / 5.0,
        new_x_team=new_here * net / 5.0,
    )
    f.update(_on_floor(s, k, past, minutes, s.early if early else np.ones(len(s.n), dtype=bool)))
    return f, minutes


def centered(s: Stints, f: dict[str, Array], minutes: Array, use: tuple[str, ...]) -> Array:
    """Features less the team's average, weighted by minutes, so a team's starting values add up to its rating."""
    x = np.column_stack([f[c] for c in use])
    teams = len(s.teams)
    total = np.bincount(s.team, minutes, teams)
    weight = np.where(total[s.team] > 0, minutes, 1.0)
    total = np.maximum(np.bincount(s.team, weight, teams), 1e-9)
    sums = csr_matrix((weight, (s.team, np.arange(len(weight)))), (teams, len(weight))) @ x
    out: Array = x - (sums / total[:, None])[s.team]
    return out


def starting_values(s: Stints, team: Team, x: Array, slopes: Array) -> tuple[Array, Array]:
    """A fifth of the team plus the player against his teammates, per side."""
    half = x.shape[1]
    return team.o[s.team] / 5.0 + x @ slopes[:half], team.d[s.team] / 5.0 + x @ slopes[half:]


def normal(s: Stints, rows: Flags, x: Array, team: Team, pts: Array) -> tuple[Array, Array]:
    """Cross products of the slope regression on ``rows``: what team strength leaves of each stint, on the features."""
    off, dfn, n = s.off[rows], s.dfn[rows], s.n[rows]
    expected = team.level + team.home * s.edge[rows] + team.o[s.off_team[rows]] - team.d[s.def_team[rows]]
    y = 100.0 * pts[rows] / n - expected
    z = np.hstack([x[off].sum(1), -x[dfn].sum(1)])
    z, y = z - np.average(z, axis=0, weights=n), y - np.average(y, weights=n)
    return (z * n[:, None]).T @ z, z.T @ (n * y)


def slopes(parts: list[tuple[Array, Array]], alpha: float) -> Array:
    """Ridge over the seasons' cross products; the penalty follows each feature's own spread."""
    xx, xy = np.sum([p[0] for p in parts], axis=0), np.sum([p[1] for p in parts], axis=0)
    spread = np.maximum(np.diag(xx), 1e-9)
    out: Array = np.linalg.solve(xx + alpha * np.diag(spread / max(np.trace(xx) / len(xy), 1e-9)), xy)
    return out


Rows = tuple[csr_matrix, Array, Array]


def _design(s: Stints, rows: Flags, size: int, place: Callable[[Ints], Ints]) -> csr_matrix:
    """+1 for the five on offense, -1 for the five on defense. ``place`` gives a player's column, -1 for none."""
    count = int(rows.sum())
    i: Ints = np.repeat(np.arange(count), 5)
    o, d = place(s.off[rows].ravel()), place(s.dfn[rows].ravel())
    u, v = o >= 0, d >= 0
    return csr_matrix(
        (np.r_[np.ones(u.sum()), -np.ones(v.sum())], (np.r_[i[u], i[v]], np.r_[o[u], size + d[v]])),
        (count, 2 * size + 2),
    )


def _earlier(s: Stints, old: Fit, weight: float, here: Flags | None = None) -> Rows:
    """An earlier season's possessions in this season's columns. Players who are gone are held at that season's rating.

    So are players left out of ``here``, a mask over ``s.people``.
    """
    q = old.stints
    every: Flags = np.ones(len(q.n), dtype=bool)
    column = _positions(q.people, {c: i for i, c in enumerate(s.people) if here is None or here[i]})
    gone_o, gone_d = np.where(column < 0, old.o, 0.0), np.where(column < 0, old.d, 0.0)
    y = 100.0 * q.pts / q.n - old.level - old.home * q.edge - gone_o[q.off].sum(1) + gone_d[q.dfn].sum(1)
    return _design(q, every, len(s.people), lambda ids: column[ids]), q.n * weight, y


def player_fit(
    s: Stints,
    rows: Flags,
    pts: Array,
    start: tuple[Array, Array],
    k: Settings,
    past: list[Fit],
    team: Team,
    minutes: Array,
    *,
    errors: bool = False,
    here: Flags | None = None,
) -> Fit:
    """Everyone's rating: lineup results pulled toward the starting values.

    ``errors`` adds the net rating's SE. ``here`` marks who has played by now; the others keep their starting values.
    """
    size, n = len(s.people), s.n[rows]
    now = _design(s, rows, size, lambda ids: ids)
    count = len(n)
    i = np.arange(count)
    tail = csr_matrix(
        (
            np.r_[s.edge[rows], np.ones(count)],
            (np.r_[i, i], np.r_[np.full(count, 2 * size), np.full(count, 2 * size + 1)]),
        ),
        now.shape,
    )
    parts: list[Rows] = [(now + tail, n, 100.0 * pts[rows] / n)]
    parts += [_earlier(s, old, weight, here) for old, weight in zip(past, k.earlier)]
    x = vstack([p[0] for p in parts]).tocsr()
    w, y = np.concatenate([p[1] for p in parts]), np.concatenate([p[2] for p in parts])
    begin = np.r_[start[0], start[1], 0.0, 0.0]
    lhs = (x.T @ x.multiply(w[:, None])).tocsr() + diags(np.r_[np.full(2 * size + 1, k.rating_lambda), 1e-3])
    rhs = x.T @ (w * (y - x @ begin))
    step, failed = cg(lhs, rhs, rtol=1e-7, maxiter=1000, M=diags(1.0 / lhs.diagonal()))
    if failed:
        raise RuntimeError(f"{s.season}: the rating fit did not converge ({failed})")
    z = begin + step
    se = None
    if errors:
        #: A row one season back counts three quarters, so the divisor adds up the same weights.
        rows_counted = sum(len(p[1]) * v for p, v in zip(parts, (1.0, *k.earlier)))
        solved = _net_errors(lhs, size, float((w * (y - x @ z) ** 2).sum() / rows_counted))
        #: The solver takes the starting value as known. Its own error comes on top.
        se = np.sqrt(solved**2 + k.start_error)
    return Fit(z[:size], z[size : 2 * size], start[0], start[1], float(z[-1]), float(z[-2]), team, s, minutes, se)


def _net_errors(lhs: csr_matrix, size: int, per_possession: float) -> Array:
    """Standard error of offense plus defense, from the full inverse. Holds one dense matrix (about 800 MB)."""
    inverse = cho_solve(cho_factor(lhs.toarray(), overwrite_a=True), np.eye(2 * size + 2), overwrite_b=True)
    i = np.arange(size)
    out: Array = np.sqrt(per_possession * (inverse[i, i] + inverse[size + i, size + i] + 2 * inverse[i, size + i]))
    return out
