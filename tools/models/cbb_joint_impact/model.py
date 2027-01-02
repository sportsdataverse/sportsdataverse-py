"""One fit of a college season's lineups, its box score and every player's past (register rows ACC-2026-0426 and ACC-2026-0728).

The college counterpart of ``sportsdataverse.nba.nba_joint_impact``. Each player holds a belief for offense and one for
defense: the skill, how sure it is, and a lasting *miss*, how far the box score is off for that player every year.
A season updates everybody at once:

1. **Carry** (:func:`carried`). Last season's skill, kept in part, plus a gain by class year where the professional
   model has age. Certainty is lost every year, more of it into the second year and after a transfer, and a transfer
   also moves by a share of the gap between the two teams. Newcomers start at a level for freshmen or for others, plus
   shares of their team's and their conference's strength as known before the first game.
2. **Box score** (:func:`read_box`). A reading of skill plus miss, noisier with few possessions. The reading is the
   starting value of ``cbb_rating_remodel`` with box rates alone.
3. **Lineups** (:func:`read_lineups`). All possessions solved together from those beliefs. What they say beyond the box
   score also teaches the miss.

Two things differ from the professional model because a college season has five thousand players and not five hundred.
The solve is iterative, and how sure a rating becomes is worked out one team at a time (:func:`read_lineups`), which
takes the opponents as known. ``tests/tools/test_cbb_joint_impact.py`` holds that against the exact answer.

Ratings are points per 100 possessions, positive defense = fewer points allowed. Nothing publishes or reads them.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace

import numpy as np
from scipy.sparse import csr_matrix

from tools.models.cbb_rating_remodel.inputs import Array, Flags, Ints, Stints

#: Possessions on one side at which the few-minutes terms are one half. A priori.
LOW_POSS = 500.0
#: Pull of the home edge and of the season's level toward zero, next to millions of possessions.
LOOSE = 1e-6


@dataclass(frozen=True)
class Params:
    """Settings of one league. Pairs are offense, defense; variances are in squared points per 100 possessions."""

    season_var: float = 1.0  #: gained by a skill's variance every year
    noise_scale: float = 1.0  #: on the variance of a possession's points
    miss_var: float = 1.0
    box_var: float = 0.3  #: box reading, whatever the playing time
    box_poss_var: float = 1500.0  #: box reading, times possessions
    entry_var: float = 4.0
    miss_carry: float = 0.6
    keep: float = 0.95  #: share of last season's skill kept
    box_stretch: float = 1.0  #: on a reading's distance from a fifth of the team
    box_low: tuple[float, float] = (0.0, 0.0)  #: what the reading is too high by as possessions go to 0
    second: tuple[float, float] = (0.5, 0.3)  #: gain into the second year
    third: tuple[float, float] = (0.3, 0.2)
    fourth: tuple[float, float] = (0.3, 0.2)  #: into the fourth or a later year
    freshman: tuple[float, float] = (-1.0, -0.5)
    other: tuple[float, float] = (-1.0, -0.5)  #: newcomers who aren't freshmen
    entry_low: tuple[float, float] = (-0.5, -0.5)  #: added as possessions go to 0
    entry_team: float = 0.5  #: share of a fifth of the team's carried rating, less its conference's
    entry_conference: float = 0.5  #: share of a fifth of the conference's average
    young_speed: float = 0.0  #: log of how much faster a skill changes into the second year
    move_speed: float = 0.0  #: the same into a season at another school
    move_share: float = 0.0  #: share of a fifth of the gap between new and old team that a transfer moves
    moved: tuple[float, float] = (0.0, 0.0)  #: what every transfer moves by
    luck_share: float = 0.25  #: three-point luck taken out while the season is under way
    together: float = 0.0  #: share kept of what last season said about two teammates together


@dataclass
class Sums:
    """Possessions reduced to what the solve needs: columns are offense, defense, home edge, level."""

    gram: csr_matrix
    points: Array  #: ``X'WY`` for points as played
    luck: Array  #: the same for three-point luck
    variance: float  #: of 100 times a possession's points
    blocks: Array  #: gram within each team and side: sides x teams x members x members


@dataclass
class Look:
    """What is known at one moment of a season: possessions so far and the box score's reading of everyone."""

    sums: Sums
    poss: Array  #: 2 x people
    fifth: Array  #: 2 x people, a fifth of the team's rating now
    reading: Array  #: 2 x people, against teammates; nan without one


@dataclass
class Year:
    """A season as the filter wants it."""

    season: int
    who: Ints  #: a person's number, the same in every season
    team: Ints  #: a team's number, the same in every season
    members: Ints  #: teams x most members; positions in ``who``, -1 for none
    class_year: Ints  #: 1 to 4, 0 when unknown
    freshman: Flags
    strength: Array  #: 2 x people, the team's rating as carried over into this season, less its conference's average
    conference: Array  #: 2 x people, that average
    before: Array  #: 2 x team numbers, every team's carried rating
    looks: dict[str, Look]  #: ``feb`` and ``end``
    pairs: Ints  #: teams x members x members: where the two stood in the last season's ``Belief.together``, -1 if apart


@dataclass
class Belief:
    """Of everyone ever seen, by person number. Arrays are 2 x people; ``season`` is 0 for a stranger."""

    skill: Array
    miss: Array
    var: Array
    cov: Array
    miss_var: Array
    season: Ints
    team: Ints
    together: Array  #: sides x teams x members x members, covariances of skill in the season just rated


@dataclass
class Rated:
    """One look's ratings in the order of ``Year.who``."""

    o: Array
    d: Array
    var: Array  #: 2 x people
    home: float
    level: float
    belief: Belief
    opening: Array = field(default_factory=lambda: np.zeros((2, 0)))  #: 2 x people, before the box score


def strangers(people: int) -> Belief:
    """Nobody has played yet."""
    skill, miss, var, cov, miss_var = np.zeros((5, 2, people))
    season: Ints = np.zeros(people, dtype=np.int64)
    return Belief(skill, miss, var, cov, miss_var, season, season.copy(), np.zeros((2, 0, 0, 0)))


def teammates(members: Ints, last_place: Ints, last_most: int) -> Ints:
    """``Year.pairs``: for two of a team's members who were teammates last season too, their place in its blocks.

    Args:
        members: this season's :func:`team_members`.
        last_place: for every position of this season, ``team * last_most + slot`` in last season's members, -1 if new.
        last_most: slots per team last season.
    """
    place = np.where(members >= 0, last_place[np.maximum(members, 0)], -1)
    a, b = place[:, :, None], place[:, None, :]
    same = (a >= 0) & (b >= 0) & (a // last_most == b // last_most)
    out: Ints = np.where(same, a * last_most + b % last_most, -1)
    i = np.arange(members.shape[1])
    out[:, i, i] = -1
    return out


def design(s: Stints, rows: Flags) -> csr_matrix:
    """A row a stint: +1 for the five on offense, -1 for the five on defense, the home edge and 1."""
    size, count = len(s.people), int(rows.sum())
    i: Ints = np.arange(count)
    five: Ints = np.repeat(i, 5)
    return csr_matrix(
        (
            np.r_[np.ones(5 * count), -np.ones(5 * count), s.edge[rows], np.ones(count)],
            (
                np.r_[five, five, i, i],
                np.r_[
                    s.off[rows].ravel(),
                    size + s.dfn[rows].ravel(),
                    np.full(count, 2 * size),
                    np.full(count, 2 * size + 1),
                ],
            ),
        ),
        (count, 2 * size + 2),
    )


def team_members(s: Stints) -> Ints:
    """Positions of every team's players, -1 where a team has fewer than the largest."""
    order = np.argsort(s.team, kind="stable")
    counts = np.bincount(s.team, minlength=len(s.teams))
    out: Ints = np.full((len(s.teams), int(counts.max())), -1, dtype=np.int64)
    out[np.repeat(np.arange(len(counts)), counts), np.concatenate([np.arange(c) for c in counts])] = order
    return out


def season_sums(s: Stints, rows: Flags, members: Ints, *, early: bool) -> Sums:
    """:class:`Sums` of the stints in ``rows``."""
    x, n = design(s, rows), s.n[rows]
    weighted = x.multiply(n[:, None]).tocsr()
    gram: csr_matrix = (x.T @ weighted).tocsr()
    usual = s.chance_feb if early else s.chance_all
    y, luck = 100.0 * s.pts[rows] / n, 300.0 * (s.threes - usual)[rows] / n
    variance = float(np.mean(n * (y - np.average(y, weights=n)) ** 2))
    size = len(s.people)
    place = np.maximum(members, 0)
    both = (members >= 0)[:, :, None] & (members >= 0)[:, None, :]
    blocks = np.zeros((2, *both.shape))
    for side in (0, 1):
        a = np.broadcast_to(place[:, :, None], both.shape)[both] + side * size
        b = np.broadcast_to(place[:, None, :], both.shape)[both] + side * size
        blocks[side][both] = np.asarray(gram[a, b]).ravel()
    return Sums(gram, weighted.T @ y, weighted.T @ luck, variance, blocks)


def _low(poss: Array) -> Array:
    """1 for no possessions, toward 0 for many."""
    out: Array = 1.0 / (1.0 + poss / LOW_POSS)
    return out


def _pair(values: tuple[float, float]) -> Array:
    out: Array = np.array(values)[:, None]
    return out


def carried(b: Belief, y: Year, p: Params, poss: Array | None = None) -> tuple[Array, Flags]:
    """The belief before the season's first game: ``(5, 2, people)`` (skill, miss, var, cov, miss var), and who is known.

    ``poss`` lowers newcomers who hardly play. Leave it out for a forecast, when nobody knows yet who will.
    """
    w = y.who
    known: Flags = b.season[w] > 0
    years = np.where(known, y.season - b.season[w], 0)
    moved = known & (b.team[w] != y.team)
    second = known & (y.class_year == 2)
    gain = _pair(p.second) * second
    gain = gain + _pair(p.third) * (known & (y.class_year == 3)) + _pair(p.fourth) * (known & (y.class_year == 4))
    gap = (y.before[:, y.team] - y.before[:, b.team[w]]) / 5.0 * moved
    skill = p.keep**years * b.skill[:, w] + gain + p.move_share * gap + _pair(p.moved) * moved
    speed = np.exp(p.young_speed * second + p.move_speed * moved)
    memory = p.miss_carry**years
    entry = np.where(y.freshman, _pair(p.freshman), _pair(p.other))
    entry = entry + p.entry_team * y.strength / 5.0 + p.entry_conference * y.conference / 5.0
    if poss is not None:
        entry = entry + _pair(p.entry_low) * _low(poss)
    if not b.season.any():  # the first season there is: nobody is new, everybody is unknown
        entry = (y.strength + y.conference) / 5.0
    return np.stack(
        [
            np.where(known, skill, entry),
            np.where(known, memory * b.miss[:, w], 0.0),
            np.where(known, b.var[:, w] * p.keep ** (2 * years) + p.season_var * (years - 1 + speed), p.entry_var),
            np.where(known, memory * p.keep**years * b.cov[:, w], 0.0),
            np.where(known, memory**2 * b.miss_var[:, w] + (1.0 - memory**2) * p.miss_var, p.miss_var),
        ]
    ), known


def read_box(b: Array, look: Look, p: Params) -> Array:
    """The belief once the box score is read as a noisy measurement of skill plus miss."""
    skill, miss, var, cov, miss_var = b
    poss = np.maximum(look.poss, 1e-9)
    seen = np.isfinite(look.reading) & (look.poss > 0)
    reading = look.fifth + p.box_stretch * np.nan_to_num(look.reading) - _pair(p.box_low) * _low(poss)
    off = np.where(seen, reading - skill - miss, 0.0)
    to_skill, to_miss = var + cov, cov + miss_var
    share = np.where(seen, 1.0 / (to_skill + to_miss + p.box_var + p.box_poss_var / poss), 0.0)
    read: Array = np.stack(
        [
            skill + to_skill * off * share,
            miss + to_miss * off * share,
            var - to_skill**2 * share,
            cov - to_skill * to_miss * share,
            miss_var - to_miss**2 * share,
        ]
    )
    return read


def _on_diagonal(members: Ints, values: Array, empty: float) -> Array:
    """``values`` (2 x people) on the diagonal of every team's block, ``empty`` where a team has no such member."""
    most = members.shape[1]
    out: Array = np.zeros((2, len(members), most, most))
    i = np.arange(most)
    out[:, :, i, i] = np.where(members >= 0, values[:, np.maximum(members, 0)], empty)
    return out


def _pulls(opening: Array, members: Ints, pairs: Ints, together: Array, p: Params) -> Array:
    """Precision of every team's skills before the season, off the diagonal what last season said of two together."""
    spread = _on_diagonal(members, opening[2], 1.0)
    if p.together and together.size:
        last = together.reshape(2, -1)[:, np.maximum(pairs, 0)]
        spread += p.together * p.keep**2 * np.where(pairs >= 0, last, 0.0)
    inverse: Array = np.linalg.inv(spread)
    return inverse


def read_lineups(
    opening: Array, b: Array, look: Look, members: Ints, p: Params, luck: float, pulls: Array | None = None
) -> tuple[Array, float, float, Array]:
    """The belief once every possession is read, the home edge, the level, and teammates' covariances.

    Args:
        opening: the belief before the season (:func:`carried`).
        b: the belief after the box score (:func:`read_box`).
        look: the possessions.
        members: ``Year.members``.
        p: settings.
        luck: share of three-point luck to take out.
        pulls: precision blocks of ``opening`` (:func:`_pulls`), everyone apart when left out.
    """
    sums, size = look.sums, b.shape[2]
    skill, miss, var, cov, miss_var = b
    scale = 1.0 / (sums.variance * p.noise_scale)
    there, place = members >= 0, np.maximum(members, 0)
    #: The box score's own evidence on a skill: what it added to the precision, and to precision times skill.
    box, toward = 1.0 / var - 1.0 / opening[2], skill / var - opening[0] / opening[2]
    if pulls is None:
        pulls = _on_diagonal(members, 1.0 / opening[2], 1.0)
    prior = pulls + _on_diagonal(members, box, 0.0)
    inverse = np.linalg.inv(prior + scale * sums.blocks)
    diagonal = scale * sums.gram.diagonal()[2 * size :] + LOOSE

    def by_team(blocks: Array, sides: Array) -> Array:
        part = np.einsum("stij,stj->sti", blocks, np.where(there, sides[:, place], 0.0))
        out: Array = np.zeros((2, size))
        out[:, members[there]] = part[:, there]
        return out

    def near(r: Array) -> Array:
        out: Array = np.r_[by_team(inverse, r[: 2 * size].reshape(2, size)).ravel(), r[2 * size :] / diagonal]
        return out

    def left(v: Array) -> Array:
        own = by_team(prior, v[: 2 * size].reshape(2, size)).ravel()
        out: Array = scale * (sums.gram @ v) + np.r_[own, LOOSE * v[2 * size :]]
        return out

    begin = np.r_[skill.ravel(), 0.0, 0.0]
    believed = np.r_[(by_team(pulls, opening[0]) + toward).ravel(), 0.0, 0.0]
    step = _solve(left, scale * (sums.points - luck * sums.luck) + believed - left(begin), near)
    after = np.zeros((2, size))
    at = np.arange(members.shape[1])
    after[:, members[there]] = inverse[:, :, at, at][:, there]
    after = np.minimum(after, var)
    change = step[: 2 * size].reshape(2, size)
    slope = cov / var
    lineups = np.stack(
        [skill + change, miss + slope * change, after, slope * after, miss_var - slope**2 * (var - after)]
    )
    return lineups, float(step[-2]), float(step[-1]), inverse


def _solve(left, right: Array, near, tolerance: float = 1e-8, most: int = 400) -> Array:  # type: ignore[no-untyped-def]
    """Conjugate gradients with the teams' own blocks as the first guess at the inverse."""
    x: Array = near(right)
    r = right - left(x)
    z = near(r)
    d, rz = z, float(r @ z)
    goal = tolerance * float(np.sqrt(right @ near(right))) + 1e-300
    for _ in range(most):
        if np.sqrt(max(rz, 0.0)) <= goal:
            return x
        q = left(d)
        a = rz / float(d @ q)
        x, r = x + a * d, r - a * q
        z = near(r)
        last, rz = rz, float(r @ z)
        d = z + rz / last * d
    raise RuntimeError("the lineup solve did not converge")


def rate(y: Year, when: str, b: Belief, p: Params) -> Rated:
    """Ratings at one look of a season, and the belief they leave behind."""
    look = y.looks[when]
    opening, _ = carried(b, y, p, look.poss)
    boxed = read_box(opening, look, p)
    pulls = _pulls(opening, y.members, y.pairs, b.together, p)
    now, home, level, together = read_lineups(
        opening, boxed, look, y.members, p, p.luck_share if when == "feb" else 0.0, pulls
    )
    copies = {c: getattr(b, c).copy() for c in ("skill", "miss", "var", "cov", "miss_var", "season", "team")}
    left = replace(b, **copies, together=together)
    for c, v in zip(("skill", "miss", "var", "cov", "miss_var"), now, strict=True):
        getattr(left, c)[:, y.who] = v
    left.season[y.who], left.team[y.who] = y.season, y.team
    return Rated(now[0, 0], now[0, 1], now[2], home, level, left, opening[0])


def run(years: Mapping[int, Year], p: Params, people: int, feb: tuple[int, ...] = ()) -> dict[int, dict[str, Rated]]:
    """Every season in order, at its end and, for the seasons in ``feb``, as of February 1."""
    out: dict[int, dict[str, Rated]] = {}
    b = strangers(people)
    for season in sorted(years):
        y = years[season]
        out[season] = {"feb": rate(y, "feb", b, p)} if season in feb else {}
        out[season]["end"] = rate(y, "end", b, p)
        b = out[season]["end"].belief
    return out
