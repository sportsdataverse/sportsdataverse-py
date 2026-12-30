"""The NCAA tournament inside the college season Monte Carlo.

Private helpers behind :func:`~sportsdataverse.mbb.mbb_college_season.simulate_season`'s round
odds and :func:`~sportsdataverse.mbb.mbb_season_sim.mbb_bracket_sim`: a season's field size,
a field's seed list and lines, the bracket order, a vectorized neutral-site single elimination, a
seeded field's opening games and S-curve bracket, and the per-round tallies.

**The field.** 64 bracket slots, some of them filled by the winners of opening games:

* men: 64 teams through 2000, 65 from 2001 (one game), 68 from 2011 (the First Four), 76 from 2027
  (the Opening Round, 12 games);
* women: 64 through 2021, 68 from 2022, 76 from 2027.

In a 76-team field the 12 lowest automatic qualifiers play six of the opening games and the 12 lowest
at-large teams the other six, each against its neighbor on the seed list
(https://www.ncaa.com/news/basketball-men/article/2026-05-07/ncaa-reveals-new-76-team-bracket-di-mens-and-womens-basketball-championships).

Inside :func:`~sportsdataverse.mbb.mbb_college_season.simulate_season`, each sim's own field plays its
opening games, then the 64-team bracket with the seed lines snaked across the four regions (the S-curve;
no conference or geography rules; the semifinals pair overall seeds 1 and 4, 2 and 3), every game
neutral-site at the sim's ratings. The tournament draws from its own generator
(``default_rng([seed, 1])``), so the season columns are the draws they were before it existed. Once
an NCAA tournament game has been played the simulated bracket no longer matches the real one, so the
round columns are null.
"""

from __future__ import annotations

import warnings
from collections.abc import Callable, Iterator

import numpy as np
import polars as pl
from scipy.stats import norm

from sportsdataverse.mbb.mbb_prediction_constants import get_constants

GameSd = Callable[[np.ndarray, np.ndarray], "np.ndarray | float"]
_SEED_LINES = 16
# field size -> how many of the lowest at-large teams and of the lowest auto-bid teams play an opening game
_OPENING_TEAMS = {64: (0, 0), 65: (0, 2), 68: (4, 4), 76: (12, 12)}
# (first season, field size), newest first; the seasons are END years
_FIELD_SIZES = {
    "mens": ((2027, 76), (2011, 68), (2001, 65)),
    "womens": ((2027, 76), (2022, 68)),
}


def tournament_field_size(season: int, league: str = "mens") -> int:
    """How many teams the NCAA tournament takes in a season.

    Args:
        season: Season, named by the year it ends (``2027`` is 2026-27).
        league: ``"mens"`` or ``"womens"``.

    Returns:
        64, 65, 68 or 76. Seasons before the 64-team field (men 1985, women 1994) give 64.

    Raises:
        ValueError: If ``league`` is neither.

    Example:
        Quick start::

            from sportsdataverse.mbb.mbb_college_season import tournament_field_size
            tournament_field_size(2027)            # 76
            tournament_field_size(2021, "womens")  # 64
    """
    if league not in _FIELD_SIZES:
        raise ValueError(f"league must be 'mens' or 'womens', got {league!r}")
    return next((size for first, size in _FIELD_SIZES[league] if season >= first), 64)


def _select_field(
    score: np.ndarray, auto: np.ndarray, eligible: np.ndarray, field_size: int
) -> tuple[np.ndarray, np.ndarray]:
    """At-large bids and the field, per sim: the best eligible résumés after the auto-bids."""
    b, n = score.shape
    al_score = np.where(auto | ~eligible[None, :], -np.inf, score)
    order_al = np.argsort(-al_score, axis=1, kind="stable")
    al_rank = np.empty_like(order_al)
    al_rank[np.arange(b)[:, None], order_al] = np.arange(n)[None, :]
    n_auto = auto.sum(axis=1)
    at_large = (~auto) & eligible[None, :] & (al_rank < (field_size - n_auto)[:, None])
    return at_large, auto | at_large


def _seed_units(score: np.ndarray, bid: np.ndarray, auto: np.ndarray) -> list[list[int]] | None:
    """The field's 64 bracket slots in seed-list order (best first), an opening-game pair as one slot.

    The lowest at-large teams and the lowest auto-bid teams in the field (``_OPENING_TEAMS``: four
    of each in a 68-team field, 12 of each in a 76-team field) play the opening games in pairs
    (1st-2nd, 3rd-4th, ... of each group); a pair takes one slot at its mean score. ``None`` for
    a field of another size, or with too few teams of either kind.
    """
    field = np.flatnonzero(bid)
    field = field[np.argsort(-score[field], kind="stable")]
    al = [i for i in field if not auto[i]]
    ab = [i for i in field if auto[i]]
    n_al, n_ab = _OPENING_TEAMS.get(len(field), (0, 0))
    if len(field) not in _OPENING_TEAMS or len(al) < n_al or len(ab) < n_ab:
        return None
    ff_al, ff_ab = al[len(al) - n_al :], ab[len(ab) - n_ab :]
    ff = set(ff_al) | set(ff_ab)
    units: list[tuple[float, list[int]]] = [(float(score[i]), [int(i)]) for i in field if i not in ff]
    units += [
        (float(np.mean(score[pair])), [int(i) for i in pair])
        for grp in (ff_al, ff_ab)
        for pair in (grp[k : k + 2] for k in range(0, len(grp), 2))
    ]
    units.sort(key=lambda u: -u[0])
    return [members for _s, members in units]


def _seed_field(
    score: np.ndarray, bid: np.ndarray, auto: np.ndarray, units: list[list[int]] | None = None
) -> np.ndarray:
    """Seed lines (1-16, 0 = out) for one field, with the opening games (:func:`_seed_units`).

    The 64 slots fill four per line in seed-list order. A field :func:`_seed_units` cannot split
    falls back to four per line in score order, the overflow on 16.
    ``units`` passes :func:`_seed_units` already computed for this field.
    """
    seeds: np.ndarray[tuple[int], np.dtype[np.int64]] = np.zeros(score.shape[0], dtype=np.int64)
    units = _seed_units(score, bid, auto) if units is None else units
    if units is None:
        field = np.flatnonzero(bid)
        field = field[np.argsort(-score[field], kind="stable")]
        seeds[field] = np.minimum(np.arange(len(field)) // 4 + 1, _SEED_LINES)
    else:
        for pos, members in enumerate(units):
            seeds[members] = pos // 4 + 1
    return seeds


def _tally_seeds(
    score: np.ndarray, bid: np.ndarray, auto: np.ndarray, seed_counts: np.ndarray
) -> list[list[list[int]] | None]:
    """Seed each sim's field, add its seed lines to ``seed_counts`` (teams x lines), return its units."""
    units = [_seed_units(score[s], bid[s], auto[s]) for s in range(len(score))]
    teams = np.arange(score.shape[1])
    for s, unit in enumerate(units):
        seed_counts[teams, _seed_field(score[s], bid[s], auto[s], unit)] += 1
    return units


def _bracket_order(size: int) -> np.ndarray:
    """1-based seeds in bracket slot order (1 v size, ...), size a power of two."""
    order = [1]
    while len(order) < size:
        n = 2 * len(order)
        order = [x for s in order for x in (s, n + 1 - s)]
    slots: np.ndarray[tuple[int], np.dtype[np.int_]] = np.array(order, dtype=np.int_)
    return slots


def _knockout(
    alive: np.ndarray,
    strength: np.ndarray,
    sd: Callable[[np.ndarray, np.ndarray], np.ndarray | float],
    rng: np.random.Generator,
    league: str,
) -> Iterator[np.ndarray]:
    """Play a neutral-site single elimination, yielding the survivors after each round.

    ``alive`` is ``(sims, slots)`` indices into ``strength`` (AdjEM; ``(teams,)``, or ``(sims, teams)``
    for a per-sim rating); adjacent entries meet and winners of adjacent games meet next round.
    ``sd(a, b)`` is the margin sd of the games between ``a`` and ``b``.
    """
    c = get_constants(league)
    take = (lambda i: strength[i]) if strength.ndim == 1 else (lambda i: np.take_along_axis(strength, i, axis=1))
    while alive.shape[1] > 1:
        a, b = alive[:, 0::2], alive[:, 1::2]
        p_a = norm.cdf(c.em_scale * (take(a) - take(b)) / sd(a, b))
        alive = np.where(rng.random(a.shape) < p_a, a, b)
        yield alive


# The 64 seed-list positions' bracket slots. Lines snake across the regions (the S-curve: 1-4 on
# line 1, 8-5 on line 2, ...) and each region is the 16-team bracket (1 v 16, 8 v 9, ...); the
# regions sit in slot order so that the national semifinals pair the overall 1 seed's region with
# the 4th's and the 2nd's with the 3rd's.
_REGION_BLOCK = (0, 2, 3, 1)  # region (the k-th 1 seed's) -> its 16-slot block
_SLOT_OF = np.array(
    [
        16 * _REGION_BLOCK[k if line % 2 == 0 else 3 - k] + int(np.flatnonzero(_bracket_order(16) == line + 1)[0])
        for line in range(16)
        for k in range(4)
    ]
)
TOURNAMENT_ROUNDS = ("reach_s16_prob", "reach_e8_prob", "reach_f4_prob", "reach_final_prob", "champion_prob")
# ESPN's notes on an NCAA tournament game: "Men's Basketball Championship - ...", "NCAA Women's Championship - ..."
_NCAA_TOURNEY_NOTE = r"(?i)\bmen's basketball championship|ncaa women's (basketball )?championship"


def _ncaa_tournament_started(played: pl.DataFrame) -> bool:
    """Whether any NCAA tournament game (opening games on) is among the played games."""
    games = played.filter(
        (pl.col("season_type") == 3) & pl.col("notes_headline").fill_null("").str.contains(_NCAA_TOURNEY_NOTE)
    )
    return not games.is_empty()


def _bracket_slots(units: list[list[int]]) -> tuple[np.ndarray, np.ndarray]:
    """One field's 64-slot bracket and opening games from :func:`_seed_units`.

    Returns the slot array (team index, or ``-(k + 1)`` for the winner of opening game ``k``)
    and the opening games as team indices (8 in a 68-team field, 24 in a 76-team field), game
    ``k`` the pair ``2k, 2k + 1``.
    """
    if len(units) != 64 or any(len(unit) not in (1, 2) for unit in units):
        raise ValueError("Expected 64 bracket slots, each with one team or one play-in pair")
    entrants = [team for unit in units for team in unit]
    if len(set(entrants)) != len(entrants) or min(entrants) < 0:
        raise ValueError("Each tournament entrant must occupy exactly one slot")
    slots: np.ndarray = np.empty(64, dtype=np.int64)
    ff: list[int] = []
    for pos, members in enumerate(units):
        if len(members) == 1:
            slots[_SLOT_OF[pos]] = members[0]
        else:
            slots[_SLOT_OF[pos]] = -(len(ff) // 2 + 1)
            ff += members
    return slots, np.array(ff, dtype=np.int64)


def _play_tournament(
    slots: np.ndarray, ff: np.ndarray, ems: np.ndarray, sd: GameSd, league: str, rng: np.random.Generator
) -> list[np.ndarray]:
    """Play each sim's NCAA tournament: the opening games, then the 64-team bracket, all neutral-site.

    ``slots`` / ``ff`` are :func:`_bracket_slots` per sim, ``ems`` the sim's AdjEM per team (the
    as-of rating plus its drawn shift) and ``sd(a, b)`` the game noise sd left once the shifts
    are drawn (``game_noise_sd``), so a game's margin keeps ``margin_sd``. Returns the team indices alive after rounds 2-6
    (Sweet 16, Elite 8, Final Four, final, champion), each ``(sims, k)``.
    """
    if ff.shape[1]:
        winners = next(_knockout(ff, ems, sd, rng, league))
        slots = np.where(slots < 0, np.take_along_axis(winners, np.maximum(-slots - 1, 0), axis=1), slots)
    return list(_knockout(slots, ems, sd, rng, league))[1:]


def _tournament_rounds(
    units: list[list[list[int]] | None],
    ems: np.ndarray,
    sd: GameSd,
    league: str,
    rng: np.random.Generator,
    acc: dict[str, np.ndarray],
) -> int:
    """Play the tournament of each sim whose field has a standard bracket and tally its rounds into ``acc``.

    ``units`` is each sim's seed list (``_seed_units``; None for a field without a
    standard bracket, which plays no tournament) and ``ems`` its ``(sims, teams)`` AdjEM.
    Returns how many sims played.
    """
    drawn = np.array([u is not None for u in units])
    if not drawn.any():
        return 0
    brackets = [_bracket_slots(u) for u in units if u is not None]
    slots, ff = np.stack([b[0] for b in brackets]), np.stack([b[1] for b in brackets])
    for name, survivors in zip(
        TOURNAMENT_ROUNDS, _play_tournament(slots, ff, ems[drawn], sd, league, rng), strict=True
    ):
        np.add.at(acc[name], survivors.ravel(), 1)
    return int(drawn.sum())


def _round_columns(out: pl.DataFrame, started: bool, n_played: int, n_sims: int) -> pl.DataFrame:
    """Null the round columns once the real tournament has started; warn when some sims had no bracket."""
    if started:
        return out.with_columns(pl.lit(None, pl.Float64).alias(c) for c in TOURNAMENT_ROUNDS)
    if n_played < n_sims:
        warnings.warn(
            f"{n_sims - n_played} of {n_sims} sims drew a non-standard field and count as reaching no round",
            stacklevel=3,
        )
    return out
