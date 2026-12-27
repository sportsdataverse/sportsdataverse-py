"""Link the on-floor player names that the published college crosswalk leaves out.

``build_player_xwalk`` + ``expand_xwalk_aliases`` resolve a name only when the roster spells it the same way or as
a prefix. Before 2020 that leaves 12% to 18% of men's Division I possessions with an unknown player, and a
possession with one unknown player is dropped. Most of the misses are one spelling of a regular starter
(``PHIL.PRESSEY`` on the floor, ``PHL.PRESSEY`` on the roster).

:func:`link_floor_names` adds two steps, both inside one team-season:

1. A name listed twice on the roster takes the entry with more games. Names alone can't say that both entries are
   one person, but in none of the 69 cases of 2010 to 2026 is the name ever on the floor twice at once.
2. A name with no roster entry is matched against the roster entries that are never on the floor in the same game
   (one player can be spelled two ways in two games). A match needs a similar name and a games total that agrees
   with the roster's, or a nearly identical name, and must be that name's single best.

The published ``ncaa_{mbb,wbb}_rapm`` ratings use it for every season, 2011 on, since December 27, 2026. Nothing in
this package calls it by default.

What it changed in those ratings, 2011 to 2026 (``tools/cbb_rapm_name_links.py``, one row per season in
``tools/cbb_rapm_name_links_result.json``): possessions dropped within Division I fall from 1%-18% to 0.2%-4% for men
and from 1%-19% to under 3% for women. 414 player-seasons of 1,000 or more possessions got a rating they lacked.
Net ratings with and without it correlate 0.96 to 0.98 through 2018 and 0.985 or more since 2022. Team totals agree
better with an outside team rating in all 16 men's seasons and in 5 of the 6 women's seasons that have one.
"""

from __future__ import annotations

from difflib import SequenceMatcher

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_rapm_input import (
    TEAM_PSEUDO_PLAYER,
    build_player_xwalk,
    expand_xwalk_aliases,
    normalize_player_key,
    observed_pairs,
)

__all__ = ["link_floor_names"]

SLOTS = [f"{side}_{i}" for side in ("home", "away") for i in range(1, 6)]
#: Name similarity that needs the games to agree too, and the one that is enough alone.
SIMILAR, NEARLY_SAME = 0.55, 0.88
#: Roster ``gp`` and games on the floor may differ by this many games, or this share of the larger.
GAMES_SLACK, GAMES_SHARE = 2, 0.10
_SUFFIXES = {"JR", "SR", "II", "III", "IV"}


def _tokens(code: str) -> list[str]:
    """``FIRST.LAST`` parts without the empty ones and generational suffixes (``.TRAVIS.BADER``, ``JR.ALSTON``)."""
    return [t for t in code.split(".") if t and t not in _SUFFIXES] or [code]


def _similarity(a: str, b: str) -> float:
    """How alike two name codes are, 0 to 1. A shared surname alone scores ``SIMILAR``, so the games must agree too."""
    ta, tb = _tokens(a), _tokens(b)
    whole = max(SequenceMatcher(None, "".join(ta), "".join(o)).ratio() for o in (tb, tb[::-1]))
    la, lb = ta[-1], tb[-1]
    if min(len(la), len(lb)) < 4:
        return whole
    last = 1.0 if la.endswith(lb) or lb.endswith(la) else SequenceMatcher(None, la, lb).ratio()
    if last < 0.8:
        return whole
    first = SequenceMatcher(None, "".join(ta[:-1]), "".join(tb[:-1])).ratio()
    return max(whole, SIMILAR + (1 - SIMILAR) * first * last)


def _games_agree(floor: int, roster: int) -> bool:
    return abs(floor - roster) <= max(GAMES_SLACK, GAMES_SHARE * max(floor, roster))


def floor_games(possessions: pl.DataFrame) -> pl.DataFrame:
    """``team, player_key, contest_id``: every game each on-floor name appears in, once."""
    return (
        pl.concat(
            [
                possessions.select(
                    pl.col(slot[:4]).alias("team"),
                    normalize_player_key(pl.col(slot)).alias("player_key"),
                    "contest_id",
                )
                for slot in SLOTS
            ]
        )
        .drop_nulls()
        .unique()
    )


def _similar_entries(
    games: dict[tuple[str, str], set[str]],
    linked: set[tuple[str, str]],
    entries: dict[str, list[tuple[str, str, int]]],
    taken: dict[tuple[str, str], set[str]],
) -> dict[tuple[str, str], list[tuple[float, str, int]]]:
    """``(similarity, player_id, gp)`` of the roster entries each unlinked name could be, best first."""
    out: dict[tuple[str, str], list[tuple[float, str, int]]] = {}
    for (team, key), seen in games.items():
        if (team, key) in linked:
            continue
        found = []
        for roster_key, player_id, gp in entries.get(team, []):
            already = taken.get((team, player_id), set())
            if already & seen:  # both names in one game: two players
                continue
            sim = _similarity(key, roster_key)
            if sim >= NEARLY_SAME or (sim >= SIMILAR and _games_agree(len(seen | already), gp)):
                found.append((sim, player_id, gp))
        if found:
            out[(team, key)] = sorted(found, reverse=True)
    return out


def _pick_matches(
    best: dict[tuple[str, str], list[tuple[float, str, int]]],
    games: dict[tuple[str, str], set[str]],
    taken: dict[tuple[str, str], set[str]],
) -> list[tuple[str, str, str, str]]:
    """The crosswalk rows of the names with one best entry, the most similar first. Adds their games to ``taken``."""
    rows = []
    for (team, key), found in sorted(best.items(), key=lambda kv: (-kv[1][0][0], kv[0])):
        if len(found) > 1 and found[0][0] == found[1][0]:  # a tie is not a match
            continue
        sim, player_id, gp = found[0]
        have, new = taken.setdefault((team, player_id), set()), games[(team, key)]
        if have & new:  # a better spelling already has these games
            continue
        if sim < NEARLY_SAME and not _games_agree(len(have | new), gp):  # or has enough
            continue
        have |= new
        rows.append((team, key, player_id, "matched"))
    return rows


def link_floor_names(
    possessions: pl.DataFrame, team_rosters: pl.DataFrame, *, name_changes: pl.DataFrame | None = None
) -> pl.DataFrame:
    """The ``(team, player_key) -> player_id`` crosswalk of one season, with names spelled two ways linked.

    Use it in place of ``expand_xwalk_aliases(build_player_xwalk(rosters), observed_pairs(possessions))``, which
    drops every possession with a name the roster spells differently.

    Args:
        possessions: ``ncaa_mbb_possessions`` or ``ncaa_wbb_possessions`` for one season.
        team_rosters: the same league's ``team_rosters`` for the same season.
        name_changes: the season's rows of the name-change crosswalk, if any.

    Returns:
        One row per linked name.

        |col_name   |types     |description                                                                      |
        |:----------|:---------|:--------------------------------------------------------------------------------|
        |team       |character |Team name on stats.ncaa.org.                                                     |
        |player_key |character |The on-floor name, normalized.                                                   |
        |player_id  |character |The roster entry's id for the season.                                            |
        |how        |character |``published`` (the default crosswalk), ``listed twice`` or ``matched``.          |

    Example:
        Rate a season with the links::

            from sportsdataverse.mbb import (
                aggregate_stints, link_floor_names, load_ncaa_mbb_possessions, load_ncaa_mbb_team_rosters,
                resolve_possessions, solve_rapm_league,
            )

            possessions = load_ncaa_mbb_possessions([2014])
            links = link_floor_names(possessions, load_ncaa_mbb_team_rosters([2014]))
            players, info = solve_rapm_league(aggregate_stints(resolve_possessions(possessions, links)))
    """
    published = expand_xwalk_aliases(
        build_player_xwalk(team_rosters), observed_pairs(possessions), name_changes=name_changes
    ).select("team", "player_key", "player_id", pl.lit("published").alias("how"))
    roster = team_rosters.select(
        pl.col("team").cast(pl.Utf8),
        normalize_player_key(pl.col("player").cast(pl.Utf8)).alias("player_key"),
        pl.col("player_id").cast(pl.Utf8),
        pl.col("gp").cast(pl.Int64, strict=False).fill_null(0).alias("gp"),
    ).filter(pl.col("player_key") != TEAM_PSEUDO_PLAYER)
    keys = ["team", "player_key"]
    twice = (
        roster.join(published, on=keys, how="anti")
        .sort("gp", "player_id", descending=[True, False])
        .unique(keys, keep="first", maintain_order=True)
        .select(*keys, "player_id", pl.lit("listed twice").alias("how"))
    )
    known = pl.concat([published, twice])

    floor = floor_games(possessions).filter(pl.col("player_key") != TEAM_PSEUDO_PLAYER)
    games: dict[tuple[str, str], set[str]] = {
        (team, key): set(ids) for team, key, ids in floor.group_by(keys).agg("contest_id").rows()
    }
    # Games each roster entry already has on the floor, under any spelling.
    taken: dict[tuple[str, str], set[str]] = {}
    for team, key, player_id in known.select(*keys, "player_id").rows():
        taken.setdefault((team, player_id), set()).update(games.get((team, key), set()))
    entries: dict[str, list[tuple[str, str, int]]] = {}
    for team, key, player_id, gp in roster.filter(pl.col("gp") > 0).select(*keys, "player_id", "gp").sort(keys).rows():
        entries.setdefault(team, []).append((key, player_id, gp))
    linked = set(known.select(*keys).rows())
    rows = _pick_matches(_similar_entries(games, linked, entries, taken), games, taken)
    return pl.concat([known, pl.DataFrame(rows, schema=known.schema, orient="row")])
