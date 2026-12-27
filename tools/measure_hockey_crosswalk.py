# tools/measure_hockey_crosswalk.py
"""Check ``hockey_player_crosswalk``: how sure each matching step is, and how many players each pair of leagues shares.

Nothing says who is who across these leagues, so each step is scored on something the matching does not use: the
hometown a feed gives. Two records of one person agree on it about three times in four (spelling, or a family that
moved); two people born the same year, once in two hundred. The share a step reaches between those two marks estimates
how many of its matches are right. Brothers share a hometown, so for the first-name step the shooting side is the test.

The NHL's own career pages are the second check. Each lists the seasons a player spent in other leagues, so for a sample
of NHL players the crosswalk's seasons are set against that list: found, missed, and in the crosswalk but not on the page.

A step stays when its estimate is at least 0.95 by its test, or within two standard errors of it.

It prints counts only. Birth dates stay in memory: many of these players are minors.

Usage::

    uv run python tools/measure_hockey_crosswalk.py                         # 2009-10 to 2025-26, about 25 minutes
    uv run python tools/measure_hockey_crosswalk.py --seasons 2025 2026 --leagues nhl ahl echl
"""

from __future__ import annotations

import argparse
import random
import sys
import time

import numpy as np
import polars as pl

from sportsdataverse.hockeytech import LEAGUES, hockey_league_overlap
from sportsdataverse.hockeytech import _crosswalk as cw
from sportsdataverse.nhl.nhl_api_web import nhl_player_landing

CHANCE_PAIRS = 100_000
MIN_GAMES = 10
#: League names on the NHL's career pages that are not ours in upper case. Their "MHL" is the Russian league.
CAREER_NAMES = {"MJAHL": "mhl", "MHL": "", "CJHL": "cchl", "OPJHL": "ojhl"}


def agreement(pairs: list[tuple[int, int]], values: list[str | None]) -> tuple[float, int]:
    """Share of ``pairs`` with the same value, and how many have one on both sides."""
    known = [values[a] == values[b] for a, b in pairs if values[a] and values[b]]
    return (float(np.mean(known)) if known else float("nan")), len(known)


def by_chance(players: list[cw._Player], seed: int = 1) -> list[tuple[int, int]]:
    """Random pairs of different ids born in the same year."""
    rng = random.Random(seed)
    years: dict[int, list[int]] = {}
    for i, player in enumerate(players):
        if player.born:
            years.setdefault(player.born.year, []).append(i)
    pool = [i for members in years.values() for i in members]
    drawn = ((a, rng.choice(years[players[a].born.year])) for a in rng.choices(pool, k=CHANCE_PAIRS))
    return [(a, b) for a, b in drawn if a != b]


def steps(rows: pl.DataFrame) -> pl.DataFrame:
    """Per step: links made, pairs with a hometown on both sides, agreement and the estimated share that is right."""
    players = cw._players(rows)
    towns = dict(
        rows.drop_nulls("hometown")
        .sort("season")
        .group_by("league", "player_id")
        .agg(pl.col("hometown").last())
        .select(
            pl.struct("league", "player_id").map_elements(lambda r: f"{r['league']}:{r['player_id']}", pl.String),
            "hometown",
        )
        .iter_rows()
    )
    tests = {
        "hometown": [towns.get(f"{p.league}:{p.player_id}") for p in players],
        "shoots": [p.shoots or None for p in players],
    }
    chance = by_chance(players)
    out: list[dict[str, object]] = []
    exact: dict[str, float] = {}
    links = cw._match(players).links
    for step in cw.STEPS:
        # one pair a link: the records that brought two people together
        made = [(a[0], b[0]) for name, a, b in links if name == step]
        made += [(a, b) for name, xs, ys in links if name == step for a in xs for b in ys if (a, b) != (xs[0], ys[0])]
        line: dict[str, object] = {"step": step, "links": sum(name == step for name, _, _ in links)}
        for test, values in tests.items():
            share, n = agreement(made, values)
            low = agreement(chance, values)[0]
            exact.setdefault(test, share)
            scale = exact[test] - low
            line |= {
                f"{test}_pairs": n,
                f"{test}_agree": share,
                f"{test}_right": (share - low) / scale,
                f"{test}_se": float(np.sqrt(share * (1 - share) / max(n, 1))) / scale,
            }
        out.append(line)
    return pl.DataFrame(out)


def careers(crosswalk: pl.DataFrame, sample: int, seed: int = 3) -> pl.DataFrame:
    """Per league: seasons the NHL's career pages list for ``sample`` NHL players, found and missed, and our extras."""
    crosswalk = crosswalk.filter(pl.col("league") != "chl")  # the Memorial Cup, which the pages do not list
    covered = set(crosswalk.select("league", "season").unique().iter_rows())
    people = crosswalk.filter(pl.col("league") == "nhl")["hockey_id"].unique().sort().to_list()
    seen: dict[str, dict[str, int]] = {}
    for hockey_id in sorted(random.Random(seed).sample(people, min(sample, len(people)))):
        page = nhl_player_landing(player_id=int(hockey_id.partition(":")[2]), return_parsed=False)
        listed = set()
        for row in page.get("seasonTotals", []):
            name = str(row.get("leagueAbbrev"))
            key = (CAREER_NAMES.get(name, name.lower()), int(row["season"]) % 10_000)
            if row.get("gameTypeId") == 2 and row.get("gamesPlayed") and key in covered:
                listed.add(key)
        ours = set(crosswalk.filter(hockey_id=hockey_id).select("league", "season").iter_rows())
        for name, keys in (("found", listed & ours), ("missed", listed - ours), ("extra", ours - listed)):
            for league, _ in keys:
                seen.setdefault(league, {"found": 0, "missed": 0, "extra": 0})[name] += 1
        time.sleep(0.1)
    return pl.DataFrame([{"league": k, **v} for k, v in seen.items()]).sort("found", descending=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seasons", nargs="+", type=int, default=list(range(2010, 2027)))
    parser.add_argument("--leagues", nargs="+", default=["nhl", *LEAGUES])
    parser.add_argument("--careers", type=int, default=300, help="NHL players to check against their career pages")
    args = parser.parse_args(argv)
    rows = cw.read_players(args.seasons, args.leagues)
    crosswalk = cw.match_players(rows)
    with pl.Config(tbl_cols=-1, tbl_rows=-1, tbl_width_chars=180, float_precision=3, tbl_hide_dataframe_shape=True):
        ids = crosswalk.select("league", "player_id", "hockey_id", "leagues").unique()
        print(
            f"{ids.height} league ids, {ids['hockey_id'].n_unique()} people, "
            f"{ids.filter(pl.col('leagues') > 1)['hockey_id'].n_unique()} of them in two leagues or more; "
            f"{rows.filter(pl.col('birth_date').is_null()).select('league', 'player_id').unique().height} ids have no birth date"
        )
        print(steps(rows))
        if args.careers and "nhl" in args.leagues:
            print(f"== seasons on the career pages of {args.careers} NHL players")
            print(careers(crosswalk, args.careers))
        print(f"== players each pair of leagues shares, seasons of {MIN_GAMES} games or more")
        print(hockey_league_overlap(crosswalk, min_games=MIN_GAMES))
    return 0


if __name__ == "__main__":
    sys.exit(main())
