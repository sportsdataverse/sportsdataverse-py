"""College on-court ratings with and without the name links (``link_floor_names``), NM-0779. Publishes nothing.

Fits each season twice with the published recipe (men: three seasons, each older one weighted half as much as the
next, when all three are there; women: one season), once on the published crosswalk and once with the links, and
writes what moved to ``tools/cbb_rapm_name_links_result.json``::

    uv run python tools/cbb_rapm_name_links.py --league mbb --cache /tmp/ncaa --seasons 2011:2026
"""

from __future__ import annotations

import argparse
import importlib
import json
from pathlib import Path
from typing import Any

import polars as pl

from sportsdataverse.mbb.mbb_ncaa_floor_names import link_floor_names
from sportsdataverse.mbb.mbb_ncaa_rapm_input import build_person_keys, resolve_possessions
from sportsdataverse.mbb.mbb_ncaa_rapm_league import (
    aggregate_stints,
    season_slice,
    solve_rapm_league,
    stack_seasons,
    team_aggregate,
)

RESULT = Path(__file__).with_name("cbb_rapm_name_links_result.json")
SLOT_IDS = [f"{side}_{i}_id" for side in ("home", "away") for i in range(1, 6)]
#: The published men's pool (``ncaa-mbb-hoops-data`` ``ops/build_rapm_league.py``): decay, seasons, gate 1.
DECAY, WINDOW, USABLE_FLOOR = 0.5, 3, 0.65
#: A player with this many possessions on either end is a rotation regular.
REGULAR = 1000


def _read(cache: Path, league: str, dataset: str, season: int) -> pl.DataFrame:
    path = cache / f"ncaa_{league}_{dataset}_{season}.parquet"
    if not path.is_file():
        loaders = importlib.import_module(f"sportsdataverse.{league}.{league}_loaders")
        cache.mkdir(parents=True, exist_ok=True)
        getattr(loaders, f"load_ncaa_{league}_{dataset}")([season]).write_parquet(path)
    return pl.read_parquet(path)


def _changes(path: Path | None) -> pl.DataFrame | None:
    return pl.read_parquet(path) if path else None


def _bridge(cache: Path, league: str, seasons: list[int], changes: pl.DataFrame | None) -> pl.DataFrame:
    rosters = pl.concat([_read(cache, league, "team_rosters", s) for s in seasons], how="diagonal_relaxed")
    return (
        build_person_keys(rosters, name_changes=changes)
        .select(pl.col("season").cast(pl.Int64), pl.col("player_id").cast(pl.Utf8), pl.col("person_id").cast(pl.Utf8))
        .unique(["season", "player_id"], keep="first", maintain_order=True)
    )


def _stints(
    cache: Path, league: str, season: int, bridge: pl.DataFrame, changes: pl.DataFrame | None
) -> dict[str, Any]:
    """Person-keyed stints of one season on both crosswalks, and the share of possessions each keeps."""
    possessions, rosters = _read(cache, league, "possessions", season), _read(cache, league, "team_rosters", season)
    own = None if changes is None else changes.filter(pl.col("season").cast(pl.Utf8) == str(season))
    links = link_floor_names(possessions, rosters, name_changes=own)
    people = bridge.filter(pl.col("season") == season).select("player_id", "person_id")
    links = links.join(people, on="player_id", how="left", validate="m:1")
    assert links["person_id"].null_count() == 0, f"{season}: a linked player has no person"
    links = links.drop("player_id").rename({"person_id": "player_id"})
    out: dict[str, Any] = {"names": dict(links["how"].value_counts().rows())}
    for arm, xwalk in (("published", links.filter(pl.col("how") == "published")), ("linked", links)):
        resolved = resolve_possessions(possessions, xwalk).select("home", "away", "poss_team", "pts", *SLOT_IDS)
        out[arm] = aggregate_stints(resolved)
        out[f"{arm}_di"] = int(out[arm]["n_poss"].sum()) / resolved.height
        out[f"{arm}_all"] = int(out[arm]["n_poss"].sum()) / possessions.height
    return out


def _fit(season: int, stints: dict[int, pl.DataFrame]) -> tuple[pl.DataFrame, pl.DataFrame]:
    own = stints[season]
    if len(stints) == 1:
        players, _ = solve_rapm_league(own)
    else:
        pooled, _ = solve_rapm_league(stack_seasons(stints, season, DECAY))
        players = season_slice(pooled, own)
    return players, team_aggregate(own, players)


def compare(
    season: int, per_season: dict[int, dict[str, Any]], released: pl.DataFrame, oracle: pl.DataFrame | None
) -> dict[str, Any]:
    """Both fits of one season and what moved between them."""
    fits = {arm: _fit(season, {s: got[arm] for s, got in per_season.items()}) for arm in ("published", "linked")}
    before, after = fits["published"][0], fits["linked"][0]
    both = before.join(after, on="player_id", suffix="_after").with_columns(
        poss=pl.max_horizontal("off_poss", "def_poss"),
        poss_after=pl.max_horizontal("off_poss_after", "def_poss_after"),
        moved=(pl.col("rapm_net_after") - pl.col("rapm_net")).abs(),
    )
    regular = both.filter(pl.col("poss_after") >= REGULAR)
    regulars = after.filter(pl.max_horizontal("off_poss", "def_poss") >= REGULAR)
    top = [set(f.filter(pl.max_horizontal("off_poss", "def_poss") >= REGULAR).top_k(100, by="rapm_net")["player_id"])
           for f in (before, after)]  # fmt: skip
    own = per_season[season]
    row: dict[str, Any] = {
        "season": season,
        "seasons_pooled": sorted(per_season),
        "possessions_lost_published": round(1 - own["published_di"], 4),
        "possessions_lost_linked": round(1 - own["linked_di"], 4),
        "names": own["names"],
        "players_published": before.height,
        "players_linked": after.height,
        "regulars_linked": regulars.height,
        "regulars_not_rated_before": regulars.join(before, on="player_id", how="anti").height,
        "regulars_under_half_their_possessions_before": regular.filter(
            pl.col("poss") < 0.5 * pl.col("poss_after")
        ).height,
        "net_correlation": round(regular.select(pl.corr("rapm_net", "rapm_net_after")).item(), 4),
        "net_moved_median": round(regular["moved"].median(), 3),
        "net_moved_p95": round(regular["moved"].quantile(0.95), 3),
        "net_moved_most": round(regular["moved"].max(), 3),
        "top_100_kept": len(top[0] & top[1]),
    }
    # the first arm is meant to be the release itself: how far is it?
    same = released.select(pl.col("person_id").alias("player_id"), "rapm_net").join(before, on="player_id")
    row["released_players"], row["released_players_matched"] = released.height, same.height
    row["released_furthest"] = round(same.select((pl.col("rapm_net") - pl.col("rapm_net_right")).abs().max()).item(), 4)
    if oracle is not None:
        want = oracle.filter(pl.col("season").cast(pl.Utf8) == str(season)).select("team", "adjem")
        for arm, (_, teams) in fits.items():
            joined = teams.join(want, on="team")
            row[f"team_agreement_{arm}"] = (
                round(joined.select(pl.corr("team_net", "adjem", method="spearman")).item(), 4)
                if joined.height
                else None
            )
    return row


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--league", choices=("mbb", "wbb"), required=True)
    parser.add_argument("--seasons", default="2011:2026", help="first:last")
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--name-changes", type=Path)
    parser.add_argument("--oracle", type=Path, help="team ratings to agree with: season, team, adjem")
    parser.add_argument("--out", type=Path, default=RESULT)
    args = parser.parse_args()
    first, last = map(int, args.seasons.split(":"))
    changes, oracle = _changes(args.name_changes), _changes(args.oracle)
    pooled = args.league == "mbb"
    start = max(2010, first - WINDOW + 1) if pooled else first
    # every roster season there is, so a person is the same person whatever seasons are asked for
    bridge = _bridge(args.cache, args.league, list(range(2010, max(last, 2026) + 1)), changes)
    seen: dict[int, dict[str, Any]] = {}
    rows = []
    for season in range(start, last + 1):
        seen[season] = _stints(args.cache, args.league, season, bridge, changes)
        window = {s: seen[s] for s in range(season - WINDOW + 1, season + 1) if s in seen}
        full = len(window) == WINDOW and all(got["published_all"] >= USABLE_FLOOR for got in window.values())
        if season >= first:
            released = _read(args.cache, args.league, "rapm", season)
            rows.append(compare(season, window if pooled and full else {season: seen[season]}, released, oracle))
            print(json.dumps(rows[-1]), flush=True)
        seen.pop(season - WINDOW + 1, None)
    result = json.loads(args.out.read_text()) if args.out.is_file() else {}
    result[args.league] = rows
    args.out.write_text(json.dumps(result, indent=1, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
