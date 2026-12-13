"""Record a cfb_player_war input fixture: a real slice of SDV's ESPN CFB play-by-play, rosters and schedule.

Writes, next to this file, for one season through ``max_week``:

* ``pbp_<season>_w01_<max_week>.parquet``: every row of the regular-season games whose home team is in the
  SEC or the Big Ten (all their opponents' plays too), with the columns :func:`cfb_player_war` reads plus
  ``fixed_drive``, ``pass`` and ``penalty_declined``, in the release's row order;
* ``rosters_<season>_w01_<max_week>.parquet``: ``season``, ``athlete_id`` and ``position_abbreviation``, every listing of
  each player in that pbp (so the most-listed rule sees them all);
* ``schedule_<season>_w01_<max_week>.parquet``: those games' schedule rows (the FBS and neutral-site flags).

Usage::

    uv run python tests/cfb/fixtures/cfb_player_war/record_fixture.py 2024 4 [--data-dir <cached release assets>]

``--data-dir`` reads ``espn_cfb_pbp_play_by_play_<season>.parquet`` there (the release asset) instead of
downloading it, and attaches the season type as ``load_cfb_pbp`` does.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

from sportsdataverse.cfb import load_cfb_pbp, load_cfb_rosters, load_cfb_schedule
from sportsdataverse.cfb._season_type import _attach_season_type
from sportsdataverse.cfb.cfb_player_war import PBP_COLUMNS

HERE = Path(__file__).parent
CONFERENCES = ("SEC", "Big Ten")
EXTRA = ("fixed_drive", "pass", "penalty_declined")


def main(season: int, max_week: int, data_dir: Path | None) -> None:
    sched = load_cfb_schedule([season])
    games = sched.filter(
        (pl.col("season_type") == "regular")
        & (pl.col("week") <= max_week)
        & pl.col("home_conference").is_in(CONFERENCES)
    )["game_id"]
    if data_dir is None:
        pbp = load_cfb_pbp([season])
    else:
        pbp = _attach_season_type(pl.read_parquet(data_dir / f"espn_cfb_pbp_play_by_play_{season}.parquet"))
    missing = sorted(set(PBP_COLUMNS) - set(pbp.columns))
    if missing:
        raise ValueError(f"{season}: the play-by-play lacks {missing}; cfb_player_war would reject this fixture")
    cols = [c for c in (*PBP_COLUMNS, *EXTRA) if c in pbp.columns]
    pbp = pbp.select(cols).filter(pl.col("game_id").is_in(games.implode()))
    tag = f"{season}_w01_{max_week:02d}"
    pbp.write_parquet(HERE / f"pbp_{tag}.parquet", compression="gzip", compression_level=9)
    ids = pl.concat([pbp[c].drop_nulls() for c in ("passer_player_id", "receiver_player_id", "rusher_player_id")])
    rosters = (
        load_cfb_rosters([season])
        .select(pl.col("season").cast(pl.Int64), "athlete_id", "position_abbreviation")
        .filter(pl.col("athlete_id").is_in(ids.unique().implode()))
        .sort(["athlete_id", "position_abbreviation"])
    )
    rosters.write_parquet(HERE / f"rosters_{tag}.parquet", compression="gzip", compression_level=9)
    keep = ("game_id", "season", "week", "season_type", "home_id", "away_id", "home_division", "away_division")
    sched.filter(pl.col("game_id").is_in(games.implode())).select(
        *keep, "home_conference", "neutral_site"
    ).write_parquet(HERE / f"schedule_{tag}.parquet", compression="gzip", compression_level=9)
    print(tag, pbp.shape, rosters.shape, games.len())


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("season", type=int)
    ap.add_argument("max_week", type=int)
    ap.add_argument("--data-dir", type=Path)
    a = ap.parse_args()
    main(a.season, a.max_week, a.data_dir)
