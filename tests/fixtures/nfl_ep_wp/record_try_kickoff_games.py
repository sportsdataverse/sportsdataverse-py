"""Capture whole live nflverse games for the try / kickoff WP parity test (tests/nfl/test_nfl_try_kickoff_wp.py).

Writes ``try_kickoff_games.parquet``: whole regulation games from the nflverse ``play_by_play_{season}`` releases
of ``SEASONS``, in nflverse's own row order (nflfastR's play order, which is not ``play_id`` order), chosen to cover
every row kind nflfastR's PAT and kickoff fixes (``add_wp_variables``) touch: kicked and two point tries, tries known
only from their formation (a ``(Pass formation)`` or ``(Kick formation)`` no-play before the try), a defensive two
point return, a kickoff re-kicked after a no-play penalty, an onside kick and a free kick after a safety, plus the
``EXTRA_GAMES`` with a note nflfastR scores as a kickoff (its ``lead_ko``: the skycam-wire replay of 2024_19_WAS_TB,
the weather-delay note of 2025_01_CAR_JAX). ``wp`` / ``vegas_wp`` /
``wpa`` / ``vegas_wpa`` are nflverse's own values, produced by nflfastR master (``fd2334e9``).
This is a capture, not a regenerator: a rerun after nflverse republishes may pick up other games or values, and the
committed parquet is the fixture.

Usage (from the sdv-py root): ``uv run python tests/fixtures/nfl_ep_wp/record_try_kickoff_games.py``
"""

from pathlib import Path

import polars as pl

from sportsdataverse.nfl import load_nfl_pbp

SEASONS = (2023, 2024, 2025)
GAMES_PER_SEASON = 3
EXTRA_GAMES = ("2024_19_WAS_TB", "2025_01_CAR_JAX")


def _kinds(pbp: pl.DataFrame) -> pl.DataFrame:
    desc = pl.col("desc").fill_null("")
    no_down = pl.col("down").is_null()
    return pbp.select(
        "game_id",
        two_pt=pl.col("two_point_conv_result").is_not_null(),
        formation=no_down & desc.str.contains(r"^\((Pass|Kick) formation\)"),
        defensive_two=pl.col("defensive_two_point_attempt") == 1,
        rekick=(pl.col("play_type") == "kickoff") & (pl.col("kickoff_attempt") == 0) & desc.str.contains("No Play"),
        onside=desc.str.contains("onside", literal=True) & (pl.col("kickoff_attempt") == 1),
        free_kick=(pl.col("safety") == 1),
        overtime=pl.col("qtr") > 4,
    )


def season_games(season: int) -> list[str]:
    """Greedy cover: the regulation game adding the most uncovered row kinds, ``GAMES_PER_SEASON`` times."""
    pbp = load_nfl_pbp([season])
    per_game = _kinds(pbp).group_by("game_id").agg(pl.all().any()).filter(~pl.col("overtime")).sort("game_id")
    kinds = ["two_pt", "formation", "defensive_two", "rekick", "onside", "free_kick"]
    chosen: list[str] = []
    covered: set[str] = set()
    for _ in range(GAMES_PER_SEASON):
        best = max(
            (r for r in per_game.iter_rows(named=True) if r["game_id"] not in chosen),
            key=lambda r: (sum(r[k] and k not in covered for k in kinds), sum(r[k] for k in kinds)),
        )
        chosen.append(best["game_id"])
        covered |= {k for k in kinds if best[k]}
    return chosen


def main() -> None:
    out = Path(__file__).parent / "try_kickoff_games.parquet"
    frames = []
    for season in SEASONS:
        games = season_games(season) + [g for g in EXTRA_GAMES if g.startswith(f"{season}_")]
        pbp = load_nfl_pbp([season])
        frames.append(pbp.filter(pl.col("game_id").is_in(games)))
    rows = pl.concat(frames, how="diagonal_relaxed")
    rows.write_parquet(out, compression="zstd", compression_level=22)
    print(rows.group_by("season").agg(pl.col("game_id").unique().sort(), pl.len()).sort("season"))
    print(_kinds(rows).drop("game_id").sum())


if __name__ == "__main__":
    main()
