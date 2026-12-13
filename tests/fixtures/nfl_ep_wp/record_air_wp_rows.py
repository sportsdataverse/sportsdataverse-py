"""Capture real nflverse pass rows for the air-WP parity test (tests/nfl/test_ep_wp_air_yac.py).

Writes ``air_wp_rows.parquet``: regulation pass attempts with ``air_yards`` from the nflverse
``play_by_play_{season}`` releases of 2010, 2013, 2019, 2024 and 2025 (one season per conversion and
kickoff-start regime), sorted by ``game_id, play_id``. For each season, every row of the three edge cases
(capped at 25 each: a 4th-down throw short of the line to gain, a throw reaching the end zone, a throw with
under 10 s left in the half) plus every 150th other row. ``receive_2h_ko`` is derived on the FULL game, as
``ep_wp._derive_air_yac_wpa`` does, and stored so the sampled rows score as they do in production.
``record_air_wp_oracle.R`` then adds nflfastR master's air WPA on the same rows.
This is a capture, not a regenerator: a rerun after nflverse republishes picks different rows, and the
committed parquet is the fixture.

``--probes`` instead writes ``air_wp_null_probes.parquet``: copies of four captured rows (a 2nd-down
throw, a first-half turnover on downs, an end-zone throw, a pass at the 4th-quarter gun) with one input
nulled or moved each, for R's NA rules. No download; it reads ``air_wp_rows.parquet``.

Usage (from the sdv-py root): ``uv run python tests/fixtures/nfl_ep_wp/record_air_wp_rows.py [--probes]``
"""

import sys
from pathlib import Path

import polars as pl

from sportsdataverse.nfl import load_nfl_pbp

SEASONS = (2010, 2013, 2019, 2024, 2025)
KEEP = (
    "game_id", "play_id", "season", "season_type", "qtr", "posteam", "defteam", "home_team", "away_team", "play_type",
    "air_yards", "yardline_100", "ydstogo", "down", "half_seconds_remaining", "game_seconds_remaining",
    "score_differential", "posteam_timeouts_remaining", "defteam_timeouts_remaining", "receive_2h_ko",
    "wp", "wpa", "two_point_attempt", "penalty", "yards_after_catch", "complete_pass",
)  # fmt: skip


def season_rows(season: int) -> pl.DataFrame:
    pbp = load_nfl_pbp([season]).sort("game_id", "play_id")
    pbp = pbp.with_columns(
        pl.when((pl.col("qtr") <= 2) & (pl.col("posteam") == pl.col("defteam").drop_nulls().first().over("game_id")))
        .then(1.0)
        .otherwise(0.0)
        .alias("receive_2h_ko")
    )
    passes = pbp.filter(
        (pl.col("play_type") == "pass") & pl.col("air_yards").is_not_null() & (pl.col("qtr") <= 4)
    ).with_row_index("_i")
    edges = [
        (pl.col("down") == 4) & (pl.col("air_yards") < pl.col("ydstogo")),
        pl.col("yardline_100") - pl.col("air_yards") <= 0,
        pl.col("half_seconds_remaining") < 10,
    ]
    picked = [passes.filter(e.fill_null(False)).head(25) for e in edges]
    picked.append(passes.filter(pl.col("_i") % 150 == 0))
    return pl.concat(picked).unique("_i").sort("game_id", "play_id").select(KEEP)


def null_probes(rows: pl.DataFrame) -> pl.DataFrame:
    c = pl.col
    base = {
        "mid": (c("down") == 2) & (c("air_yards") > 0) & (c("air_yards") < c("ydstogo")) & (c("qtr") == 3),
        "to": (c("down") == 4) & (c("air_yards") < c("ydstogo")) & (c("qtr") <= 2),
        "ez": (c("yardline_100") - c("air_yards") <= 0) & (c("qtr") == 3),
        "gun": (c("qtr") == 4) & (c("game_seconds_remaining") < 5),
    }
    ez = dict(yardline_100=5.0, air_yards=8.0, down=1.0, ydstogo=5.0)
    edits = [
        ("mid", "down_na_short", dict(down=None)),
        ("mid", "down_na_first", dict(down=None, air_yards=30.0)),
        ("mid", "ydstogo_na", dict(ydstogo=None)),
        ("mid", "sd_na", dict(score_differential=None)),
        ("mid", "qtr_na", dict(qtr=None)),
        ("mid", "pos_to_na", dict(posteam_timeouts_remaining=None)),
        ("mid", "r2k_na", dict(receive_2h_ko=None)),
        ("mid", "season_na", dict(season=None)),
        ("mid", "behind_own_goal", dict(yardline_100=97.0, air_yards=-6.0)),
        ("mid", "wp_na", dict(wp=None)),
        ("to", "to_r2k_na", dict(receive_2h_ko=None)),
        ("to", "to_def_to_na", dict(defteam_timeouts_remaining=None)),
        ("to", "to_qtr_na", dict(qtr=None)),
        ("ez", "ez_sd_na", dict(score_differential=None)),
        ("ez", "ez_season_na", dict(season=None)),
        ("ez", "ez_half_gun", dict(qtr=2.0, half_seconds_remaining=3.0, game_seconds_remaining=1803.0)),
        ("gun", "gun_sd_na", dict(score_differential=None)),
        ("gun", "gun_to", dict(down=4.0, ydstogo=10.0, air_yards=3.0, yardline_100=50.0)),
        ("gun", "gun_ez_sd_na", dict(score_differential=None, **ez)),
        ("gun", "gun_qtr_na", dict(qtr=None)),
    ]
    out = []
    for i, (kind, label, kw) in enumerate(edits):
        row = rows.filter(base[kind]).row(0, named=True) | kw
        out.append(row | dict(play_id=float(i + 1), complete_pass=0.0, yards_after_catch=None, probe=label))
    return pl.DataFrame(out, schema=rows.schema | {"probe": pl.String}, strict=False)


def main() -> None:
    if "--probes" in sys.argv:
        rows = pl.read_parquet(Path(__file__).with_name("air_wp_rows.parquet"))
        probes = null_probes(rows.drop("nflfastr_air_wpa", "nflfastr_yac_wpa", strict=False))
        path = Path(__file__).with_name("air_wp_null_probes.parquet")
        probes.write_parquet(path)
        print(path, probes.height, "rows")
        return
    out = pl.concat([season_rows(s) for s in SEASONS], how="vertical_relaxed")
    out = out.with_columns(
        pl.col(c).cast(pl.Float64) for c in out.columns if out.schema[c].is_numeric() and c != "season"
    )
    path = Path(__file__).with_name("air_wp_rows.parquet")
    out.write_parquet(path)
    print(path, out.height, "rows")


if __name__ == "__main__":
    main()
