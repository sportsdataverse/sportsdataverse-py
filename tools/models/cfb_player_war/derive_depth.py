"""Derive FBS replacement-level depth multiples for ``cfb_player_war`` from usage counts.

nflWAR calls a receiver or rusher replacement level when he ranks past ``depth * 32`` in his position's
league usage (``REPLACEMENT_DEPTH`` in ``sportsdataverse/nfl/nfl_player_war.py``: RB 3 for targets and
rushes, WR 4, TE 2, WR+TE rushers 1). FBS has ~4x the teams and different usage shapes, so the owner
asked for multiples "scaled up for FBS" from roster and usage counts, not hand-tuned (cfbWAR spec §4,
owner decision 6).

Method. For each of the five depth keys, measure what the NFL multiple means in usage terms, then find the
FBS depth with the same meaning.

* Shipped rule, **usage coverage**: in the NFL, the top ``depth * 32`` players by the stat (nflWAR's own
  ranking) hold a share ``p`` of the position's league total; ``p`` (mean over the NFL seasons, 3 dp) is
  ``cfb_player_war.REPLACEMENT_SHARE``. Each FBS season's depth is the smallest player count whose usage
  reaches ``p`` on that season's own model frames, divided by its FBS team count: computed by
  ``cfb_player_war`` itself at run time, and printed here per season by running its own steps.
* Check rule, **team share**: in the NFL, the player ranked ``depth * 32`` by his share of his team's
  targets (or rushes) has share ``c``. In FBS, the depth is the count of players at or above ``c``,
  divided by the FBS team count. Reported, not shipped.

``rec_targets`` (the ``qb`` seasons' one receiver pool) is calibrated on all NFL targets at 3 + 4 + 2 = 9. Model frames are built the way nflWAR builds them:
NFL through ``nfl_player_war``'s own ``_positions_frame`` / ``_model_frames``; FBS from the ESPN pbp,
regular season, FBS offenses (``load_cfb_schedule`` division), scrimmage plays that are not no-play
penalties, positions the skill position each athlete is listed at most often in ``load_cfb_rosters``.

Run (one process; downloads ~0.6 GB of ESPN pbp on first use, then reads only the cached files)::

    .venv/Scripts/python.exe tools/models/cfb_player_war/derive_depth.py --data-dir <cache dir>

Report: ``tools/models/cfb_player_war/depth_report.md``.
"""

from __future__ import annotations

import argparse
import os
import statistics
import sys
import tempfile
import urllib.request
from pathlib import Path

import polars as pl

import sportsdataverse.cfb.cfb_player_war  # noqa: F401 (the module itself, below)
from sportsdataverse.cfb import load_cfb_rosters, load_cfb_schedule
from sportsdataverse.cfb._season_type import _attach_season_type
from sportsdataverse.cfb.cfb_player_war import REPLACEMENT_SHARE
from sportsdataverse.football.player_war import _position_tables
from sportsdataverse.nfl import load_nfl_pbp, load_nfl_rosters
from sportsdataverse.nfl.nfl_player_war import (
    PBP_COLUMNS,
    REPLACEMENT_DEPTH,
    SKILL_POSITIONS,
    _model_frames,
    _positions_frame,
)

BASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
NFL_SEASONS = (2021, 2022, 2023, 2024, 2025)
FBS_SEASONS = tuple(range(2014, 2027))
QB_SEASONS = tuple(range(2004, 2014))
NFL_TEAMS = 32
#: nflWAR's depths, plus ``rec_targets``: the ``qb`` seasons' one receiver pool, all targets, at RB + WR + TE.
NFL_DEPTH = {
    **REPLACEMENT_DEPTH,
    "rec_targets": sum(REPLACEMENT_DEPTH[k] for k in ("rb_targets", "wr_targets", "te_targets")),
}
#: depth key -> (positions, stat), as nflWAR's ``_replacement`` reads its position tables (no positions: all).
KEYS: dict[str, tuple[tuple[str, ...], str]] = {
    "rb_targets": (("RB", "FB"), "targets"),
    "wr_targets": (("WR",), "targets"),
    "te_targets": (("TE",), "targets"),
    "rb_rushes": (("RB", "FB"), "rushes"),
    "wr_te_rushes": (("WR", "TE"), "rushes"),
    "rec_targets": ((), "targets"),
}
W = sys.modules["sportsdataverse.cfb.cfb_player_war"]
KTH = 6  # per-team depth profile: the 1st..6th most-used player at the position


# ---------------------------------------------------------------------------------------------- rules
def player_table(usage: pl.DataFrame, positions: tuple[str, ...], stat: str) -> pl.DataFrame:
    """One row per player with ``n`` (league count of ``stat``) and ``share`` (max share of a team's total)."""
    return (
        usage.filter((pl.col("position").is_in(positions) if positions else pl.lit(True)) & (pl.col(stat) > 0))
        .group_by("player_id")
        .agg(pl.col(stat).sum().alias("n"), (pl.col(stat) / pl.col(f"team_{stat}")).max().alias("share"))
        .sort(["n", "player_id"], descending=[True, False])
    )


def coverage_at(tbl: pl.DataFrame, k: int) -> float:
    """Share of the position's usage held by the top ``k`` players (tbl sorted by ``n`` descending)."""
    return float(tbl["n"].head(k).sum() / tbl["n"].sum())


def rank_at_coverage(tbl: pl.DataFrame, p: float) -> int:
    """Smallest ``k`` whose top-``k`` players hold at least ``p`` of the usage."""
    cum = (tbl["n"].cum_sum() / tbl["n"].sum()).to_list()
    return next(i + 1 for i, v in enumerate(cum) if v >= p - 1e-12)


def share_at(tbl: pl.DataFrame, k: int) -> float:
    """Team share of the ``k``-th player ranked by team share."""
    return float(tbl["share"].sort(descending=True)[k - 1])


def count_at_share(tbl: pl.DataFrame, c: float) -> int:
    return int((tbl["share"] >= c - 1e-12).sum())


def effect(tbl: pl.DataFrame, cut: int) -> dict[str, float]:
    """nflWAR's cut applied to the table: usage cutoff, replacement pool and the pool's share of plays."""
    pool = tbl.slice(cut)
    return {
        "cut": cut,
        "cutoff_n": int(tbl["n"][cut - 1]) if tbl.height >= cut else 0,
        "pool": pool.height,
        "repl_share": float(pool["n"].sum() / tbl["n"].sum()),
    }


def _selfcheck() -> None:
    toy = pl.DataFrame({"player_id": list("abcde"), "n": [50, 30, 10, 6, 4], "share": [0.5, 0.3, 0.1, 0.06, 0.04]})
    assert coverage_at(toy, 2) == 0.8 and rank_at_coverage(toy, 0.8) == 2 and rank_at_coverage(toy, 0.81) == 3
    assert share_at(toy, 3) == 0.1 and count_at_share(toy, 0.1) == 3
    e = effect(toy, 3)
    assert e["pool"] == 2 and e["cutoff_n"] == 10 and abs(e["repl_share"] - 0.1) < 1e-12


# ---------------------------------------------------------------------------------------------- frames
def usage_frame(rec: pl.DataFrame, rush: pl.DataFrame) -> pl.DataFrame:
    """(team, player_id, position, targets, rushes, team_targets, team_rushes) from target and rush rows.

    ``rec``/``rush`` hold one row per target / non-sack rush with ``team``, ``player_id``, ``position``.
    Team totals count every position, so a share is of all the team's targets or rushes.
    """
    keys = ["team", "player_id", "position"]
    t = rec.group_by(keys).agg(pl.len().cast(pl.Int64).alias("targets"))
    r = rush.group_by(keys).agg(pl.len().cast(pl.Int64).alias("rushes"))
    out = t.join(r, on=keys, how="full", coalesce=True).with_columns(pl.col("targets", "rushes").fill_null(0))
    tt = rec.group_by("team").agg(pl.len().cast(pl.Int64).alias("team_targets"))
    tr = rush.group_by("team").agg(pl.len().cast(pl.Int64).alias("team_rushes"))
    return out.join(tt, on="team", how="left").join(tr, on="team", how="left").fill_null(0)


def nfl_usage(season: int) -> pl.DataFrame:
    pbp = load_nfl_pbp([season]).select(PBP_COLUMNS).with_columns(pl.col("season").cast(pl.Int64))
    pass_df, rush_df = _model_frames(pbp, _positions_frame(load_nfl_rosters([season])))
    rec = pass_df.select(
        pl.col("posteam").alias("team"),
        pl.col("receiver_id").alias("player_id"),
        pl.col("receiver_position").alias("position"),
    )
    rush = rush_df.filter(pl.col("is_sack") == 0).select(
        pl.col("posteam").alias("team"),
        pl.col("rusher_id").alias("player_id"),
        pl.col("rusher_position").alias("position"),
    )
    return usage_frame(rec, rush)


def fetch(data_dir: Path, season: int) -> Path:
    out = data_dir / f"espn_cfb_pbp_play_by_play_{season}.parquet"
    if not out.exists():
        part = out.with_suffix(f".part{os.getpid()}")
        urllib.request.urlretrieve(f"{BASE}/espn_cfb_pbp/play_by_play_{season}.parquet", part)
        os.replace(part, out)
    return out


def fbs_usage(data_dir: Path, season: int) -> tuple[pl.DataFrame, int]:
    sched = load_cfb_schedule([season])
    fbs = pl.concat(
        [
            sched.filter(pl.col("home_division") == "fbs").select(pl.col("home_id").alias("team")),
            sched.filter(pl.col("away_division") == "fbs").select(pl.col("away_id").alias("team")),
        ]
    ).unique()
    ros = load_cfb_rosters([season])
    pos = (
        ros.select("athlete_id", pl.col("position_abbreviation").alias("position"))
        .drop_nulls()
        .filter(pl.col("position").is_in(SKILL_POSITIONS))
        .group_by(["athlete_id", "position"])
        .agg(pl.len().alias("n"))
        .sort(["athlete_id", "n", "position"], descending=[False, True, False])
        .unique(subset="athlete_id", keep="first", maintain_order=True)
        .select(pl.col("athlete_id").alias("player_id"), "position")
    )

    def flag(c: str) -> pl.Expr:
        return pl.col(c).fill_null(False)

    plays = (
        pl.scan_parquet(fetch(data_dir, season))
        .select(
            "season_type",
            "pos_team_id",
            "scrimmage_play",
            "penalty_no_play",
            "pass_attempt",
            "rush",
            "sack",
            "receiver_player_id",
            "rusher_player_id",
        )
        .filter(
            pl.col("season_type").is_in(["regular", "spring_regular"])
            & (flag("scrimmage_play") == True)  # noqa: E712
            & (flag("penalty_no_play") == False)  # noqa: E712
        )
        .collect()
        .rename({"pos_team_id": "team"})
    )
    assert plays.schema["team"] == fbs.schema["team"], (plays.schema["team"], fbs.schema["team"])
    plays = plays.join(fbs, on="team", how="semi")
    n_teams = plays["team"].n_unique()
    for c in ("receiver_player_id", "rusher_player_id"):
        assert plays.schema[c] == pos.schema["player_id"], (c, plays.schema[c], pos.schema["player_id"])
    rec = (
        plays.filter((flag("pass_attempt") == True) & (flag("sack") == False))  # noqa: E712
        .select("team", pl.col("receiver_player_id").alias("player_id"))
        .drop_nulls()
        .join(pos, on="player_id", how="inner")
    )
    rush = (
        plays.filter((flag("rush") == True) & (flag("sack") == False))  # noqa: E712
        .select("team", pl.col("rusher_player_id").alias("player_id"))
        .drop_nulls()
        .join(pos, on="player_id", how="inner")
    )
    return usage_frame(rec, rush), n_teams


def _local(data_dir: Path, name: str, season: int, loader) -> pl.DataFrame:  # noqa: ANN001
    path = data_dir / f"{name}_{season}.parquet"
    return pl.read_parquet(path) if path.exists() else loader([season])


def shipped(data_dir: Path, season: int) -> tuple[str, int, dict[str, float], dict[str, tuple[int, int, float]]]:
    """The season through ``cfb_player_war``'s own steps: its model set, ``n_teams``, the coverage depth it
    ships, and per pool (cut, replacement pool size, the pool's share of the usage)."""
    pbp = _attach_season_type(pl.read_parquet(fetch(data_dir, season)))
    cols = [*W.PBP_COLUMNS, *(["fixed_drive"] if "fixed_drive" in pbp.columns else [])]
    pbp = pbp.select(cols).with_columns(pl.col("season").cast(pl.Int64)).with_row_index("_row")
    prepared = W._prepare(pbp, W._fbs_flags(_local(data_dir, "cfb_schedules", season, load_cfb_schedule)))
    prepared = prepared.filter(pl.col("season") == season)
    model_set = W._supported(season, prepared)[0]
    if model_set == "split":
        prepared = W._derive_air_yac_wpa(prepared)
    if model_set == "qb":
        positions = W._infer_qbs(W._plays(prepared))
    else:
        positions = W._positions_frame(_local(data_dir, "cfb_rosters", season, load_cfb_rosters))
    pass_df, rush_df = W._model_frames(prepared, positions, model_set)
    n = pl.concat([pass_df["posteam"], rush_df["posteam"]]).n_unique()
    depth = W._coverage_depth(pass_df, rush_df, model_set, n)
    tables = _position_tables(pass_df, rush_df, model_set)
    if model_set == "qb":
        pools = {"rec_targets": (tables["REC"], "targets")}
    else:
        wr_te = pl.concat([tables["TE"], tables["WR"].with_columns(pl.col("_order") + tables["TE"].height)])
        pools = {
            "rb_targets": (tables["RB"], "targets"),
            "wr_targets": (tables["WR"], "targets"),
            "te_targets": (tables["TE"], "targets"),
            "rb_rushes": (tables["RB"], "rush_attempts"),
            "wr_te_rushes": (wr_te, "rush_attempts"),
        }
    out = {}
    for k, (tbl, stat) in pools.items():
        cut = round(depth[k] * n)
        ranked = tbl.sort([stat, "_order"], descending=[True, False])[stat]
        out[k] = (cut, tbl.height - cut, float(ranked.slice(cut).sum() / ranked.sum()))
    return model_set, n, depth, out


def kth_profile(usage: pl.DataFrame, positions: tuple[str, ...], stat: str) -> list[float]:
    """Mean share of a team's ``stat`` held by its k-th most-used player at the positions, k = 1..KTH."""
    ranked = (
        usage.filter((pl.col("position").is_in(positions) if positions else pl.lit(True)) & (pl.col(stat) > 0))
        .with_columns((pl.col(stat) / pl.col(f"team_{stat}")).alias("s"))
        .with_columns(pl.col("s").rank("ordinal", descending=True).over("team").alias("k"))
    )
    n_teams = usage["team"].n_unique()
    return [float(ranked.filter(pl.col("k") == k)["s"].sum() / n_teams) for k in range(1, KTH + 1)]


# ---------------------------------------------------------------------------------------------- main
def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-dir", type=Path, default=Path(tempfile.gettempdir()) / "cfb_player_war_pbp")
    args = ap.parse_args()
    args.data_dir.mkdir(parents=True, exist_ok=True)
    _selfcheck()

    # 1. what the NFL multiples mean in usage terms
    p: dict[str, list[float]] = {k: [] for k in KEYS}
    c: dict[str, list[float]] = {k: [] for k in KEYS}
    nfl_prof: dict[str, list[list[float]]] = {k: [] for k in KEYS}
    print("## NFL calibration (nflWAR multiples x 32)\n")
    print("| season | key | cut | cutoff n | pool | coverage p | team share c | replacement share of plays |")
    print("|---|---|---|---|---|---|---|---|")
    for y in NFL_SEASONS:
        u = nfl_usage(y)
        assert u["team"].n_unique() == NFL_TEAMS, u["team"].n_unique()
        for key, (positions, stat) in KEYS.items():
            tbl = player_table(u, positions, stat)
            cut = NFL_DEPTH[key] * NFL_TEAMS
            p[key].append(coverage_at(tbl, cut))
            c[key].append(share_at(tbl, cut))
            nfl_prof[key].append(kth_profile(u, positions, stat))
            e = effect(tbl, cut)
            print(
                f"| {y} | {key} | {cut} | {e['cutoff_n']} | {e['pool']} | {p[key][-1]:.3f} | {c[key][-1]:.4f} "
                f"| {e['repl_share']:.3f} |",
                flush=True,
            )
    p_bar = {k: statistics.fmean(v) for k, v in p.items()}
    c_bar = {k: statistics.fmean(v) for k, v in c.items()}
    print("\n| key | nflWAR depth | p mean (min-max) | c mean (min-max) |\n|---|---|---|---|")
    for k in KEYS:
        print(
            f"| {k} | {NFL_DEPTH[k]} | {p_bar[k]:.3f} ({min(p[k]):.3f}-{max(p[k]):.3f}) "
            f"| {c_bar[k]:.4f} ({min(c[k]):.4f}-{max(c[k]):.4f}) |"
        )

    print("\nshares (3 dp) = " + str({k: round(v, 3) for k, v in p_bar.items()}))
    assert {k: round(v, 3) for k, v in p_bar.items()} == REPLACEMENT_SHARE, "REPLACEMENT_SHARE is stale"

    # 2. what ships: each FBS season's coverage depth, computed by cfb_player_war on its own model frames
    print("\n## FBS shipped depth per season (cfb_player_war._coverage_depth on the season's model frames)\n")
    print("Each cell: depth (= cut / n_teams) / cut / replacement pool / the pool's share of the usage.\n")
    keys = [k for k in KEYS if k != "rec_targets"]
    print("| season | model set | n_teams | " + " | ".join(keys) + " |\n|---|---|---|" + "---|" * len(keys))
    pool_share: dict[str, list[float]] = {k: [] for k in KEYS}
    for y in FBS_SEASONS:
        model_set, n, depth, pools = shipped(args.data_dir, y)
        cells = []
        for k in keys:
            cut, pool, share = pools[k]
            pool_share[k].append(share)
            cells.append(f"{depth[k]:.2f} / {cut} / {pool} / {share:.3f}")
        print(f"| {y} | {model_set} | {n} | " + " | ".join(cells) + " |", flush=True)
    print("\n| season | model set | n_teams | rec_targets |\n|---|---|---|---|")
    for y in QB_SEASONS:
        if not (args.data_dir / f"espn_cfb_pbp_play_by_play_{y}.parquet").exists():
            continue  # qb seasons are reported for the cached ones only (no download for a check table)
        model_set, n, depth, pools = shipped(args.data_dir, y)
        cut, pool, share = pools["rec_targets"]
        pool_share["rec_targets"].append(share)
        print(f"| {y} | {model_set} | {n} | {depth['rec_targets']:.2f} / {cut} / {pool} / {share:.3f} |", flush=True)
    print("\n| key | NFL replacement share of usage (1 - p, mean) | FBS shipped, min-max |\n|---|---|---|")
    for k in KEYS:
        if pool_share[k]:
            print(f"| {k} | {1 - p_bar[k]:.3f} | {min(pool_share[k]):.3f}-{max(pool_share[k]):.3f} |")

    # 3. check rule on this script's own frames: the depth that matches the NFL's team-share cutoff
    print("\n## Check rule: FBS depth at the NFL team-share cutoff c (this script's frames)\n")
    print("| season | n_teams | " + " | ".join(keys) + " |\n|---|---|" + "---|" * len(keys))
    nfl_prof_bar = {k: [statistics.fmean(s[i] for s in nfl_prof[k]) for i in range(KTH)] for k in keys}
    fbs_prof: dict[str, list[list[float]]] = {k: [] for k in keys}
    for y in FBS_SEASONS:
        u, n = fbs_usage(args.data_dir, y)
        cells = []
        for k in keys:
            positions, stat = KEYS[k]
            cells.append(f"{count_at_share(player_table(u, positions, stat), c_bar[k]) / n:.2f}")
            fbs_prof[k].append(kth_profile(u, positions, stat))
        print(f"| {y} | {n} | " + " | ".join(cells) + " |", flush=True)

    # 4. per-team profile: mean share of team usage held by the k-th player at the position
    print("\n## Per-team profile: mean share of the team's total held by its k-th player (NFL / FBS)\n")
    print("| key | " + " | ".join(f"k={k}" for k in range(1, KTH + 1)) + " |\n|---|" + "---|" * KTH)
    for k in keys:
        fb = [statistics.fmean(s[i] for s in fbs_prof[k]) for i in range(KTH)]
        print(f"| {k} | " + " | ".join(f"{a:.3f} / {b:.3f}" for a, b in zip(nfl_prof_bar[k], fb)) + " |")


if __name__ == "__main__":
    main()
