"""Stage 0 of the play-text audit: parse the raw ESPN games on disk with the checked-out sdv-py.

The committed season parquet carries whatever parser version built it. To measure the parser in this
checkout, this stage runs ``CFBPlayProcess`` over the raw game JSON offline (no network: persisted
odds, rosters and participants only) and writes ``play_by_play_<season>.parquet`` files holding the
columns the audit reads. Point ``extract.py --pbp`` at the output. It never writes to a data repo.

    python tools/play_text_audit/reparse.py --raw <cfbfastR-cfb-raw/cfb> --out <dir> [--every 5]
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback
import warnings
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

# One thread per worker process: the pool is the parallelism. Set before polars and xgboost load, and
# inherited by the spawned workers.
for _var in ("POLARS_MAX_THREADS", "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ.setdefault(_var, "1")

import polars as pl  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import extract  # noqa: E402

KEEP = [
    *extract.KEEP,
    *extract.TEAM_COLS,
    *extract.PARSER_COLS,
    "drive.id",
    "scoringPlay",
    "penalty_offset",
    "pos_fumble_lost",
    "def_fumble_lost",
]


def _read(path: Path, default: object) -> object:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def parse_game(raw_dir: str, game_id: int) -> tuple[int, list[dict], str]:
    """One game's play rows (audit columns only), or the error text."""
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    warnings.simplefilter("ignore")  # the default-odds notice, once per game
    root = Path(raw_dir)
    try:
        betting = _read(root / f"betting/json/{game_id}.json", {})
        keys = ("gameSpread", "overUnder", "homeFavorite", "gameSpreadAvailable")
        odds = {k: betting.get(k) for k in keys} if isinstance(betting, dict) else {}
        # Any fixed odds do: spreads feed EPA and WPA, never the text reads this audit measures.
        if any(v is None for v in odds.values()) or not odds:
            odds = {"gameSpread": 2.5, "overUnder": 55.5, "homeFavorite": True, "gameSpreadAvailable": False}
        proc = CFBPlayProcess(
            gameId=game_id,
            path_to_json=str(root / "json/raw"),
            odds_override=odds,
            game_roster=_read(root / f"game_rosters/json/{game_id}.json", []),
            participants=_read(root / f"play_participants/json/{game_id}.json", []),
        )
        proc.join_participants = False
        proc.cfb_pbp_disk()
        # The audit reads no box score or decision surface; leaving them out halves the run.
        proc.create_box_score = lambda _: {}
        plays = proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False).get("plays") or []
        return game_id, [{c: p.get(c) for c in KEEP} for p in plays], ""
    except Exception:  # noqa: BLE001 -- one bad game is a finding, not a stop
        return game_id, [], traceback.format_exc(limit=-3)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--raw", required=True, help="cfbfastR-cfb-raw/cfb")
    ap.add_argument("--out", required=True)
    ap.add_argument("--games", required=True, help="cfb/pbp/parquet directory: the games to parse, by season")
    ap.add_argument("--seasons", default="2004-2026")
    ap.add_argument("--every", type=int, default=1, help="keep every Nth game of a season, by game id")
    ap.add_argument("--workers", type=int, default=12)
    a = ap.parse_args(argv)
    lo, hi = (int(x) for x in a.seasons.split("-"))
    os.makedirs(a.out, exist_ok=True)
    games = (
        pl.scan_parquet(
            sorted(Path(a.games).glob("play_by_play_*.parquet")), missing_columns="insert", extra_columns="ignore"
        )
        .select(pl.col("season").cast(pl.Int64), pl.col("game_id").cast(pl.Int64))
        .unique()
        .collect()
        .filter(pl.col("season").is_between(lo, hi))
        .sort("season", "game_id")
    )
    have = {int(p.stem) for p in Path(a.raw, "json/raw").glob("*.json") if p.stem.isdigit()}
    errors: list[dict] = []
    with ProcessPoolExecutor(a.workers) as pool:
        for (season,), g in games.group_by("season", maintain_order=True):
            path = os.path.join(a.out, f"play_by_play_{season}.parquet")
            if os.path.exists(path):
                continue
            ids = [i for i in g["game_id"].to_list() if i in have][:: a.every]
            t0, rows = time.time(), []
            for gid, plays, err in pool.map(parse_game, [a.raw] * len(ids), ids, chunksize=4):
                rows += [{**p, "season": season, "game_id": gid} for p in plays]
                if err or not plays:
                    errors.append({"season": season, "game_id": gid, "error": err or "no plays"})
            if rows:
                pl.DataFrame(rows, infer_schema_length=None, strict=False).write_parquet(path)
            print(f"{season}: {len(ids):,} games, {len(rows):,} plays, {time.time() - t0:.0f}s", flush=True)
            pl.DataFrame(errors, schema={"season": pl.Int64, "game_id": pl.Int64, "error": pl.String}).write_parquet(
                os.path.join(a.out, "errors.parquet")
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
