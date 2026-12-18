"""Rebuild the bundled third-down conversion curves (``load_third_down_curve``) from season play tables.

The label is the library's own, recomputed here from each play's columns, so tables built before a change to
``first_down_created`` give the same curve as tables built after it. Preseason games are left out. Run from the repo root::

    uv run python tools/fit_third_down_curves.py --league nfl --pbp-dir <dir> --seasons 2015-2025 \
        --out sportsdataverse/nfl/models/nfl_third_down_conversion.parquet

``--pbp-dir`` holds ``play_by_play_<season>.parquet``, the ``espn_nfl_pbp`` / ``espn_cfb_pbp`` release assets. A
``.meta.json`` beside the curve records its seasons, plays, inputs (sha256) and versions. ``--check`` writes nothing:
it refits and exits 1 when the bundled file differs. Every run prints how far each season sits from a curve fitted
without it, at 1-3, 4-7 and 8 or more yards to go.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sportsdataverse.cfb import CFBPlayProcess
from sportsdataverse.football.box import _first_down_created
from sportsdataverse.football.usage_box import _standing_scrimmage, _third_downs, fit_third_down_curve
from sportsdataverse.nfl import NFLPlayProcess
from sportsdataverse.nfl.nfl_pbp import _nfl_first_down_created, _nfl_penalty_first_down

LABEL = (
    "third-down scrimmage plays that stood, regular season and playoffs; converted = first_down_created, or a touchdown "
    "by the offense"
)
FLAGS = (
    *("pass", "rush", "td_play", "offense_score_play", "change_of_pos_team", "kickoff_play", "punt", "turnover_vec"),
    *("downs_turnover", "scoring_play", "penalty_1st_conv", "penalty_declined", "penalty_offset", "penalty_no_play"),
    *("penalty_negated_play", "penalty_flag", "touchdown", "defense_score_play", "scrimmage_play"),
)
NUMBERS = (
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "end.down",
    "statYardage",
    "yds_receiving",
    "yds_rushed",
)
TEXTS = ("type.text", "text", "penalty_enforcement", "drive.id")
BANDS = {"1-3": (1, 3), "4-7": (4, 7), "8+": (8, 99)}


def relabel(game: pl.DataFrame, league: str) -> pl.DataFrame:
    """One game's plays with ``first_down_created`` as the processor sets it today."""
    nfl = league == "nfl"
    proc = (NFLPlayProcess if nfl else CFBPlayProcess)(gameId=1)
    if nfl:
        game = game.with_columns(penalty_1st_conv=_nfl_penalty_first_down())
    out = getattr(proc, f"_{type(proc).__name__}__add_series_data")(game)
    return out.with_columns(first_down_created=_nfl_first_down_created() if nfl else _first_down_created())


def load_season(path: Path, league: str) -> pl.DataFrame:
    """The season's plays, preseason left out, relabeled."""
    have = pl.read_parquet_schema(path)

    def typed(names: tuple[str, ...], dtype: type[pl.DataType]) -> list[pl.Expr]:
        return [(pl.col(n) if n in have else pl.lit(None)).cast(dtype, strict=False).alias(n) for n in names]

    season_type = pl.col("season_type").cast(pl.String)  # 1 is the NFL's preseason; college writes words
    plays = (
        pl.scan_parquet(path)
        .filter(~season_type.is_in(["1", "preseason"]).fill_null(False), pl.col("pos_team_id").is_not_null())
        .select(
            pl.col("game_id").cast(pl.Int64),
            pl.col("half").cast(pl.Int64, strict=False),
            pl.col("penalized_team").cast(pl.Int64, strict=False),
            pos_team=pl.col("pos_team_id").cast(pl.Int64),
            def_pos_team=pl.col("def_pos_team_id").cast(pl.Int64),
            *typed(FLAGS, pl.Boolean),
            *typed(NUMBERS, pl.Float64),
            *typed(TEXTS, pl.String),
        )
        .collect()
    )
    return pl.concat(relabel(g, league) for g in plays.partition_by("game_id", maintain_order=True))


def misses(plays: dict[int, pl.DataFrame], season: int) -> dict[str, float]:
    """Actual minus expected conversion of ``season``, in points by band, from a curve fitted on the other seasons."""
    others = [p for s, p in plays.items() if s != season]
    third = _third_downs(_standing_scrimmage(plays[season])).join(
        fit_third_down_curve(pl.concat(others)).select(td_distance="distance", rate="rate"), on="td_distance"
    )
    band = {b: third.filter(pl.col("td_distance").is_between(*ends)) for b, ends in BANDS.items()}
    return {b: round(100 * (t["converted"].mean() - t["rate"].mean()), 2) for b, t in band.items()}


def sidecar(args: argparse.Namespace, files: dict[int, Path], counts: dict[int, int]) -> dict:
    """What the curve was fitted on."""
    head = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
    return {
        "league": args.league,
        "label": LABEL,
        "seasons": list(files),
        "n": int(sum(counts.values())),
        "n_by_season": counts,
        "data": args.data,
        "sha256": {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in files.values()},
        "code_commit": head,
        "versions": {p: version(p) for p in ("polars", "scipy")},
        **({"accepted": args.accepted} if args.accepted else {}),
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--league", choices=("cfb", "nfl"), required=True)
    ap.add_argument("--pbp-dir", type=Path, required=True)
    ap.add_argument("--seasons", required=True, help="first-last, e.g. 2015-2025")
    ap.add_argument("--out", type=Path, required=True, help="the bundled file to write, or to check")
    ap.add_argument("--data", default="", help="where the tables came from (release date or data-repo commit)")
    ap.add_argument("--accepted", default="", help="a known miss to record beside the fit")
    ap.add_argument("--check", action="store_true", help="refit and compare with --out; write nothing")
    args = ap.parse_args()

    first, last = (int(s) for s in args.seasons.split("-"))
    files = {s: args.pbp_dir / f"play_by_play_{s}.parquet" for s in range(first, last + 1)}
    plays = {s: load_season(f, args.league) for s, f in files.items()}
    curve = fit_third_down_curve(pl.concat(plays.values()))
    counts = {s: _third_downs(_standing_scrimmage(p)).height for s, p in plays.items()}

    print("season  third downs  " + "  ".join(f"{b:>6}" for b in BANDS))
    for s in plays:
        print(f"{s}  {counts[s]:>11}  " + "  ".join(f"{v:+6.2f}" for v in misses(plays, s).values()))
    if args.out.exists():
        both = curve.join(pl.read_parquet(args.out), on="distance", suffix="_bundled")
        gap = float((both["rate"] - both["rate_bundled"]).abs().max())
        print(f"largest difference from {args.out.name}: {100 * gap:.2f} points")
        if args.check:
            return int(gap > 1e-9)
    elif args.check:
        sys.exit(f"{args.out} doesn't exist")
    curve.write_parquet(args.out)
    meta = json.dumps(sidecar(args, files, counts), indent=1) + "\n"
    args.out.with_suffix(".meta.json").write_text(meta, encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
