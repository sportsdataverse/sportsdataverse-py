"""Re-record the NCAA EP/WP parity fixtures (see README.md). Not run by the test suite.

Usage (from the repo root; needs a local ncaa-mfb-football-raw checkout and ESPN access)::

    uv run python tests/cfb/fixtures/ncaa_ep_wp/record_fixtures.py <path-to-ncaa-mfb-football-raw>
"""

from __future__ import annotations

import gzip
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

import polars as pl

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

HERE = Path(__file__).parent
#: (stats.ncaa.org contest id, season, ESPN game id)
GAMES = [
    (5336664, 2024, 401628449),
    (5336767, 2024, 401628538),
    (1735311, 2019, 401112223),
    (1735920, 2019, 401112224),
]
#: NCAA payload only, for the rule tests (not in the ESPN reference): 5336765 has two onside kicks the kicking
#: team recovers; 689482 (2013, five overtimes) prints its OT snaps and titles its OT drives "0 - 0".
PAYLOAD_ONLY = [5336765, 689482]
PAYLOAD_KEYS = (
    "contest_id",
    "season",
    "espn_game_id",
    "pbp",
    "drives",
    "linescore",
    "drive_titles",
    "scoring_summary",
)
ESPN_COLS = {
    "period.number": "period",
    "clock.minutes": "clock_minutes",
    "clock.seconds": "clock_seconds",
    "start.is_home": "is_home",
    "start.down": "down",
    "start.distance": "distance",
    "start.yardsToEndzone": "yards_to_goal",
    "type.text": "play_type",
    "kickoff_play": "kickoff_play",
    "EP_start": "ep_before",
    "EP_end": "ep_after",
    "EPA": "EPA",
    "wp_before_naive": "wp_before",
    "wp_after_naive": "wp_after",
    "wpa_naive": "wpa",
}


def _payload(raw: Path, cid: int, out: Path) -> None:
    with gzip.open(raw / "mfb" / "json" / f"{cid}.json.gz", "rt", encoding="utf-8") as fh:
        payload = json.load(fh)
    keep = {k: payload.get(k) for k in PAYLOAD_KEYS}
    with gzip.open(out / f"ncaa_{cid}.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(keep, fh, separators=(",", ":"))


def main(raw: Path) -> None:
    # every file is written to a staging folder inside this one, then published by rename once
    # both sources (the NCAA payloads and ESPN) are in. Each committed file is renamed into a
    # backup folder first; a failure renames the backups back, so it leaves the old set, not a
    # mixed one. If that rollback fails too, the staging folder (with the backups) is kept.
    tmp = Path(tempfile.mkdtemp(dir=HERE, prefix=".record-"))
    stage, backup = tmp / "stage", tmp / "backup"
    stage.mkdir()
    backup.mkdir()
    try:
        _record(raw, stage)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    moved: list[str] = []
    try:
        for f in sorted(stage.iterdir()):
            if (HERE / f.name).exists():
                os.replace(HERE / f.name, backup / f.name)
            moved.append(f.name)  # only once its backup, if any, is in place
            os.replace(f, HERE / f.name)
    except BaseException:
        for n in moved:
            if (backup / n).exists():
                os.replace(backup / n, HERE / n)
            else:  # it was new
                (HERE / n).unlink(missing_ok=True)
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    shutil.rmtree(tmp, ignore_errors=True)


def _record(raw: Path, stage: Path) -> None:
    for cid in PAYLOAD_ONLY:
        _payload(raw, cid, stage)
    frames = []
    for cid, _season, gid in GAMES:
        _payload(raw, cid, stage)
        proc = CFBPlayProcess(gameId=gid)
        proc.espn_cfb_pbp()
        proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
        plays = proc.plays_frame
        frames.append(
            plays.select(list(ESPN_COLS)).rename(ESPN_COLS).with_columns(espn_game_id=pl.lit(gid, dtype=pl.Int64))
        )
    pl.concat(frames).write_parquet(stage / "espn_reference.parquet")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
