"""Re-record the NCAA EP/WP parity fixtures (see README.md). Not run by the test suite.

Usage (from the repo root; needs a local ncaa-mfb-football-raw checkout and ESPN access)::

    uv run python tests/cfb/fixtures/ncaa_ep_wp/record_fixtures.py <path-to-ncaa-mfb-football-raw>
"""

from __future__ import annotations

import gzip
import json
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
    # every file is written to a staging folder first and replaces the committed set only once
    # both sources (the NCAA payloads and ESPN) are in; the committed files are backed up first
    # and put back if any copy fails, so a failure leaves the old set, not a mixed one
    with tempfile.TemporaryDirectory() as tmp:
        stage, backup = Path(tmp) / "stage", Path(tmp) / "backup"
        stage.mkdir()
        backup.mkdir()
        _record(raw, stage)
        names = [f.name for f in stage.iterdir()]
        old = [n for n in names if (HERE / n).exists()]
        for n in old:
            shutil.copyfile(HERE / n, backup / n)
        try:
            for n in names:
                shutil.copyfile(stage / n, HERE / n)
        except BaseException:
            for n in names:
                if n in old:
                    shutil.copyfile(backup / n, HERE / n)
                else:
                    (HERE / n).unlink(missing_ok=True)
            raise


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
