"""Offline football captures shared by the per-game and pre-merge tests."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

FIXTURES = Path(__file__).resolve().parents[1]


def load_summary(rel: str) -> dict:
    path = FIXTURES / rel
    return json.loads(gzip.decompress(path.read_bytes())) if path.suffix == ".gz" else json.loads(path.read_text())


def process_game(league: str, game_id: int, rel: str):
    """Run the real processor offline and return the processor and its game with validation."""
    if league == "nfl":
        import sportsdataverse.nfl.nfl_pbp as mod

        cls, fetch = mod.NFLPlayProcess, "espn_nfl_pbp"
    else:
        import sportsdataverse.cfb.cfb_pbp as mod

        cls, fetch = mod.CFBPlayProcess, "espn_cfb_pbp"

    def _boom(*a, **k):
        raise AssertionError("network call on the offline path")

    # Contract tests also use this outside tests/validation's autouse fixture.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(mod, "download", _boom)
        proc = cls(gameId=game_id, join_participants=False)
        getattr(proc, fetch)(summary=load_summary(rel))
        game = proc.run_processing_pipeline(validate=True)
        return proc, game


def ncaa_frame() -> pl.DataFrame:
    """A real stats.ncaa.org game mapped to cfbfastR names, from a committed page. 0 network."""
    from sportsdataverse.cfb import to_cfbfastr
    from sportsdataverse.cfb.cfb_ncaa_box import (
        parse_cfb_ncaa_drives,
        parse_cfb_ncaa_linescore,
        parse_cfb_ncaa_scoring_summary,
    )
    from sportsdataverse.cfb.cfb_ncaa_pbp import parse_cfb_ncaa_drive_titles, parse_cfb_ncaa_pbp

    fix = FIXTURES / "fixtures" / "cfb_ncaa"
    pbp_html = (fix / "mfb_play_by_play_6386512.html").read_text(encoding="utf-8")
    box_html = (fix / "mfb_box_score_6386512.html").read_text(encoding="utf-8")
    drives = parse_cfb_ncaa_drives((fix / "mfb_drives_6386512.html").read_text(encoding="utf-8"), contest_id="6386512")
    return to_cfbfastr(
        parse_cfb_ncaa_pbp(pbp_html, contest_id="6386512"),
        season=2025,
        drives=drives,
        linescore=parse_cfb_ncaa_linescore(box_html, contest_id="6386512"),
        drive_titles=parse_cfb_ncaa_drive_titles(pbp_html),
        ot_drives=drives,
        scoring_summary=parse_cfb_ncaa_scoring_summary(box_html, contest_id="6386512"),
    )
