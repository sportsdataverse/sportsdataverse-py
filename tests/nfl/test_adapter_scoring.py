"""Compare the same scoring sequence across the three alternate feeds and ESPN."""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from unittest.mock import patch

from sportsdataverse.nfl.cbs_pbp.to_espn_summary import _cbs_nfl_to_espn_summary
from sportsdataverse.nfl.shield_pbp.build import build_pbp
from sportsdataverse.nfl.shield_pbp.to_espn_summary import shield_to_espn_summary
from sportsdataverse.nfl.yahoo_pbp.to_espn_summary import _yahoo_to_espn_summary

_FIX = Path(__file__).resolve().parent / "fixtures"


def _load(path: Path) -> dict:
    with gzip.open(path, "rt", encoding="utf8") as stream:
        return json.load(stream)


def _scoring_steps(summary: dict) -> list[tuple]:
    return [
        (
            play["period"]["number"],
            play["type"]["text"],
            play["homeScore"],
            play["awayScore"],
            (play.get("pointAfterAttempt") or {}).get("value"),
        )
        for drive in summary["drives"]["previous"]
        for play in drive["plays"]
        if play.get("scoringPlay")
    ]


def test_cle_jax_scoring_and_folded_tries_match_espn_across_feeds() -> None:
    """Compare every score change without invoking the downstream play processor."""
    espn = json.loads((_FIX / "summary_401872922.json").read_text(encoding="utf8"))
    header = espn["header"]
    teams = {club["homeAway"]: club["team"]["id"] for club in header["competitions"][0]["competitors"]}
    row = {
        "espn_event_id": header["id"],
        "home_espn_team_id": teams["home"],
        "away_espn_team_id": teams["away"],
        "season": header["season"]["year"],
    }
    expected = _scoring_steps(espn)
    assert len(expected) == 8
    assert sum(step[-1] == 1 for step in expected) == 5

    cbs = _load(_FIX / "nfl_cbs" / "2026_01_CLE_JAX.json.gz")
    for chart in (cbs["drives"]["drives"], None):
        summary, _ = _cbs_nfl_to_espn_summary(cbs["plays"]["plays"], chart, cbs["scoreboard"]["scoreboard"], row)
        assert _scoring_steps(summary) == expected
    yahoo = _load(_FIX / "yahoo_nfl" / "nfl.g.20260913030.json.gz")
    summary, _ = _yahoo_to_espn_summary(yahoo, row)
    assert _scoring_steps(summary) == expected
    shield = _load(_FIX.parents[1] / "fixtures" / "nfl_shield" / "2026_01_CLE_JAX.json.gz")
    # Scoring needs the recorded plays, not roof or betting data from a schedule.
    with patch("sportsdataverse.nfl.shield_pbp.live._schedule_context") as schedule:
        summary, _ = shield_to_espn_summary(shield, row, parsed=build_pbp(shield))
        schedule.assert_not_called()
    assert _scoring_steps(summary) == expected
