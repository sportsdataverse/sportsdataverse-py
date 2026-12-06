"""``enhanced_pbp_from_payload`` on a 2000-01 payload whose ``actionType`` is padded (fixture README)."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl

from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_possessions import build_possessions

PAYLOAD = Path(__file__).parents[1] / "fixtures" / "nba_v3_padded" / "0020000376.json"


def test_padded_action_types_classify_and_build_possessions() -> None:
    payload = json.loads(PAYLOAD.read_text())
    assert payload["game"]["actions"][1]["actionType"] == "Jump Ball" + " " * 31  # as captured
    pbp = enhanced_pbp_from_payload(payload)
    assert (pbp["action_type"] == pbp["action_type"].str.strip_chars()).all()
    assert (pbp["sub_type"] == pbp["sub_type"].str.strip_chars()).all()
    counts = dict(pbp["event_type"].value_counts().rows())
    assert (counts["made_shot"], counts["missed_shot"], counts["foul"], counts["turnover"]) == (65, 109, 28, 26)
    # only the empty-actionType companion rows (steals, blocks) stay "other", as in an unpadded game
    assert set(pbp.filter(pl.col("event_type") == "other")["action_type"]) == {""}
    assert build_possessions(pbp).height == 177  # 4 (one per period) before the strip
