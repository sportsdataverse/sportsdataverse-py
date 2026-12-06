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


def test_the_v3_to_v2_adapter_classifies_the_padded_game() -> None:
    from sportsdataverse.nba.nba_v3_v2_adapter import nba_v3_to_v2_pbp

    v2 = nba_v3_to_v2_pbp(json.loads(PAYLOAD.read_text()), {})
    counts = dict(v2["event_type"].value_counts().rows())
    assert "0" not in counts  # 397 of its 405 rows were "0" before the strip
    assert (counts["1"], counts["2"], counts["6"], counts["5"]) == (65, 109, 28, 26)
