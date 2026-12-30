"""Replay game and team identity from the NCAA, Fox and ESPN captures."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl

from sportsdataverse.cfb._ncaa_game import _official_final
from sportsdataverse.cfb.cfb_crosswalk import _merge_teams, _norm_team
from sportsdataverse.cfb.cfb_pbp_fox import _period_num

FIX = Path(__file__).parent / "fixtures"


def test_consistent_finals_and_distinct_overtimes():
    raw = json.loads(gzip.decompress((FIX / "ncaa_ep_wp/ncaa_1735311.json.gz").read_bytes()))
    scores = pl.DataFrame(raw["linescore"])
    teams = scores["team"].unique().to_list()
    assert _official_final(scores, teams) == {"Michigan": 24, "Army West Point": 21}
    # Exercise the overtime labels independently of Fox's regulation-only captures.
    overtime = scores["period"].unique(maintain_order=True).to_list()[4:]
    assert [_period_num(label) for label in overtime] == [5, 6]
    conflict = scores.with_columns(
        pl.when(pl.int_range(pl.len()) == 0).then(pl.col("final").max()).otherwise("final").alias("final")
    )
    assert _official_final(conflict, teams) == {}


def test_two_miami_records_cannot_share_an_unqualified_name():
    raw = json.loads((FIX / "fox/fox_cfb_segment_2025_bowls.json").read_text(encoding="utf-8"))
    teams = {
        t["uri"].split("/")[-1]: t["longName"]
        for s in raw["sectionList"]
        for e in s.get("events") or []
        for t in (e["upperTeam"], e["lowerTeam"])
        if t["longName"].startswith("Miami")
    }
    assert teams == {"11": "Miami (FL)", "69": "Miami (OH)"}
    labels = json.loads((FIX.parent.parent / "fixtures/cfb/team_codes.json").read_text(encoding="utf-8"))
    name = next(row["home"][1] for row in labels if row["home"][0] == "MIA")
    espn = [{"name": name, "norm_key": _norm_team(name)}]
    fox = [{"name": v, "team_id": k, "norm_key": _norm_team(v.split(" (")[0])} for k, v in teams.items()]
    for order in (fox, list(reversed(fox))):
        rows = _merge_teams(espn, order, [])
        assert rows[0]["matched_sources"] == "espn" and rows[0]["fox_team_id"] is None
        assert {row["fox_team_id"] for row in rows[1:]} == set(teams)
