"""Regression trace from the pre-extraction strength solver on 2025 NCAA captures."""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import asdict
import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb import mbb_ncaa_strength as strength

_FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def _captured_teams() -> list[dict]:
    shots = pl.read_parquet(_FIXTURES / "bb_epv" / "mbb_shots_2025.parquet")
    ledger = pl.read_parquet(_FIXTURES / "mbb_adjustment_ledger" / "game_eff_mbb_2025.parquet")
    totals = defaultdict(Counter)
    for game, team, zone, made in shots.select("espn_game_id", "espn_team_id", "shot_zone", "made").iter_rows():
        kind = "2prim" if zone == "rim" else "2pmid" if zone in ("mid", "paint") else "3p"
        row = totals[str(game), str(team)]
        row[kind + "_attempts"] += 1
        row[kind + "_made"] += int(made)

    teams = {}
    for game_row in ledger.iter_rows(named=True):
        game, team, other = game_row["game_id"], game_row["team_id"], game_row["opp_team_id"]
        # Two games in the EPV panel lack the opponent's ESPN id.
        if (game, team) not in totals or (game, other) not in totals:
            continue
        location = "Neutral" if game_row["neutral_site"] else "Home" if game_row["is_home"] else "Away"
        opponent = {
            "oppo_name": other,
            "location_type": location,
            "off_poss": game_row["poss"],
            "def_poss": game_row["poss"],
        }
        for side, team_id in [("off", team), ("def", other)]:
            opponent.update({f"{side}_{key}": value for key, value in totals[game, team_id].items()})
        teams.setdefault(team, {"team_name": team, "opponents": []})["opponents"].append(opponent)
    return list(teams.values())


def test_strength_solver_trace(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the full sequence of maximum changes, ordered teams and every final rating at 28a379e7b09."""
    teams = _captured_teams()
    assert len(teams) == 22 and sum(len(t["opponents"]) for t in teams) == 36
    changes = []
    step = strength._strength_step

    def record_step(*args):
        adjusted, change = step(*args)
        changes.append(change)
        return adjusted, change

    monkeypatch.setattr(strength, "_strength_step", record_step)
    result = strength.build_strength_adjusted_stats(teams)
    # This sparse early-season panel reaches the iteration cap.
    assert len(changes) == 100 and changes[-1] > strength.TOLERANCE
    assert [team.team_name for team in result.teams] == [team["team_name"] for team in teams]
    payload = json.dumps([changes, asdict(result)], sort_keys=True, allow_nan=False).encode()
    assert hashlib.sha256(payload).hexdigest() == "ba8ad49b6ed9d28d93f32adad250e903bbf4b46258be29028feb1b3a274dd412"
