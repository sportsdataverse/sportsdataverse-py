"""Real recovery clauses, roster matches and fumbles from the published CFB plays."""

import json
from pathlib import Path

import polars as pl

from sportsdataverse.cfb import cfb_pbp as pbp

FIX = Path(__file__).parent / "fixtures"


def test_penalty_belongs_to_the_school_after_the_recovery():
    rows = json.loads((FIX / "recovery_penalties.json").read_text(encoding="utf8"))
    assert len(rows) == 10
    for row in rows:
        assert pbp._parse_penalty_team_side(row) == row["foul"], row["id"]
        assert pbp._parse_recovery_sides({**row, "_clean_text": row["text"]}) == [
            "away" if row["foul"] == "home" else "home"
        ], row["id"]


def test_compound_surname_survives_fumble_capture():
    rows = pl.read_json(FIX / "de_laura_fumbles.json")
    assert (
        rows.select(pbp._fumbler_name(pl.col("text"), pl.col("fumble_player_name"))).to_series().to_list()
        == ["Jayden de Laura"] * rows.height
    )


def test_recovery_stops_before_the_second_rendering_of_a_pass():
    captured = pl.read_csv(FIX / "fumble_recoverers.csv")
    # The school detector uses all spots within one game. Keep these games separate.
    for play in captured.iter_slices(1):
        out = (
            play.with_columns(fumble_recovered_player=pbp._fumble_recovery_name_expr())
            .select(pbp._strip_presentational_tokens(pbp._recovery_name()))
            .item()
        )
        assert out == play["expected"][0], play["id_play"][0]
