"""Check captured NCAA batting and runner evidence, including damaged copies of the same plays."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.checks import boxscore_parity_sources as src

FIX = Path(__file__).parent / "fixtures"


@pytest.fixture
def batting():
    # Official 2026 lines for 6483582 from ncaa_baseball_player_stats (8ef5257a2a41).
    return pl.read_parquet(FIX / "ncaa_baseball_names/player_stats.parquet")


@pytest.mark.parametrize("invalid", ["45.5", "45?", "45/46", "45e1", "-45", "9" * 50])
def test_ambiguous_at_bats_leave_other_official_counts_intact(batting, invalid):
    troy = pl.col("name") == "Troy"
    changed = batting.with_columns(ab=pl.when(troy).then(pl.lit(invalid)).otherwise("ab"))
    team, _ = src.ncaa_baseball_official_box(changed)
    assert team.filter(team_id="Troy").select("ab", "h").row(0) == (None, 16)
    assert team.filter(team_id="New Orleans")["ab"].item() == 41


def test_duplicate_totals_do_not_remove_the_players_and_conflicting_schools_cannot_borrow_them(batting):
    original, players = src.ncaa_baseball_official_box(batting)
    repeat = batting.filter(category="batting", name="New Orleans")
    team, again = src.ncaa_baseball_official_box(pl.concat([batting, repeat]))
    assert team.height == original.height + 1  # Remains visible to the repeated-row audit.
    assert players.sort("team_id", "player_id").equals(again.sort("team_id", "player_id"))
    conflict = repeat.with_columns(name=pl.lit("LSU New Orleans"))
    _, unambiguous = src.ncaa_baseball_official_box(pl.concat([batting, conflict]))
    assert unambiguous.height == players.filter(team_id="Troy").height > 0
    assert set(unambiguous["team_id"]) == {"Troy"}


def test_whitespace_is_not_a_sacrifice():
    plays = pl.read_parquet(FIX / "ncaa_baseball_names/pbp.parquet")
    team, _ = src.ncaa_baseball_box(plays.with_columns(sac_type=pl.lit(" ")))
    assert team.sort("team_id").select("ab", "sf", "sh").rows() == [(41, 0, 0), (45, 0, 0)]


@pytest.mark.parametrize("extra", ["", "; Newman, Kruise stole third base", "3a Newman,Kruise stole third base"])
def test_secondary_runner_credit_survives_spacing_and_identical_clause_retries(extra):
    # The 2026 official batting box for 6486554 credits one steal apiece.
    rows = json.loads((FIX / "ncaa_secondary_runners.json").read_bytes())
    plays = pl.DataFrame(rows, schema_overrides={"sac_type": pl.String, "scoring_runners": pl.List(pl.String)})
    plays = plays.filter(contest_id="6486554")
    label = pl.col("description").str.replace("Newman,Kruise stole", "Newman, Kruise stole")
    replay = pl.concat_str(label, pl.lit(extra))
    description = pl.when(pl.col("play_type") == "stolen_base").then(replay).otherwise(label)
    team, player = src.ncaa_baseball_box(plays.with_columns(description=description))
    assert team["sb"].item() == 2
    assert player.filter(player_id="newman")["sb"].item() == player.filter(player_id="rogers")["sb"].item() == 1
