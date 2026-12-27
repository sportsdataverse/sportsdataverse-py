"""Published NCAA PBP, ESPN PBP and ESPN roster projections from the same games."""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb.cfb_ncaa_tackles import _matching_clock, _supplement_tackles, _unique
from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess, _norm_player_name


def _game(index):
    fixture = Path(__file__).parent / "fixtures" / "ncaa_tackle_pairs.json"
    game = json.loads(fixture.read_text(encoding="utf8"))[index]
    plays = pl.DataFrame(game["espn"])
    plays = plays.cast({c: pl.Int64 if c.endswith("_id") else pl.String for c in plays.columns if "tackle" in c})
    roster = CFBPlayProcess._CFBPlayProcess__roster_records(game["roster"])
    return plays, pl.DataFrame(game["ncaa"]), roster


def test_bowling_green_indiana_matches_unique_defenders_even_without_ncaa_clock():
    plays, ncaa, roster = _game(0)
    out = _supplement_tackles(plays, ncaa, roster, _norm_player_name)
    assert out.schema == plays.schema
    assert out.select(pl.exclude("^.*tackle.*$")).equals(plays.select(pl.exclude("^.*tackle.*$")))
    assert out["solo_tackle_1_player_name"].to_list() == ["David Cooper", None, None]
    assert out["solo_tackle_1_player_id"].to_list() == [530692, None, None]
    assert out["assist_tackle_1_player_id"].to_list() == [None, 513020, 513022]
    assert out["assist_tackle_2_player_id"].to_list() == [None, 553459, 513029]
    # Hunter and Murphy brought down Gehrig Dieter for a loss of three on the reception.
    assert out["tackle_for_loss_1_player_id"].to_list() == [None, None, 513022]
    assert out["tackle_for_loss_2_player_id"].to_list() == [None, None, 513029]
    assert _supplement_tackles(out, ncaa, roster, _norm_player_name).equals(out)
    assert _supplement_tackles(plays, ncaa, [], _norm_player_name).equals(plays)


def test_existing_espn_participants_win_and_wrong_game_is_rejected():
    plays, ncaa, roster = _game(1)
    assert plays["assist_tackle_1_player_id"].item() == 4360491
    assert _supplement_tackles(plays, ncaa, roster, _norm_player_name).equals(plays)
    with pytest.raises(ValueError, match="same ESPN game"):
        _supplement_tackles(plays, _game(0)[1], roster, _norm_player_name)


def test_auburn_repeated_carries_cannot_be_joined_by_situation():
    plays, ncaa, _ = _game(2)
    assert not _unique(plays.to_dicts(), True)
    assert not _unique(ncaa.to_dicts(), False)


def test_padded_minutes_agree_but_distinct_clocks_do_not():
    plays, ncaa, roster = _game(3)  # 401520251, Florida vs Charlotte
    assert (ncaa["clock"].item(), plays["clock.displayValue"].item()) == ("05:49", "5:49")
    out = _supplement_tackles(plays, ncaa, roster, _norm_player_name)
    assert out["solo_tackle_1_player_id"].item() == 4687513
    plays, ncaa, _ = _game(2)  # Auburn, 10:17 vs 10:14
    assert not _matching_clock(ncaa["clock"][0], plays["clock.displayValue"][0])
