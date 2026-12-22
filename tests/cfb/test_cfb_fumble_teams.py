"""Who fumbled on a kickoff return, and the 2004 names with a team tag, on real ESPN captures."""

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

# no spread in half of these captures, and one is filed out of order; nothing here depends on either
pytestmark = [
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning"),
    pytest.mark.filterwarnings("ignore::sportsdataverse.errors.PlayOrderWarning"),
]

FIX = Path(__file__).parent / "fixtures" / "fumbles"


def _summary(game_id: int) -> dict:
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _parse(game_id: int, summary: dict) -> CFBPlayProcess:
    game = CFBPlayProcess(gameId=game_id, join_participants=False)
    game.espn_cfb_pbp(summary=summary)
    game.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return game


@lru_cache(maxsize=None)
def _game(game_id: int) -> CFBPlayProcess:
    return _parse(game_id, _summary(game_id))


def _play(plays: pl.DataFrame, play_id: int) -> dict:
    return plays.filter(pl.col("id").cast(pl.Int64) == play_id).row(0, named=True)


def _turnovers(game_id: int) -> dict:
    """ESPN's count and the play-by-play's, by team."""
    game = _game(game_id)
    box = game.create_box_score(game.plays_frame)["turnover"]
    return {int(team["pos_team"]): (team["fumbles_lost"], team["fumbles_lost_pbp"]) for team in box}


# --- kickoff returns ESPN types as fumbles or penalties ---------------------------------------------

OKLAHOMA_STATE, YOUNGSTOWN_STATE = 197, 2754


def test_a_returner_who_recovers_his_own_fumble_costs_nobody():
    """401756940 (Oklahoma State-Kansas 2025): the kicker's team, Kansas, was charged."""
    play = _play(_game(401756940).plays_frame, 401756940394)
    assert play["fumbling_team"] == OKLAHOMA_STATE
    assert not play["fumble_lost"] and not play["is_turnover"] and play["turnover_team"] is None
    assert all(espn == counted for espn, counted in _turnovers(401756940).values())


@pytest.mark.parametrize("game_id", [401767513, 401869966], ids=["actual-return", "kick-appended-to-run"])
def test_return_attribution_without_scrimmage_flags(monkeypatch, game_id):
    """Compare complete games with and without each optional flag at the attribution boundary."""
    original = CFBPlayProcess._CFBPlayProcess__add_attribution_cols
    checked = []

    def check_projection(self, play_df):
        full = original(self, play_df)
        for missing in (["rush"], ["pass"], ["rush", "pass"]):
            reduced = original(self, play_df.drop(missing))
            assert_frame_equal(reduced, full.drop(missing), check_exact=True)
        checked.append(play_df.height)
        return full

    monkeypatch.setattr(CFBPlayProcess, "_CFBPlayProcess__add_attribution_cols", check_projection)
    _parse(game_id, _summary(game_id))
    assert checked and all(checked)


def test_attribution_preserves_repeated_plays_in_input_order(monkeypatch):
    """Repeated slices of a real game must carry their original credits with them."""
    game_id = 401767513
    original = CFBPlayProcess._CFBPlayProcess__add_attribution_cols
    checked = []

    def check_repeated_rows(self, play_df):
        full = original(self, play_df)
        assert full.height == play_df.height
        assert full["id"].equals(play_df["id"])
        assert full["penalized_team"].drop_nulls().len() > 0
        repeated = pl.concat([play_df.reverse(), play_df])
        expected = pl.concat([full.reverse(), full])
        assert_frame_equal(original(self, repeated), expected, check_exact=True)
        checked.append(play_df.height)
        return full

    monkeypatch.setattr(CFBPlayProcess, "_CFBPlayProcess__add_attribution_cols", check_repeated_rows)
    _parse(game_id, _summary(game_id))
    assert checked and all(checked)


def test_a_return_fumble_the_kicking_team_recovers_is_lost():
    """401767513 (North Dakota State-Youngstown State 2025): the loss at the 9 was missed."""
    play = _play(_game(401767513).plays_frame, 401767513281)
    assert play["fumbling_team"] == play["turnover_team"] == YOUNGSTOWN_STATE
    assert play["fumble_lost"] and play["is_st_turnover"]
    assert all(espn == counted for espn, counted in _turnovers(401767513).values())


@pytest.mark.parametrize("game_id", [401531379, 401869966], ids=["kick-wiped-out-by-a-flag", "kick-glued-to-a-run"])
def test_no_loss_is_made_up(game_id):
    """A muff on a kick that did not count, and a touchdown run whose text goes on with the next plays."""
    assert all(espn == counted for espn, counted in _turnovers(game_id).values())


# --- 2004 names -----------------------------------------------------------------------------------------


def test_a_long_name_keeps_its_first_letters_before_a_team_tag():
    """242480084: "BenJarvus Green-Ellis (IU) rushed" came out as "enJarvus Green-Ellis"."""
    runs = _game(242480084).plays_frame.filter(pl.col("text").str.starts_with("BenJarvus Green-Ellis (IU) rushed"))
    assert runs.height > 5
    assert runs["rusher_player_name"].str.strip_chars().unique().to_list() == ["BenJarvus Green-Ellis"]


def test_uab_offside_muff_has_no_recoverer_credit():
    """ESPN core also lists no participant on the erased kick."""
    play = _play(_game(401531379).plays_frame, 401531379104958903)
    assert play["penalty_no_play"]
    assert play["fumbling_team"] is None
    assert play["fumble_recovered_player_name"] is None
    assert not play["fumble_recovered"] and not play["is_turnover"]
