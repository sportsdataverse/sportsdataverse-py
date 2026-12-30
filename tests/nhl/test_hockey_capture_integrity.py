"""Replay recorded NHL and PWHL samples with duplicated or incomplete source records."""

import datetime as dt
import json
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.hockeytech._parsers import parse_shifts
from sportsdataverse.nhl.nhl_gsax import _aggregate_gsax
from sportsdataverse.nhl.nhl_rapm import build_design, build_stints
from sportsdataverse.nhl.nhl_special_teams import _skater_shares
from sportsdataverse.nhl.nhl_team_goalie_games import _goalies_seen
from sportsdataverse.nhl.nhl_unit_ratings import _aggregate_units
from sportsdataverse.pwhl import pwhl_analytics, pwhl_api, pwhl_loaders
from sportsdataverse.pwhl._impact_contract import _check_shot_alignment
from sportsdataverse.pwhl.pwhl_market import _games_to_forecast
from sportsdataverse.pwhl.pwhl_player_props import _pwhl_props_box

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
NHL = FIXTURES / "nhl_player_impact"
PREDICTIONS = FIXTURES / "pwhl_prediction"


@pytest.fixture(scope="module")
def plays():
    return pl.read_parquet(NHL / "pbp_sample.parquet")


@pytest.fixture(scope="module")
def repeated(plays):
    stints = build_stints(pl.read_parquet(NHL / "shifts_sample.parquet"), plays)
    return stints.with_columns(pl.col(c).list.concat(pl.col(c).list.head(1)) for c in ("home_ids", "away_ids"))


def test_empty_net_does_not_add_a_goal_against_a_stale_chart(plays):
    game = plays.filter(pl.col("game_id") == 2024020001)
    stale = game.with_columns(pl.col("home_goalie_id", "home_goalie").forward_fill())
    assert stale.filter(pl.col("empty_net"))["xg"].item() == pytest.approx(0.9737)
    want = _aggregate_gsax(stale.filter(~pl.col("empty_net").fill_null(False)))
    assert_frame_equal(_aggregate_gsax(stale).sort("player_id"), want.sort("player_id"))


def test_empty_net_cannot_supply_a_defending_goalie_for_chart_repair(plays):
    game = plays.filter(pl.col("game_id") == 2024020001)
    goal = game.with_columns(pl.col("home_goalie_id").forward_fill()).filter(pl.col("empty_net"))
    assert goal["home_goalie_id"].item() is not None
    named, faced = _goalies_seen(goal)
    assert named[2024020001] == [(3448, False, 8474593)]
    assert not faced


def test_stint_design_remains_binary(repeated):
    matrix, _, weights, players = build_design(repeated.head(1))
    assert len(players) == 10
    assert weights.tolist() == [21.0, 21.0]
    assert matrix.max() == 1.0


def test_repeated_skaters_keep_their_own_special_teams_seconds(repeated):
    pp, pk = _skater_shares(repeated.filter(pl.col("strength_state") == "5v4").head(1))
    assert len(pp) == 5 and len(pk) == 4 and pp.keys().isdisjoint(pk)
    for side in (pp, pk):
        assert {p["toi"] for p in side.values()} == {22.0}
        assert sum(p["share_s"] for p in side.values()) == pytest.approx(22)


def test_a_five_skater_side_supplies_ten_distinct_trios(repeated):
    units = _aggregate_units(repeated.head(1), {}, None, 3, "F")
    assert len(units) == 20
    assert all(len(set(ids)) == 3 and slot["toi"] == 21 for (_, ids), slot in units.items())
    assert sum(slot["xgf"] for slot in units.values()) == pytest.approx(0.0144)


def test_reversing_one_shooters_attempts_breaks_the_event_join():
    plays = pl.read_parquet(FIXTURES / "pwhl_player_impact" / "play_by_play_2025_slice.parquet")
    shots = plays.filter((pl.col("event") == "shot") & (pl.col("game_id") == 105))
    group = shots.filter(pl.col("player_id") == pl.col("player_id").mode().first()).head(2)
    assert group["sec_from_start"].n_unique() == 2
    _check_shot_alignment(group, group)
    with pytest.raises(AssertionError, match="sec_from_start|goalie_id"):
        _check_shot_alignment(group, group.reverse())


def test_open_shifts_alone_leave_player_time_unknown(monkeypatch):
    path = FIXTURES / "hockeytech" / "pwhl_gameshifts_339_dec2026.json"
    shifts = parse_shifts(json.loads(path.read_text(encoding="utf-8")), game_id=339)
    open_shifts = shifts.filter(pl.col("end_s").is_null())
    monkeypatch.setattr(pwhl_analytics, "pwhl_game_shifts", lambda game_id: open_shifts)
    out = pwhl_analytics.pwhl_player_toi(339)
    assert out.schema["toi_seconds"] == pl.Int64
    assert out["toi_seconds"].null_count() == out.height > 0
    assert out["num_shifts"].sum() == open_shifts.height


def test_schedule_keeps_both_sides_of_a_missing_record(monkeypatch):
    path = FIXTURES / "hockeytech" / "pwhl_schedule_8.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    games = payload["SiteKit"]["Schedule"]
    ids = [int(row["game_id"]) for row in games]
    games.insert(1, None)
    monkeypatch.setattr(pwhl_api, "hockeytech_api", lambda *args: payload)
    with pytest.warns(UserWarning, match="Skipped 1"):
        out = pwhl_api.pwhl_schedule(season_id=8)
    assert out.schema["game_id"] == pl.Int64
    assert out["game_id"].to_list() == ids


def test_partial_duplicate_does_not_replace_a_complete_matchup():
    game = pl.read_parquet(PREDICTIONS / "upcoming_schedules.parquet").head(1)
    both = pl.concat([game, game.drop("away_team")], how="diagonal")
    out = _games_to_forecast(both, dt.date(2025, 11, 21), True)
    assert out.select("game_id", "game_date", "home_team_id", "away_team_id").row(0) == (
        210,
        dt.date(2025, 11, 21),
        2,
        6,
    )
    assert out["away_team"].item() == game["away_team"].item()


def test_props_keep_one_shot_and_point_record_per_skater_game(monkeypatch):
    def read(name):
        return pl.read_parquet(PREDICTIONS / f"montreal_2024_{name}.parquet")

    box, schedule, info = read("skater_box"), read("schedule"), read("game_info")
    monkeypatch.setattr(pwhl_loaders, "load_pwhl_skater_boxscores", lambda season: box)
    monkeypatch.setattr(pwhl_loaders, "load_pwhl_schedules", lambda season: pl.concat([schedule, schedule]))
    monkeypatch.setattr(pwhl_loaders, "load_pwhl_game_info", lambda season: pl.concat([info, info]))
    out = _pwhl_props_box([2024, 2024])
    expected = box.select("game_id", "player_id", "shots", "points").cast(pl.Int64)
    actual = out.select("game_id", "player_id", pl.col("shots_on_goal").alias("shots"), "points")
    assert_frame_equal(actual, expected, check_row_order=False)
