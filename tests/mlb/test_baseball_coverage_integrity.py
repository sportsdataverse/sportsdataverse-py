"""Offline baseball archive identity tests for incomplete or crossed responses."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest
from bs4 import BeautifulSoup

from sportsdataverse.baseball import _espn_baseball_game_tables as game_tables
from sportsdataverse.baseball import _espn_baseball_parsed as parsed
from sportsdataverse.baseball import _espn_baseball_season_tables as season_tables
from sportsdataverse.baseball.college_baseball.college_baseball_ncaa_pbp import parse_college_baseball_ncaa_pbp
from sportsdataverse.baseball.college_run_expectancy import college_baseball_re24, college_baseball_state
from sportsdataverse.mlb import mlb_game_rosters, mlb_loaders, mlb_loaders_extra
from sportsdataverse.mlb._game_type import _attach_game_type
from sportsdataverse.mlb.mlb_api_parsers import parse_mlb_api_schedule
from sportsdataverse.mlb.mlb_people_register import mlb_playerid_lookup, mlb_playerid_reverse_lookup

FIX = Path(__file__).parents[1] / "fixtures"


def _espn(suffix):
    file = next((FIX / "espn_baseball_parsed/espn").glob(f"*{suffix}.json.gz"))
    return json.loads(gzip.decompress(file.read_bytes()))


def test_unlinked_wp_cannot_borrow_an_extra_inning():
    game = _espn("mlb_summary_event_401569560")
    wp = game_tables.win_probability(game)
    assert wp["period_number"].max() == 12
    game["winprobability"][0].pop("playId")
    game["plays"][-1].pop("id")
    partial = game_tables.win_probability(game)
    assert partial["period_number"][0] is None
    assert partial["home_win_percentage"].equals(wp["home_win_percentage"])


def test_recorded_zero_and_unidentified_team_stay_separate():
    game = _espn("mlb_summary_event_320710131")
    scores = parsed.helper_espn_baseball_team_box(game)
    assert scores.filter(pl.col("team_id") == 31)["team_score"].item() == 0
    game["header"]["competitions"][0]["competitors"][0].pop("id")
    game["boxscore"]["teams"][1]["team"].pop("id")
    sparse = parsed.helper_espn_baseball_team_box(game)
    assert sparse["team_score"].to_list() == [8, None]


def test_eventlog_preserves_parent_event_and_rejects_wrong_season():
    data = _espn("seasons_2025_athletes_33192_eventlog_limit_1000")
    with pytest.raises(ValueError, match="season"):
        season_tables.player_eventlog(data, "mlb", 33192, 2024)
    items = data["events"]["items"]
    items[0].pop("event")
    log = season_tables.player_eventlog(data, "mlb", 33192, 2025)
    assert log["event_id"][0] == 401694911
    items[1]["competition"] = items[0]["competition"]
    with pytest.raises(ValueError, match="different event"):
        season_tables.player_eventlog(data, "mlb", 33192, 2025)


def test_summary_cell_does_not_mask_a_play():
    html = (FIX / "college_baseball_ncaa/mba_pbp_1829869.html").read_text(encoding="utf8")
    full = parse_college_baseball_ncaa_pbp(html, "1829869")
    soup = BeautifulSoup(html, "html.parser")
    table = soup.select("table.table")[-1]
    summary = next(cell for cell in table.select("td") if cell.get_text(strip=True).startswith("R:"))
    play = next(row for row in reversed(table.select("tr")) if full["description"][-1] in row.get_text(" ", strip=True))
    empty = next(cell for cell in play.select("td") if not cell.get_text(strip=True))
    empty.string = summary.get_text(strip=True)
    result = parse_college_baseball_ncaa_pbp(str(soup), "1829869")
    assert result.equals(full)
    assert result.filter(pl.col("play_type") == "substitution").height > 0


def test_invalid_states_cannot_create_extra_re24_cells():
    raw = json.loads((FIX / "league_ports/college_baseball_game_plays.json").read_bytes())
    state = college_baseball_state(raw, league="college_baseball")
    bad = state.head(1).with_columns((-pl.col("outs") - 1).alias("outs"))
    wrong_base = state.head(1).with_columns(pl.col("base_state").str.slice(0, 2))
    expected = college_baseball_re24(state=state, league="college_baseball")
    assert expected.height == 12
    assert college_baseball_re24(state=pl.concat([state, bad, wrong_base]), league="college_baseball").equals(expected)


def test_missing_state_on_a_scoring_play_preserves_runs_for_earlier_batters():
    raw = json.loads((FIX / "league_ports/college_baseball_game_plays.json").read_bytes())
    state = college_baseball_state(raw, league="college_baseball")
    first = state.filter((pl.col("inning") == 1) & (pl.col("half") == "bottom"))
    assert first["runs_after"].to_list() == [0, 0, 1, 3, 3, 3]
    two_runs = pl.col("runs_after") - pl.col("runs_before") == 2
    partial = first.with_columns(pl.when(~two_runs).then(pl.col("base_state")).alias("base_state"))
    # Also replay the damaged copy alongside the intact play, in either order.
    complete = college_baseball_re24(state=first, league="college_baseball")
    for replay in (pl.concat([partial, first]), pl.concat([first, partial])):
        assert college_baseball_re24(state=replay, league="college_baseball").equals(complete)
    fitted = college_baseball_re24(state=partial, league="college_baseball")
    assert fitted["n"].sum() == 5
    opening = fitted.filter((pl.col("base_state") == "___") & (pl.col("outs") == 0))
    assert opening["run_expectancy"].item() == 3.0


def test_conflicting_schedule_types_do_not_duplicate_plays(monkeypatch):
    games = pl.read_parquet(FIX / "mlb_release/mlb_schedule_2025_two_games.parquet")
    plays = pl.read_parquet(FIX / "mlb_release/mlb_pbp_2025_three_games.parquet")
    conflict = games.with_columns(pl.lit(games["game_pk"][0], dtype=games.schema["game_pk"]).alias("game_pk"))
    monkeypatch.setattr(mlb_loaders, "load_mlb_schedule", lambda _: conflict)
    out = _attach_game_type(plays, 2025)
    assert out.drop("game_type").equals(plays)
    assert out["game_type"].null_count() == out.height


def test_sparse_schedule_does_not_lose_game_identity():
    schedule = json.loads((FIX / "mlb_api/schedule_2024_09_29.json").read_bytes())
    expected = parse_mlb_api_schedule(schedule)
    schedule["dates"][0]["games"].insert(0, None)
    schedule["dates"].insert(0, None)
    assert parse_mlb_api_schedule(schedule).equals(expected)


def test_competitor_reference_must_name_the_team():
    data = json.loads((FIX / "espn_game_rosters/event_competitors_mlb.json").read_bytes())
    home = data["items"][0]
    assert mlb_game_rosters._roster_side(home, 401701038) == (19, "home")
    home["team"]["$ref"] = home["$ref"]
    with pytest.raises(ValueError, match="mismatched competitor"):
        mlb_game_rosters._roster_side(home, 401701038)


def test_savant_partition_checked_before_concatenation(monkeypatch):
    frame = pl.read_parquet(FIX / "mlb_savant_loaders/mlb_savant_fielding_run_value_2016.parquet")
    monkeypatch.setattr(mlb_loaders_extra, "_read_release_parquet", lambda _: frame)
    with pytest.raises(ValueError, match="2026"):
        mlb_loaders_extra.load_mlb_savant_leaderboard("fielding_run_value", [2016, 2026])


def test_empty_register_keys_cannot_match_missing_names_or_ids():
    register = pl.read_csv(FIX / "mlb_chadwick_register/lookup-sample.csv", infer_schema_length=0)
    assert mlb_playerid_lookup(" ", fuzzy=True, register=register).is_empty()
    lookup = mlb_playerid_reverse_lookup(["", None, "545361"], register=register.fill_null(""))
    assert lookup["name_last"].to_list() == ["Trout"]
