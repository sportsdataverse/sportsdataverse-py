"""Evidence boundaries for the four archived NBA score disputes."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.nba_disputed_games import GAMES, disputed_credits, inspect_game, quarter_trace, scoring_trace

CAPTURE = Path(__file__).parents[1] / "fixtures" / "nba_disputes"


def _copy_2004(directory: Path) -> None:
    for path in CAPTURE.glob("*_2004.parquet"):
        (directory / path.name).write_bytes(path.read_bytes())


def test_official_logs_must_record_whole_points_and_both_teams(tmp_path):
    _copy_2004(tmp_path)
    gid = GAMES[2004][0]
    path = tmp_path / "player_game_logs_2004.parquet"
    original = pl.read_parquet(path)
    original.with_columns(pts=pl.col("pts") + 0.5).write_parquet(path)
    with pytest.raises(ValueError, match="invalid player log points"):
        inspect_game(tmp_path, 2004, gid)

    original.write_parquet(path)
    teams = tmp_path / "team_game_logs_2004.parquet"
    pl.read_parquet(teams).with_columns(team_id=pl.col("team_id").first()).write_parquet(teams)
    with pytest.raises(ValueError, match="team log IDs"):
        inspect_game(tmp_path, 2004, gid)


def test_scoreless_possessions_still_need_two_opponents(tmp_path):
    _copy_2004(tmp_path)
    path = tmp_path / "nba_possessions_2004.parquet"
    rows = pl.read_parquet(path)
    number = rows.filter(points=0)["possession_number"][0]
    target = pl.col("possession_number") == number
    rows.with_columns(
        defense_team_id=pl.when(target).then("offense_team_id").otherwise("defense_team_id")
    ).write_parquet(path)
    with pytest.raises(ValueError, match=f"invalid sides or points on possession {number}"):
        inspect_game(tmp_path, 2004, GAMES[2004][0])


def test_scoring_trace_includes_source_clock_and_rejects_a_bad_running_total(tmp_path):
    gid = GAMES[2004][0]
    trace = scoring_trace(CAPTURE, CAPTURE, 2004, gid)
    last = trace[-1]
    assert (last["event_num"], last["clock"], last["away_score"], last["home_score"]) == (462, "0:00", 101, 120)
    path = CAPTURE / "nba_play_by_play_2004.parquet"
    rows = pl.read_parquet(path)
    target = pl.col("order_index") == last["order_index"]
    total = pl.col("points_total")
    rows.with_columns(points_total=pl.when(target).then(total + 1).otherwise(total)).write_parquet(tmp_path / path.name)
    with pytest.raises(ValueError, match="scoring mismatch at NBA v2 event 462"):
        scoring_trace(tmp_path, CAPTURE, 2004, gid)
    rows.with_columns(possession_number=pl.when(~target).then("possession_number")).write_parquet(tmp_path / path.name)
    with pytest.raises(ValueError, match="invalid scoring possession"):
        scoring_trace(tmp_path, CAPTURE, 2004, gid)


@pytest.mark.parametrize(("field", "bad"), [("PTS_QTR4", None), ("PTS_QTR1", 1.5), ("PTS_OT1", 1)])
def test_regulation_ledger_rejects_partial_or_extra_periods(tmp_path, field, bad):
    game = inspect_game(CAPTURE, 1997, GAMES[1997][0])
    path = CAPTURE / "nba_v2_lines.json"
    lines = json.loads(path.read_bytes())
    next(line for line in lines if line["GAME_ID"] == game["game_id"])[field] = bad
    (tmp_path / path.name).write_text(json.dumps(lines), encoding="utf8")
    events = CAPTURE / "nba_v2_events.parquet"
    (tmp_path / events.name).write_bytes(events.read_bytes())
    with pytest.raises(ValueError, match=field):
        quarter_trace(tmp_path, game)


def test_offsetting_scorer_gaps_link_evidence_without_erasing_either_claim():
    credits = []
    for year, games in GAMES.items():
        for gid in games:
            game = inspect_game(CAPTURE, year, gid)
            trace = scoring_trace(CAPTURE, CAPTURE, year, gid)
            credits.extend(disputed_credits(game, trace))
    home, away, *others = credits
    assert home["offsetting_team_id"] == away["team_id"] == 1610612743
    assert home["offsetting_event_numbers"] == away["event_numbers"] == [317, 320, 330]
    assert away["offsetting_team_id"] == home["team_id"] == 1610612739
    assert away["offsetting_event_numbers"] == home["event_numbers"] == []
    assert len(others) == 4
    assert all(row["offsetting_team_id"] is None for row in others)


def test_promoted_player_ids_preserve_cross_team_credits(tmp_path):
    for path in CAPTURE.glob("*_1997.parquet"):
        (tmp_path / path.name).write_bytes(path.read_bytes())
    path = tmp_path / "player_game_logs_1997.parquet"
    logs = pl.read_parquet(path)
    logs.with_columns(pl.col("player_id").cast(pl.Float64)).write_parquet(path)
    gid = GAMES[1997][0]
    trace = scoring_trace(CAPTURE, CAPTURE, 1997, gid)
    expected = disputed_credits(inspect_game(CAPTURE, 1997, gid), trace)
    assert disputed_credits(inspect_game(tmp_path, 1997, gid), trace) == expected
    logs.with_columns(player_id=pl.col("player_id") + 0.5).write_parquet(path)
    with pytest.raises(ValueError, match="player roster"):
        inspect_game(tmp_path, 1997, gid)
