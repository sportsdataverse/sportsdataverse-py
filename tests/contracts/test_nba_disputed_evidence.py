"""Evidence boundaries for the four archived NBA score disputes."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.nba_disputed_games import GAMES, disputed_credits, inspect_game, quarter_trace, scoring_trace
from tools.validation import nba_release_review as release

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


def test_partial_lineups_are_counted_without_changing_the_stamped_control():
    rows = pl.read_parquet(CAPTURE.parent / "nba_stamp/nba_possessions_2027.parquet")
    coverage = release.lineup_coverage(rows.filter(pl.col("game_id").str.starts_with("002")))
    assert coverage["complete"] == 85429
    assert coverage["excluded"] == len(coverage["sample"]) == 4
    assert all(r["game_id"] and r["possession_number"] for r in coverage["sample"])


@pytest.fixture(scope="module")
def wnba_release():
    root = CAPTURE.parent / "bb_factor_rapm"
    games = pl.read_parquet(root / "wnba_schedule_2025.parquet").filter(season_type="regular-season")
    rows = pl.read_parquet(root / "wnba_possessions_2025.parquet").join(games, on="game_id", how="semi")
    impact = pl.read_parquet(root / "wnba_player_impact_2024_2025.parquet").filter(season=2025)
    return rows, impact


def test_wnba_player_count_oracle_and_incomplete_fit(wnba_release):
    rows, impact = wnba_release
    assert impact.height == 181
    # The captured fit reproduces the sparse design, including a repeated
    # player. Matching column sums do not make a ten-slot lineup valid.
    assert not any(release._fit_counts(rows, impact).values())
    duplicate = rows.drop_nulls(release._LINEUP).filter(pl.concat_list(release._LINEUP).list.n_unique() < 10)
    assert duplicate.height > 0
    with pytest.raises(ValueError, match="Repeated player") as exc:
        release.count_differences(rows, impact)
    assert str(duplicate["game_id"][0]) in str(exc.value)
    for bad in (
        impact.with_columns(player_id=pl.col("player_id") + 0.5),
        impact.with_columns(off_poss=pl.lit(None, dtype=pl.Int64)),
        impact.with_columns(def_poss=pl.lit(-1)),
        impact.with_columns(off_poss=pl.col("off_poss") + 0.5),
    ):
        with pytest.raises(ValueError, match="player_id|off_poss|def_poss"):
            release.count_differences(rows, bad)


@pytest.mark.parametrize("slot", ["off_player_2", "def_player_1"])
def test_same_player_cannot_occupy_two_slots_on_a_wnba_possession(wnba_release, slot):
    rows, impact = wnba_release
    damaged = rows.drop_nulls(release._LINEUP).head(1).with_columns(pl.col("off_player_1").alias(slot))
    with pytest.raises(ValueError, match="Repeated player"):
        release.count_differences(damaged, impact)


def test_partial_release_retains_independent_findings_for_each_year(tmp_path, monkeypatch, capsys):
    root = CAPTURE.parent / "nba_stamp"
    schedule = "nba_schedule_2027.parquet"
    (tmp_path / schedule).write_bytes((root / schedule).read_bytes())
    path = "nba_possessions_2027.parquet"
    rows = pl.read_parquet(root / path)
    # Two opposing changes leave even the team's final total untouched.
    first = rows.filter(pl.col("game_id").str.starts_with("002")).row(0, named=True)
    team = (pl.col("game_id") == first["game_id"]) & (pl.col("offense_team_id") == first["offense_team_id"])
    a, b = rows.filter(team)["possession_number"].head(2).to_list()
    delta = (
        pl.when(team & (pl.col("possession_number") == a))
        .then(0.5)
        .when(team & (pl.col("possession_number") == b))
        .then(-0.5)
        .otherwise(0)
    )
    rows.with_columns(points=pl.col("points") + delta).write_parquet(tmp_path / path)
    monkeypatch.setattr("sys.argv", ["review", str(tmp_path), "2026", "2027"])
    assert release.main() == 1
    reports = json.loads(capsys.readouterr().out)
    assert "inputs" in reports["2026"]["errors"]
    review = reports["2027"]
    assert "points" in review["errors"]["scores_or_sequence"]
    assert "player_counts" in review["errors"] and "published_fit" in review["errors"]
    assert review["player_differences"] is review["players"] is None
    assert review["lineup_coverage"]["excluded"] == 4
    assert str(tmp_path) not in str(reports)


def test_slot_conflicts_are_localized_without_fabricating_possession_numbers(wnba_release):
    rows, _ = wnba_release
    detail = release.lineup_coverage(rows)["slot_conflicts"]
    assert detail["rows"] == 14 and detail["games"] == 1
    assert detail["offense"] + detail["defense"] == 14
    assert detail["offense"] and detail["defense"]
    assert detail["both_sides"] == detail["partial"] == 0
    assert len(detail["sample"]) == 10
    for item in detail["sample"]:
        assert item["game_id"] == rows["game_id"][item["input_row_index"]] == "1022500218"
        assert "possession_number" not in item


def test_null_slots_do_not_count_as_players_or_hide_a_cross_side_collision(wnba_release):
    rows, _ = wnba_release
    clean = rows.drop_nulls(release._LINEUP).head(1)
    partial = clean.with_columns(off_player_2=None, off_player_3=None)
    assert release.lineup_coverage(partial)["slot_conflicts"]["rows"] == 0
    bad = partial.with_columns(def_player_5=pl.col("off_player_1"))
    detail = release.lineup_coverage(bad)["slot_conflicts"]
    assert detail["rows"] == detail["partial"] == detail["both_sides"] == 1
    assert detail["offense"] == detail["defense"] == 0
