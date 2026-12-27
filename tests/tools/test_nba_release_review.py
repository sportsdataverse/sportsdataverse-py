"""Real NBA Stats event archives and ESPN closing plays. No score overrides."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.nba_disputed_games import disputed, inspect_game
from tools.validation.nba_release_review import review

ROOT = Path(__file__).parents[1] / "fixtures"
DISPUTES = ROOT / "nba_disputes"


def events(game_id: str) -> pl.DataFrame:
    return (
        pl.read_parquet(DISPUTES / "nba_v2_events.parquet")
        .filter(pl.col("game_id") == game_id)
        .sort(pl.col("event_num").cast(pl.Int64))
    )


@pytest.mark.parametrize(
    "year,game_id,expected,clock",
    [
        (1997, "0029600070", (101, 86), "0:00"),
        (1997, "0029600332", (123, 83), "0:19"),
        (1997, "0029600370", (93, 79), "0:01"),
        (2004, "0020300778", (120, 98), "0:00"),
    ],
)
def test_v2_quarters_and_terminal_scores(year: int, game_id: str, expected: tuple[int, int], clock: str) -> None:
    game = inspect_game(DISPUTES, year, game_id)
    assert disputed(game)
    rows = json.loads((DISPUTES / "nba_v2_lines.json").read_bytes())
    lines = {r["TEAM_ID"]: r for r in rows if r["GAME_ID"] == game_id}
    for side, points in zip(("home", "away"), expected):
        line = lines[game[side]["team_id"]]
        assert line["PTS"] == game[side]["official"]
        assert sum(line[f"PTS_QTR{i}"] for i in range(1, 5)) == points
        assert all(line[f"PTS_OT{i}"] in (None, 0) for i in range(1, 11))
    pbp = events(game_id)
    assert pbp["time_quarter"][-1] == clock
    score = pbp.drop_nulls("score")["score"][-1]
    assert score == f"{game['away']['events']} - {game['home']['events']}"


def test_denver_player_scored_all_seven_for_visiting_team() -> None:
    v2 = events("0029600070").drop_nulls("score")
    shots = v2.with_columns(pl.col("score").shift().alias("prior")).filter(pl.col("player1_id") == "36")
    assert shots.select("event_num", "player1_team_id", "prior", "score").rows() == [
        ("317", "1610612743", "62 - 73", "65 - 73"),
        ("320", "1610612743", "65 - 76", "67 - 76"),
        ("330", "1610612743", "67 - 79", "69 - 79"),
    ]


def test_washington_final_three_is_absent_from_espn_and_game_log() -> None:
    source = json.loads((DISPUTES / "espn_240218003.json").read_bytes())
    cross = source["crosswalk"]
    gid = cross["nba_game_id"]
    game = inspect_game(DISPUTES, 2004, gid)
    for side in ("home", "away"):
        assert int(cross[f"nba_{side}_team_id"]) == game[side]["team_id"]
    assert game["away"]["official_minus_events_by_player"] == {"2407": -3}
    shot = events(gid).filter(pl.col("event_num") == "462").row(0, named=True)
    assert (shot["player1_id"], shot["time_quarter"], shot["score"]) == ("2407", "0:00", "101 - 120")
    box = source["jeffries"]
    assert (box["team_id"], box["points"], box["three_point_field_goals_made"]) == (cross["away_espn_team_id"], 5, 0)
    ending = source["ending"]
    assert all(str(row["game_id"]) == cross["espn_game_id"] for row in [box, *ending])
    assert ending[0]["clock_display_value"] == "0:13.9"
    assert [r["scoring_play"] for r in ending] == [True, False, False]
    assert ending[-1]["text"] == "End Game"
    assert all((r["home_score"], r["away_score"]) == (120, 98) for r in ending)


def test_release_review_does_not_block_the_stamped_control() -> None:
    report = review(ROOT / "nba_stamp", 2027)
    assert (report["games"], report["possessions"], report["players"]) == (434, 85433, 501)
    assert not report["errors"]
    assert not any(report["player_differences"].values())


def test_unstamped_control_still_reports_player_and_score_differences(tmp_path: Path) -> None:
    # Corrupt copies of the real stamped control. The card failure must not
    # short-circuit either source check.
    source = ROOT / "nba_stamp"
    card = "nba_player_impact_card.json"
    metadata = json.loads((source / card).read_bytes())
    for entry in metadata["seasons"]:
        entry.pop("alignment", None)
    (tmp_path / card).write_text(json.dumps(metadata), encoding="utf8")
    for stem in ("possessions", "schedule", "player_impact"):
        name = f"nba_{stem}_2027.parquet"
        data = pl.read_parquet(source / name)
        if stem == "schedule":
            data = data.with_columns(home_pts=pl.col("home_pts") + 1)
        if stem == "player_impact":
            data = data.with_columns(def_poss=pl.col("def_poss") + 1)
        data.write_parquet(tmp_path / name)
    report = review(tmp_path, 2027)
    assert set(report["errors"]) == {"player_counts", "scores_or_sequence", "published_fit"}
    assert len(report["player_differences"]["def_poss"]) == 501
    assert not report["player_differences"]["off_poss"]


def test_disputed_quarters_follow_the_scoring_sequence():
    from tools.nba_disputed_games import GAMES, quarter_trace

    for season, games in GAMES.items():
        for gid in games:
            game = inspect_game(DISPUTES, season, gid)
            trace = quarter_trace(DISPUTES, game)
            assert [row["period"] for row in trace] == [1, 2, 3, 4]
            for side in ("home", "away"):
                line_gap = trace[-1][side + "_final_minus_quarters"]
                expected = {"home": 7, "away": -7} if gid == "0029600070" else {"home": 0, "away": 0}
                assert line_gap == expected[side]
                assert trace[-1][side + "_gap"] + line_gap == game[side]["official"] - game[side]["events"]
