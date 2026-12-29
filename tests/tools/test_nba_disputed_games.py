import json
from pathlib import Path

import polars as pl
import pytest

from tools.nba_disputed_games import GAMES, disputed, disputed_credits, inspect_game, scoring_trace

CAPTURE = Path(__file__).parents[1] / "fixtures" / "nba_disputes"
LEDGER = json.loads((CAPTURE / "producer_ledger.json").read_bytes())


@pytest.mark.parametrize(("year", "expected"), [(1997, [40, 0, 4]), (2004, [0])])
def test_new_captures_still_reproduce_the_producer_hold(year, expected):
    games = [inspect_game(CAPTURE, year, gid) for gid in GAMES[year]]
    assert all(disputed(game) for game in games)
    assert [len(game.pop("review_order_indices")) for game in games] == expected
    assert all(game.pop("review_possession_numbers") == [] for game in games)
    assert games == LEDGER[str(year)]


def test_missing_game_cannot_clear_a_hold():
    with pytest.raises(ValueError, match="game sources"):
        inspect_game(CAPTURE, 2004, GAMES[1997][0])


def test_score_reassignment_can_leave_game_totals_unchanged(tmp_path):
    for path in CAPTURE.glob("*_2004.parquet"):
        (tmp_path / path.name).write_bytes(path.read_bytes())
    path = tmp_path / "nba_possessions_2004.parquet"
    rows = pl.read_parquet(path)
    team = rows["offense_team_id"][0]
    same = rows.filter(pl.col("offense_team_id") == team)
    miss = same.filter(pl.col("points") == 0)["possession_number"][0]
    basket = same.filter(pl.col("points") == 2)["possession_number"][0]
    n = pl.col("possession_number")
    rows.with_columns(points=pl.when(n == miss).then(2).when(n == basket).then(0).otherwise("points")).write_parquet(
        path
    )
    result = inspect_game(tmp_path, 2004, GAMES[2004][0])
    assert result["home"] == LEDGER["2004"][0]["home"]
    assert result["away"] == LEDGER["2004"][0]["away"]
    assert result["review_possession_numbers"] == sorted([miss, basket])
    rows.with_columns(possession_number=pl.when(n != miss).then(n)).write_parquet(path)
    with pytest.raises(ValueError, match="possession or event key"):
        inspect_game(tmp_path, 2004, GAMES[2004][0])


def test_v2_and_published_scoring_changes_match_in_order():
    traces = [scoring_trace(CAPTURE, CAPTURE, year, gid) for year, ids in GAMES.items() for gid in ids]
    assert [len(trace) for trace in traces] == [99, 119, 99, 116]
    assert [(r["event_num"], r["order_index"], r["possession_number"]) for r in traces[0] if r["person_id"] == 36] == [
        (317, 321, 135),
        (320, 324, 137),
        (330, 335, 141),
    ]
    last = traces[-1][-1]
    assert (last["event_num"], last["order_index"], last["possession_number"], last["points"]) == (462, 446, 193, 3)


def test_individual_credits_remain_separate_by_team():
    credits = []
    for year, ids in GAMES.items():
        logs = pl.read_parquet(CAPTURE / f"player_game_logs_{year}.parquet")
        for gid in ids:
            game = inspect_game(CAPTURE, year, gid)
            trace = scoring_trace(CAPTURE, CAPTURE, year, gid)
            for row in disputed_credits(game, trace):
                official = logs.filter(game_id=gid, team_id=row["team_id"], player_id=row["person_id"])
                assert row["official_points"] == official["pts"].sum()
                credits.append((row["person_id"], row["observed_points"], row["official_points"], row["event_numbers"]))
            with pytest.raises(ValueError, match="incomplete scoring trace"):
                disputed_credits(game, trace[:-1])
    assert credits == [
        (36, 0, 7, []),
        (36, 7, 0, [317, 320, 330]),
        (957, 3, 5, [376, 380]),
        (88, 2, 4, [448]),
        (45, 20, 23, [14, 37, 61, 213, 217, 218, 237, 278]),
        (2407, 8, 5, [414, 423, 437, 462]),
    ]


def test_disputed_scorer_audit_keeps_team_keys_and_missing_rows_separate():
    """An equal player total across two teams must not cancel the disputed credit."""
    from tools.validation.box_audit import audit

    keys = ["game_id", "team_id", "player_id"]
    scores = []
    logs = []
    for year, ids in GAMES.items():
        logs.append(pl.read_parquet(CAPTURE / f"player_game_logs_{year}.parquet").select(*keys, "pts"))
        for gid in ids:
            for event in scoring_trace(CAPTURE, CAPTURE, year, gid):
                scores.append((gid, event["team_id"], event["person_id"], event["points"]))
    actual = pl.DataFrame(scores, schema=[*keys, "pts"], orient="row").group_by(keys).sum()
    official = pl.concat(logs, how="vertical_relaxed").filter(pl.col("pts") > 0)
    assert actual.height == official.height == 82
    rows = audit(actual, official, ["pts"], player=True)
    assert rows.filter(kind="difference").height == 4
    assert rows.filter(player_id=36).sort("team_id").select("team_id", "kind").rows() == [
        (1610612739, "missing_rebuilt_row"),
        (1610612743, "missing_official_row"),
    ]

    # The player log includes non-scorers absent from the scoring-event ledger.
    zero = logs[0].filter(game_id="0029600070", player_id=1002, pts=0)
    assert zero.height == 1
    recorded = pl.concat([official, zero], how="vertical_relaxed")
    changed = audit(actual, recorded, ["pts"], player=True)
    assert changed.filter(game_id="0029600070", player_id=1002)["kind"].to_list() == ["missing_rebuilt_row"]
    complete = audit(pl.concat([actual, zero], how="vertical_relaxed"), recorded, ["pts"], player=True)
    assert complete.sort(keys).equals(rows.sort(keys))


def test_v2_missing_basket_cannot_pass_on_equal_final_scores(tmp_path):
    path = CAPTURE / "nba_v2_events.parquet"
    events = pl.read_parquet(path)
    events.filter(pl.col("event_num") != "317").write_parquet(tmp_path / path.name)
    with pytest.raises(ValueError, match="scoring mismatch"):
        scoring_trace(CAPTURE, tmp_path, 1997, GAMES[1997][0])


def test_reordered_events_cannot_preserve_a_possession_boundary(tmp_path):
    for path in CAPTURE.glob("*_2004.parquet"):
        (tmp_path / path.name).write_bytes(path.read_bytes())
    path = tmp_path / "nba_play_by_play_2004.parquet"
    events = pl.read_parquet(path)
    events.with_columns(pl.col("order_index").reverse()).write_parquet(path)
    with pytest.raises(ValueError, match="possession boundary"):
        inspect_game(tmp_path, 2004, GAMES[2004][0])


@pytest.mark.parametrize(
    ("name", "key", "event", "error"),
    [
        ("nba_v2_events.parquet", "event_num", "317", "NBA v2 event number"),
        ("nba_play_by_play_1997.parquet", "order_index", 321, "processed order index"),
    ],
)
def test_scoring_trace_rejects_duplicate_source_baskets(tmp_path, name, key, event, error):
    """Repeating a captured scoring row leaves the running score unchanged."""
    gid = GAMES[1997][0]
    rows = pl.read_parquet(CAPTURE / name).filter(game_id=gid)
    shot = rows.filter(pl.col(key) == event)
    assert shot.height == 1
    pl.concat([rows, shot]).write_parquet(tmp_path / name)
    directory, archive = (CAPTURE, tmp_path) if key == "event_num" else (tmp_path, CAPTURE)
    with pytest.raises(ValueError, match=error):
        scoring_trace(directory, archive, 1997, gid)


def test_period_differences_separate_final_score_conflicts_from_observed_baskets():
    from tools.nba_disputed_games import quarter_trace, review_periods

    changes = []
    for year, ids in GAMES.items():
        for gid in ids:
            game = inspect_game(CAPTURE, year, gid)
            periods = quarter_trace(CAPTURE, game)
            trace = scoring_trace(CAPTURE, CAPTURE, year, gid)
            changes.extend(
                (gid, r["side"], r["period"], r["change"], r["candidate_events"])
                for r in review_periods(game, periods, trace)
            )
            periods[-1]["home_gap"] += 1
            with pytest.raises(ValueError, match="do not reconcile"):
                review_periods(game, periods, trace)
    assert changes == [
        ("0029600070", "home", None, 7, []),
        ("0029600070", "away", None, -7, []),
        ("0029600332", "away", 4, 2, []),
        ("0029600370", "home", 4, 2, []),
        ("0029600370", "away", 4, 3, []),
        ("0020300778", "away", 4, -3, [462]),
    ]
