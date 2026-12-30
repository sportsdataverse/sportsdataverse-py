"""Offline tests for the ESPN golf parsers (``sportsdataverse.golf.golf_espn_parsers``)."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.errors import SchemaDriftWarning
from sportsdataverse.golf.golf_espn_parsers import (
    GOLF_LEADERBOARD_SCHEMA,
    parse_golf_leaderboard,
    parse_golf_scoreboard,
)

FIXTURES = Path(__file__).parent / "fixtures" / "espn" / "golf"


def _load(league: str, endpoint: str) -> dict:
    return json.loads((FIXTURES / league / "site-v2" / f"{endpoint}.json").read_text(encoding="utf-8"))


def test_leaderboard_one_row_per_player_with_int64_ids():
    df = parse_golf_leaderboard(_load("pga", "leaderboard"))  # 2026 Masters, 91 players
    assert df.height == 91
    assert df.schema == pl.Schema(GOLF_LEADERBOARD_SCHEMA)
    assert df["event_id"].unique().to_list() == [401811941]
    assert df["player_id"].n_unique() == 91
    assert df["sort_order"].is_sorted()


def test_leaderboard_winner_row():
    df = parse_golf_leaderboard(_load("pga", "leaderboard"))
    top = df.row(0, named=True)
    assert top["player_id"] == 3470
    assert top["position"] == "1"
    assert top["player_status"] == "STATUS_FINISH"
    assert top["to_par"] == -12
    assert top["to_par_display"] == "-12"
    assert top["total_strokes"] == 276
    assert top["total_strokes"] == sum(top[f"round_{i}"] for i in range(1, 5))


def test_leaderboard_missed_cut_has_null_weekend_rounds():
    df = parse_golf_leaderboard(_load("pga", "leaderboard"))
    cut = df.filter(pl.col("player_status") == "STATUS_CUT")
    assert cut.height == 37
    assert cut["round_3"].null_count() == cut.height
    assert cut["round_4"].null_count() == cut.height
    assert cut["round_2"].null_count() == 0
    assert cut["position"].null_count() == cut.height  # ESPN shows "-" for a player off the board
    assert cut["position_is_tie"].null_count() == cut.height
    tied = df.filter(pl.col("position").str.starts_with("T"))
    assert tied.height > 0
    assert tied["position_is_tie"].all()


@pytest.mark.parametrize("league, players", [("pga", 91), ("lpga", 60)])
def test_scoreboard_field(league, players):
    df = parse_golf_scoreboard(_load(league, "scoreboard"))
    assert df.height == players
    assert df.schema == pl.Schema(GOLF_LEADERBOARD_SCHEMA)
    assert df["player_id"].null_count() == 0
    # the scoreboard carries no position or player status; strokes are summed from the rounds
    assert df["position"].null_count() == players
    first = df.row(0, named=True)
    played = [first[f"round_{i}"] for i in range(1, 5) if first[f"round_{i}"] is not None]
    assert first["total_strokes"] == sum(played)


def test_scoreboard_and_leaderboard_agree_on_scores():
    sb = parse_golf_scoreboard(_load("pga", "scoreboard")).select("player_id", "to_par", "round_1")
    lb = parse_golf_leaderboard(_load("pga", "leaderboard")).select("player_id", "to_par", "round_1")
    assert sb.schema["player_id"] == lb.schema["player_id"] == pl.Int64
    joined = sb.join(lb, on="player_id", suffix="_lb")
    assert joined.height == 91
    assert (joined["round_1"] == joined["round_1_lb"]).all()
    assert (joined["to_par"] == joined["to_par_lb"]).all()


@pytest.mark.parametrize(
    "payload",
    [None, {}, {"events": []}, {"events": [{"id": "1", "competitions": []}]}, "x"],
)
def test_empty_payload_is_zero_rows_with_schema(payload):
    df = parse_golf_leaderboard(payload)
    assert df.height == 0
    assert df.schema == pl.Schema(GOLF_LEADERBOARD_SCHEMA)


def test_return_as_pandas():
    pdf = parse_golf_leaderboard(_load("pga", "leaderboard"), return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame)
    assert len(pdf) == 91
    assert list(pdf.columns) == list(GOLF_LEADERBOARD_SCHEMA)
    assert str(pdf["event_id"].dtype) == str(pdf["player_id"].dtype) == "Int64"


def test_missing_player_id_is_null_and_stays_an_integer_in_pandas():
    payload = {"events": [{"id": "9", "competitions": [{"competitors": [{"id": "1", "order": 1}, {"order": 2}]}]}]}
    df = parse_golf_leaderboard(payload)
    assert df.schema == pl.Schema(GOLF_LEADERBOARD_SCHEMA)
    assert df["player_id"].to_list() == [1, None]
    pdf = parse_golf_leaderboard(payload, return_as_pandas=True)
    assert str(pdf["player_id"].dtype) == "Int64"


def test_text_player_id_is_kept_and_warned():
    payload = {
        "events": [{"id": "9", "competitions": [{"competitors": [{"id": "1", "order": 1}, {"id": "a-2", "order": 2}]}]}]
    }
    with pytest.warns(SchemaDriftWarning, match="player_id"):
        df = parse_golf_leaderboard(payload)
    assert df["player_id"].to_list() == ["1", "a-2"]
    assert df["event_id"].to_list() == [9, 9]


def test_to_par_display_values():
    from sportsdataverse.golf.golf_espn_parsers import _to_par

    assert [_to_par(v) for v in ("-12", "E", "+3", "-", "--", None, "WD")] == [
        -12,
        0,
        3,
        None,
        None,
        None,
        None,
    ]


def _player(**fields) -> dict:
    return {"events": [{"id": 9, "competitions": [{"competitors": [{"id": 1, **fields}]}]}]}


def test_playoff_line_is_not_a_round():
    # a 54-hole event whose period-4 line is the playoff
    lines = [{"period": i, "value": 70.0, "displayValue": "E"} for i in (1, 2, 3)]
    lines.append({"period": 4, "value": 4.0, "displayValue": "E", "isPlayoff": True})
    row = parse_golf_leaderboard(_player(score="-6", linescores=lines)).row(0, named=True)
    assert row["round_4"] is None
    assert row["total_strokes"] == 210
    assert (row["event_id"], row["player_id"]) == (9, 1)


@pytest.mark.parametrize(
    "payload",
    [
        {"events": [{"id": "1", "competitions": {"a": 1}}]},
        {"events": [{"id": "1", "competitions": ["x"]}]},
        {"events": [{"id": "1", "competitions": [{"competitors": "x"}]}]},
    ],
)
def test_malformed_nodes_are_zero_rows(payload):
    df = parse_golf_leaderboard(payload)
    assert df.height == 0
    assert df.schema == pl.Schema(GOLF_LEADERBOARD_SCHEMA)


def test_malformed_player_fields_never_raise():
    row = parse_golf_leaderboard(_player(athlete="x", status="x", score=None, linescores="x")).row(0, named=True)
    assert row["player_id"] == 1
    assert row["player_name"] is None
    assert row["total_strokes"] is None


def test_leaderboard_wrapper_sends_league_as_a_query_param(monkeypatch):
    from sportsdataverse.golf import golf_espn_ext as ext

    seen: dict = {}

    def fake_get(url, params=None, **kwargs):
        seen.update(url=url, params=params)
        return _load("pga", "leaderboard")

    monkeypatch.setattr(ext, "_get", fake_get)
    df = ext.espn_golf_leaderboard(league="lpga", event_id="401835177")
    assert seen["url"] == "https://site.api.espn.com/apis/site/v2/sports/golf/leaderboard"
    assert seen["params"]["league"] == "lpga"
    assert seen["params"]["event"] == "401835177"
    assert df.height == 91  # parsed through parse_golf_leaderboard


# Real captures of the off-board and playoff cases (tests/fixtures/espn/golf/README.md).


def _row(df: pl.DataFrame, name: str) -> dict:
    hit = df.filter(pl.col("player_name") == name)
    assert hit.height == 1, name
    return hit.row(0, named=True)


def test_withdrawal_and_disqualification_are_told_apart_from_a_missed_cut():
    # 2024 Genesis Invitational: Woods withdrew six holes into round 2, Spieth was disqualified after it
    df = parse_golf_leaderboard(_load("pga", "leaderboard_401580335"))
    assert df.height == 70
    # ESPN files all three under the missed-cut status name ...
    assert df.filter(pl.col("player_status") == "STATUS_CUT").height == 19
    # ... and only the abbreviation separates them
    assert dict(df.group_by("player_status_abbr").len().iter_rows()) == {"F": 51, "CUT": 17, "WD": 1, "DQ": 1}
    woods, spieth = _row(df, "Tiger Woods"), _row(df, "Jordan Spieth")
    assert (woods["player_id"], woods["player_status_abbr"]) == (462, "WD")
    assert (spieth["player_id"], spieth["player_status_abbr"]) == (5467, "DQ")
    # a mid-round withdrawal keeps the partial round's strokes; Woods's row has no thru, so it comes from hole
    assert (woods["round_1"], woods["round_2"], woods["round_3"], woods["thru"]) == (72, 24, None, 6)
    assert (spieth["round_1"], spieth["round_2"], spieth["round_3"], spieth["total_strokes"]) == (66, 73, None, 139)
    for row in (woods, spieth):
        assert row["position"] is None and row["position_is_tie"] is None
        assert row["earnings"] == 0.0 and row["playoff"] is False


def test_liv_withdrawals_on_a_no_cut_event():
    # 2024 LIV Golf Houston: no cut, so every STATUS_CUT row is a withdrawal
    df = parse_golf_leaderboard(_load("liv", "leaderboard_401614919"))
    assert df.height == 54
    off = df.filter(pl.col("player_status") == "STATUS_CUT")
    assert sorted(off["player_name"].to_list()) == ["Jon Rahm", "Louis Oosthuizen"]
    assert off["player_status_abbr"].to_list() == ["WD", "WD"]
    rahm = _row(df, "Jon Rahm")
    assert (rahm["round_1"], rahm["round_2"], rahm["round_3"]) == (69, 48, None)  # withdrew during round 2
    assert df.filter(pl.col("player_status_abbr") == "F")["thru"].to_list() == [18] * 52


def test_liv_playoff_flags_its_players_and_is_not_a_round():
    # 2024 LIV Golf Hong Kong: Ancer beat Casey and Smith in a three-man playoff after 54 holes at -13
    df = parse_golf_leaderboard(_load("liv", "leaderboard_401614916"))
    playoff = df.filter(pl.col("playoff") == True).sort("sort_order")
    assert playoff["player_name"].to_list() == ["Abraham Ancer", "Paul Casey", "Cameron Smith"]
    assert playoff["position"].to_list() == ["1", "2", "2"]
    assert playoff["total_strokes"].to_list() == [197, 197, 197]
    assert playoff["round_4"].null_count() == 3  # the playoff line ESPN files as period 4 is dropped
    assert playoff["thru"].to_list() == [18] * 3  # ESPN's thru (0) describes the playoff, not a round
    rest = df.filter(pl.col("playoff") == False)
    assert rest.height == 51 and rest["thru"].to_list() == [18] * 51
    assert df["round_4"].null_count() == df.height  # a 54-hole event


def test_pga_playoff_and_split_tee_thru():
    # 2024 Sony Open: Murray won a playoff with An and Bradley; the field went off both tees
    df = parse_golf_leaderboard(_load("pga", "leaderboard_401580330"))
    playoff = df.filter(pl.col("playoff") == True).sort("sort_order")
    assert playoff["player_name"].to_list() == ["Grayson Murray", "Byeong Hun An", "Keegan Bradley"]
    assert playoff["total_strokes"].to_list() == [263, 263, 263]  # the period-5 playoff line is not counted
    assert playoff.select([f"round_{i}" for i in range(1, 5)]).null_count().sum_horizontal().item() == 0
    # Hardy started round 4 on the 10th and finished on the 9th: he completed 18 holes, not 9
    hardy = _row(df, "Nick Hardy")
    assert (hardy["player_status_abbr"], hardy["thru"]) == ("F", 18)
    finishers = df.filter(pl.col("player_status_abbr") == "F")
    assert finishers["thru"].to_list() == [18] * finishers.height  # playoff players too
    alexander = _row(df, "Tyson Alexander")  # withdrew before round 4
    assert (alexander["player_status_abbr"], alexander["thru"], alexander["round_4"]) == ("WD", 0, None)


def test_thru_without_espn_thru_counts_from_the_start_hole():
    # a split-tee row without thru (shape of a mid-round WD): started on 10, last played 15 -> 6 holes
    status = {"hole": 15, "startHole": 10, "type": {"name": "STATUS_CUT", "shortDetail": "WD"}}
    assert parse_golf_leaderboard(_player(status=status)).row(0, named=True)["thru"] == 6


def test_scoreboard_rows_leave_the_leaderboard_only_columns_null():
    df = parse_golf_scoreboard(_load("pga", "scoreboard"))
    for col in ("player_status", "player_status_abbr", "playoff", "thru"):
        assert df[col].null_count() == df.height, col


@pytest.mark.parametrize("tour, name", [("pga", "leaderboard_401580335"), ("liv", "leaderboard_401614919")])
def test_every_reported_round_stays_in_its_source_period(tour, name):
    raw = _load(tour, name)
    field = raw["events"][0]["competitions"][0]["competitors"]
    parsed = parse_golf_leaderboard(raw)
    assert len(field) == parsed.height == parsed["player_id"].n_unique()
    expected = {
        int(c["id"]): {
            s["period"]: (s["value"], s["displayValue"])
            for s in c["linescores"]
            if not s.get("isPlayoff") and s["displayValue"] != "-"
        }
        for c in field
    }
    for player in parsed.iter_rows(named=True):
        rounds = expected[player["player_id"]]
        for n in range(1, 5):
            assert (player[f"round_{n}"], player[f"round_{n}_to_par"]) == rounds.get(n, (None, None))
