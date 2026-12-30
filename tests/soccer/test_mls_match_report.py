"""The MLS match report, on one real match kept whole: Inter Miami 3:2 Chicago Fire (MLS-MAT-0009HM)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError
from sportsdataverse.soccer.mls import (
    mls_match_report,
    mls_match_report_tables,
    parse_mls_match,
    parse_mls_match_commentary,
    parse_mls_match_events,
)
from tests.conftest import skip_if_no_live

FIXTURES = Path(__file__).parents[1] / "fixtures" / "mls_api"
MATCH_ID = "MLS-MAT-0009HM"


def _body(name: str) -> dict[str, Any]:
    body: dict[str, Any] = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    return body


def _events() -> dict[str, pl.DataFrame]:
    return parse_mls_match_events(_body("match_events.json"))  # type: ignore[return-value]


@pytest.fixture(scope="module")
def report() -> dict[str, pl.DataFrame]:
    return mls_match_report_tables(  # type: ignore[return-value]
        parse_mls_match(_body("match_report_match.json")),  # type: ignore[arg-type]
        _events(),
        parse_mls_match_commentary(_body("match_commentary.json")),  # type: ignore[arg-type]
    )


def _team(report: dict[str, pl.DataFrame], side: str) -> dict[str, Any]:
    return report["teams"].filter(pl.col("side") == side).row(0, named=True)


def test_the_match_row_names_the_teams_the_score_and_the_referee(report):
    row = report["match"].row(0, named=True)
    assert (row["home_team_name"], row["home_goals"], row["away_goals"], row["away_team_name"]) == (
        "Inter Miami CF",
        3,
        2,
        "Chicago Fire FC",
    )
    assert (row["referee"], row["stadium_name"], row["attendance"]) == ("Rubiel Vazquez", "Nu Stadium", 25123)
    assert row["home_shootout_goals"] is None


def test_team_goals_equal_the_score_with_the_own_goal_on_the_other_side(report):
    # Chicago's 0:1 was Miami's goalkeeper; Chicago shot in only one of its two
    assert [_team(report, side)["goals"] for side in ("home", "away")] == [3, 2]
    assert report["players"].group_by("side").agg(pl.col("goals").sum()).sort("side")["goals"].to_list() == [1, 3]


def test_team_totals_equal_a_count_of_the_feed(report):
    raw = _body("match_events.json")["events"]
    corners = [e["event"]["team_id"] for e in raw if e["type"] == "corner_kicks"]
    fouls = [e["event"]["team_fouler_id"] for e in raw if e["type"] == "fouls"]
    for side in ("home", "away"):
        team = _team(report, side)
        assert team["corners"] == corners.count(team["team_id"])
        assert team["fouls"] == fouls.count(team["team_id"])
    home, away = _team(report, "home"), _team(report, "away")
    assert (home["shots"], home["shots_on_target"], home["shots_inside_box"]) == (14, 7, 7)
    assert (away["shots"], away["shots_on_target"], away["shots_inside_box"]) == (15, 4, 12)
    assert (home["yellow_cards"], away["yellow_cards"], home["red_cards"], away["red_cards"]) == (1, 1, 0, 0)
    assert home["xg"] - home["non_penalty_xg"] == pytest.approx(0.767)  # Suárez's penalty
    assert away["xg"] == pytest.approx(away["non_penalty_xg"]) == pytest.approx(1.7581)


def test_players_add_up_to_their_team(report):
    names = ["shots", "shots_on_target", "shots_inside_box", "xg", "fouls", "offsides", "yellow_cards"]
    players = report["players"].group_by("side").agg(pl.col(names).sum()).sort("side")
    teams = report["teams"].sort("side").select("side", *names)
    for name in names:
        assert players[name].to_list() == pytest.approx(teams[name].to_list()), name
    assert report["players"].height == 39
    assert report["players"].filter(pl.col("started") == True).height == 22


def test_a_player_row_holds_that_players_match(report):
    row = report["players"].filter(pl.col("player_name") == "Luis Suárez").row(0, named=True)
    assert (row["goals"], row["shots"], row["assists"], row["chances_created"]) == (2, 5, 1, 1)
    assert row["xg_assisted"] == pytest.approx(0.5536)
    on = report["players"].filter(pl.col("player_name") == "Preston Plambeck").row(0, named=True)
    off = report["players"].filter(pl.col("player_name") == "David Ruíz").row(0, named=True)
    assert (on["started"], on["minute_on"], off["started"], off["minute_off"]) == (False, 69, True, 69)


def test_the_running_xg_ends_on_the_team_totals_and_the_score(report):
    line = report["xg_timeline"]
    assert line.height == 30  # 29 shots and the own goal
    last = line.row(-1, named=True)
    assert (last["home_goals"], last["away_goals"]) == (3, 2)
    assert last["home_xg"] == pytest.approx(_team(report, "home")["xg"])
    assert last["away_xg"] == pytest.approx(_team(report, "away")["xg"])
    own = line.filter(pl.col("kind") == "own_goal").row(0, named=True)
    assert (own["side"], own["xg"], own["home_goals"], own["away_goals"]) == ("away", None, 0, 1)
    goals = line.filter(pl.col("is_goal") == True).select("home_goals", "away_goals").rows()
    assert goals == [(0, 1), (1, 1), (2, 1), (2, 2), (3, 2)]


def test_key_moments_carry_the_commentary_and_the_goal_taken_back(report):
    moments = report["key_moments"]
    assert moments["kind"].to_list()[:4] == ["disallowed_goal", "own_goal", "penalty_goal", "goal"]
    assert moments["commentary"].null_count() == 0
    taken_back = moments.row(0, named=True)
    assert (taken_back["player_name"], taken_back["side"], taken_back["minute"]) == ("Jonathan Bamba", "away", 13)
    assert moments.group_by("kind").len().sort("kind").rows() == [
        ("disallowed_goal", 1),
        ("goal", 3),
        ("own_goal", 1),
        ("penalty_goal", 1),
        ("substitution", 8),
        ("yellow_card", 2),
    ]


@pytest.fixture(scope="module")
def shootout() -> dict[str, pl.DataFrame]:
    """St Louis CITY2 1:1 Whitecaps FC 2, 3:5 on penalties: MLS NEXT Pro, where the feed gives no xG."""
    return mls_match_report_tables(  # type: ignore[return-value]
        parse_mls_match(_body("match_report_shootout_match.json")),  # type: ignore[arg-type]
        parse_mls_match_events(_body("match_report_shootout_events.json")),  # type: ignore[arg-type]
    )


def test_a_shootout_counts_only_in_the_match_row(shootout):
    row = shootout["match"].row(0, named=True)
    assert (row["home_goals"], row["away_goals"]) == (1, 1)
    assert (row["home_shootout_goals"], row["away_shootout_goals"]) == (3, 5)
    assert shootout["teams"]["goals"].to_list() == [1, 1]
    assert shootout["players"]["goals"].sum() == 2
    assert shootout["shots"].height == shootout["teams"]["shots"].sum() == 40
    # one penalty was missed in the match itself; the shootout's misses are not moments
    assert shootout["key_moments"]["kind"].to_list().count("missed_penalty") == 1


def test_without_a_single_xg_the_totals_are_unknown_not_zero(shootout):
    for name, columns in {
        "teams": ["xg", "non_penalty_xg"],
        "players": ["xg", "non_penalty_xg", "xg_assisted"],
        "xg_timeline": ["home_xg", "away_xg"],
    }.items():
        frame = shootout[name].select(columns)
        assert frame.height and frame.null_count().row(0) == (frame.height,) * len(columns), name


def test_without_the_commentary_the_moments_have_no_sentence(shootout):
    assert shootout["key_moments"]["commentary"].null_count() == shootout["key_moments"].height > 0


def test_nothing_read_gives_the_same_columns(report):
    empty: Any = mls_match_report_tables({}, {})
    for name, frame in report.items():
        assert empty[name].schema == frame.schema, name
        assert empty[name].height == (1 if name == "match" else 0), name


def test_the_report_reads_the_three_routes_once(monkeypatch, report):
    asked: list[str] = []
    bodies = {
        "": _body("match_report_match.json"),
        "/key_events": _body("match_events.json"),
        "/commentary": _body("match_commentary.json"),
    }

    def get(url: str, *args: Any, **kwargs: Any) -> dict[str, Any]:
        asked.append(url.split(MATCH_ID)[1])
        return bodies[asked[-1]]

    monkeypatch.setattr("sportsdataverse.soccer.mls.mls_api._get", get)
    out: Any = mls_match_report(MATCH_ID)
    assert sorted(asked) == ["", "/commentary", "/key_events"]
    for name, frame in report.items():
        assert out[name].equals(frame), name
    pandas: Any = mls_match_report(MATCH_ID, return_as_pandas=True)
    assert len(pandas["teams"]) == 2


def test_an_answer_without_events_is_a_failed_fetch_not_a_match_without_shots(monkeypatch):
    def get(url: str, *args: Any, **kwargs: Any) -> dict[str, Any]:
        if url.endswith("/key_events"):
            return {"match_info": _body("match_events.json")["match_info"]}
        return _body("match_report_match.json")

    monkeypatch.setattr("sportsdataverse.soccer.mls.mls_api._get", get)
    with pytest.raises(AssetFetchError, match="key events answer"):
        mls_match_report(MATCH_ID)


@skip_if_no_live
def test_live_report():
    out: Any = mls_match_report(MATCH_ID)
    assert out["teams"]["goals"].sum() == 5


def test_substitution_pairs_keep_their_side_and_clock(report) -> None:
    changes = [row["event"] for row in _body("match_events.json")["events"] if row["type"] == "substitutions"]
    assert len(changes) == 8
    players = {row["player_id"]: row for row in report["players"].iter_rows(named=True)}
    for change in changes:
        incoming, outgoing = players[change["player_in_id"]], players[change["player_out_id"]]
        assert incoming["team_id"] == outgoing["team_id"] == change["team_id"]
        assert incoming["minute_on"] == outgoing["minute_off"] == int(change["minute_of_play"])
