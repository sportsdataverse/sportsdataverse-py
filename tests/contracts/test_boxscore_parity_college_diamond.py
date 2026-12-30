"""College baseball and softball plays graded against ESPN's box, on two real ``summary`` payloads."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.checks import boxscore_parity_college_diamond as diamond
from tools.validation.checks import boxscore_parity_sources as sources

FIX = Path(__file__).parent / "fixtures" / "college_diamond_box_parity"
BASEBALL, SOFTBALL = "college-baseball_401749651", "college-softball_401872468"
TEAM = ["game_id", "team_id"]


def _payload(name: str) -> dict:
    return json.loads((FIX / f"{name}.json").read_text(encoding="utf-8"))


def _team_misses(name: str) -> "set[tuple[str, str, int]]":
    """``(side, stat, ours - ESPN's)`` for every team value the plays get wrong."""
    payload = _payload(name)
    team, _ = diamond.espn_box(payload, "g")
    ours, _ = sources.ncaa_baseball_box(diamond.espn_plays(payload, "g"))
    rows = sources.misses(ours, team, TEAM, diamond.ESPN_TEAM).iter_rows(named=True)
    return {(r["team_id"], r["stat"], r["diff"]) for r in rows}


def test_team_box_reads_the_values_espn_prints() -> None:
    team, player = diamond.espn_box(_payload(BASEBALL), "g")
    away = team.row(by_predicate=pl.col("team_id") == "away", named=True)
    assert {k: away[k] for k in ("ab", "r", "h", "3b", "bb", "k", "cs")} == {
        **{"ab": 33, "r": 1, "h": 8, "3b": 2, "bb": 2, "k": 15, "cs": 1}
    }
    assert player.group_by("team_id").len().height == 2


def test_sacrifices_espn_never_fills_are_unchecked() -> None:
    team, _ = diamond.espn_box(_payload(BASEBALL), "g")
    assert team["sf"].null_count() == team["sh"].null_count() == 2
    payload = _payload(BASEBALL)
    batting = payload["boxscore"]["teams"][0]["statistics"][0]["stats"]
    next(s for s in batting if s["name"] == "sacFlies")["displayValue"] = "1"
    assert diamond.espn_box(payload, "g")[0]["sf"].sort().to_list() == [0, 1]


def test_baseball_plays_add_up_to_espns_box() -> None:
    # one strikeout (Gamster) is in ESPN's box and not in its plays
    assert _team_misses(BASEBALL) == {("away", "ab", -1), ("away", "k", -1)}


def test_softball_plays_in_espns_wording_add_up() -> None:
    # that wording never prints an RBI, and it has two steals where the box has one
    assert _team_misses(SOFTBALL) == {("home", "rbi", -9), ("away", "sb", 1)}


@pytest.mark.parametrize(("name", "largest"), [(BASEBALL, 2), (SOFTBALL, 3)])
def test_outs_match_espns_count_before_or_after_the_play(name: str, largest: int) -> None:
    graded = diamond.grade_outs(diamond.espn_plays(_payload(name), "g"))
    assert graded["espn_outs"].max() == largest
    assert graded.filter(~pl.col("outs_ok")).height == 0
    # only the game's last play and the roster rows go ungraded
    assert graded.filter(pl.col("play_type") != "substitution")["outs_ok"].null_count() <= 1


def test_a_roster_row_after_the_third_out_does_not_hide_or_fake_a_miss() -> None:
    play = {"period": {"type": "Top", "number": 1}, "type": {"text": "Play Result"}}
    texts = [("A. Bee grounded out to second.", 0), ("C. Dee flied out to left.", 1), ("E. Eff struck out looking.", 2)]
    texts += [("Smith to p for Jones.", 2), ("G. Gee walked.", 0)]
    rows = [play | {"text": t, "outs": n} for t, n in texts]
    rows[-1] = rows[-1] | {"period": {"type": "Bottom", "number": 1}}
    graded = diamond.grade_outs(diamond.espn_plays({"plays": rows}, "g"))
    assert graded["outs_ok"].to_list() == [True, True, True, None, None]


def test_outs_the_text_gets_wrong_are_flagged() -> None:
    plays = diamond.espn_plays(_payload(SOFTBALL), "g").with_columns(
        outs_on_play=pl.when(pl.col("play_type") == "flyout").then(0).otherwise("outs_on_play")
    )
    flagged = diamond.grade_outs(plays).filter(~pl.col("outs_ok"))
    assert flagged.height and set(flagged["play_type"]) == {"flyout"}


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("K. Godin reached on bunt single to catcher, T. Malau'ulu to second. ", ("single", 0, 0)),
        ("J. Ruberti sacrificed to catcher, M. Wilkison to second. ", ("groundout", 1, 0)),
        ("K. Henry doubled to left, J. Nichols and A. Maloney scored, K. Henry to third advancing on play. ", ("double", 0, 2)),
        ("R. Garcia grounded into double play, second to shortstop to first, G. Jenkins doubled off second.", ("double_play", 2, 0)),
        ("M. DeBord caught stealing second, catcher to shortstop.", ("caught_stealing", 1, 0)),
        ("M. Slaw homered to center, C. Fagan, E. Ritter and J. Bailey scored. ", ("home_run", 0, 4)),
        # the fielder named before the runner does not score
        ("K. Talley reached on error by shortstop B. Marquez, T. Perrin scored. ", ("reached_on_error", 0, 1)),
        ("M. Scott safe at second on error by second baseman K. Robinson. ", ("reached_on_error", 0, 0)),
        ("K. Falterman safe at second on throwing error by catcher A. Newland.", ("reached_on_error", 0, 0)),
        ("A. Bee sacrificed to pitcher, safe at first on error by pitcher C. Dee.", ("reached_on_error", 0, 0)),
        ("T. Kern picked off second.", ("pickoff", 1, 0)),
        ("M. Ewell automatic out second.", ("out", 1, 0)),
        ("- P Herr relieved pitcher.", ("substitution", 0, 0)),
    ],
)  # fmt: skip
def test_espn_softball_wording(text: str, expected: tuple) -> None:
    play = {"period": {"type": "Top", "number": 1}, "type": {"text": "Play Result"}, "text": text, "outs": 0}
    row = diamond.espn_plays({"plays": [play]}, "g").row(0, named=True)
    assert (row["play_type"], row["outs_on_play"], row["runs_scored"]) == expected


def test_a_game_with_an_empty_box_or_no_plays_gives_empty_frames() -> None:
    payload = {**_payload(BASEBALL), "boxscore": {}, "plays": []}
    team, player = diamond.espn_box(payload, "g")
    assert team.height == player.height == 0
    assert diamond.grade_outs(diamond.espn_plays(payload, "g")).height == 0


@pytest.mark.parametrize("defect", ["same_id", "same_side", "missing_side", "duplicate_box"])
def test_ambiguous_team_assignments_cannot_overwrite_a_side(defect: str) -> None:
    payload = _payload(SOFTBALL)
    competitors = payload["header"]["competitions"][0]["competitors"]
    if defect == "same_id":
        competitors[1]["team"] = competitors[0]["team"]
    elif defect == "same_side":
        competitors[1]["homeAway"] = competitors[0]["homeAway"]
    elif defect == "missing_side":
        competitors.pop()
    else:
        teams = payload["boxscore"]["teams"]
        teams.append(teams[0])
    with pytest.raises(ValueError, match="ambiguous|competitors|duplicate"):
        diamond.espn_box(payload, "g")


@pytest.mark.parametrize("defect", ["shifted", "duplicate_player", "duplicate_team"])
def test_ambiguous_batting_columns(defect: str) -> None:
    payload = _payload(BASEBALL)
    block = payload["boxscore"]["players"][0]["statistics"][0]
    if defect == "shifted":
        block["athletes"][0]["stats"].pop(1)
    elif defect == "duplicate_player":
        block["names"][1] = block["names"][2]
    else:
        stats = payload["boxscore"]["teams"][0]["statistics"][0]["stats"]
        stats.append(stats[0])
    with pytest.raises(ValueError, match="misaligned|duplicate"):
        diamond.espn_box(payload, "g")


@pytest.mark.parametrize("outs", [None, 4, -1, 1.5, False])
def test_live_outs_cannot_be_filled_from_another_play(outs: object) -> None:
    payload = _payload(SOFTBALL)
    payload["plays"][0]["outs"] = outs
    with pytest.raises(ValueError, match="invalid ESPN outs"):
        diamond.grade_outs(diamond.espn_plays(payload, "g"))


def test_missing_half_inning_is_not_a_dropped_play() -> None:
    payload = _payload(BASEBALL)
    del payload["plays"][0]["period"]["type"]
    with pytest.raises(ValueError, match="half-inning"):
        diamond.espn_plays(payload, "g")


def test_roster_count_does_not_switch_the_outs_convention() -> None:
    plays = diamond.espn_plays(_payload(BASEBALL), "g")
    original = diamond.grade_outs(plays)
    roster = pl.col("play_type") == "substitution"
    assert plays.filter(roster).height
    changed = plays.with_columns(espn_outs=pl.when(roster).then(3).otherwise("espn_outs"))
    assert diamond.grade_outs(changed)["espn_change"].to_list() == original["espn_change"].to_list()


@pytest.mark.parametrize("name", [BASEBALL, SOFTBALL])
def test_duplicate_batter_block_does_not_disappear_as_namesakes(name: str) -> None:
    payload = _payload(name)
    players = payload["boxscore"]["players"]
    players.append(players[0])
    with pytest.raises(ValueError, match="away: duplicate ESPN batter block"):
        diamond.espn_box(payload, "g")


@pytest.mark.parametrize("field", ["AB", "H"])
def test_compact_batting_line_checks_same_width_corruption(field: str) -> None:
    payload = _payload(SOFTBALL)
    block = payload["boxscore"]["players"][0]["statistics"][0]
    # Bojan's 1-3 still provides an independent check when the team line is unavailable.
    payload["boxscore"]["teams"] = []
    block["athletes"][0]["stats"][block["names"].index(field)] = "2"
    with pytest.raises(ValueError, match="Emily Bojan: ESPN H-AB"):
        diamond.espn_box(payload, "g")


@pytest.mark.parametrize(
    ("field", "reason"),
    [
        ("atBats", "hits exceed"),
        ("extraBaseHits", "extra-base hits"),
        ("totalBases", "total bases"),
    ],
)
def test_team_hit_arithmetic_without_a_roster(field: str, reason: str) -> None:
    payload = _payload(BASEBALL)
    payload["boxscore"]["players"] = []
    stats = payload["boxscore"]["teams"][0]["statistics"][0]["stats"]
    next(s for s in stats if s["name"] == field)["displayValue"] = "1"
    with pytest.raises(ValueError, match=reason):
        diamond.espn_box(payload, "g")


def test_lost_batter_detected_before_namesake_filtering() -> None:
    payload = _payload(BASEBALL)
    batters = payload["boxscore"]["players"][0]["statistics"][0]["athletes"]
    batters[1]["athlete"]["displayName"] = batters[0]["athlete"]["displayName"]
    _, players = diamond.espn_box(payload, "g")
    assert "bowen" not in players["player_id"].to_list()
    # Gamster's missing at-bat in the plays must not also disappear from the comparison box.
    batters.pop()
    with pytest.raises(ValueError, match="g away ab: ESPN batters sum to 32, team has 33"):
        diamond.espn_box(payload, "g")


def test_missing_player_cell_leaves_only_that_stat_unchecked() -> None:
    payload = _payload(SOFTBALL)
    block = payload["boxscore"]["players"][0]["statistics"][0]
    stats = block["athletes"][0]["stats"]
    stats[block["names"].index("H")] = None
    _, players = diamond.espn_box(payload, "g")
    assert players.filter(pl.col("player_id") == "bojan")["h"].item() is None
    block["athletes"][1]["stats"][block["names"].index("R")] = None
    stats[block["names"].index("R")] = "1"
    with pytest.raises(ValueError, match="away r: ESPN batters sum to 1, team has 0"):
        diamond.espn_box(payload, "g")


@pytest.mark.parametrize("text", [None, "", "  ", 42])
def test_missing_result_text_cannot_reduce_the_play_count(text: object) -> None:
    payload = _payload(BASEBALL)
    payload["plays"][0]["text"] = text
    with pytest.raises(ValueError, match="missing ESPN Play Result text"):
        diamond.espn_plays(payload, "g")


def test_null_softball_marker_cannot_hide_a_score_change():
    payload = _payload(SOFTBALL)
    marker = next(p for p in payload["plays"] if p["text"] is None)
    marker["awayScore"] += 1
    with pytest.raises(ValueError, match="missing ESPN Play Result text"):
        diamond.espn_plays(payload, "g")
